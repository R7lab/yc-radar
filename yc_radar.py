#!/usr/bin/env python3
"""YC-Radar — 6,425+ Y Combinator Startups, Cohort Analytics, Live Founders & Open Jobs.

Provides:
  1. Pure-HTTP CLI across 3 modes (`search`, `batch`, `company`):
       yc-radar --mode search --query ai --batch W26 --max-items 10 --json
       yc-radar --mode batch --batch W26 --max-items 10
       yc-radar --mode company --slug stripe --max-items 10 --json
  2. Local MCP 2025-03-26 NDJSON stdio server (`yc-radar --stdio` / `yc-radar-mcp`)
     exposing the exact same 3 TDQS 4.5+ tools as `https://r7ai.xyz/yc/api/mcp` with
     identical `annotations`, `inputSchema`, `outputSchema`, and `structuredContent`:
       - `search_yc_startups`
       - `get_yc_batch_analytics`
       - `get_yc_company_founders_and_jobs`
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
import heapq
import json
import re
import statistics
import sys
import threading
import time
from typing import Any, Callable
from urllib.parse import urlparse

import yc_startup_intel

MCP_PROTOCOL_VERSION = "2025-03-26"
MCP_SERVER_NAME = "yc-radar"
MCP_SERVER_VERSION = "1.0.0"
MCP_MAX_BATCH_SIZE = 20

PUBLIC_BASE_URL = "https://r7ai.xyz/yc"
GITHUB_REPO_URL = "https://github.com/R7lab/yc-radar"
REMOTE_MCP_URL = "https://r7ai.xyz/yc/api/mcp"
X402_REST_URL = "https://r7ai.xyz/mcp/v1/yc-startups"
APIFY_ACTOR_URL = "https://apify.com/r7lab/yc-startup-intelligence-scraper"
YC_COMPANY_URL_TPL = "https://www.ycombinator.com/companies/{slug}"

COMPANY_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,99}$", re.ASCII)
TOKEN_SPLIT_RE = re.compile(r"[\s,/]+")

SEASON_ORDER: dict[str, int] = {
    "fall": 4,
    "summer": 3,
    "spring": 2,
    "winter": 1,
}

STATUS_CANONICAL: dict[str, str] = {
    "all": "all",
    "active": "Active",
    "acquired": "Acquired",
    "public": "Public",
    "inactive": "Inactive",
}

CATALOG_TTL_S = yc_startup_intel.CATALOG_CACHE_TTL_S
MAX_LONG_DESC_CHARS = 2400


class NotFoundError(LookupError):
    """Raised when a requested YC batch or company slug is not found."""


_MCP_META_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "server": {"type": "string"},
        "tool": {"type": "string"},
        "elapsed_ms": {"type": "integer"},
        "web_ui": {"type": "string"},
        "github": {"type": "string"},
        "remaining_calls_this_hour": {"type": "integer"},
        "transport": {"type": "string"},
    },
    "required": ["server", "tool", "elapsed_ms"],
}

MCP_TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "search_yc_startups",
        "description": (
            "Search and filter all 6,425+ Y Combinator startups in R7Lab's warm in-memory catalog "
            "(auto-refreshed every 6 hours from S05 through the newest YC batches) in under 3ms with zero "
            "outbound network latency. Use this tool to discover YC companies by keyword, cohort, industry, "
            "company status, active hiring flag, or YC Top Company badge (use get_yc_batch_analytics for "
            "cohort-level hiring rates, industry mixes, status breakdowns, and recent batch comparisons, "
            "or get_yc_company_founders_and_jobs to fetch live ycombinator.com founder LinkedIn/X profiles "
            "and salary-banded open jobs for a specific company slug). All parameters are optional and "
            "combine with logical AND: `query` (max 120 chars; multi-word keyword match across name, slug, "
            "one-liner, long description, industry, tags, and locations), `batch` (max 32 chars; accepts "
            "short code, slug, or label such as 'W26', 'winter-2026', 'S25', 'F25', 'X25'), `industry` "
            "(max 64 chars; case-insensitive substring across industry/subindustry/industries), `status` "
            "('all' default, 'Active', 'Acquired', 'Public', or 'Inactive'), `hiring_only` (bool, default "
            "false), `top_company_only` (bool, default false), and `max_items` (integer 1-30, default 10). "
            "Returns JSON `{tool, data: {total_matched, returned_count, catalog_size, catalog_updated_at, "
            "filters, companies[{slug, name, batch, batch_slug, batch_code, one_liner, website, industry, "
            "subindustry, industries, tags, regions, all_locations, team_size, status, is_hiring, "
            "top_company, stage, yc_url, profile_path, report_url}]}, _meta}`; zero-match queries return "
            "`total_matched: 0` and `companies: []`, while malformed batches, unknown keys, or out-of-range "
            "arguments return `isError: true`. Local read-only memory query with zero state mutation, no "
            "API key required, 30 tool calls/hour per IP, <3ms typical latency."
        ),
        "annotations": {
            "title": "Search 6,425+ Y Combinator Startups",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": (
                        "Optional keyword search across company name, slug, one-liner, long description, "
                        "tags, industry, and locations (max 120 chars, e.g. 'ai agent', 'stripe', 'robotics')."
                    ),
                    "maxLength": 120,
                },
                "batch": {
                    "type": "string",
                    "description": (
                        "Optional YC batch filter accepting short code, slug, or display label "
                        "(max 32 chars, e.g. 'W26', 'winter-2026', 'S25', 'F25', 'X25')."
                    ),
                    "maxLength": 32,
                },
                "industry": {
                    "type": "string",
                    "description": (
                        "Optional case-insensitive industry or subindustry substring "
                        "(max 64 chars, e.g. 'B2B', 'Fintech', 'Healthcare', 'Consumer')."
                    ),
                    "maxLength": 64,
                },
                "status": {
                    "type": "string",
                    "enum": ["all", "Active", "Acquired", "Public", "Inactive"],
                    "description": (
                        "Company status filter: 'all' (default), 'Active', 'Acquired', 'Public', or 'Inactive'."
                    ),
                    "default": "all",
                },
                "hiring_only": {
                    "type": "boolean",
                    "description": "When true, restrict results to startups currently marked as actively hiring. Default false.",
                    "default": False,
                },
                "top_company_only": {
                    "type": "boolean",
                    "description": "When true, restrict results to official YC Top Companies. Default false.",
                    "default": False,
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30,
                    "description": "Maximum number of startup records to return (integer 1..30, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "total_matched": {"type": "integer"},
                        "returned_count": {"type": "integer"},
                        "catalog_size": {"type": "integer"},
                        "catalog_updated_at": {"type": "string"},
                        "filters": {"type": "object"},
                        "companies": {
                            "type": "array",
                            "items": {"type": "object"},
                        },
                    },
                    "required": [
                        "total_matched",
                        "returned_count",
                        "catalog_size",
                        "filters",
                        "companies",
                    ],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
    {
        "name": "get_yc_batch_analytics",
        "description": (
            "Compute instant (<3ms) Y Combinator cohort analytics from R7Lab's warm 6,425+ startup catalog, "
            "returning total companies, active hiring count and hiring rate %, median/total team size, "
            "status breakdown, top industries, top tags, and top cohort startups with canonical `batch_url` "
            "and `report_url` links. Use this tool for cohort-level trends, hiring velocity benchmarks, and "
            "multi-batch comparisons (use search_yc_startups for cross-batch keyword/industry/top-company "
            "search, or get_yc_company_founders_and_jobs for live founder LinkedIn/X and salary-banded open "
            "jobs of a single startup). Pass `batch` (optional, max 32 chars, e.g. 'W26', 'winter-2026', "
            "'S25', 'F25', 'X25') for a single-cohort deep breakdown (`mode: 'single_batch'`, returning up "
            "to `max_items` cohort startups in `companies[]` and `batch_url: https://r7ai.xyz/yc/batch/<CODE>`); "
            "omit `batch` to summarize the top recent YC cohorts (`mode: 'recent_batches_summary'`, returning "
            "up to `max_items` cohorts in `batches[]`). `hiring_only` (bool, default false) filters `companies[]` "
            "to hiring startups in single-batch mode or filters `batches[]` to cohorts with active hiring in "
            "summary mode; `max_items` (integer 1-30, default 15) caps returned `companies[]` or `batches[]`. "
            "Returns JSON `{tool, data: {mode, batch_code, batch_slug, batch, batch_url, catalog_size, "
            "catalog_updated_at, total_companies, hiring_count, hiring_rate_pct, top_company_count, "
            "median_team_size, total_team_size, status_breakdown, top_industries[], top_tags[], hiring_only, "
            "returned_count, companies[], batches[]}, _meta}`; malformed batch strings, unknown keys, or "
            "empty/non-existent cohorts return `isError: true`. Local read-only memory query with zero "
            "outbound network traffic, no API key required, 30 tool calls/hour per IP, <3ms latency."
        ),
        "annotations": {
            "title": "Get Y Combinator Batch Cohort Analytics",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "batch": {
                    "type": "string",
                    "description": (
                        "Optional YC batch code, slug, or label (max 32 chars, e.g. 'W26', 'winter-2026', "
                        "'S25', 'F25', 'X25'). Omit to retrieve a summary across the newest YC batches."
                    ),
                    "maxLength": 32,
                },
                "hiring_only": {
                    "type": "boolean",
                    "description": (
                        "When true, restrict returned cohort `companies[]` to actively hiring startups "
                        "(or `batches[]` to cohorts with hiring startups when `batch` is omitted). Default false."
                    ),
                    "default": False,
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30,
                    "description": (
                        "Maximum number of top startups (when `batch` is provided) or top recent batches "
                        "(when `batch` is omitted) to return (integer 1..30, default 15)."
                    ),
                    "default": 15,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "mode": {"type": "string"},
                        "batch_code": {"type": ["string", "null"]},
                        "batch_slug": {"type": ["string", "null"]},
                        "batch": {"type": ["string", "null"]},
                        "batch_url": {"type": "string"},
                        "catalog_size": {"type": "integer"},
                        "catalog_updated_at": {"type": "string"},
                        "total_companies": {"type": "integer"},
                        "hiring_count": {"type": "integer"},
                        "hiring_rate_pct": {"type": "number"},
                        "top_company_count": {"type": "integer"},
                        "median_team_size": {"type": ["integer", "null"]},
                        "total_team_size": {"type": "integer"},
                        "status_breakdown": {"type": "object"},
                        "top_industries": {"type": "array", "items": {"type": "object"}},
                        "top_tags": {"type": "array", "items": {"type": "object"}},
                        "hiring_only": {"type": "boolean"},
                        "returned_count": {"type": "integer"},
                        "companies": {"type": "array", "items": {"type": "object"}},
                        "batches": {"type": "array", "items": {"type": "object"}},
                    },
                    "required": [
                        "mode",
                        "batch_code",
                        "batch_url",
                        "catalog_size",
                        "total_companies",
                        "hiring_count",
                        "hiring_rate_pct",
                        "status_breakdown",
                        "top_industries",
                        "hiring_only",
                        "returned_count",
                        "companies",
                        "batches",
                    ],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
    {
        "name": "get_yc_company_founders_and_jobs",
        "description": (
            "Fetch live company profile metadata, founder identities (name, title, LinkedIn URL, X/Twitter "
            "URL, bio), and salary/equity-banded open Work at a Startup jobs directly from "
            "ycombinator.com/companies/<slug> via pure-HTTP Inertia `data-page` parsing, backed by a 1-hour "
            "singleflight LRU cache and automatic catalog tag/industry merging. Use this tool for deep "
            "founder outreach, hiring compensation intel, and full company enrichment once you have a YC "
            "company slug (use search_yc_startups first if you need to discover the exact slug by keyword "
            "or industry, or get_yc_batch_analytics for cohort-level statistics). Pass required `slug` as "
            "an exact lowercase YC company slug matching ^[a-z0-9][a-z0-9._-]{0,99}$ (max 100 chars, e.g. "
            "'stripe', 'menza', 'airbnb', 'posthog'); uppercase input is normalized to lowercase, while "
            "URLs, path separators, control characters, and unknown fields are strictly rejected. Returns "
            "JSON `{tool, data: {slug, name, batch, batch_slug, batch_code, one_liner, long_description, "
            "website, team_size, status, is_hiring, location, industries[], tags[], year_founded, "
            "linkedin_url, twitter_url, github_url, yc_url, founders[{name, full_name, title, linkedin_url, "
            "twitter_url, bio}], founders_count, open_jobs[{title, salary_range, equity_range, location, "
            "role_type, apply_url}], open_jobs_total, cached, report_url, batch_url}, _meta}`; malformed "
            "slugs return `isError: true` (`invalid_arguments`), unknown 404 slugs return `isError: true` "
            "(`not_found`), and upstream fetch failures return `isError: true` (`tool_execution_error`). "
            "Read-only HTTP fetch with zero state mutation, no API key required, 30 tool calls/hour per IP, "
            "~0.3-1.2s live latency (<3ms on 1-hour cache hit)."
        ),
        "annotations": {
            "title": "Get Live YC Company Founders (LinkedIn/X) & Open Jobs",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "slug": {
                    "type": "string",
                    "description": (
                        "Exact YC company slug matching ^[a-z0-9][a-z0-9._-]{0,99}$ (max 100 chars, "
                        "e.g. 'stripe', 'menza', 'airbnb', 'posthog')."
                    ),
                    "minLength": 1,
                    "maxLength": 100,
                },
            },
            "required": ["slug"],
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "slug": {"type": "string"},
                        "name": {"type": "string"},
                        "batch": {"type": "string"},
                        "batch_slug": {"type": "string"},
                        "batch_code": {"type": "string"},
                        "one_liner": {"type": "string"},
                        "long_description": {"type": "string"},
                        "website": {"type": "string"},
                        "team_size": {"type": ["integer", "null"]},
                        "status": {"type": "string"},
                        "is_hiring": {"type": "boolean"},
                        "location": {"type": "string"},
                        "industries": {"type": "array", "items": {"type": "string"}},
                        "tags": {"type": "array", "items": {"type": "string"}},
                        "year_founded": {"type": ["integer", "null"]},
                        "linkedin_url": {"type": ["string", "null"]},
                        "twitter_url": {"type": ["string", "null"]},
                        "github_url": {"type": ["string", "null"]},
                        "yc_url": {"type": "string"},
                        "founders": {"type": "array", "items": {"type": "object"}},
                        "founders_count": {"type": "integer"},
                        "open_jobs": {"type": "array", "items": {"type": "object"}},
                        "open_jobs_total": {"type": "integer"},
                        "cached": {"type": "boolean"},
                        "report_url": {"type": "string"},
                        "batch_url": {"type": ["string", "null"]},
                    },
                    "required": [
                        "slug",
                        "name",
                        "batch",
                        "batch_code",
                        "one_liner",
                        "website",
                        "team_size",
                        "status",
                        "is_hiring",
                        "founders",
                        "founders_count",
                        "open_jobs",
                        "open_jobs_total",
                        "cached",
                        "report_url",
                    ],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
]
MCP_TOOL_NAMES = frozenset(t["name"] for t in MCP_TOOL_DEFINITIONS)


# ---------------------------------------------------------------------------
# Helpers & input validation (exact parity with https://r7ai.xyz/yc/api/mcp)
# ---------------------------------------------------------------------------


def utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _clean_text(val: Any, max_len: int | None = None) -> str:
    if val is None:
        return ""
    text = str(val).replace("\r\n", "\n").strip()
    if max_len is not None and len(text) > max_len:
        text = text[: max_len - 1].rstrip() + "…"
    return text


def _safe_http_url(url: Any) -> str | None:
    if not url or not isinstance(url, str):
        return None
    cleaned = url.strip()
    if not cleaned:
        return None
    try:
        parsed = urlparse(cleaned)
    except Exception:
        return None
    if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
        return None
    return cleaned


def _coerce_optional_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = int(val)
    except (TypeError, ValueError):
        return None
    return num if num >= 0 else None


def validate_company_slug(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ValueError("Company slug must be a string (e.g. 'stripe', 'posthog').")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        raise ValueError("Invalid YC company slug: control characters are not allowed.")
    if "/" in raw or "\\" in raw or ".." in raw:
        raise ValueError("Invalid YC company slug: path separators are not allowed.")
    cleaned = raw.strip().lower()
    if not cleaned or not COMPANY_SLUG_RE.fullmatch(cleaned):
        raise ValueError(
            "Invalid YC company slug. Expected lowercase letters, digits, '.', '_', or '-' "
            "(matching ^[a-z0-9][a-z0-9._-]{0,99}$)."
        )
    return cleaned


def _mcp_jsonrpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _mcp_jsonrpc_error(
    req_id: Any, code: int, message: str, data: Any = None
) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


def _reject_unknown_keys(arguments: dict[str, Any], allowed: frozenset[str]) -> None:
    extra = sorted(set(arguments.keys()) - allowed)
    if extra:
        raise ValueError(f"Unexpected argument(s): {', '.join(extra)}.")


def _parse_opt_str(raw: Any, *, max_len: int, field: str) -> str:
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise ValueError(f"`{field}` must be a string (max {max_len} chars).")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        raise ValueError(f"`{field}` must not contain control characters.")
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        raise ValueError(f"`{field}` must be at most {max_len} characters.")
    return cleaned


def _parse_bool(raw: Any, *, default: bool, field: str) -> bool:
    if raw is None:
        return default
    if not isinstance(raw, bool):
        raise ValueError(f"`{field}` must be a boolean (true or false).")
    return raw


def _parse_int(raw: Any, *, default: int, minimum: int, maximum: int, field: str) -> int:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
    if raw < minimum or raw > maximum:
        raise ValueError(f"`{field}` must be between {minimum} and {maximum}.")
    return raw


def _parse_batch(raw: Any) -> yc_startup_intel.BatchInfo | None:
    cleaned = _parse_opt_str(raw, max_len=32, field="batch")
    if not cleaned:
        return None
    if "/" in cleaned or "\\" in cleaned or ".." in cleaned:
        raise ValueError("Invalid `batch`: path separators are not allowed.")
    binfo = yc_startup_intel.normalize_batch(cleaned)
    if binfo.season == "unspecified":
        raise ValueError(
            "`batch` must specify a valid YC season and year (e.g. 'W26', 'winter-2026', 'S25')."
        )
    return binfo


def _parse_status(raw: Any) -> str:
    if raw is None:
        return "all"
    if not isinstance(raw, str):
        raise ValueError("`status` must be one of: all, Active, Acquired, Public, Inactive.")
    key = raw.strip().lower()
    canonical = STATUS_CANONICAL.get(key)
    if canonical is None:
        raise ValueError(
            f"Invalid `status` {raw!r}. Expected one of: all, Active, Acquired, Public, Inactive."
        )
    return canonical


def _parse_slug(raw: Any) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("`slug` is required and must be a YC company slug (e.g. 'stripe', 'menza').")
    clean = validate_company_slug(raw)
    if len(clean) > 100:
        raise ValueError("`slug` must be at most 100 characters.")
    return clean


# ---------------------------------------------------------------------------
# Compact in-memory YC catalog snapshot & cohort analytics
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class YCCompanyRecord:
    slug: str
    name: str
    batch: str
    batch_slug: str
    batch_code: str
    batch_year: int
    batch_season_ord: int
    one_liner: str
    long_description: str
    website: str
    industry: str
    subindustry: str
    industries: tuple[str, ...]
    tags: tuple[str, ...]
    regions: tuple[str, ...]
    all_locations: str
    team_size: int | None
    status: str
    status_l: str
    is_hiring: bool
    top_company: bool
    stage: str
    yc_url_override: str
    name_l: str
    one_liner_l: str
    industry_blob_l: str
    tags_blob_l: str
    search_blob_l: str

    @property
    def yc_url(self) -> str:
        return self.yc_url_override or YC_COMPANY_URL_TPL.format(slug=self.slug)

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "slug": self.slug,
            "name": self.name,
            "batch": self.batch,
            "batch_slug": self.batch_slug,
            "batch_code": self.batch_code,
            "one_liner": self.one_liner,
            "website": self.website,
            "industry": self.industry,
            "subindustry": self.subindustry,
            "industries": list(self.industries),
            "tags": list(self.tags),
            "regions": list(self.regions),
            "all_locations": self.all_locations,
            "team_size": self.team_size,
            "status": self.status,
            "is_hiring": self.is_hiring,
            "top_company": self.top_company,
            "stage": self.stage,
            "yc_url": self.yc_url,
            "profile_path": f"/yc/company/{self.slug}",
            "report_url": f"{PUBLIC_BASE_URL}/company/{self.slug}",
        }


@dataclass(frozen=True, slots=True)
class CatalogIndex:
    companies: tuple[YCCompanyRecord, ...]
    by_slug: dict[str, YCCompanyRecord]
    by_batch_code: dict[str, tuple[YCCompanyRecord, ...]]
    batch_summaries: dict[str, dict[str, Any]]
    all_batches_ordered: tuple[dict[str, Any], ...]
    catalog_total: int
    catalog_updated_at: str
    expires_at_monotonic: float


def _normalize_raw_company(raw: dict[str, Any]) -> YCCompanyRecord | None:
    if not isinstance(raw, dict):
        return None
    raw_slug = _clean_text(raw.get("slug")).lower()
    name = _clean_text(raw.get("name"))
    if not raw_slug or not name or not COMPANY_SLUG_RE.fullmatch(raw_slug) or ".." in raw_slug:
        return None

    raw_batch = _clean_text(raw.get("batch"))
    binfo = yc_startup_intel._safe_normalize_batch(raw_batch)
    if binfo is not None and binfo.year is not None:
        batch_label = sys.intern(binfo.label)
        batch_slug = sys.intern(binfo.slug)
        batch_code = sys.intern(binfo.short_code)
        batch_year = binfo.year
        batch_season_ord = SEASON_ORDER.get(binfo.season, 0)
    else:
        batch_label = sys.intern(raw_batch or "Unspecified")
        batch_slug = sys.intern(raw_batch.lower().replace(" ", "-") if raw_batch else "unspecified")
        batch_code = sys.intern(raw_batch.upper() if raw_batch else "UNSPECIFIED")
        batch_year = 0
        batch_season_ord = 0

    one_liner = _clean_text(raw.get("one_liner"), 320)
    long_desc = _clean_text(raw.get("long_description"), MAX_LONG_DESC_CHARS)
    website = _clean_text(raw.get("website"), 240)
    industry = sys.intern(_clean_text(raw.get("industry"), 80))
    subindustry = sys.intern(_clean_text(raw.get("subindustry"), 120))
    all_locations = _clean_text(raw.get("all_locations"), 180)
    status = sys.intern(_clean_text(raw.get("status"), 40) or "Active")
    stage = sys.intern(_clean_text(raw.get("stage"), 40))

    raw_industries = raw.get("industries")
    industries_list: list[str] = []
    if isinstance(raw_industries, list):
        for item in raw_industries:
            txt = _clean_text(item, 80)
            if txt:
                txt = sys.intern(txt)
                if txt not in industries_list:
                    industries_list.append(txt)
    if industry and industry not in industries_list:
        industries_list.insert(0, industry)

    raw_tags = raw.get("tags")
    tags_list: list[str] = []
    if isinstance(raw_tags, list):
        for t in raw_tags:
            txt = _clean_text(t, 60)
            if txt:
                tags_list.append(sys.intern(txt))

    raw_regions = raw.get("regions")
    regions_list: list[str] = []
    if isinstance(raw_regions, list):
        for r in raw_regions:
            txt = _clean_text(r, 60)
            if txt:
                regions_list.append(sys.intern(txt))

    team_size = _coerce_optional_int(raw.get("team_size"))
    is_hiring = bool(raw.get("isHiring") or raw.get("is_hiring"))
    top_company = bool(raw.get("top_company"))

    default_url = YC_COMPANY_URL_TPL.format(slug=raw_slug)
    raw_url = _clean_text(raw.get("url"), 240)
    yc_url_override = raw_url if (raw_url and raw_url != default_url) else ""

    name_l = name.lower()
    one_liner_l = one_liner.lower()
    tags_blob_l = " ".join(tags_list).lower()
    ind_parts: list[str] = []
    for p in (industry, subindustry, *industries_list):
        pl = p.lower()
        if pl and pl not in ind_parts:
            ind_parts.append(pl)
    industry_blob_l = sys.intern(" ".join(ind_parts)) if ind_parts else ""
    regions_blob_l = " ".join(regions_list).lower()

    search_parts = [
        name_l,
        raw_slug if raw_slug != name_l else "",
        one_liner_l,
        long_desc.lower(),
        industry_blob_l,
        tags_blob_l,
        all_locations.lower(),
        regions_blob_l,
    ]
    search_blob_l = " ".join(p for p in search_parts if p)

    return YCCompanyRecord(
        slug=raw_slug,
        name=name,
        batch=batch_label,
        batch_slug=batch_slug,
        batch_code=batch_code,
        batch_year=batch_year,
        batch_season_ord=batch_season_ord,
        one_liner=one_liner,
        long_description=long_desc,
        website=website,
        industry=industry,
        subindustry=subindustry,
        industries=tuple(industries_list),
        tags=tuple(tags_list),
        regions=tuple(regions_list),
        all_locations=all_locations,
        team_size=team_size,
        status=status,
        status_l=sys.intern(status.lower()),
        is_hiring=is_hiring,
        top_company=top_company,
        stage=stage,
        yc_url_override=yc_url_override,
        name_l=name_l,
        one_liner_l=one_liner_l,
        industry_blob_l=industry_blob_l,
        tags_blob_l=tags_blob_l,
        search_blob_l=search_blob_l,
    )


def _compute_batch_summary(code: str, records: tuple[YCCompanyRecord, ...]) -> dict[str, Any]:
    first = records[0]
    total = len(records)
    hiring_cnt = sum(1 for c in records if c.is_hiring)
    active_cnt = sum(1 for c in records if c.status_l == "active")
    top_cnt = sum(1 for c in records if c.top_company)
    sizes = [c.team_size for c in records if c.team_size is not None and c.team_size > 0]
    median_team = int(round(statistics.median(sizes))) if sizes else None
    total_team = sum(sizes)

    ind_counter: Counter[str] = Counter()
    tag_counter: Counter[str] = Counter()
    for c in records:
        if c.industry:
            ind_counter[c.industry] += 1
        for t in c.tags:
            tag_counter[t] += 1

    top_industries = [
        {"name": k, "count": int(v), "pct": round(v * 100.0 / total, 1) if total else 0.0}
        for k, v in ind_counter.most_common(6)
    ]
    top_tags = [
        {"name": k, "count": int(v), "pct": round(v * 100.0 / total, 1) if total else 0.0}
        for k, v in tag_counter.most_common(12)
    ]
    return {
        "batch_code": code,
        "batch_slug": first.batch_slug,
        "batch": first.batch,
        "year": first.batch_year,
        "season_ord": first.batch_season_ord,
        "company_count": total,
        "hiring_count": hiring_cnt,
        "hiring_pct": round(hiring_cnt * 100.0 / total, 1) if total else 0.0,
        "active_count": active_cnt,
        "top_company_count": top_cnt,
        "median_team_size": median_team,
        "total_team_size": total_team,
        "top_industries": top_industries,
        "top_tags": top_tags,
    }


def build_catalog_index(
    raw_companies: list[dict[str, Any]],
    *,
    catalog_updated_at: str = "",
    ttl_s: float = CATALOG_TTL_S,
) -> CatalogIndex:
    companies_list: list[YCCompanyRecord] = []
    by_slug: dict[str, YCCompanyRecord] = {}
    code_buckets: dict[str, list[YCCompanyRecord]] = {}

    for raw in raw_companies:
        rec = _normalize_raw_company(raw)
        if rec is None or rec.slug in by_slug:
            continue
        companies_list.append(rec)
        by_slug[rec.slug] = rec
        code_buckets.setdefault(rec.batch_code, []).append(rec)

    by_batch_code: dict[str, tuple[YCCompanyRecord, ...]] = {}
    for code, bucket in code_buckets.items():
        bucket.sort(
            key=lambda c: (
                0 if c.is_hiring else 1,
                0 if c.top_company else 1,
                -(c.team_size if c.team_size is not None else -1),
                c.name_l,
            )
        )
        by_batch_code[code] = tuple(bucket)

    batch_summaries = {
        code: _compute_batch_summary(code, recs) for code, recs in by_batch_code.items()
    }
    all_batches_ordered = tuple(
        sorted(
            batch_summaries.values(),
            key=lambda b: (b["year"], b["season_ord"], b["company_count"]),
            reverse=True,
        )
    )
    return CatalogIndex(
        companies=tuple(companies_list),
        by_slug=by_slug,
        by_batch_code=by_batch_code,
        batch_summaries=batch_summaries,
        all_batches_ordered=all_batches_ordered,
        catalog_total=len(companies_list),
        catalog_updated_at=catalog_updated_at,
        expires_at_monotonic=time.monotonic() + ttl_s,
    )


def search_catalog(
    index: CatalogIndex,
    *,
    query: str = "",
    batch_code: str = "",
    industry: str = "",
    hiring_only: bool = False,
    top_only: bool = False,
    status: str = "all",
    limit: int = 10,
) -> tuple[int, list[dict[str, Any]]]:
    candidates = index.by_batch_code.get(batch_code, ()) if batch_code else index.companies

    q_l = " ".join(query.strip().lower().split())
    tokens = tuple(t for t in TOKEN_SPLIT_RE.split(q_l) if t) if q_l else ()
    num_tokens = len(tokens)
    multi_token = num_tokens > 1
    tok0 = tokens[0] if num_tokens >= 1 else ""
    tok1 = tokens[1] if num_tokens >= 2 else ""

    ind_l = industry.strip().lower()
    status_l = status.lower()
    filter_status = status_l != "all"

    scored: list[tuple[Any, ...]] = []
    for rec in candidates:
        if hiring_only and not rec.is_hiring:
            continue
        if top_only and not rec.top_company:
            continue
        if filter_status and rec.status_l != status_l:
            continue
        if ind_l and ind_l not in rec.industry_blob_l:
            continue

        match_tier = 0.0
        if q_l:
            blob = rec.search_blob_l
            if q_l in blob:
                if rec.name_l == q_l or rec.slug == q_l:
                    match_tier = 5.0
                elif rec.name_l.startswith(q_l):
                    match_tier = 4.0
                elif q_l in rec.name_l:
                    match_tier = 3.0
                elif q_l in rec.one_liner_l or q_l in rec.tags_blob_l:
                    match_tier = 2.0
                else:
                    match_tier = 1.0
            else:
                if not multi_token:
                    continue
                if num_tokens == 2:
                    if tok0 not in blob or tok1 not in blob:
                        continue
                else:
                    matched_all = True
                    for tok in tokens:
                        if tok not in blob:
                            matched_all = False
                            break
                    if not matched_all:
                        continue
                if all(tok in rec.name_l for tok in tokens):
                    match_tier = 2.5
                elif all(tok in rec.name_l or tok in rec.one_liner_l for tok in tokens):
                    match_tier = 1.5
                else:
                    match_tier = 0.5

        team_rank = -(rec.team_size if rec.team_size is not None else -1)
        if q_l:
            sort_key = (
                -match_tier,
                0 if rec.top_company else 1,
                0 if rec.is_hiring else 1,
                team_rank,
                -rec.batch_year,
                -rec.batch_season_ord,
                rec.name_l,
            )
        elif top_only:
            sort_key = (
                team_rank,
                0 if rec.is_hiring else 1,
                -rec.batch_year,
                -rec.batch_season_ord,
                rec.name_l,
            )
        elif batch_code:
            sort_key = (
                0 if rec.is_hiring else 1,
                0 if rec.top_company else 1,
                team_rank,
                rec.name_l,
            )
        else:
            sort_key = (
                -rec.batch_year,
                -rec.batch_season_ord,
                0 if rec.top_company else 1,
                0 if rec.is_hiring else 1,
                team_rank,
                rec.name_l,
            )
        scored.append((sort_key, rec))

    total_matched = len(scored)
    if total_matched <= limit:
        scored.sort(key=lambda item: item[0])
        top_entries = scored
    else:
        top_entries = heapq.nsmallest(limit, scored, key=lambda item: item[0])

    return total_matched, [entry[1].to_public_dict() for entry in top_entries]


async def _fetch_raw_catalog_async(timeout_s: float) -> tuple[list[dict[str, Any]], str]:
    async with yc_startup_intel._create_async_client(timeout_s) as client:
        meta_resp, all_resp = await asyncio.gather(
            client.get(yc_startup_intel.YC_META_URL),
            client.get(yc_startup_intel.YC_ALL_COMPANIES_URL),
        )
    if all_resp.status_code != 200:
        raise RuntimeError(f"Upstream YC catalog returned HTTP {all_resp.status_code}.")
    raw_companies = all_resp.json()
    if not isinstance(raw_companies, list):
        raise RuntimeError("Upstream YC catalog payload was not a JSON list.")

    updated_at = ""
    if meta_resp.status_code == 200:
        try:
            meta_json = meta_resp.json()
            if isinstance(meta_json, dict):
                updated_at = _clean_text(meta_json.get("last_updated"))
        except Exception:  # noqa: BLE001
            updated_at = ""
    return raw_companies, updated_at


def default_catalog_loader(timeout_s: float = 15.0) -> tuple[list[dict[str, Any]], str]:
    return asyncio.run(_fetch_raw_catalog_async(timeout_s))


def default_detail_fetcher(
    slug: str,
    *,
    max_items: int = 200,
    timeout_s: float = 15.0,
) -> dict[str, Any]:
    return asyncio.run(
        yc_startup_intel.fetch_ycombinator_startup_intel(
            mode="company_detail",
            slug=slug,
            max_items=max_items,
            timeout_s=timeout_s,
        )
    )


# ---------------------------------------------------------------------------
# Runtime driving both the CLI and MCP 2025-03-26 stdio server
# ---------------------------------------------------------------------------


class YCRadarRuntime:
    """Core runtime driving both the CLI and the MCP 2025-03-26 stdio server."""

    def __init__(
        self,
        *,
        catalog_loader: Callable[[float], tuple[list[dict[str, Any]], str]] | None = None,
        detail_fetcher: Callable[..., dict[str, Any]] | None = None,
        timeout_s: float = 15.0,
        use_cache: bool = True,
        transport: str = "stdio",
    ) -> None:
        self._catalog_loader = catalog_loader or default_catalog_loader
        self._detail_fetcher = detail_fetcher or default_detail_fetcher
        self.timeout_s = timeout_s
        self.use_cache = use_cache
        self.transport = transport
        self._lock = threading.Lock()
        self._catalog_index: CatalogIndex | None = None

    def get_catalog_index(self) -> CatalogIndex:
        now = time.monotonic()
        with self._lock:
            if (
                self.use_cache
                and self._catalog_index is not None
                and now < self._catalog_index.expires_at_monotonic
            ):
                return self._catalog_index

        raw_companies, updated_at = self._catalog_loader(self.timeout_s)
        idx = build_catalog_index(
            raw_companies,
            catalog_updated_at=updated_at,
            ttl_s=CATALOG_TTL_S,
        )
        with self._lock:
            self._catalog_index = idx
        return idx

    def search_startups(
        self,
        *,
        query: str = "",
        batch: str = "",
        industry: str = "",
        status: str = "all",
        hiring_only: bool = False,
        top_company_only: bool = False,
        max_items: int = 10,
        max_limit_cap: int = 30,
    ) -> dict[str, Any]:
        clean_q = _parse_opt_str(query, max_len=120, field="query")
        binfo = _parse_batch(batch)
        clean_ind = _parse_opt_str(industry, max_len=64, field="industry")
        canonical_status = _parse_status(status)
        clean_hiring = _parse_bool(hiring_only, default=False, field="hiring_only")
        clean_top = _parse_bool(top_company_only, default=False, field="top_company_only")
        clean_max = _parse_int(max_items, default=10, minimum=1, maximum=max_limit_cap, field="max_items")

        idx = self.get_catalog_index()
        batch_code = binfo.short_code if binfo is not None else ""
        total_matched, companies = search_catalog(
            idx,
            query=clean_q,
            batch_code=batch_code,
            industry=clean_ind,
            hiring_only=clean_hiring,
            top_only=clean_top,
            status=canonical_status,
            limit=clean_max,
        )
        return {
            "total_matched": total_matched,
            "returned_count": len(companies),
            "catalog_size": idx.catalog_total,
            "catalog_updated_at": idx.catalog_updated_at,
            "filters": {
                "query": clean_q or None,
                "batch": batch_code or None,
                "batch_label": binfo.label if binfo is not None else None,
                "batch_slug": binfo.slug if binfo is not None else None,
                "industry": clean_ind or None,
                "status": canonical_status,
                "hiring_only": clean_hiring,
                "top_company_only": clean_top,
                "max_items": clean_max,
            },
            "companies": companies,
        }

    def get_batch_analytics(
        self,
        *,
        batch: str = "",
        hiring_only: bool = False,
        max_items: int = 15,
        max_limit_cap: int = 30,
    ) -> dict[str, Any]:
        binfo = _parse_batch(batch)
        clean_hiring = _parse_bool(hiring_only, default=False, field="hiring_only")
        clean_max = _parse_int(max_items, default=15, minimum=1, maximum=max_limit_cap, field="max_items")

        idx = self.get_catalog_index()

        if binfo is not None:
            code = binfo.short_code
            records = idx.by_batch_code.get(code)
            if not records:
                raise NotFoundError(
                    f"No Y Combinator startups found in catalog for batch {code} ({binfo.label})."
                )
            summary = idx.batch_summaries[code]
            status_counts = dict(Counter(c.status for c in records))
            filtered = [c for c in records if (not clean_hiring or c.is_hiring)]
            top_companies = [c.to_public_dict() for c in filtered[:clean_max]]
            return {
                "mode": "single_batch",
                "batch_code": code,
                "batch_slug": summary["batch_slug"],
                "batch": summary["batch"],
                "batch_url": f"{PUBLIC_BASE_URL}/batch/{code}",
                "catalog_size": idx.catalog_total,
                "catalog_updated_at": idx.catalog_updated_at,
                "total_companies": summary["company_count"],
                "hiring_count": summary["hiring_count"],
                "hiring_rate_pct": summary["hiring_pct"],
                "top_company_count": summary["top_company_count"],
                "median_team_size": summary["median_team_size"],
                "total_team_size": summary["total_team_size"],
                "status_breakdown": status_counts,
                "top_industries": list(summary["top_industries"]),
                "top_tags": list(summary["top_tags"]),
                "hiring_only": clean_hiring,
                "returned_count": len(top_companies),
                "companies": top_companies,
                "batches": [],
            }

        recent_pool = [
            b
            for b in idx.all_batches_ordered
            if b["year"] > 0 and (not clean_hiring or b["hiring_count"] > 0)
        ]
        selected = recent_pool[:clean_max]
        batches_out: list[dict[str, Any]] = []
        agg_status: Counter[str] = Counter()
        agg_ind: Counter[str] = Counter()
        agg_tags: Counter[str] = Counter()
        agg_sizes: list[int] = []
        total_companies = 0
        total_hiring = 0
        total_top = 0

        for b in selected:
            bcode = b["batch_code"]
            brecs = idx.by_batch_code.get(bcode, ())
            b_status = dict(Counter(c.status for c in brecs))
            for st_k, st_v in b_status.items():
                agg_status[st_k] += st_v
            for c in brecs:
                if c.industry:
                    agg_ind[c.industry] += 1
                for t in c.tags:
                    agg_tags[t] += 1
                if c.team_size is not None and c.team_size > 0:
                    agg_sizes.append(c.team_size)
            total_companies += int(b["company_count"])
            total_hiring += int(b["hiring_count"])
            total_top += int(b["top_company_count"])
            batches_out.append(
                {
                    "batch_code": bcode,
                    "batch_slug": b["batch_slug"],
                    "batch": b["batch"],
                    "batch_url": f"{PUBLIC_BASE_URL}/batch/{bcode}",
                    "total_companies": b["company_count"],
                    "hiring_count": b["hiring_count"],
                    "hiring_rate_pct": b["hiring_pct"],
                    "top_company_count": b["top_company_count"],
                    "median_team_size": b["median_team_size"],
                    "status_breakdown": b_status,
                    "top_industries": list(b["top_industries"]),
                }
            )

        agg_top_inds = [
            {
                "name": k,
                "count": int(v),
                "pct": round(v * 100.0 / total_companies, 1) if total_companies else 0.0,
            }
            for k, v in agg_ind.most_common(6)
        ]
        agg_top_tags = [
            {
                "name": k,
                "count": int(v),
                "pct": round(v * 100.0 / total_companies, 1) if total_companies else 0.0,
            }
            for k, v in agg_tags.most_common(12)
        ]
        return {
            "mode": "recent_batches_summary",
            "batch_code": None,
            "batch_slug": None,
            "batch": None,
            "batch_url": f"{PUBLIC_BASE_URL}#batches",
            "catalog_size": idx.catalog_total,
            "catalog_updated_at": idx.catalog_updated_at,
            "total_companies": total_companies,
            "hiring_count": total_hiring,
            "hiring_rate_pct": round(total_hiring * 100.0 / total_companies, 1)
            if total_companies
            else 0.0,
            "top_company_count": total_top,
            "median_team_size": int(round(statistics.median(agg_sizes))) if agg_sizes else None,
            "total_team_size": sum(agg_sizes),
            "status_breakdown": dict(agg_status),
            "top_industries": agg_top_inds,
            "top_tags": agg_top_tags,
            "hiring_only": clean_hiring,
            "returned_count": len(batches_out),
            "companies": [],
            "batches": batches_out,
        }

    def get_company_founders_and_jobs(
        self,
        *,
        slug: str,
        max_jobs: int = 200,
    ) -> dict[str, Any]:
        clean_slug = _parse_slug(slug)
        if not self.use_cache:
            yc_startup_intel.clear_caches()

        try:
            res = self._detail_fetcher(
                clean_slug,
                max_items=max_jobs,
                timeout_s=self.timeout_s,
            )
            if asyncio.iscoroutine(res):
                res = asyncio.run(res)
        except ValueError as exc:
            if "not found" in str(exc).lower():
                raise NotFoundError(str(exc)) from exc
            raise

        # Merge cached catalog industries/tags if warm and missing from Inertia payload
        with self._lock:
            warm_idx = self._catalog_index
        industries = [str(x) for x in (res.get("industries") or []) if isinstance(x, str) and x]
        tags = [str(x) for x in (res.get("tags") or []) if isinstance(x, str) and x]
        if warm_idx is not None:
            cat_rec = warm_idx.by_slug.get(clean_slug)
            if cat_rec is not None:
                if not industries and cat_rec.industries:
                    industries = list(cat_rec.industries)
                if not tags and cat_rec.tags:
                    tags = list(cat_rec.tags)

        raw_founders = res.get("founders") if isinstance(res.get("founders"), list) else []
        founders = [
            {
                "name": _clean_text(f.get("full_name") or f.get("name")),
                "full_name": _clean_text(f.get("full_name") or f.get("name")),
                "title": _clean_text(f.get("title")),
                "linkedin_url": _safe_http_url(f.get("linkedin_url")),
                "twitter_url": _safe_http_url(f.get("twitter_url")),
                "bio": _clean_text(
                    f.get("founder_bio") if f.get("founder_bio") is not None else f.get("bio")
                ),
            }
            for f in raw_founders
            if isinstance(f, dict)
        ]
        raw_jobs = res.get("open_jobs") if isinstance(res.get("open_jobs"), list) else []
        open_jobs = [
            {
                "title": _clean_text(j.get("title")),
                "salary_range": _clean_text(j.get("salary_range")) or None,
                "equity_range": _clean_text(j.get("equity_range")) or None,
                "location": _clean_text(j.get("location")),
                "role_type": _clean_text(j.get("role_type")),
                "apply_url": _safe_http_url(j.get("apply_url")),
            }
            for j in raw_jobs
            if isinstance(j, dict)
        ]
        batch_code = _clean_text(res.get("batch_code"))
        batch_url = (
            f"{PUBLIC_BASE_URL}/batch/{batch_code}"
            if batch_code and batch_code.upper() != "UNSPECIFIED"
            else None
        )
        return {
            "slug": _clean_text(res.get("slug")) or clean_slug,
            "name": _clean_text(res.get("name")) or clean_slug,
            "batch": _clean_text(res.get("batch")) or "Unspecified",
            "batch_slug": _clean_text(res.get("batch_slug")) or "unspecified",
            "batch_code": batch_code or "UNSPECIFIED",
            "one_liner": _clean_text(res.get("one_liner")),
            "long_description": _clean_text(res.get("long_description")),
            "website": _clean_text(res.get("website")),
            "team_size": _coerce_optional_int(res.get("team_size")),
            "status": _clean_text(res.get("status")) or "Active",
            "is_hiring": bool(res.get("is_hiring")),
            "location": _clean_text(res.get("location")),
            "industries": industries,
            "tags": tags,
            "year_founded": _coerce_optional_int(res.get("year_founded")),
            "linkedin_url": _safe_http_url(res.get("linkedin_url")),
            "twitter_url": _safe_http_url(res.get("twitter_url")),
            "github_url": _safe_http_url(res.get("github_url")),
            "yc_url": _clean_text(res.get("yc_url")) or YC_COMPANY_URL_TPL.format(slug=clean_slug),
            "founders": founders,
            "founders_count": len(founders),
            "open_jobs": open_jobs[:max_jobs],
            "open_jobs_total": int(
                res.get("open_jobs_total")
                if isinstance(res.get("open_jobs_total"), int)
                and not isinstance(res.get("open_jobs_total"), bool)
                else len(open_jobs)
            ),
            "cached": bool(res.get("cached", False)),
            "report_url": f"{PUBLIC_BASE_URL}/company/{clean_slug}",
            "batch_url": batch_url,
        }

    def exec_mcp_tool(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if tool_name == "search_yc_startups":
            _reject_unknown_keys(
                arguments,
                frozenset(
                    {
                        "query",
                        "batch",
                        "industry",
                        "status",
                        "hiring_only",
                        "top_company_only",
                        "max_items",
                    }
                ),
            )
            return self.search_startups(
                query=arguments.get("query"),
                batch=arguments.get("batch"),
                industry=arguments.get("industry"),
                status=arguments.get("status"),
                hiring_only=arguments.get("hiring_only"),
                top_company_only=arguments.get("top_company_only"),
                max_items=arguments.get("max_items"),
                max_limit_cap=30,
            )

        if tool_name == "get_yc_batch_analytics":
            _reject_unknown_keys(
                arguments,
                frozenset({"batch", "hiring_only", "max_items"}),
            )
            return self.get_batch_analytics(
                batch=arguments.get("batch"),
                hiring_only=arguments.get("hiring_only"),
                max_items=arguments.get("max_items"),
                max_limit_cap=30,
            )

        if tool_name == "get_yc_company_founders_and_jobs":
            _reject_unknown_keys(arguments, frozenset({"slug"}))
            return self.get_company_founders_and_jobs(slug=arguments.get("slug"))

        raise KeyError(f"Unknown tool: {tool_name}")

    def handle_mcp_rpc_message(self, msg: Any) -> dict[str, Any] | None:
        """Process one JSON-RPC 2.0 MCP 2025-03-26 message. Returns None for notifications."""
        if not isinstance(msg, dict):
            return _mcp_jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")

        req_id = msg.get("id")
        has_id = "id" in msg and req_id is not None
        if msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
            return _mcp_jsonrpc_error(
                req_id if has_id else None,
                -32600,
                "Invalid Request: missing jsonrpc='2.0' or method.",
            )

        method = msg["method"].strip()
        params = msg.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _mcp_jsonrpc_error(
                req_id if has_id else None,
                -32602,
                "Invalid params: expected JSON object.",
            )

        if method == "notifications/initialized" or (
            method.startswith("notifications/") and not has_id
        ):
            return None

        if method == "initialize":
            instructions = (
                "YC-Radar Local Stdio MCP Server by R7Lab: sub-3ms in-memory search & batch cohort "
                "analytics over 6,425+ Y Combinator startups plus live ycombinator.com founder "
                "LinkedIn/X & salary-banded open jobs. Tools: search_yc_startups, "
                "get_yc_batch_analytics, get_yc_company_founders_and_jobs. "
                f"Web Terminal: {PUBLIC_BASE_URL} | Remote MCP: {REMOTE_MCP_URL} | "
                f"Paid x402 API: {X402_REST_URL} ($0.01) | Bulk Apify PPE: {APIFY_ACTOR_URL} ($0.50/1K)"
            )
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": MCP_SERVER_NAME,
                        "version": MCP_SERVER_VERSION,
                    },
                    "instructions": instructions,
                },
            )

        if method == "ping":
            return _mcp_jsonrpc_result(req_id, {})

        if method == "tools/list":
            return _mcp_jsonrpc_result(req_id, {"tools": MCP_TOOL_DEFINITIONS})

        if method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if not isinstance(tool_name, str) or not tool_name.strip():
                return _mcp_jsonrpc_error(
                    req_id, -32602, "Invalid params: `name` must be a non-empty string."
                )
            tool_name = tool_name.strip()
            if tool_name not in MCP_TOOL_NAMES:
                return _mcp_jsonrpc_error(req_id, -32602, f"Unknown tool: {tool_name!r}")
            if arguments is None:
                arguments = {}
            if not isinstance(arguments, dict):
                return _mcp_jsonrpc_error(
                    req_id, -32602, "Invalid params: `arguments` must be a JSON object."
                )

            t0 = time.monotonic()
            try:
                data = self.exec_mcp_tool(tool_name, arguments)
            except ValueError as exc:
                err_payload = {
                    "error": "invalid_arguments",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except NotFoundError as exc:
                err_payload = {
                    "error": "not_found",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except Exception as exc:  # noqa: BLE001
                err_payload = {
                    "error": "tool_execution_error",
                    "tool": tool_name,
                    "message": f"{type(exc).__name__}: {exc}",
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )

            elapsed_ms = int(round((time.monotonic() - t0) * 1000))
            meta_footer = {
                "server": f"{MCP_SERVER_NAME}/{MCP_SERVER_VERSION}",
                "tool": tool_name,
                "elapsed_ms": elapsed_ms,
                "web_ui": PUBLIC_BASE_URL,
                "github": GITHUB_REPO_URL,
                "transport": self.transport,
            }
            envelope = {
                "tool": tool_name,
                "data": data,
                "_meta": meta_footer,
            }
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(envelope, ensure_ascii=False, indent=2),
                        }
                    ],
                    "structuredContent": envelope,
                    "isError": False,
                    "_meta": meta_footer,
                },
            )

        return _mcp_jsonrpc_error(
            req_id if has_id else None, -32601, f"Method not found: {method}"
        )


def run_stdio_mcp(
    stdin: Any = None,
    stdout: Any = None,
    *,
    catalog_loader: Callable[[float], tuple[list[dict[str, Any]], str]] | None = None,
    detail_fetcher: Callable[..., dict[str, Any]] | None = None,
    timeout_s: float = 15.0,
    use_cache: bool = True,
) -> int:
    """Run YC-Radar as an MCP 2025-03-26 NDJSON stdio server."""
    in_stream = sys.stdin if stdin is None else stdin
    out_stream = sys.stdout if stdout is None else stdout

    runtime = YCRadarRuntime(
        catalog_loader=catalog_loader,
        detail_fetcher=detail_fetcher,
        timeout_s=timeout_s,
        use_cache=use_cache,
        transport="stdio",
    )

    def _emit(obj: Any) -> None:
        out_stream.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
        out_stream.flush()

    try:
        for raw_line in in_stream:
            if isinstance(raw_line, bytes):
                line = raw_line.decode("utf-8", errors="replace").strip()
            else:
                line = str(raw_line).strip()
            if not line:
                continue

            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                _emit(_mcp_jsonrpc_error(None, -32700, f"Parse error: {exc}"))
                continue

            if isinstance(payload, list):
                if not payload:
                    _emit(_mcp_jsonrpc_error(None, -32600, "Invalid Request: empty batch."))
                    continue
                if len(payload) > MCP_MAX_BATCH_SIZE:
                    _emit(
                        _mcp_jsonrpc_error(
                            None,
                            -32600,
                            f"Invalid Request: batch exceeds {MCP_MAX_BATCH_SIZE} messages.",
                        )
                    )
                    continue
                responses: list[dict[str, Any]] = []
                for item in payload:
                    resp_obj = runtime.handle_mcp_rpc_message(item)
                    if resp_obj is not None:
                        responses.append(resp_obj)
                if responses:
                    _emit(responses)
                continue

            resp_obj = runtime.handle_mcp_rpc_message(payload)
            if resp_obj is not None:
                _emit(resp_obj)
    except (BrokenPipeError, KeyboardInterrupt):
        return 0
    return 0


# ---------------------------------------------------------------------------
# Human-readable CLI table rendering
# ---------------------------------------------------------------------------


def _md_cell(val: Any, max_len: int = 72) -> str:
    txt = _clean_text(val, max_len).replace("|", "\\|").replace("\n", " ")
    return txt or "—"


def render_cli_table(mode: str, data: dict[str, Any]) -> str:
    if mode == "company":
        lines = [
            f"YC-Radar (company) | {data['name']} ({data['batch_code']} · {data['status']}) | "
            f"Team: {data['team_size'] or '—'} | Hiring: {'Yes' if data['is_hiring'] else 'No'} | "
            f"Founders: {data['founders_count']} | Open Jobs: {data['open_jobs_total']}",
        ]
        if data.get("one_liner"):
            lines.append(f"One-liner: {data['one_liner']}")
        if data.get("website"):
            lines.append(f"Website: {data['website']} | YC: {data['yc_url']}")
        founders = data.get("founders") or []
        if founders:
            lines.append("")
            lines.append("| Founder | Title | LinkedIn | X/Twitter |")
            lines.append("|---|---|---|---|")
            for f in founders:
                lines.append(
                    f"| {_md_cell(f.get('full_name'), 40)} | {_md_cell(f.get('title'), 36)} | "
                    f"{_md_cell(f.get('linkedin_url'), 60)} | {_md_cell(f.get('twitter_url'), 60)} |"
                )
        jobs = data.get("open_jobs") or []
        if jobs:
            lines.append("")
            lines.append("| Job Title | Salary | Equity | Location | Role Type |")
            lines.append("|---|---|---|---|---|")
            for j in jobs:
                lines.append(
                    f"| {_md_cell(j.get('title'), 44)} | {_md_cell(j.get('salary_range'), 28)} | "
                    f"{_md_cell(j.get('equity_range'), 20)} | {_md_cell(j.get('location'), 28)} | "
                    f"{_md_cell(j.get('role_type'), 32)} |"
                )
        return "\n".join(lines)

    if mode == "batch":
        if data.get("mode") == "single_batch":
            lines = [
                f"YC-Radar (batch {data['batch_code']} · {data['batch']}) | "
                f"Companies: {data['total_companies']} | Hiring: {data['hiring_count']} "
                f"({data['hiring_rate_pct']}%) | Median Team: {data['median_team_size'] or '—'} | "
                f"Top Co: {data['top_company_count']}",
            ]
            companies = data.get("companies") or []
            if not companies:
                lines.append("No matching startups in batch.")
                return "\n".join(lines)
            lines.append("| Startup | Slug | Industry | Team | Hiring | One-Liner |")
            lines.append("|---|---|---|---:|---|---|")
            for c in companies:
                lines.append(
                    f"| {_md_cell(c.get('name'), 28)} | {_md_cell(c.get('slug'), 24)} | "
                    f"{_md_cell(c.get('industry'), 20)} | {c.get('team_size') or '—'} | "
                    f"{'Yes' if c.get('is_hiring') else 'No'} | {_md_cell(c.get('one_liner'), 64)} |"
                )
            return "\n".join(lines)

        lines = [
            f"YC-Radar (recent batches) | Cohorts: {data['returned_count']} | "
            f"Companies: {data['total_companies']:,} | Hiring: {data['hiring_count']:,} "
            f"({data['hiring_rate_pct']}%) | Catalog: {data['catalog_size']:,}",
        ]
        batches = data.get("batches") or []
        if not batches:
            lines.append("No matching cohorts found.")
            return "\n".join(lines)
        lines.append("| Batch | Label | Companies | Hiring | Hiring % | Top Co | Median Team |")
        lines.append("|---|---|---:|---:|---:|---:|---:|")
        for b in batches:
            lines.append(
                f"| {_md_cell(b.get('batch_code'), 10)} | {_md_cell(b.get('batch'), 16)} | "
                f"{b.get('total_companies', 0)} | {b.get('hiring_count', 0)} | "
                f"{b.get('hiring_rate_pct', 0.0)}% | {b.get('top_company_count', 0)} | "
                f"{b.get('median_team_size') or '—'} |"
            )
        return "\n".join(lines)

    # search
    lines = [
        f"YC-Radar (search) | Matched: {data['total_matched']:,} | "
        f"Returned: {data['returned_count']} | Catalog: {data['catalog_size']:,}",
    ]
    companies = data.get("companies") or []
    if not companies:
        lines.append("No matching YC startups found.")
        return "\n".join(lines)
    lines.append("| Startup | Batch | Industry | Team | Hiring | Status | One-Liner |")
    lines.append("|---|---|---|---:|---|---|---|")
    for c in companies:
        lines.append(
            f"| {_md_cell(c.get('name'), 26)} | {_md_cell(c.get('batch_code'), 8)} | "
            f"{_md_cell(c.get('industry'), 18)} | {c.get('team_size') or '—'} | "
            f"{'Yes' if c.get('is_hiring') else 'No'} | {_md_cell(c.get('status'), 12)} | "
            f"{_md_cell(c.get('one_liner'), 60)} |"
        )
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="yc-radar",
        description=(
            "Search 6,425+ Y Combinator startups through W26/W27, cohort analytics, "
            "live founder LinkedIn/X & salary-banded open jobs — CLI & Zero-Key MCP 2025-03-26 Server."
        ),
    )
    parser.add_argument(
        "--stdio",
        action="store_true",
        help="Run as an MCP 2025-03-26 NDJSON stdio server.",
    )
    parser.add_argument(
        "--mode",
        choices=["search", "batch", "company"],
        default="search",
        help="CLI mode: search (default), batch (cohort analytics), or company (live founders & open jobs).",
    )
    parser.add_argument(
        "--query",
        default="",
        help="Keyword search query for --mode search (e.g. 'ai', 'fintech', 'robotics').",
    )
    parser.add_argument(
        "--batch",
        default="",
        help="YC batch code, slug, or label (e.g. 'W26', 'winter-2026', 'S25', 'F25', 'X25').",
    )
    parser.add_argument(
        "--industry",
        default="",
        help="Industry substring filter for --mode search (e.g. 'B2B', 'Fintech', 'Healthcare').",
    )
    parser.add_argument(
        "--status",
        default="all",
        help="Status filter for --mode search: all (default), Active, Acquired, Public, Inactive.",
    )
    parser.add_argument(
        "--hiring-only",
        action="store_true",
        help="Filter to actively hiring startups (or hiring cohorts in --mode batch).",
    )
    parser.add_argument(
        "--top-company-only",
        "--top-only",
        dest="top_company_only",
        action="store_true",
        help="Filter to official YC Top Companies in --mode search.",
    )
    parser.add_argument(
        "--slug",
        default="",
        help="YC company slug for --mode company (e.g. 'stripe', 'posthog', 'menza').",
    )
    parser.add_argument(
        "--max-items",
        type=int,
        default=10,
        help="Maximum startups, batches, or open jobs to return (1..200, default: 10).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=15.0,
        help="HTTP timeout in seconds (default: 15.0).",
    )
    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="Bypass in-memory catalog and detail caches.",
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="Emit structured JSON output instead of a formatted Markdown table.",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Emit compact single-line JSON (implies --json).",
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    catalog_loader: Callable[[float], tuple[list[dict[str, Any]], str]] | None = None,
    detail_fetcher: Callable[..., dict[str, Any]] | None = None,
    stdout: Any = None,
    stderr: Any = None,
) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()
    args = parser.parse_args(raw_argv)
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr

    if args.stdio:
        return run_stdio_mcp(
            catalog_loader=catalog_loader,
            detail_fetcher=detail_fetcher,
            timeout_s=args.timeout,
            use_cache=not args.no_cache,
        )

    runtime = YCRadarRuntime(
        catalog_loader=catalog_loader,
        detail_fetcher=detail_fetcher,
        timeout_s=args.timeout,
        use_cache=not args.no_cache,
        transport="cli",
    )

    try:
        if args.mode == "company":
            if not args.slug:
                raise ValueError("`--slug` is required in --mode company (e.g. '--slug stripe').")
            max_jobs = _parse_int(args.max_items, default=10, minimum=1, maximum=200, field="max_items")
            data = runtime.get_company_founders_and_jobs(slug=args.slug, max_jobs=max_jobs)
        elif args.mode == "batch":
            data = runtime.get_batch_analytics(
                batch=args.batch,
                hiring_only=args.hiring_only,
                max_items=args.max_items,
                max_limit_cap=200,
            )
        else:
            data = runtime.search_startups(
                query=args.query,
                batch=args.batch,
                industry=args.industry,
                status=args.status,
                hiring_only=args.hiring_only,
                top_company_only=args.top_company_only,
                max_items=args.max_items,
                max_limit_cap=200,
            )
    except (ValueError, NotFoundError) as exc:
        err.write(f"Error: {exc}\n")
        return 2
    except Exception as exc:  # noqa: BLE001
        err.write(f"Error: {type(exc).__name__}: {exc}\n")
        return 1

    if args.json_output or args.compact:
        indent = None if args.compact else 2
        out.write(json.dumps(data, indent=indent, ensure_ascii=False) + "\n")
    else:
        out.write(render_cli_table(args.mode, data) + "\n")
    return 0


def main_stdio(argv: list[str] | None = None) -> int:
    """Entrypoint for `yc-radar-mcp` console script."""
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if "--stdio" not in raw_args:
        raw_args = ["--stdio", *raw_args]
    return main(raw_args)


if __name__ == "__main__":
    sys.exit(main())
