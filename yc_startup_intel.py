"""Y Combinator Startup Intelligence pure-HTTP async engine (R7Lab MCP Tool #7).

Zero external API keys, <256 MB RAM footprint (<15 MB cached catalog), pure HTTP:
  - Catalog (`search` / `batch`): 6-hour in-memory cache over `yc-oss.github.io/api`
    (`meta.json` + `companies/all.json`, with direct `batches/{slug}.json` fallback)
    serving warm queries across 6,425+ YC startups in <2 ms.
  - Company Detail (`company_detail`): Live `https://www.ycombinator.com/companies/{slug}`
    Inertia `data-page` HTML JSON parser extracting full company profile, founders
    (X/Twitter, LinkedIn, bio), and live open jobs (salary/equity bands, apply URL),
    backed by a 15-minute LRU cache (max 128 entries).
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import copy
from dataclasses import dataclass
import heapq
import html
import json
import re
import sys
import threading
import time
from typing import Any
from weakref import WeakKeyDictionary

from bs4 import BeautifulSoup
import httpx

# ---------------------------------------------------------------------------
# Upstream endpoints & runtime limits
# ---------------------------------------------------------------------------

YC_META_URL = "https://yc-oss.github.io/api/meta.json"
YC_ALL_COMPANIES_URL = "https://yc-oss.github.io/api/companies/all.json"
YC_BATCH_URL_TEMPLATE = "https://yc-oss.github.io/api/batches/{batch_slug}.json"
YC_COMPANY_PAGE_URL_TEMPLATE = "https://www.ycombinator.com/companies/{slug}"
YC_BASE_URL = "https://www.ycombinator.com"

CATALOG_CACHE_TTL_S = 6 * 3600.0  # 6 hours
DETAIL_CACHE_TTL_S = 15 * 60.0  # 15 minutes
DETAIL_CACHE_MAX_ENTRIES = 128

MAX_ALLOWED_ITEMS = 200
VALID_MODES = frozenset({"search", "batch", "company_detail"})
STATUS_CANONICAL: dict[str, str] = {
    "all": "all",
    "active": "Active",
    "acquired": "Acquired",
    "public": "Public",
    "inactive": "Inactive",
}

SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,98}$")
DATA_PAGE_ATTR_RE = re.compile(r'data-page=(["\'])(.*?)\1', re.DOTALL)
TOKEN_SPLIT_RE = re.compile(r"[\s,/]+")

_BATCH_SHORT_RE = re.compile(r"^(w|wi|s|su|f|fa|x|sp|p)[\s_-]?(\d{2}|\d{4})$")
_BATCH_SEASON_FIRST_RE = re.compile(
    r"^(winter|spring|summer|fall|autumn)[\s_-]+(\d{2}|\d{4})$"
)
_BATCH_YEAR_FIRST_RE = re.compile(
    r"^(\d{4})[\s_-]+(winter|spring|summer|fall|autumn)$"
)

_SEASON_FROM_PREFIX: dict[str, str] = {
    "w": "winter",
    "wi": "winter",
    "winter": "winter",
    "s": "summer",
    "su": "summer",
    "summer": "summer",
    "f": "fall",
    "fa": "fall",
    "fall": "fall",
    "autumn": "fall",
    "x": "spring",
    "sp": "spring",
    "p": "spring",
    "spring": "spring",
}
_SHORT_PREFIX_FROM_SEASON: dict[str, str] = {
    "winter": "W",
    "summer": "S",
    "fall": "F",
    "spring": "X",
}

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
DEFAULT_HEADERS: dict[str, str] = {
    "User-Agent": USER_AGENT,
    "Accept": "text/html,application/json,application/xhtml+xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


# ---------------------------------------------------------------------------
# Batch normalization & slug validation
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class BatchInfo:
    """Normalized representation of a Y Combinator batch in all 3 canonical forms."""

    season: str  # "winter" | "spring" | "summer" | "fall" | "unspecified"
    year: int | None  # e.g. 2026
    slug: str  # e.g. "winter-2026"
    label: str  # e.g. "Winter 2026"
    short_code: str  # e.g. "W26", "S25", "F25", "X25"


def _expand_batch_year(raw_year: str) -> int:
    year = int(raw_year)
    if len(raw_year) == 2:
        year += 2000
    if year < 2005 or year > 2099:
        raise ValueError(
            f"YC batch year {year} is out of valid range (2005-2099)."
        )
    return year


def normalize_batch(raw: str) -> BatchInfo:
    """Parse any YC batch code, slug, or display label bidirectionally.

    Examples:
      - 'W26' / 'winter-2026' / 'Winter 2026' -> slug='winter-2026', label='Winter 2026', short_code='W26'
      - 'S25' / 'summer-2025' / 'Summer 2025' -> slug='summer-2025', label='Summer 2025', short_code='S25'
      - 'F25' / 'fall-2025' / 'Fall 2025'     -> slug='fall-2025',   label='Fall 2025',   short_code='F25'
      - 'X25' / 'SP25' / 'P25' / 'spring-2025' -> slug='spring-2025', label='Spring 2025', short_code='X25'
    """
    if not isinstance(raw, str):
        raise ValueError("`batch` must be a string (e.g. 'winter-2026', 'W26', 'S25', 'F25', 'X25').")
    cleaned = " ".join(raw.strip().lower().split())
    if not cleaned:
        raise ValueError("`batch` cannot be empty (e.g. 'winter-2026', 'W26', 'S25', 'F25', 'X25').")

    if cleaned == "unspecified":
        return BatchInfo(
            season="unspecified",
            year=None,
            slug="unspecified",
            label="Unspecified",
            short_code="UNSPECIFIED",
        )

    season_key: str | None = None
    year_str: str | None = None

    m = _BATCH_SHORT_RE.fullmatch(cleaned)
    if m:
        season_key, year_str = m.group(1), m.group(2)
    else:
        m = _BATCH_SEASON_FIRST_RE.fullmatch(cleaned)
        if m:
            season_key, year_str = m.group(1), m.group(2)
        else:
            m = _BATCH_YEAR_FIRST_RE.fullmatch(cleaned)
            if m:
                year_str, season_key = m.group(1), m.group(2)

    if not season_key or not year_str:
        raise ValueError(
            f"Invalid YC batch {raw!r}. Use a batch slug, label, or short code "
            "(e.g. 'winter-2026', 'Winter 2026', 'W26', 'S25', 'F25', 'X25', 'SP25')."
        )

    season = _SEASON_FROM_PREFIX[season_key]
    year = _expand_batch_year(year_str)
    prefix = _SHORT_PREFIX_FROM_SEASON[season]
    return BatchInfo(
        season=season,
        year=year,
        slug=f"{season}-{year}",
        label=f"{season.capitalize()} {year}",
        short_code=f"{prefix}{year % 100:02d}",
    )


def batch_to_slug(raw: str) -> str:
    """Convert any YC batch string (e.g. 'W26', 'Winter 2026', 'X25') to 'season-YYYY' slug."""
    return normalize_batch(raw).slug


def batch_to_label(raw: str) -> str:
    """Convert any YC batch string (e.g. 'W26', 'winter-2026') to 'Season YYYY' label."""
    return normalize_batch(raw).label


def batch_to_short_code(raw: str) -> str:
    """Convert any YC batch string (e.g. 'winter-2026', 'Spring 2025') to 'W26' / 'X25'."""
    return normalize_batch(raw).short_code


def _safe_normalize_batch(raw: str) -> BatchInfo | None:
    text = (raw or "").strip()
    if not text:
        return None
    try:
        return normalize_batch(text)
    except ValueError:
        return None


def validate_slug(raw: str) -> str:
    """Validate and normalize a YC company slug against `^[a-z0-9][a-z0-9._-]{0,98}$`."""
    if not isinstance(raw, str):
        raise ValueError("`slug` must be a non-empty string (e.g. 'stripe', 'menza').")
    clean = raw.strip().lower()
    if not clean or not SLUG_RE.fullmatch(clean) or ".." in clean:
        raise ValueError(
            f"Invalid YC company slug {raw!r}. Must match ^[a-z0-9][a-z0-9._-]{{0,98}}$ "
            "without path segments (e.g. 'stripe', 'menza')."
        )
    return clean


def _validate_status(raw: str) -> str:
    if not isinstance(raw, str):
        raise ValueError("`status` must be one of: 'all', 'Active', 'Acquired', 'Public', 'Inactive'.")
    key = (raw.strip() or "all").lower()
    canonical = STATUS_CANONICAL.get(key)
    if canonical is None:
        raise ValueError(
            f"Invalid `status` {raw!r}. Must be one of: 'all', 'Active', 'Acquired', 'Public', 'Inactive'."
        )
    return canonical


def _validate_max_items(raw: Any) -> int:
    if isinstance(raw, bool):
        raise ValueError("`max_items` must be an integer.")
    try:
        val = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("`max_items` must be an integer.") from exc
    if val < 1 or val > MAX_ALLOWED_ITEMS:
        raise ValueError(f"`max_items` must be between 1 and {MAX_ALLOWED_ITEMS}.")
    return val


def _validate_timeout(raw: Any) -> float:
    if isinstance(raw, bool):
        raise ValueError("`timeout_s` must be a positive number.")
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("`timeout_s` must be a positive number.") from exc
    if val <= 0 or val > 120.0:
        raise ValueError("`timeout_s` must be between 0 and 120 seconds.")
    return val


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value).replace("\r\n", "\n").strip()
    return text


def _clean_optional_url(value: Any) -> str | None:
    text = _clean_text(value)
    return text if text else None


def _coerce_optional_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Compact in-memory catalog model (<15 MB RAM, <2 ms search)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _CatalogCompany:
    slug: str
    name: str
    batch: str
    batch_slug: str
    batch_code: str
    one_liner: str
    website: str
    industry: str
    subindustry: str
    industries: tuple[str, ...]
    tags: tuple[str, ...]
    team_size: int | None
    status: str
    status_l: str
    is_hiring: bool
    all_locations: str
    top_company: bool
    yc_url_override: str
    # Pre-lowercased search indexes for sub-2ms queries
    name_l: str
    one_liner_l: str
    industry_blob_l: str
    tags_blob_l: str
    search_blob_l: str

    def to_public_dict(self) -> dict[str, Any]:
        yc_url = self.yc_url_override or YC_COMPANY_PAGE_URL_TEMPLATE.format(slug=self.slug)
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
            "tags": list(self.tags),
            "team_size": self.team_size,
            "status": self.status,
            "is_hiring": self.is_hiring,
            "all_locations": self.all_locations,
            "top_company": self.top_company,
            "yc_url": yc_url,
        }


@dataclass(frozen=True, slots=True)
class _CatalogSnapshot:
    companies: tuple[_CatalogCompany, ...]
    by_batch_slug: dict[str, tuple[_CatalogCompany, ...]]
    by_slug: dict[str, _CatalogCompany]
    catalog_total: int
    catalog_updated_at: str
    fetched_at_monotonic: float
    expires_at_monotonic: float


def _normalize_catalog_record(raw: dict[str, Any]) -> _CatalogCompany | None:
    if not isinstance(raw, dict):
        return None
    slug = _clean_text(raw.get("slug")).lower()
    name = _clean_text(raw.get("name"))
    if not slug or not name:
        return None

    raw_batch = _clean_text(raw.get("batch"))
    binfo = _safe_normalize_batch(raw_batch)
    if binfo is not None:
        batch_label = sys.intern(binfo.label)
        batch_slug = sys.intern(binfo.slug)
        batch_code = sys.intern(binfo.short_code)
    else:
        batch_label = sys.intern(raw_batch or "Unspecified")
        batch_slug = sys.intern(raw_batch.lower().replace(" ", "-") if raw_batch else "unspecified")
        batch_code = sys.intern(raw_batch.upper() if raw_batch else "UNSPECIFIED")

    one_liner = _clean_text(raw.get("one_liner"))
    long_desc = _clean_text(raw.get("long_description"))
    website = _clean_text(raw.get("website"))
    industry = sys.intern(_clean_text(raw.get("industry")))
    subindustry = sys.intern(_clean_text(raw.get("subindustry")))
    all_locations = _clean_text(raw.get("all_locations"))
    status = sys.intern(_clean_text(raw.get("status")) or "Active")

    raw_industries = raw.get("industries")
    industries_list: list[str] = []
    if isinstance(raw_industries, list):
        for item in raw_industries:
            txt = _clean_text(item)
            if txt:
                txt = sys.intern(txt)
                if txt not in industries_list:
                    industries_list.append(txt)
    if industry and industry not in industries_list:
        industries_list.insert(0, industry)

    raw_tags = raw.get("tags")
    tags_tuple = tuple(
        sys.intern(txt) for txt in (_clean_text(t) for t in raw_tags) if txt
    ) if isinstance(raw_tags, list) else ()

    team_size = _coerce_optional_int(raw.get("team_size"))
    is_hiring = bool(raw.get("isHiring") or raw.get("is_hiring"))
    top_company = bool(raw.get("top_company"))
    default_yc_url = YC_COMPANY_PAGE_URL_TEMPLATE.format(slug=slug)
    raw_url = _clean_text(raw.get("url"))
    yc_url_override = raw_url if (raw_url and raw_url != default_yc_url) else ""

    name_l = name.lower()
    one_liner_l = one_liner.lower()
    tags_blob_l = " ".join(tags_tuple).lower()
    industry_parts: list[str] = []
    for p in (industry, subindustry, *industries_list):
        pl = p.lower()
        if pl and pl not in industry_parts:
            industry_parts.append(pl)
    industry_blob_l = sys.intern(" ".join(industry_parts)) if industry_parts else ""

    # Compact single search blob covers all searchable fields with zero loop allocations
    search_parts = [
        name_l,
        slug if slug != name_l else "",
        one_liner_l,
        long_desc.lower(),
        industry_blob_l,
        tags_blob_l,
        all_locations.lower(),
    ]
    search_blob_l = " ".join(p for p in search_parts if p)

    return _CatalogCompany(
        slug=slug,
        name=name,
        batch=batch_label,
        batch_slug=batch_slug,
        batch_code=batch_code,
        one_liner=one_liner,
        website=website,
        industry=industry,
        subindustry=subindustry,
        industries=tuple(industries_list),
        tags=tags_tuple,
        team_size=team_size,
        status=status,
        status_l=sys.intern(status.lower()),
        is_hiring=is_hiring,
        all_locations=all_locations,
        top_company=top_company,
        yc_url_override=yc_url_override,
        name_l=name_l,
        one_liner_l=one_liner_l,
        industry_blob_l=industry_blob_l,
        tags_blob_l=tags_blob_l,
        search_blob_l=search_blob_l,
    )


def _build_catalog_snapshot(
    raw_companies: list[dict[str, Any]],
    *,
    catalog_updated_at: str,
    ttl_s: float = CATALOG_CACHE_TTL_S,
) -> _CatalogSnapshot:
    companies: list[_CatalogCompany] = []
    batch_buckets: dict[str, list[_CatalogCompany]] = {}
    by_slug: dict[str, _CatalogCompany] = {}

    for raw in raw_companies:
        rec = _normalize_catalog_record(raw)
        if rec is None:
            continue
        companies.append(rec)
        batch_buckets.setdefault(rec.batch_slug, []).append(rec)
        by_slug[rec.slug] = rec

    now = time.monotonic()
    return _CatalogSnapshot(
        companies=tuple(companies),
        by_batch_slug={k: tuple(v) for k, v in batch_buckets.items()},
        by_slug=by_slug,
        catalog_total=len(companies),
        catalog_updated_at=catalog_updated_at,
        fetched_at_monotonic=now,
        expires_at_monotonic=now + ttl_s,
    )


# ---------------------------------------------------------------------------
# Thread- & multi-event-loop-safe cache state
# ---------------------------------------------------------------------------

_state_lock = threading.Lock()
_loop_locks: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = WeakKeyDictionary()
_catalog_snapshot: _CatalogSnapshot | None = None
_catalog_inflight_event: threading.Event | None = None

_detail_lock = threading.Lock()
_detail_cache: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()


def _get_catalog_loop_lock() -> asyncio.Lock:
    """Return an `asyncio.Lock` scoped to the current running event loop."""
    loop = asyncio.get_running_loop()
    with _state_lock:
        lock = _loop_locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            _loop_locks[loop] = lock
        return lock


def clear_caches() -> None:
    """Clear both the 6-hour catalog cache and 15-minute company detail LRU cache."""
    global _catalog_snapshot, _catalog_inflight_event
    with _state_lock:
        _catalog_snapshot = None
        _catalog_inflight_event = None
    with _detail_lock:
        _detail_cache.clear()


def get_cache_stats() -> dict[str, Any]:
    """Return lightweight cache diagnostics (zero I/O)."""
    now = time.monotonic()
    with _state_lock:
        snap = _catalog_snapshot
        catalog_warm = snap is not None and now < snap.expires_at_monotonic
        catalog_total = snap.catalog_total if snap is not None else 0
        catalog_ttl_remaining_s = (
            round(max(0.0, snap.expires_at_monotonic - now), 1)
            if catalog_warm and snap is not None
            else 0.0
        )
    with _detail_lock:
        valid_details = sum(1 for exp, _ in _detail_cache.values() if now < exp)
    return {
        "catalog_warm": catalog_warm,
        "catalog_total": catalog_total,
        "catalog_ttl_remaining_s": catalog_ttl_remaining_s,
        "detail_entries_cached": valid_details,
        "detail_cache_max": DETAIL_CACHE_MAX_ENTRIES,
    }


def _get_warm_catalog_snapshot() -> _CatalogSnapshot | None:
    now = time.monotonic()
    with _state_lock:
        snap = _catalog_snapshot
        if snap is not None and now < snap.expires_at_monotonic:
            return snap
        return None


def _get_cached_detail(slug: str) -> dict[str, Any] | None:
    now = time.monotonic()
    with _detail_lock:
        entry = _detail_cache.get(slug)
        if entry is None:
            return None
        expires_at, payload = entry
        if now >= expires_at:
            _detail_cache.pop(slug, None)
            return None
        _detail_cache.move_to_end(slug)
        return copy.deepcopy(payload)


def _set_cached_detail(slug: str, payload: dict[str, Any], ttl_s: float = DETAIL_CACHE_TTL_S) -> None:
    expires_at = time.monotonic() + ttl_s
    stored = copy.deepcopy(payload)
    with _detail_lock:
        _detail_cache[slug] = (expires_at, stored)
        _detail_cache.move_to_end(slug)
        while len(_detail_cache) > DETAIL_CACHE_MAX_ENTRIES:
            _detail_cache.popitem(last=False)


# ---------------------------------------------------------------------------
# HTTP fetching
# ---------------------------------------------------------------------------


def _create_async_client(timeout_s: float) -> httpx.AsyncClient:
    timeout = httpx.Timeout(timeout_s, connect=min(timeout_s, 8.0))
    return httpx.AsyncClient(
        timeout=timeout,
        follow_redirects=True,
        headers=DEFAULT_HEADERS,
    )


async def _fetch_catalog_remote(timeout_s: float) -> _CatalogSnapshot:
    async with _create_async_client(timeout_s) as client:
        meta_resp, all_resp = await asyncio.gather(
            client.get(YC_META_URL),
            client.get(YC_ALL_COMPANIES_URL),
        )
    if all_resp.status_code != 200:
        raise RuntimeError(
            f"Upstream YC catalog returned HTTP {all_resp.status_code}."
        )
    raw_companies = all_resp.json()
    if not isinstance(raw_companies, list):
        raise RuntimeError("Upstream YC catalog payload was not a JSON list.")

    catalog_updated_at = ""
    if meta_resp.status_code == 200:
        try:
            meta_json = meta_resp.json()
            if isinstance(meta_json, dict):
                catalog_updated_at = _clean_text(meta_json.get("last_updated"))
        except Exception:  # noqa: BLE001
            catalog_updated_at = ""

    return _build_catalog_snapshot(
        raw_companies,
        catalog_updated_at=catalog_updated_at,
        ttl_s=CATALOG_CACHE_TTL_S,
    )


async def _ensure_catalog(timeout_s: float) -> tuple[_CatalogSnapshot, bool]:
    """Return `(snapshot, from_cache)` with anti-thundering-herd locking."""
    global _catalog_snapshot, _catalog_inflight_event

    warm = _get_warm_catalog_snapshot()
    if warm is not None:
        return warm, True

    loop_lock = _get_catalog_loop_lock()
    async with loop_lock:
        warm = _get_warm_catalog_snapshot()
        if warm is not None:
            return warm, True

        # Handle cross-thread concurrent cold fetches cleanly (e.g. ThreadingHTTPServer)
        wait_event: threading.Event | None = None
        own_event: threading.Event | None = None
        with _state_lock:
            now = time.monotonic()
            if _catalog_snapshot is not None and now < _catalog_snapshot.expires_at_monotonic:
                return _catalog_snapshot, True
            if _catalog_inflight_event is not None:
                wait_event = _catalog_inflight_event
            else:
                own_event = threading.Event()
                _catalog_inflight_event = own_event

        if wait_event is not None:
            await asyncio.to_thread(wait_event.wait, timeout_s)
            warm = _get_warm_catalog_snapshot()
            if warm is not None:
                return warm, True
            # Previous thread failed; retry once cleanly on this thread
            snapshot = await _fetch_catalog_remote(timeout_s)
            with _state_lock:
                _catalog_snapshot = snapshot
            return snapshot, False

        assert own_event is not None
        try:
            snapshot = await _fetch_catalog_remote(timeout_s)
            with _state_lock:
                _catalog_snapshot = snapshot
            return snapshot, False
        finally:
            with _state_lock:
                if _catalog_inflight_event is own_event:
                    _catalog_inflight_event = None
            own_event.set()


async def _fetch_batch_direct(batch_slug: str, timeout_s: float) -> tuple[_CatalogCompany, ...]:
    url = YC_BATCH_URL_TEMPLATE.format(batch_slug=batch_slug)
    async with _create_async_client(timeout_s) as client:
        resp = await client.get(url)
    if resp.status_code == 404:
        return ()
    if resp.status_code != 200:
        raise RuntimeError(
            f"Upstream YC batch endpoint returned HTTP {resp.status_code} for {batch_slug!r}."
        )
    raw_items = resp.json()
    if not isinstance(raw_items, list):
        raise RuntimeError(f"Upstream YC batch payload for {batch_slug!r} was not a JSON list.")
    records: list[_CatalogCompany] = []
    for raw in raw_items:
        rec = _normalize_catalog_record(raw)
        if rec is not None:
            records.append(rec)
    return tuple(records)


# ---------------------------------------------------------------------------
# Catalog filtering & deterministic ranking
# ---------------------------------------------------------------------------


def _score_and_filter_companies(
    candidates: tuple[_CatalogCompany, ...],
    *,
    query: str,
    industry: str,
    status: str,
    hiring_only: bool,
    max_items: int,
) -> tuple[int, list[dict[str, Any]]]:
    """Filter candidates and rank by exact/title match -> top_company -> team_size."""
    q_l = " ".join(query.strip().lower().split())
    tokens = tuple(t for t in TOKEN_SPLIT_RE.split(q_l) if t) if q_l else ()
    multi_token = len(tokens) > 1
    ind_l = industry.strip().lower()
    status_l = status.lower()
    filter_status = status_l != "all"

    scored: list[tuple[float, int, int, str, _CatalogCompany]] = []
    num_tokens = len(tokens)
    tok0 = tokens[0] if num_tokens >= 1 else ""
    tok1 = tokens[1] if num_tokens >= 2 else ""

    for rec in candidates:
        if hiring_only and not rec.is_hiring:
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
                # Token-level match across fields
                in_name = True
                for tok in tokens:
                    if tok not in rec.name_l:
                        in_name = False
                        break
                if in_name:
                    match_tier = 2.5
                else:
                    in_title_or_liner = True
                    for tok in tokens:
                        if tok not in rec.name_l and tok not in rec.one_liner_l:
                            in_title_or_liner = False
                            break
                    match_tier = 1.5 if in_title_or_liner else 0.5

        team_rank = -(rec.team_size if rec.team_size is not None else -1)
        scored.append(
            (
                -match_tier,
                0 if rec.top_company else 1,
                team_rank,
                rec.name_l,
                rec,
            )
        )

    total_matched = len(scored)
    if total_matched <= max_items:
        scored.sort(key=lambda item: item[:4])
        top_entries = scored
    else:
        top_entries = heapq.nsmallest(max_items, scored, key=lambda item: item[:4])

    return total_matched, [entry[4].to_public_dict() for entry in top_entries]


# ---------------------------------------------------------------------------
# Live ycombinator.com Inertia `data-page` HTML parser
# ---------------------------------------------------------------------------


def _extract_inertia_page_json(html_text: str) -> dict[str, Any]:
    """Extract and parse Inertia's HTML-escaped `data-page` JSON attribute."""
    if not html_text:
        raise ValueError("Empty HTML document from ycombinator.com.")

    match = DATA_PAGE_ATTR_RE.search(html_text)
    if match:
        raw_attr = html.unescape(match.group(2))
        try:
            parsed = json.loads(raw_attr)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass

    soup = BeautifulSoup(html_text, "html.parser")
    node = soup.find(attrs={"data-page": True})
    if node is None:
        raise ValueError("Could not find Inertia `data-page` attribute in YC company HTML.")
    raw_attr = node.get("data-page")
    if not isinstance(raw_attr, str) or not raw_attr.strip():
        raise ValueError("Empty Inertia `data-page` attribute in YC company HTML.")

    unescaped = html.unescape(raw_attr)
    try:
        parsed = json.loads(unescaped)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Failed to decode Inertia `data-page` JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError("Decoded Inertia `data-page` payload is not a JSON object.")
    return parsed


def _format_job_role_type(job: dict[str, Any]) -> str:
    explicit = _clean_text(job.get("role_type"))
    if explicit:
        return explicit

    pretty_role = _clean_text(job.get("prettyRole") or job.get("role"))
    specific = _clean_text(job.get("roleSpecificType"))
    emp_type = _clean_text(job.get("type"))

    role_head = ""
    if pretty_role and specific and specific.lower() != pretty_role.lower():
        role_head = f"{pretty_role} / {specific}"
    else:
        role_head = pretty_role or specific

    if role_head and emp_type:
        return f"{role_head} ({emp_type})"
    return role_head or emp_type


def parse_yc_company_page(html_text: str, *, slug: str = "") -> dict[str, Any]:
    """Parse a live `ycombinator.com/companies/{slug}` HTML page into structured profile, founders & jobs."""
    data = _extract_inertia_page_json(html_text)
    props = data.get("props")
    if not isinstance(props, dict):
        raise ValueError("Missing `props` object in Inertia payload.")

    comp = props.get("company")
    if not isinstance(comp, dict) or not _clean_text(comp.get("name")):
        raise ValueError("Missing `props.company` profile in Inertia payload.")

    comp_slug = _clean_text(comp.get("slug") or slug).lower()
    raw_batch = _clean_text(comp.get("batch_name") or comp.get("batch"))
    binfo = _safe_normalize_batch(raw_batch)
    if binfo is not None:
        batch_label = binfo.label
        batch_slug = binfo.slug
        batch_code = binfo.short_code
    else:
        batch_label = raw_batch or "Unspecified"
        batch_slug = raw_batch.lower().replace(" ", "-") if raw_batch else "unspecified"
        batch_code = _clean_text(comp.get("batch")).upper() or "UNSPECIFIED"

    location = _clean_text(comp.get("location"))
    if not location:
        parts = [_clean_text(comp.get("city")), _clean_text(comp.get("country"))]
        location = ", ".join(p for p in parts if p)

    tags = [
        txt
        for txt in (_clean_text(t) for t in (comp.get("tags") or []))
        if txt
    ]
    industries = [
        txt
        for txt in (_clean_text(i) for i in (comp.get("industries") or []))
        if txt
    ]

    raw_founders = comp.get("founders")
    if not isinstance(raw_founders, list):
        raw_founders = props.get("founders") if isinstance(props.get("founders"), list) else []

    founders: list[dict[str, Any]] = []
    for f in raw_founders:
        if not isinstance(f, dict):
            continue
        full_name = _clean_text(f.get("full_name"))
        if not full_name:
            continue
        founders.append(
            {
                "full_name": full_name,
                "title": _clean_text(f.get("title")),
                "twitter_url": _clean_optional_url(f.get("twitter_url")),
                "linkedin_url": _clean_optional_url(f.get("linkedin_url")),
                "founder_bio": _clean_text(f.get("founder_bio")),
            }
        )

    raw_jobs = props.get("jobPostings")
    if not isinstance(raw_jobs, list):
        raw_jobs = comp.get("jobPostings") if isinstance(comp.get("jobPostings"), list) else []

    open_jobs: list[dict[str, Any]] = []
    for j in raw_jobs:
        if not isinstance(j, dict):
            continue
        title = _clean_text(j.get("title"))
        if not title:
            continue
        rel_url = _clean_text(j.get("url"))
        job_url = f"{YC_BASE_URL}{rel_url}" if rel_url.startswith("/") else rel_url
        apply_url = _clean_optional_url(j.get("applyUrl") or j.get("apply_url")) or (
            job_url if job_url else None
        )
        open_jobs.append(
            {
                "title": title,
                "salary_range": _clean_text(j.get("salaryRange") or j.get("salary_range")) or None,
                "equity_range": _clean_text(j.get("equityRange") or j.get("equity_range")) or None,
                "location": _clean_text(j.get("location")),
                "role_type": _format_job_role_type(j),
                "apply_url": apply_url,
            }
        )

    explicit_hiring = comp.get("isHiring")
    if explicit_hiring is None:
        explicit_hiring = comp.get("is_hiring")
    is_hiring = bool(explicit_hiring) if explicit_hiring is not None else bool(open_jobs)

    yc_url = _clean_text(comp.get("ycdc_url")) or (
        YC_COMPANY_PAGE_URL_TEMPLATE.format(slug=comp_slug) if comp_slug else ""
    )

    return {
        "mode": "company_detail",
        "slug": comp_slug,
        "name": _clean_text(comp.get("name")),
        "batch": batch_label,
        "batch_slug": batch_slug,
        "batch_code": batch_code,
        "one_liner": _clean_text(comp.get("one_liner")),
        "long_description": _clean_text(comp.get("long_description")),
        "website": _clean_text(comp.get("website")),
        "team_size": _coerce_optional_int(comp.get("team_size")),
        "status": _clean_text(comp.get("ycdc_status") or comp.get("status")) or "Active",
        "is_hiring": is_hiring,
        "location": location,
        "industries": industries,
        "tags": tags,
        "yc_url": yc_url,
        "year_founded": _coerce_optional_int(comp.get("year_founded")),
        "linkedin_url": _clean_optional_url(comp.get("linkedin_url")),
        "twitter_url": _clean_optional_url(comp.get("twitter_url")),
        "github_url": _clean_optional_url(comp.get("github_url")),
        "founders": founders,
        "founders_count": len(founders),
        "open_jobs": open_jobs,
        "open_jobs_total": len(open_jobs),
    }


async def _fetch_company_detail(
    slug: str,
    *,
    max_items: int,
    timeout_s: float,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    clean_slug = validate_slug(slug)

    cached_payload = _get_cached_detail(clean_slug)
    if cached_payload is not None:
        all_jobs = cached_payload.get("open_jobs") or []
        cached_payload["open_jobs_total"] = len(all_jobs)
        cached_payload["open_jobs"] = all_jobs[:max_items]
        cached_payload["cached"] = True
        cached_payload["latency_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
        return cached_payload

    url = YC_COMPANY_PAGE_URL_TEMPLATE.format(slug=clean_slug)
    async with _create_async_client(timeout_s) as client:
        resp = await client.get(url)

    if resp.status_code == 404:
        raise ValueError(f"YC company not found for slug {clean_slug!r}.")
    if resp.status_code != 200:
        raise RuntimeError(
            f"Upstream ycombinator.com returned HTTP {resp.status_code} for slug {clean_slug!r}."
        )

    parsed = parse_yc_company_page(resp.text, slug=clean_slug)

    # Zero-cost enrichment from warm catalog cache if `industries` is absent on Inertia payload
    warm_snap = _get_warm_catalog_snapshot()
    if warm_snap is not None:
        cat_rec = warm_snap.by_slug.get(parsed["slug"])
        if cat_rec is not None:
            if not parsed["industries"] and cat_rec.industries:
                parsed["industries"] = list(cat_rec.industries)
            if not parsed["tags"] and cat_rec.tags:
                parsed["tags"] = list(cat_rec.tags)

    _set_cached_detail(clean_slug, parsed, ttl_s=DETAIL_CACHE_TTL_S)

    out = copy.deepcopy(parsed)
    all_jobs = out.get("open_jobs") or []
    out["open_jobs_total"] = len(all_jobs)
    out["open_jobs"] = all_jobs[:max_items]
    out["cached"] = False
    out["latency_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
    return out


# ---------------------------------------------------------------------------
# Primary async entrypoint
# ---------------------------------------------------------------------------


async def fetch_ycombinator_startup_intel(
    *,
    mode: str = "search",  # "search" | "batch" | "company_detail"
    query: str = "",
    batch: str = "",  # accepts "winter-2026", "W26", "S25", "F25", "X25", etc.
    industry: str = "",
    status: str = "all",  # "all" | "Active" | "Acquired" | "Public" | "Inactive"
    hiring_only: bool = False,
    slug: str = "",
    max_items: int = 10,
    timeout_s: float = 15.0,
) -> dict[str, Any]:
    """Query Y Combinator's 6,425+ startup catalog or fetch live company founders & jobs."""
    clean_mode = (mode or "search").strip().lower() if isinstance(mode, str) else ""
    if clean_mode not in VALID_MODES:
        raise ValueError(
            f"Invalid `mode` {mode!r}. Must be one of: 'search', 'batch', 'company_detail'."
        )

    clean_max_items = _validate_max_items(max_items)
    clean_timeout_s = _validate_timeout(timeout_s)

    if clean_mode == "company_detail":
        return await _fetch_company_detail(
            slug,
            max_items=clean_max_items,
            timeout_s=clean_timeout_s,
        )

    canonical_status = _validate_status(status)
    clean_query = _clean_text(query)[:120]
    clean_industry = _clean_text(industry)[:64]
    clean_batch_raw = _clean_text(batch)[:32]
    hiring_flag = bool(hiring_only)

    t0 = time.perf_counter()

    if clean_mode == "batch":
        if not clean_batch_raw:
            raise ValueError(
                "`batch` is required in 'batch' mode "
                "(e.g. 'winter-2026', 'W26', 'S25', 'F25', 'X25')."
            )
        batch_info = normalize_batch(clean_batch_raw)
        cached = False
        catalog_total = 0
        catalog_updated_at = ""
        candidates: tuple[_CatalogCompany, ...]

        try:
            snapshot, cached = await _ensure_catalog(clean_timeout_s)
            catalog_total = snapshot.catalog_total
            catalog_updated_at = snapshot.catalog_updated_at
            batch_bucket = snapshot.by_batch_slug.get(batch_info.slug)
            if batch_bucket is not None:
                candidates = batch_bucket
            else:
                candidates = await _fetch_batch_direct(batch_info.slug, clean_timeout_s)
                cached = False
        except Exception:
            # Resilient fallback to direct per-batch JSON if full catalog fetch fails
            candidates = await _fetch_batch_direct(batch_info.slug, clean_timeout_s)
            catalog_total = len(candidates)
            cached = False

        total_matched, companies = _score_and_filter_companies(
            candidates,
            query=clean_query,
            industry=clean_industry,
            status=canonical_status,
            hiring_only=hiring_flag,
            max_items=clean_max_items,
        )
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return {
            "mode": "batch",
            "batch": batch_info.label,
            "batch_slug": batch_info.slug,
            "batch_code": batch_info.short_code,
            "query": clean_query,
            "filters": {
                "batch": batch_info.label,
                "batch_slug": batch_info.slug,
                "batch_code": batch_info.short_code,
                "industry": clean_industry,
                "status": canonical_status,
                "hiring_only": hiring_flag,
            },
            "total_matched": total_matched,
            "count": len(companies),
            "catalog_total": catalog_total,
            "catalog_updated_at": catalog_updated_at,
            "cached": cached,
            "latency_ms": latency_ms,
            "companies": companies,
        }

    # mode == "search"
    batch_info = normalize_batch(clean_batch_raw) if clean_batch_raw else None
    snapshot, cached = await _ensure_catalog(clean_timeout_s)
    candidates = (
        snapshot.by_batch_slug.get(batch_info.slug, ())
        if batch_info is not None
        else snapshot.companies
    )

    total_matched, companies = _score_and_filter_companies(
        candidates,
        query=clean_query,
        industry=clean_industry,
        status=canonical_status,
        hiring_only=hiring_flag,
        max_items=clean_max_items,
    )
    latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return {
        "mode": "search",
        "query": clean_query,
        "filters": {
            "batch": batch_info.label if batch_info else "",
            "batch_slug": batch_info.slug if batch_info else "",
            "batch_code": batch_info.short_code if batch_info else "",
            "industry": clean_industry,
            "status": canonical_status,
            "hiring_only": hiring_flag,
        },
        "total_matched": total_matched,
        "count": len(companies),
        "catalog_total": snapshot.catalog_total,
        "catalog_updated_at": snapshot.catalog_updated_at,
        "cached": cached,
        "latency_ms": latency_ms,
        "companies": companies,
    }


__all__ = [
    "BatchInfo",
    "CATALOG_CACHE_TTL_S",
    "DETAIL_CACHE_MAX_ENTRIES",
    "DETAIL_CACHE_TTL_S",
    "SLUG_RE",
    "batch_to_label",
    "batch_to_short_code",
    "batch_to_slug",
    "clear_caches",
    "fetch_ycombinator_startup_intel",
    "get_cache_stats",
    "normalize_batch",
    "parse_yc_company_page",
    "validate_slug",
]
