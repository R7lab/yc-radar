"""Deterministic offline unit tests for YC-Radar engine, CLI, and MCP 2025-03-26 stdio server."""

from __future__ import annotations

import html
import io
import json
import unittest
from typing import Any

import yc_radar
import yc_startup_intel as yci


SAMPLE_CATALOG: list[dict[str, Any]] = [
    {
        "slug": "stripe",
        "name": "Stripe",
        "batch": "Summer 2009",
        "one_liner": "Economic infrastructure for the internet.",
        "long_description": "Stripe builds financial infrastructure and payment APIs for online businesses.",
        "website": "https://stripe.com",
        "industry": "Fintech",
        "subindustry": "Fintech -> Payments",
        "industries": ["Fintech", "Payments"],
        "tags": ["Payments", "API", "Fintech"],
        "regions": ["United States of America"],
        "all_locations": "South San Francisco, CA, USA; Dublin, Ireland",
        "team_size": 8000,
        "status": "Active",
        "isHiring": True,
        "top_company": True,
        "stage": "Growth",
    },
    {
        "slug": "menza",
        "name": "Menza",
        "batch": "Winter 2026",
        "one_liner": "AI data analyst agents for enterprise finance teams.",
        "long_description": "Menza automates SQL, BI dashboards, and anomaly detection with AI agents.",
        "website": "https://menza.ai",
        "industry": "B2B",
        "subindustry": "B2B -> Analytics",
        "industries": ["B2B", "Analytics"],
        "tags": ["Artificial Intelligence", "AI", "Analytics"],
        "regions": ["United States of America"],
        "all_locations": "San Francisco, CA, USA",
        "team_size": 6,
        "status": "Active",
        "isHiring": True,
        "top_company": False,
        "stage": "Early",
    },
    {
        "slug": "nova-robotics",
        "name": "Nova Robotics",
        "batch": "Winter 2026",
        "one_liner": "Autonomous warehouse manipulation with foundation AI models.",
        "long_description": "Vision-language-action robotics software for logistics fulfillment.",
        "website": "https://novarobotics.example",
        "industry": "Industrials",
        "subindustry": "Industrials -> Robotics",
        "industries": ["Industrials", "Robotics"],
        "tags": ["AI", "Robotics", "Hardware"],
        "regions": ["United States of America"],
        "all_locations": "San Francisco, CA, USA",
        "team_size": 4,
        "status": "Active",
        "isHiring": False,
        "top_company": False,
        "stage": "Early",
    },
    {
        "slug": "posthog",
        "name": "PostHog",
        "batch": "Winter 2020",
        "one_liner": "Open-source product analytics, session replay, and feature flags.",
        "long_description": "All-in-one developer platform for product engineers.",
        "website": "https://posthog.com",
        "industry": "B2B",
        "subindustry": "B2B -> Engineering, Product and Design",
        "industries": ["B2B", "Developer Tools"],
        "tags": ["Open Source", "Analytics", "Developer Tools"],
        "regions": ["United Kingdom", "United States of America"],
        "all_locations": "San Francisco, CA, USA; London, UK",
        "team_size": 95,
        "status": "Active",
        "isHiring": True,
        "top_company": True,
        "stage": "Growth",
    },
    {
        "slug": "coinbase",
        "name": "Coinbase",
        "batch": "Summer 2012",
        "one_liner": "Buy, sell, and manage cryptocurrencies.",
        "long_description": "Publicly traded crypto exchange and institutional custody platform.",
        "website": "https://coinbase.com",
        "industry": "Fintech",
        "subindustry": "Fintech -> Crypto / Web3",
        "industries": ["Fintech", "Crypto / Web3"],
        "tags": ["Crypto / Web3", "Fintech"],
        "regions": ["United States of America"],
        "all_locations": "Remote",
        "team_size": 3400,
        "status": "Public",
        "isHiring": True,
        "top_company": True,
        "stage": "Growth",
    },
    {
        "slug": "legacy-corp",
        "name": "Legacy Corp",
        "batch": "Summer 2025",
        "one_liner": "Acquired cloud workflow engine.",
        "long_description": "Cloud workflow automation acquired in 2026.",
        "website": "https://legacy.example",
        "industry": "B2B",
        "subindustry": "B2B -> Productivity",
        "industries": ["B2B"],
        "tags": ["SaaS", "Automation"],
        "regions": ["United States of America"],
        "all_locations": "New York, NY, USA",
        "team_size": 12,
        "status": "Acquired",
        "isHiring": False,
        "top_company": False,
        "stage": "Growth",
    },
]

SAMPLE_DETAIL_MAP: dict[str, dict[str, Any]] = {
    "stripe": {
        "mode": "company_detail",
        "slug": "stripe",
        "name": "Stripe",
        "batch": "Summer 2009",
        "batch_slug": "summer-2009",
        "batch_code": "S09",
        "one_liner": "Economic infrastructure for the internet.",
        "long_description": "Stripe builds financial infrastructure and payment APIs for online businesses.",
        "website": "https://stripe.com",
        "team_size": 8000,
        "status": "Active",
        "is_hiring": True,
        "location": "South San Francisco, CA, USA",
        "industries": ["Fintech", "Payments"],
        "tags": ["Payments", "API", "Fintech"],
        "yc_url": "https://www.ycombinator.com/companies/stripe",
        "year_founded": 2010,
        "linkedin_url": "https://www.linkedin.com/company/stripe",
        "twitter_url": "https://twitter.com/stripe",
        "github_url": "https://github.com/stripe",
        "founders": [
            {
                "full_name": "Patrick Collison",
                "title": "Co-Founder & CEO",
                "twitter_url": "https://x.com/patrickc",
                "linkedin_url": "https://www.linkedin.com/in/patrickcollison",
                "founder_bio": "Co-founder and CEO of Stripe.",
            },
            {
                "full_name": "John Collison",
                "title": "Co-Founder & President",
                "twitter_url": "https://x.com/collision",
                "linkedin_url": "https://www.linkedin.com/in/johncollison",
                "founder_bio": "Co-founder and President of Stripe.",
            },
        ],
        "founders_count": 2,
        "open_jobs": [
            {
                "title": "Staff Infrastructure Engineer",
                "salary_range": "$220K - $310K",
                "equity_range": "0.05% - 0.15%",
                "location": "San Francisco, CA / Remote",
                "role_type": "Engineering / Infrastructure (Full-time)",
                "apply_url": "https://www.ycombinator.com/companies/stripe/jobs/123",
            },
            {
                "title": "Applied ML Engineer",
                "salary_range": "$200K - $280K",
                "equity_range": "0.03% - 0.10%",
                "location": "Seattle, WA",
                "role_type": "Engineering / Machine Learning (Full-time)",
                "apply_url": "https://www.ycombinator.com/companies/stripe/jobs/456",
            },
        ],
        "open_jobs_total": 2,
        "cached": False,
    },
    "menza": {
        "mode": "company_detail",
        "slug": "menza",
        "name": "Menza",
        "batch": "Winter 2026",
        "batch_slug": "winter-2026",
        "batch_code": "W26",
        "one_liner": "AI data analyst agents for enterprise finance teams.",
        "long_description": "Menza automates SQL, BI dashboards, and anomaly detection with AI agents.",
        "website": "https://menza.ai",
        "team_size": 6,
        "status": "Active",
        "is_hiring": True,
        "location": "San Francisco, CA, USA",
        "industries": [],
        "tags": [],
        "yc_url": "https://www.ycombinator.com/companies/menza",
        "year_founded": 2025,
        "linkedin_url": "https://www.linkedin.com/company/menza-ai",
        "twitter_url": None,
        "github_url": None,
        "founders": [
            {
                "full_name": "Alex Rivera",
                "title": "CEO",
                "twitter_url": "https://x.com/alexrivera",
                "linkedin_url": "https://www.linkedin.com/in/alexrivera",
                "founder_bio": "Ex-Stripe data lead.",
            }
        ],
        "founders_count": 1,
        "open_jobs": [
            {
                "title": "Founding Full-Stack Engineer",
                "salary_range": "$180K - $230K",
                "equity_range": "0.50% - 1.50%",
                "location": "San Francisco, CA",
                "role_type": "Engineering / Full stack (Full-time)",
                "apply_url": "https://www.ycombinator.com/companies/menza/jobs/1",
            }
        ],
        "open_jobs_total": 1,
        "cached": True,
    },
}


def _mock_catalog_loader(_timeout_s: float = 15.0) -> tuple[list[dict[str, Any]], str]:
    return SAMPLE_CATALOG, "2026-12-25T12:00:00Z"


def _mock_detail_fetcher(
    slug: str,
    *,
    max_items: int = 200,
    timeout_s: float = 15.0,
) -> dict[str, Any]:
    _ = timeout_s
    clean = yci.validate_slug(slug)
    item = SAMPLE_DETAIL_MAP.get(clean)
    if item is None:
        raise ValueError(f"YC company not found for slug {clean!r}.")
    out = json.loads(json.dumps(item))
    out["open_jobs"] = out["open_jobs"][:max_items]
    return out


class TestEngineHelpersAndHtmlParser(unittest.TestCase):
    def test_batch_normalization_bidirectional(self) -> None:
        for raw, expected_code, expected_slug, expected_label in [
            ("W26", "W26", "winter-2026", "Winter 2026"),
            ("winter-2026", "W26", "winter-2026", "Winter 2026"),
            ("Winter 2026", "W26", "winter-2026", "Winter 2026"),
            ("X25", "X25", "spring-2025", "Spring 2025"),
            ("SP25", "X25", "spring-2025", "Spring 2025"),
            ("S25", "S25", "summer-2025", "Summer 2025"),
            ("F25", "F25", "fall-2025", "Fall 2025"),
        ]:
            info = yci.normalize_batch(raw)
            self.assertEqual(info.short_code, expected_code)
            self.assertEqual(info.slug, expected_slug)
            self.assertEqual(info.label, expected_label)

        with self.assertRaises(ValueError):
            yci.normalize_batch("invalid-batch-99")

    def test_parse_yc_company_page_inertia_html(self) -> None:
        inertia_payload = {
            "props": {
                "company": {
                    "slug": "stripe",
                    "name": "Stripe",
                    "batch_name": "Summer 2009",
                    "one_liner": "Economic infrastructure for the internet.",
                    "long_description": "Payment APIs.",
                    "website": "https://stripe.com",
                    "team_size": 8000,
                    "ycdc_status": "Active",
                    "isHiring": True,
                    "location": "South San Francisco, CA",
                    "industries": ["Fintech"],
                    "tags": ["Payments"],
                    "year_founded": 2010,
                    "linkedin_url": "https://www.linkedin.com/company/stripe",
                    "twitter_url": "https://twitter.com/stripe",
                    "github_url": "https://github.com/stripe",
                    "founders": [
                        {
                            "full_name": "Patrick Collison",
                            "title": "CEO",
                            "linkedin_url": "https://www.linkedin.com/in/patrickcollison",
                            "twitter_url": "https://x.com/patrickc",
                            "founder_bio": "Co-founder.",
                        }
                    ],
                },
                "jobPostings": [
                    {
                        "title": "Staff Engineer",
                        "salaryRange": "$220K - $300K",
                        "equityRange": "0.05% - 0.15%",
                        "location": "San Francisco, CA",
                        "prettyRole": "Engineering",
                        "roleSpecificType": "Backend",
                        "type": "Full-time",
                        "url": "/companies/stripe/jobs/999",
                    }
                ],
            }
        }
        escaped = html.escape(json.dumps(inertia_payload), quote=True)
        fake_html = f'<html><body><div id="app" data-page="{escaped}"></div></body></html>'
        parsed = yci.parse_yc_company_page(fake_html, slug="stripe")
        self.assertEqual(parsed["slug"], "stripe")
        self.assertEqual(parsed["batch_code"], "S09")
        self.assertEqual(parsed["founders_count"], 1)
        self.assertEqual(parsed["founders"][0]["full_name"], "Patrick Collison")
        self.assertEqual(parsed["open_jobs_total"], 1)
        self.assertEqual(parsed["open_jobs"][0]["salary_range"], "$220K - $300K")
        self.assertEqual(
            parsed["open_jobs"][0]["apply_url"],
            "https://www.ycombinator.com/companies/stripe/jobs/999",
        )


class TestMcpStdioAndCli(unittest.TestCase):
    def setUp(self) -> None:
        self.runtime = yc_radar.YCRadarRuntime(
            catalog_loader=_mock_catalog_loader,
            detail_fetcher=_mock_detail_fetcher,
            transport="stdio",
        )

    def test_mcp_initialize_ping_and_tools_list(self) -> None:
        init_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}
        )
        assert init_resp is not None
        self.assertEqual(init_resp["result"]["protocolVersion"], "2025-03-26")
        self.assertEqual(init_resp["result"]["serverInfo"]["name"], "yc-radar")
        self.assertEqual(init_resp["result"]["serverInfo"]["version"], "1.0.0")

        notif = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}
        )
        self.assertIsNone(notif)

        ping = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 2, "method": "ping"}
        )
        assert ping is not None
        self.assertEqual(ping["result"], {})

        tools_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}
        )
        assert tools_resp is not None
        tools = tools_resp["result"]["tools"]
        self.assertEqual(len(tools), 3)
        self.assertEqual(
            [t["name"] for t in tools],
            [
                "search_yc_startups",
                "get_yc_batch_analytics",
                "get_yc_company_founders_and_jobs",
            ],
        )
        for tool in tools:
            self.assertIn("annotations", tool)
            self.assertTrue(tool["annotations"]["readOnlyHint"])
            self.assertFalse(tool["annotations"]["destructiveHint"])
            self.assertIn("inputSchema", tool)
            self.assertIn("outputSchema", tool)
            self.assertFalse(tool["inputSchema"]["additionalProperties"])

    def test_mcp_search_yc_startups_filters_and_schema(self) -> None:
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "search_yc_startups",
                    "arguments": {
                        "query": "ai",
                        "batch": "W26",
                        "hiring_only": True,
                        "max_items": 10,
                    },
                },
            }
        )
        assert resp is not None
        result = resp["result"]
        self.assertFalse(result["isError"])
        sc = result["structuredContent"]
        self.assertEqual(sc["tool"], "search_yc_startups")
        data = sc["data"]
        self.assertEqual(data["total_matched"], 1)
        self.assertEqual(data["returned_count"], 1)
        self.assertEqual(data["catalog_size"], len(SAMPLE_CATALOG))
        self.assertEqual(data["companies"][0]["slug"], "menza")
        self.assertEqual(data["companies"][0]["report_url"], "https://r7ai.xyz/yc/company/menza")
        self.assertEqual(sc["_meta"]["transport"], "stdio")

        # top_company_only + status filter
        resp_top = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "search_yc_startups",
                    "arguments": {
                        "status": "Public",
                        "top_company_only": True,
                    },
                },
            }
        )
        assert resp_top is not None
        top_data = resp_top["result"]["structuredContent"]["data"]
        self.assertEqual(top_data["total_matched"], 1)
        self.assertEqual(top_data["companies"][0]["slug"], "coinbase")

    def test_mcp_get_yc_batch_analytics_single_and_summary(self) -> None:
        single_resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "get_yc_batch_analytics",
                    "arguments": {"batch": "winter-2026", "max_items": 10},
                },
            }
        )
        assert single_resp is not None
        sdata = single_resp["result"]["structuredContent"]["data"]
        self.assertEqual(sdata["mode"], "single_batch")
        self.assertEqual(sdata["batch_code"], "W26")
        self.assertEqual(sdata["batch_url"], "https://r7ai.xyz/yc/batch/W26")
        self.assertEqual(sdata["total_companies"], 2)
        self.assertEqual(sdata["hiring_count"], 1)
        self.assertEqual(sdata["hiring_rate_pct"], 50.0)
        self.assertEqual(sdata["median_team_size"], 5)
        self.assertEqual(sdata["status_breakdown"]["Active"], 2)
        self.assertEqual(sdata["companies"][0]["slug"], "menza")

        summary_resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": {
                    "name": "get_yc_batch_analytics",
                    "arguments": {"hiring_only": True, "max_items": 10},
                },
            }
        )
        assert summary_resp is not None
        mdata = summary_resp["result"]["structuredContent"]["data"]
        self.assertEqual(mdata["mode"], "recent_batches_summary")
        self.assertIsNone(mdata["batch_code"])
        self.assertEqual(mdata["batch_url"], "https://r7ai.xyz/yc#batches")
        # S25 has 0 hiring companies so it's excluded when hiring_only=True
        codes = [b["batch_code"] for b in mdata["batches"]]
        self.assertIn("W26", codes)
        self.assertNotIn("S25", codes)

    def test_mcp_get_yc_company_founders_and_jobs_and_catalog_merge(self) -> None:
        # Warm catalog first so empty industries/tags on `menza` merge from catalog
        self.runtime.get_catalog_index()
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 14,
                "method": "tools/call",
                "params": {
                    "name": "get_yc_company_founders_and_jobs",
                    "arguments": {"slug": "MENZA"},
                },
            }
        )
        assert resp is not None
        self.assertFalse(resp["result"]["isError"])
        data = resp["result"]["structuredContent"]["data"]
        self.assertEqual(data["slug"], "menza")
        self.assertEqual(data["batch_code"], "W26")
        self.assertEqual(data["founders_count"], 1)
        self.assertEqual(data["founders"][0]["name"], "Alex Rivera")
        self.assertEqual(data["founders"][0]["linkedin_url"], "https://www.linkedin.com/in/alexrivera")
        self.assertEqual(data["open_jobs_total"], 1)
        self.assertEqual(data["open_jobs"][0]["salary_range"], "$180K - $230K")
        self.assertEqual(data["industries"], ["B2B", "Analytics"])
        self.assertEqual(data["tags"], ["Artificial Intelligence", "AI", "Analytics"])
        self.assertEqual(data["report_url"], "https://r7ai.xyz/yc/company/menza")
        self.assertEqual(data["batch_url"], "https://r7ai.xyz/yc/batch/W26")

    def test_mcp_errors_invalid_args_and_not_found(self) -> None:
        invalid_cases = [
            ("search_yc_startups", {"unexpected_key": 1}),
            ("search_yc_startups", {"max_items": 99}),
            ("search_yc_startups", {"batch": "NOT_A_BATCH"}),
            ("search_yc_startups", {"status": "UnknownStatus"}),
            ("get_yc_batch_analytics", {"hiring_only": "yes"}),
            ("get_yc_company_founders_and_jobs", {"slug": "../etc/passwd"}),
            ("get_yc_company_founders_and_jobs", {}),
        ]
        for idx, (tool_name, args) in enumerate(invalid_cases, start=20):
            resp = self.runtime.handle_mcp_rpc_message(
                {
                    "jsonrpc": "2.0",
                    "id": idx,
                    "method": "tools/call",
                    "params": {"name": tool_name, "arguments": args},
                }
            )
            assert resp is not None
            self.assertTrue(resp["result"]["isError"], f"Expected isError for {tool_name} {args}")
            payload = json.loads(resp["result"]["content"][0]["text"])
            self.assertEqual(payload["error"], "invalid_arguments")

        # 404 slug -> not_found
        nf_resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 40,
                "method": "tools/call",
                "params": {
                    "name": "get_yc_company_founders_and_jobs",
                    "arguments": {"slug": "nonexistent-startup-xyz"},
                },
            }
        )
        assert nf_resp is not None
        self.assertTrue(nf_resp["result"]["isError"])
        self.assertEqual(json.loads(nf_resp["result"]["content"][0]["text"])["error"], "not_found")

        # Missing batch cohort -> not_found
        nb_resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 41,
                "method": "tools/call",
                "params": {
                    "name": "get_yc_batch_analytics",
                    "arguments": {"batch": "W19"},
                },
            }
        )
        assert nb_resp is not None
        self.assertTrue(nb_resp["result"]["isError"])
        self.assertEqual(json.loads(nb_resp["result"]["content"][0]["text"])["error"], "not_found")

    def test_stdio_ndjson_loop_single_batch_and_parse_error(self) -> None:
        lines = [
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
            json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json.dumps(
                [
                    {"jsonrpc": "2.0", "id": 2, "method": "ping"},
                    {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
                ]
            ),
            "{not valid json",
        ]
        stdin_buf = io.StringIO("\n".join(lines) + "\n")
        stdout_buf = io.StringIO()
        rc = yc_radar.run_stdio_mcp(
            stdin=stdin_buf,
            stdout=stdout_buf,
            catalog_loader=_mock_catalog_loader,
            detail_fetcher=_mock_detail_fetcher,
        )
        self.assertEqual(rc, 0)
        out_lines = [json.loads(ln) for ln in stdout_buf.getvalue().splitlines() if ln.strip()]
        self.assertEqual(len(out_lines), 3)
        self.assertEqual(out_lines[0]["id"], 1)
        self.assertIsInstance(out_lines[1], list)
        self.assertEqual(len(out_lines[1]), 2)
        self.assertEqual(out_lines[2]["error"]["code"], -32700)

    def test_cli_search_batch_company_json_and_tables(self) -> None:
        err = io.StringIO()

        # Search JSON
        out_search = io.StringIO()
        rc = yc_radar.main(
            ["--mode", "search", "--query", "ai", "--batch", "W26", "--max-items", "10", "--json"],
            catalog_loader=_mock_catalog_loader,
            detail_fetcher=_mock_detail_fetcher,
            stdout=out_search,
            stderr=err,
        )
        self.assertEqual(rc, 0)
        s_json = json.loads(out_search.getvalue())
        self.assertEqual(s_json["total_matched"], 2)

        # Batch table
        out_batch = io.StringIO()
        rc_b = yc_radar.main(
            ["--mode", "batch", "--batch", "W26", "--max-items", "10"],
            catalog_loader=_mock_catalog_loader,
            detail_fetcher=_mock_detail_fetcher,
            stdout=out_batch,
            stderr=err,
        )
        self.assertEqual(rc_b, 0)
        self.assertIn("YC-Radar (batch W26", out_batch.getvalue())
        self.assertIn("| Menza |", out_batch.getvalue())

        # Recent batches summary table
        out_recent = io.StringIO()
        rc_r = yc_radar.main(
            ["--mode", "batch", "--max-items", "5"],
            catalog_loader=_mock_catalog_loader,
            detail_fetcher=_mock_detail_fetcher,
            stdout=out_recent,
            stderr=err,
        )
        self.assertEqual(rc_r, 0)
        self.assertIn("YC-Radar (recent batches)", out_recent.getvalue())

        # Company JSON & Table
        out_co_json = io.StringIO()
        rc_cj = yc_radar.main(
            ["--mode", "company", "--slug", "stripe", "--max-items", "1", "--json"],
            catalog_loader=_mock_catalog_loader,
            detail_fetcher=_mock_detail_fetcher,
            stdout=out_co_json,
            stderr=err,
        )
        self.assertEqual(rc_cj, 0)
        co_data = json.loads(out_co_json.getvalue())
        self.assertEqual(co_data["slug"], "stripe")
        self.assertEqual(co_data["founders_count"], 2)
        self.assertEqual(len(co_data["open_jobs"]), 1)

        out_co_tbl = io.StringIO()
        rc_ct = yc_radar.main(
            ["--mode", "company", "--slug", "stripe", "--max-items", "10"],
            catalog_loader=_mock_catalog_loader,
            detail_fetcher=_mock_detail_fetcher,
            stdout=out_co_tbl,
            stderr=err,
        )
        self.assertEqual(rc_ct, 0)
        self.assertIn("Patrick Collison", out_co_tbl.getvalue())
        self.assertIn("$220K - $310K", out_co_tbl.getvalue())

        # Missing --slug in company mode -> exit code 2
        out_bad = io.StringIO()
        err_bad = io.StringIO()
        rc_bad = yc_radar.main(
            ["--mode", "company"],
            catalog_loader=_mock_catalog_loader,
            detail_fetcher=_mock_detail_fetcher,
            stdout=out_bad,
            stderr=err_bad,
        )
        self.assertEqual(rc_bad, 2)
        self.assertIn("Error:", err_bad.getvalue())


if __name__ == "__main__":
    unittest.main()
