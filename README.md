# YC-Radar

[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Live YC Terminal](https://img.shields.io/badge/live-r7ai.xyz%2Fyc-f97316)](https://r7ai.xyz/yc)
[![MCP 2025-03-26](https://img.shields.io/badge/MCP-2025--03--26-0ea5e9)](https://r7ai.xyz/yc/api/mcp)
[![GHCR Multi-Arch](https://img.shields.io/badge/GHCR-amd64%20%7C%20arm64-334155)](https://github.com/R7lab/yc-radar/pkgs/container/yc-radar)
[![Glama MCP Server](https://glama.ai/mcp/servers/R7lab/yc-radar/badges/score.svg)](https://glama.ai/mcp/servers/R7lab/yc-radar)
[![Indexed on TensorBlock MCP Index](https://mcp-index.tensorblock.co/v1/servers/github-r7lab-yc-radar-c5735bf3/badge.svg)](https://www.tensorblock.co/mcp/servers/github-r7lab-yc-radar-c5735bf3)


**Search 6,425+ Y Combinator Startups through W26/W27, Cohort Analytics, Live Founder LinkedIn/X Profiles & Salary-Banded Open Jobs — pure Python (`httpx` + `beautifulsoup4`), zero API keys, CLI & MCP 2025-03-26 Server.**

- **Live YC Startup Terminal**: [https://r7ai.xyz/yc](https://r7ai.xyz/yc) *(sub-3ms in-memory search across 6,425+ YC startups, SSR cohort & company profiles)*
- **Remote Streamable-HTTP MCP**: `https://r7ai.xyz/yc/api/mcp` *(Official MCP Registry: `io.github.R7lab/yc-radar`)*
- **Docker Stdio MCP**: `docker run -i --rm ghcr.io/r7lab/yc-radar:latest`
- **Pay-Per-Call x402 v2 REST (`$0.01` Base/Polygon USDC)**: `POST https://r7ai.xyz/mcp/v1/yc-startups` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **LIVE Apify Store Actor (PPE, `$0.50/1K` items)**: [apify.com/r7lab/yc-startup-intelligence-scraper](https://apify.com/r7lab/yc-startup-intelligence-scraper) · 1-Click Tasks: [`yc-ai-startups-hiring-leads`](https://apify.com/r7lab/yc-startup-intelligence-scraper/yc-ai-startups-hiring-leads) · [`yc-founder-linkedin-x-extractor`](https://apify.com/r7lab/yc-startup-intelligence-scraper/yc-founder-linkedin-x-extractor) · [`yc-batch-analytics-report`](https://apify.com/r7lab/yc-startup-intelligence-scraper/yc-batch-analytics-report)

---

## Pure-HTTP Architecture & Data Sources

YC-Radar runs with **zero external API keys**, `<256 MB` RAM footprint (`<15 MB` cached catalog), and pure HTTP:

| Capability | Upstream Source | Caching & Latency |
|---|---|---|
| **6,425+ YC Catalog Search** | `yc-oss.github.io/api` (`meta.json` + `companies/all.json`) | 6-hour in-memory cache; `<2 ms` warm queries |
| **Cohort Analytics (`W26`, `W27`, `F25`, `S25`, `X25`, ...)** | Pre-indexed catalog + `batches/{slug}.json` fallback | Bidirectional batch normalization (`W26` ↔ `winter-2026` ↔ `Winter 2026`) |
| **Live Founder LinkedIn/X & Salary-Banded Jobs** | Live `ycombinator.com/companies/{slug}` Inertia `data-page` JSON parser | 15-minute LRU cache (max 128 entries); full founder bios, LinkedIn/X links, salary/equity bands & apply URLs |

---

## Connect via MCP (Claude Code / Claude Desktop / Cursor)

YC-Radar implements **MCP `2025-03-26`** with full `annotations`, `inputSchema`, `outputSchema`, and `structuredContent` across both **Remote Streamable-HTTP** and **Local Multi-Arch Docker / Python Stdio** transports.

### Option A — Remote Zero-Key MCP (`https://r7ai.xyz/yc/api/mcp`)

```json
{
  "mcpServers": {
    "yc-radar": {
      "url": "https://r7ai.xyz/yc/api/mcp",
      "transport": "streamable-http"
    }
  }
}
```

### Option B — Local Multi-Arch Docker Stdio (`ghcr.io/r7lab/yc-radar:latest`)

Runs as non-root (`10001:10001`) on `linux/amd64` and `linux/arm64` with zero API keys:

```bash
docker run -i --rm ghcr.io/r7lab/yc-radar:latest
```

Claude Desktop / Cursor MCP config:

```json
{
  "mcpServers": {
    "yc-radar-local": {
      "command": "docker",
      "args": ["run", "-i", "--rm", "ghcr.io/r7lab/yc-radar:latest"]
    }
  }
}
```

### Try Online on Glama

View the YC-Radar MCP server listing on [Glama (`R7lab/yc-radar`)](https://glama.ai/mcp/servers/R7lab/yc-radar) to:
- Browse all 3 MCP tools, schemas, and the live quality score badge.
- Test the server online before installing using [Glama MCP Inspector](https://glama.ai/mcp/inspector).

### MCP Tools

1. **`search_yc_startups`** — Sub-3ms keyword & multi-facet search across all 6,425+ Y Combinator startups (through W26/W27) by `query`, `batch` (e.g. `W26`, `F25`, `S25`, `X25`, `winter-2026`), `industry`, `status` (`all`, `Active`, `Acquired`, `Public`, `Inactive`), `hiring_only`, `top_company_only`, and `max_items` (`1..30`).
2. **`get_yc_batch_analytics`** — Cohort-level analytics for any YC batch (or overview of newest cohorts), returning company count, active/hiring counts & hiring %, top-company count, median & total team size, top industries, top tags, and top startups in the cohort.
3. **`get_yc_company_founders_and_jobs`** — Live enrichment for any YC company slug (e.g. `stripe`, `posthog`, `airbyte`), returning full company description, social URLs (LinkedIn, X/Twitter, GitHub), every founder's title, LinkedIn/X URLs & bio, and live open job postings with salary/equity bands, location, role type & apply URL.

---

## CLI Usage

```bash
pip install -r requirements.txt
# Or install console entrypoints (`yc-radar` and `yc-radar-mcp`):
pip install .

# 1. Search 6,425+ YC startups (Markdown table or structured JSON)
python3 yc_radar.py --mode search --query ai --batch W26 --max-items 10 --json
python3 yc_radar.py --mode search --query fintech --hiring-only --max-items 10

# 2. Cohort analytics for a specific YC batch
python3 yc_radar.py --mode batch --batch W26 --max-items 10
python3 yc_radar.py --mode batch --batch S25 --max-items 15 --json

# 3. Live founder LinkedIn/X profiles & salary-banded open jobs
python3 yc_radar.py --mode company --slug stripe --max-items 10
python3 yc_radar.py --mode company --slug posthog --max-items 10 --json

# 4. Run local MCP 2025-03-26 NDJSON stdio server
python3 yc_radar.py --stdio
```

---

## Bulk & Pay-Per-Call APIs

- **LIVE Apify Store Actor (Pay-Per-Event, `$0.50/1K` items)**: [https://apify.com/r7lab/yc-startup-intelligence-scraper](https://apify.com/r7lab/yc-startup-intelligence-scraper)
  - **1-Click Public Apify Tasks**: [`yc-ai-startups-hiring-leads`](https://apify.com/r7lab/yc-startup-intelligence-scraper/yc-ai-startups-hiring-leads) · [`yc-founder-linkedin-x-extractor`](https://apify.com/r7lab/yc-startup-intelligence-scraper/yc-founder-linkedin-x-extractor) · [`yc-batch-analytics-report`](https://apify.com/r7lab/yc-startup-intelligence-scraper/yc-batch-analytics-report)
- **x402 v2 Micropayment REST (`$0.01` Base/Polygon USDC, zero signup)**: `POST https://r7ai.xyz/mcp/v1/yc-startups` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **Live Web Terminal, Cohort Analytics & Company Profiles**: [https://r7ai.xyz/yc](https://r7ai.xyz/yc)

---

## Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT — © 2026 R7Lab

## Standalone Lead Export Pro Suite ($9 · Zero API Keys)

Need CRM-ready CSV exports combining **YC AI startups + HN Who Is Hiring + Podcast `<itunes:owner>` emails + arXiv hooks** — zero API keys or SaaS subscriptions?

- **[B2B Lead Export, Outreach and Market Intel Pro ($9 one-time)](https://agensi.io/skills/b2b-lead-export-outreach-and-market-intel-pro)** — standalone pure Python 3 CLI bundle on Agensi
- [Browse all 8 R7Lab Agent Skills (6 free + 2 Pro)](https://agensi.io/creators/r7lab)
