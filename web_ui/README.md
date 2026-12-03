# Funded PhD & Academic Lead Scraper (LinkedIn MCP + OpenAlex)

[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-blue?style=flat-square&logo=python)](https://www.python.org/)
[![FastMCP](https://img.shields.io/badge/MCP-LinkedIn_MCP_Server-0a0a0a?style=flat-square)](https://github.com/stickerdaniel/linkedin-mcp-server)
[![Docker Ready](https://img.shields.io/badge/Docker-noVNC_Ready-2496ED?style=flat-square&logo=docker)](../docker-compose.web.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-green?style=flat-square)](../LICENSE)

An open-source, **multi-user Academic Research & Funded PhD Lead Scraper** built on top of the **LinkedIn MCP Server** and **OpenAlex**. Search for **fully funded PhD positions, Graduate Research Assistantships (GRAs), and active principal investigators (PIs)** across custom research domains and countries, and export everything into a formatted **2-sheet Microsoft Excel (`.xlsx`) tracker** with tailored cold outreach email drafts.

> **Built for:** Prospective PhD applicants, MS/MPhil researchers, and academic collaborators targeting **Clinical AI, Multi-Agent Systems, LLMs in Medicine, EHR Machine Learning**, or any custom research field worldwide.

---

## Key Features

- **Dynamic Multi-Field & Multi-Country Search:** Add unlimited research fields (`1, 2, 3...`) and target countries (`UK`, `USA`, `Italy`, `Germany`, etc.) using `+ Add Field` and `+ Add Country`.
- **Flexible Publish Time Range:** Filter announcements and publications by **Last 24 Hours**, **Last 7 Days**, **Last 30 Days**, **Last 3 Months**, **Last 12 Months**, or **Any Time**.
- **Dual-Source Discovery (LinkedIn + Web):**
  - **LinkedIn Mode:** Queries live LinkedIn posts via `linkedin-mcp-server` (`search_posts`) and filters for funded PhD/GRA/studentship announcements.
  - **LinkedIn + Web (OpenAlex) Mode:** Uncheck *"Search only on LinkedIn"* to also query the OpenAlex scholarly graph for recent papers, senior/corresponding PIs, institutions, and grant-supported labs.
- **Per-User Isolated LinkedIn Sessions:** Each visitor gets a cryptographic `HttpOnly` signed session cookie (`academic_lead_uid`) mapped to an isolated `USER_DATA_DIR`, with automatic idle worker cleanup (`WEB_UI_WORKER_IDLE_SECONDS`).
- **Real-Time Loading & Execution Logs:** Live progress bar and monospace status log streaming every LinkedIn MCP and OpenAlex step.
- **2-Sheet Excel (`.xlsx`) Export:** One-click download of `Funded_Clinical_AI_PhD_Leads.xlsx` with:
  1. **`Funded_PhD_Leads_Tracker`**: `Professor Name` | `University & Lab` | `Research Focus` | `Funding Type` | `Recent Publication / Post Title` | `LinkedIn Post Date` | `Official Email` | `LinkedIn / Post Link` | `Outreach Status` (frozen headers, bold styling, clickable `mailto:` and web links).
  2. **`Cold_Email_Drafts`**: `Professor Name` | `Official Email` | `Suggested Subject Line` | `Personalized Email Body` (wrapped text ready to copy and send).
- **Responsive High-Contrast UI:** Styled on a dark `#0a0a0a` canvas with `#faff69` accents, `Inter`, and `JetBrains Mono` for desktop, tablet, and mobile screens.

---

## Architecture Overview

```text
Browser UI (web_ui/index.html)
   │
   ▼  HTTP + Signed HttpOnly Cookie (academic_lead_uid)
Starlette Backend (web_ui/server.py)
   ├── Per-User Session & Worker Manager (web_ui/user_sessions.py)
   │      └── Spawns isolated linkedin_mcp_server per user (USER_DATA_DIR)
   │      └── Supports desktop --login (local) or Xvfb + noVNC proxy (Docker)
   ├── Lead Discovery Pipeline (web_ui/mcp_client.py)
   │      ├── LinkedIn MCP search_posts (Streamable HTTP)
   │      └── OpenAlex API (/works) when Web search is enabled
   └── Excel Workbook Builder (web_ui/excel_export.py)
          └── Generates Funded_Clinical_AI_PhD_Leads.xlsx via openpyxl
```

---

## Quick Start (Local Machine — macOS / Linux / Windows)

### Prerequisites
- **Python 3.12 – 3.15**
- **[uv](https://docs.astral.sh/uv/getting-started/installation/)** package manager
- *(Optional on macOS)* Google Chrome installed at `/Applications/Google Chrome.app/Contents/MacOS/Google Chrome` (auto-detected for Google/FedCM sign-in)

### 1. Clone & Install Dependencies
```bash
git clone <your-repo-url>
cd linkedin-mcp-server-main

# Install core dependencies
uv sync --no-dev

# Install openpyxl for Excel (.xlsx) export
uv pip install --python .venv/bin/python openpyxl
```

### 2. Start the Web UI Server
```bash
.venv/bin/python -m web_ui.server
```

### 3. Open in Browser
Visit **`http://127.0.0.1:8080`**:
1. Click **Connect LinkedIn** in the top bar (or onboarding banner) to open an isolated Chromium sign-in window and log into your LinkedIn account (supports Email/Password, Google, Apple, 2FA, and CAPTCHA).
2. Add your **Research Fields** and **Target Countries** using `+ Add Field` and `+ Add Country`.
3. Select a **Published Time Range** and choose **LinkedIn Only** or **LinkedIn + Web (OpenAlex)**.
4. Click **Run Lead Search**, monitor the live progress logs, preview results in the tabbed table, and click **Download .xlsx**.

---

## Docker Deployment (Cloud / VPS / Multi-User)

For hosting online on a VPS (e.g., Ubuntu VPS, Oracle Cloud Always Free, or any Docker host with at least 2 GB RAM), use the included Docker setup with **Xvfb + Openbox + x11vnc + noVNC** so remote users can sign into LinkedIn directly inside their browser tab.

```bash
# Set a strong session signing secret
export WEB_UI_SECRET="your-long-random-secret-key"

# Build and start the multi-user server
docker compose -f docker-compose.web.yml up -d --build
```

- The app listens on port **`8080`**.
- User LinkedIn sessions are persisted in the Docker volume `user_sessions` mounted at `/data/sessions`.
- Reverse-proxy port `8080` behind **Nginx** or **Caddy** for HTTPS (`wss://` support is required for `/novnc/websockify`).

---

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `WEB_UI_HOST` | `127.0.0.1` (`0.0.0.0` in Docker) | Bind address for the Starlette/Uvicorn server |
| `WEB_UI_PORT` | `8080` | HTTP port for the web UI and `/novnc/` proxy |
| `WEB_UI_DATA_DIR` | `./web_ui_data` (`/data/sessions` in Docker) | Root directory for isolated per-user LinkedIn profiles |
| `WEB_UI_SECRET` | Auto-generated in `DATA_ROOT/.session_secret` | HMAC secret for signing the `academic_lead_uid` cookie |
| `WEB_UI_WORKER_IDLE_SECONDS` | `600` | Seconds before an idle user's MCP browser worker is terminated |
| `WEB_UI_USE_LOGIN_VIEWER` | `false` (`true` in Docker) | Stream LinkedIn login via per-user `Xvfb` + `noVNC` in the browser modal |
| `CHROME_PATH` | Auto-detected on macOS if present | Optional path to branded Chrome binary for login/crawling |

---

## Project Structure

- [`web_ui/server.py`](server.py) — Starlette ASGI server, cookie-based user isolation, async job queue, `/novnc/` HTTP & WebSocket proxy, and `.xlsx` download endpoint.
- [`web_ui/user_sessions.py`](user_sessions.py) — Per-user `USER_DATA_DIR` isolation, on-demand `linkedin_mcp_server` worker lifecycle, idle reaper, and `Xvfb`/`noVNC` login orchestration.
- [`web_ui/mcp_client.py`](mcp_client.py) — Async Streamable-HTTP MCP client (`search_posts`), funding/PhD post parser, OpenAlex academic search integration, and cold email draft generator.
- [`web_ui/excel_export.py`](excel_export.py) — Formatted 2-sheet Excel workbook generator (`Funded_PhD_Leads_Tracker` and `Cold_Email_Drafts`).
- [`web_ui/index.html`](index.html) — Responsive single-page frontend UI.
- [`web_ui/Dockerfile.web`](Dockerfile.web) & [`docker-compose.web.yml`](../docker-compose.web.yml) — Containerized multi-user deployment configuration.

---

## Responsible Use & Disclaimer

- This project is for **personal academic research and PhD/job discovery**.
- Respect LinkedIn's rate limits and terms of service: avoid rapid automated bursts (`linkedin-mcp-server` enforces sequential per-profile tool execution).
- This tool is not affiliated with LinkedIn Corporation or Microsoft.

---

## License

Licensed under the **Apache License 2.0**. See [`LICENSE`](../LICENSE) for details.
