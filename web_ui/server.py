"""Starlette web server providing the Academic Lead-Generation UI over LinkedIn MCP."""

from __future__ import annotations

import asyncio
import os
import uuid
from pathlib import Path
from typing import Any

import httpx2 as httpx
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.routing import Route

from web_ui.excel_export import build_leads_workbook
from web_ui.mcp_client import DEFAULT_MCP_URL, LinkedInMCPClient, run_lead_search

INDEX_PATH = Path(__file__).parent / "index.html"

# In-memory job store for active/completed searches
JOBS: dict[str, dict[str, Any]] = {}


async def homepage(request: Request) -> HTMLResponse:
    return HTMLResponse(INDEX_PATH.read_text(encoding="utf-8"))


async def api_status(request: Request) -> JSONResponse:
    mcp_client = LinkedInMCPClient()
    try:
        async with httpx.AsyncClient() as client:
            status = await mcp_client.call_tool(client, "get_session_status", {})
        return JSONResponse(
            {
                "mcp_connected": True,
                "mcp_url": DEFAULT_MCP_URL,
                "session": status,
            }
        )
    except Exception as exc:
        return JSONResponse(
            {
                "mcp_connected": False,
                "mcp_url": DEFAULT_MCP_URL,
                "error": str(exc),
            }
        )


async def _execute_job(
    job_id: str,
    fields: list[str],
    countries: list[str],
    time_range: str,
    linkedin_only: bool,
) -> None:
    job = JOBS[job_id]

    def on_progress(msg: str) -> None:
        job["logs"].append(msg)

    try:
        leads, _ = await run_lead_search(
            fields=fields,
            countries=countries,
            time_range=time_range,
            linkedin_only=linkedin_only,
            progress_cb=on_progress,
        )
        xlsx_bytes = build_leads_workbook(leads)
        job["leads"] = leads
        job["xlsx_bytes"] = xlsx_bytes
        job["status"] = "completed"
    except Exception as exc:
        job["logs"].append(f"Error: {exc}")
        job["status"] = "failed"
        job["error"] = str(exc)


async def api_search(request: Request) -> JSONResponse:
    payload = await request.json()
    fields = [str(f).strip() for f in payload.get("fields", []) if str(f).strip()]
    countries = [str(c).strip() for c in payload.get("countries", []) if str(c).strip()]
    time_range = str(payload.get("time_range", "30d")).strip()
    linkedin_only = bool(payload.get("linkedin_only", False))

    if not fields:
        return JSONResponse({"error": "Please enter at least one research field."}, status_code=400)
    if not countries:
        return JSONResponse({"error": "Please enter at least one country."}, status_code=400)

    job_id = str(uuid.uuid4())
    JOBS[job_id] = {
        "job_id": job_id,
        "status": "running",
        "logs": [
            f"Initialized search for {len(fields)} field(s) across {len(countries)} country/countries..."
        ],
        "leads": [],
        "xlsx_bytes": None,
        "error": None,
    }
    asyncio.create_task(
        _execute_job(job_id, fields, countries, time_range, linkedin_only)
    )
    return JSONResponse({"job_id": job_id, "status": "running"})


async def api_job_status(request: Request) -> JSONResponse:
    job_id = request.path_params["job_id"]
    job = JOBS.get(job_id)
    if not job:
        return JSONResponse({"error": "Job not found"}, status_code=404)
    return JSONResponse(
        {
            "job_id": job["job_id"],
            "status": job["status"],
            "logs": job["logs"],
            "leads": job["leads"],
            "lead_count": len(job["leads"]),
            "has_excel": job["xlsx_bytes"] is not None,
            "error": job["error"],
        }
    )


async def api_download(request: Request) -> Response:
    job_id = request.path_params["job_id"]
    job = JOBS.get(job_id)
    if not job or not job.get("xlsx_bytes"):
        return JSONResponse({"error": "Excel file not ready or job not found"}, status_code=404)
    return Response(
        content=job["xlsx_bytes"],
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={
            "Content-Disposition": 'attachment; filename="Funded_Clinical_AI_PhD_Leads.xlsx"'
        },
    )


app = Starlette(
    routes=[
        Route("/", homepage, methods=["GET"]),
        Route("/api/status", api_status, methods=["GET"]),
        Route("/api/search", api_search, methods=["POST"]),
        Route("/api/jobs/{job_id}", api_job_status, methods=["GET"]),
        Route("/api/download/{job_id}", api_download, methods=["GET"]),
    ]
)


def main() -> None:
    host = os.environ.get("WEB_UI_HOST", "127.0.0.1")
    port = int(os.environ.get("WEB_UI_PORT", "8080"))
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()
