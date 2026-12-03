"""Starlette web server providing the Multi-User Academic Lead-Generation UI."""

from __future__ import annotations

import asyncio
import contextlib
import os
from collections.abc import AsyncIterator
import uuid
from pathlib import Path
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.routing import Route

from web_ui.excel_export import build_leads_workbook
from web_ui.mcp_client import run_lead_search
from web_ui.user_sessions import (
    has_saved_linkedin_session,
    sign_cookie_value,
    user_id_for_email,
    verify_cookie_value,
    worker_manager,
)

INDEX_PATH = Path(__file__).parent / "index.html"
COOKIE_NAME = "academic_lead_uid"

# In-memory job store scoped by user_id
JOBS: dict[str, dict[str, Any]] = {}


def _current_user(request: Request) -> dict[str, str] | None:
    return verify_cookie_value(request.cookies.get(COOKIE_NAME))


@contextlib.asynccontextmanager
async def lifespan(app: Starlette) -> AsyncIterator[None]:
    reaper_task = asyncio.create_task(worker_manager.reap_idle_workers())
    try:
        yield
    finally:
        reaper_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await reaper_task


async def homepage(request: Request) -> HTMLResponse:
    return HTMLResponse(INDEX_PATH.read_text(encoding="utf-8"))


async def api_auth_me(request: Request) -> JSONResponse:
    user = _current_user(request)
    if not user:
        return JSONResponse({"authenticated": False, "user": None, "linkedin": {"stored": False}})
    li = has_saved_linkedin_session(user["user_id"])
    return JSONResponse({"authenticated": True, "user": user, "linkedin": li})


async def api_auth_login(request: Request) -> JSONResponse:
    payload = await request.json()
    email = str(payload.get("email", "")).strip().lower()
    name = str(payload.get("name", "")).strip() or email.split("@")[0]
    if not email or "@" not in email:
        return JSONResponse({"error": "Please enter a valid email address."}, status_code=400)

    user_id = user_id_for_email(email)
    user_data = {"user_id": user_id, "email": email, "name": name}
    cookie_val = sign_cookie_value(user_data)
    li = has_saved_linkedin_session(user_id)

    resp = JSONResponse({"authenticated": True, "user": user_data, "linkedin": li})
    resp.set_cookie(
        key=COOKIE_NAME,
        value=cookie_val,
        httponly=True,
        samesite="lax",
        max_age=60 * 60 * 24 * 30,
    )
    return resp


async def api_auth_logout(request: Request) -> JSONResponse:
    resp = JSONResponse({"authenticated": False})
    resp.delete_cookie(COOKIE_NAME)
    return resp


async def api_status(request: Request) -> JSONResponse:
    user = _current_user(request)
    if not user:
        return JSONResponse(
            {
                "authenticated": False,
                "mcp_connected": False,
                "linkedin": {"stored": False, "profile": False, "cookies": False},
            }
        )
    li = has_saved_linkedin_session(user["user_id"])
    return JSONResponse(
        {
            "authenticated": True,
            "user": user,
            "mcp_connected": li["stored"],
            "linkedin": li,
        }
    )


async def api_linkedin_connect(request: Request) -> JSONResponse:
    user = _current_user(request)
    if not user:
        return JSONResponse({"error": "Please sign in to your workspace first."}, status_code=401)
    result = await worker_manager.start_linkedin_login(user["user_id"])
    status_code = 500 if result.get("status") == "login_failed" else 200
    return JSONResponse(result, status_code=status_code)


async def api_linkedin_disconnect(request: Request) -> JSONResponse:
    user = _current_user(request)
    if not user:
        return JSONResponse({"error": "Not signed in."}, status_code=401)
    await worker_manager.disconnect_linkedin(user["user_id"])
    return JSONResponse({"disconnected": True, "linkedin": {"stored": False}})


async def _execute_job(
    job_id: str,
    user_id: str,
    fields: list[str],
    countries: list[str],
    time_range: str,
    linkedin_only: bool,
) -> None:
    job = JOBS[job_id]

    def on_progress(msg: str) -> None:
        job["logs"].append(msg)

    try:
        li = has_saved_linkedin_session(user_id)
        mcp_url = "http://127.0.0.1:0/mcp"
        if li["stored"]:
            on_progress("Starting your isolated LinkedIn MCP worker...")
            mcp_url = await worker_manager.get_or_start_worker(user_id)
        else:
            on_progress("No LinkedIn session connected for this user; running Web/OpenAlex search only.")

        leads, _ = await run_lead_search(
            fields=fields,
            countries=countries,
            time_range=time_range,
            linkedin_only=linkedin_only and li["stored"],
            progress_cb=on_progress,
            mcp_url=mcp_url,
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
    user = _current_user(request)
    if not user:
        return JSONResponse(
            {"error": "Please sign in to your workspace first.", "code": "workspace_auth_required"},
            status_code=401,
        )

    payload = await request.json()
    fields = [str(f).strip() for f in payload.get("fields", []) if str(f).strip()]
    countries = [str(c).strip() for c in payload.get("countries", []) if str(c).strip()]
    time_range = str(payload.get("time_range", "30d")).strip()
    linkedin_only = bool(payload.get("linkedin_only", False))

    if not fields:
        return JSONResponse({"error": "Please enter at least one research field."}, status_code=400)
    if not countries:
        return JSONResponse({"error": "Please enter at least one country."}, status_code=400)

    li = has_saved_linkedin_session(user["user_id"])
    if linkedin_only and not li["stored"]:
        return JSONResponse(
            {
                "error": "Your LinkedIn account is not connected yet. Connect LinkedIn (Email / Google) first.",
                "code": "linkedin_login_required",
            },
            status_code=401,
        )

    job_id = str(uuid.uuid4())
    JOBS[job_id] = {
        "job_id": job_id,
        "user_id": user["user_id"],
        "status": "running",
        "logs": [
            f"Workspace [{user['email']}]: starting search for {len(fields)} field(s) across {len(countries)} country/countries..."
        ],
        "leads": [],
        "xlsx_bytes": None,
        "error": None,
    }
    asyncio.create_task(
        _execute_job(job_id, user["user_id"], fields, countries, time_range, linkedin_only)
    )
    return JSONResponse({"job_id": job_id, "status": "running"})


async def api_job_status(request: Request) -> JSONResponse:
    user = _current_user(request)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401)
    job_id = request.path_params["job_id"]
    job = JOBS.get(job_id)
    if not job or job.get("user_id") != user["user_id"]:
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
    user = _current_user(request)
    if not user:
        return JSONResponse({"error": "Unauthorized"}, status_code=401)
    job_id = request.path_params["job_id"]
    job = JOBS.get(job_id)
    if not job or job.get("user_id") != user["user_id"] or not job.get("xlsx_bytes"):
        return JSONResponse({"error": "Excel file not ready or job not found"}, status_code=404)
    return Response(
        content=job["xlsx_bytes"],
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={
            "Content-Disposition": 'attachment; filename="Funded_Clinical_AI_PhD_Leads.xlsx"'
        },
    )


app = Starlette(
    lifespan=lifespan,
    routes=[
        Route("/", homepage, methods=["GET"]),
        Route("/api/auth/me", api_auth_me, methods=["GET"]),
        Route("/api/auth/login", api_auth_login, methods=["POST"]),
        Route("/api/auth/logout", api_auth_logout, methods=["POST"]),
        Route("/api/status", api_status, methods=["GET"]),
        Route("/api/linkedin/connect", api_linkedin_connect, methods=["POST"]),
        Route("/api/linkedin/disconnect", api_linkedin_disconnect, methods=["POST"]),
        Route("/api/search", api_search, methods=["POST"]),
        Route("/api/jobs/{job_id}", api_job_status, methods=["GET"]),
        Route("/api/download/{job_id}", api_download, methods=["GET"]),
    ],
)


def main() -> None:
    host = os.environ.get("WEB_UI_HOST", "127.0.0.1")
    port = int(os.environ.get("WEB_UI_PORT", "8080"))
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()
