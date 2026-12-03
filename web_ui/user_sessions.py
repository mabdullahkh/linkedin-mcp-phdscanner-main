"""Per-user workspace isolation and on-demand LinkedIn MCP worker management."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import secrets
import shutil
import socket
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx2 as httpx

DATA_ROOT = Path(
    os.environ.get(
        "WEB_UI_DATA_DIR",
        str(Path(__file__).resolve().parent.parent / "web_ui_data"),
    )
).resolve()

WORKER_IDLE_SECONDS = float(os.environ.get("WEB_UI_WORKER_IDLE_SECONDS", "600"))
USE_LOGIN_VIEWER = os.environ.get("WEB_UI_USE_LOGIN_VIEWER", "false").lower() in (
    "1",
    "true",
    "yes",
)


def _get_secret() -> bytes:
    env_secret = os.environ.get("WEB_UI_SECRET")
    if env_secret:
        return env_secret.encode("utf-8")
    DATA_ROOT.mkdir(parents=True, exist_ok=True)
    secret_file = DATA_ROOT / ".session_secret"
    if secret_file.exists():
        return secret_file.read_text(encoding="utf-8").strip().encode("utf-8")
    generated = secrets.token_hex(32)
    secret_file.write_text(generated, encoding="utf-8")
    os.chmod(secret_file, 0o600)
    return generated.encode("utf-8")


def sign_cookie_value(payload: dict[str, str]) -> str:
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    sig = hmac.new(_get_secret(), raw.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{raw}|{sig}"


def verify_cookie_value(cookie_val: str | None) -> dict[str, str] | None:
    if not cookie_val or "|" not in cookie_val:
        return None
    raw, sig = cookie_val.rsplit("|", 1)
    expected = hmac.new(_get_secret(), raw.encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        return None
    try:
        data = json.loads(raw)
        if isinstance(data, dict) and "user_id" in data:
            return {str(k): str(v) for k, v in data.items()}
    except json.JSONDecodeError:
        return None
    return None


def user_id_for_email(email: str) -> str:
    norm = email.strip().lower()
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:20]


def user_profile_dir(user_id: str) -> Path:
    safe_id = "".join(c for c in user_id if c.isalnum() or c in ("-", "_"))[:32]
    if not safe_id:
        raise ValueError("Invalid user_id")
    auth_root = DATA_ROOT / "users" / safe_id
    auth_root.mkdir(parents=True, exist_ok=True)
    return auth_root / "profile"


def has_saved_linkedin_session(user_id: str) -> dict[str, bool]:
    """Check whether this user's isolated profile has stored LinkedIn cookies/profile."""
    pdir = user_profile_dir(user_id)
    auth_root = pdir.parent
    cookies_file = auth_root / "cookies.json"
    source_state = auth_root / "source-state.json"
    profile_nonempty = pdir.exists() and any(pdir.iterdir())
    cookies_ok = cookies_file.exists() or source_state.exists()
    return {
        "stored": bool(cookies_ok or profile_nonempty),
        "profile": bool(profile_nonempty),
        "cookies": bool(cookies_ok),
    }


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@dataclass
class UserWorker:
    user_id: str
    port: int
    mcp_url: str
    process: asyncio.subprocess.Process
    last_active: float = field(default_factory=time.monotonic)


class UserWorkerManager:
    """Manages isolated per-user linkedin_mcp_server workers and login flows."""

    def __init__(self) -> None:
        self._workers: dict[str, UserWorker] = {}
        self._login_procs: dict[str, asyncio.subprocess.Process] = {}
        self._lock = asyncio.Lock()

    async def get_or_start_worker(self, user_id: str) -> str:
        """Return the MCP URL for this user's dedicated linkedin_mcp_server."""
        async with self._lock:
            existing = self._workers.get(user_id)
            if existing and existing.process.returncode is None:
                existing.last_active = time.monotonic()
                return existing.mcp_url

            port = _find_free_port()
            pdir = user_profile_dir(user_id)
            env = os.environ.copy()
            # Never import host machine browser cookies in multi-user mode!
            env["AUTO_IMPORT_FROM_BROWSER"] = "false"
            env["USER_DATA_DIR"] = str(pdir)

            wlog_path = pdir.parent / "worker.log"
            wlog_file = open(wlog_path, "w", encoding="utf-8")
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "linkedin_mcp_server",
                "--no-daemon",
                "--no-auto-import",
                "--claim-profile-root",
                "--transport",
                "streamable-http",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--user-data-dir",
                str(pdir),
                stdin=asyncio.subprocess.DEVNULL,
                stdout=wlog_file,
                stderr=asyncio.subprocess.STDOUT,
                env=env,
            )
            wlog_file.close()
            mcp_url = f"http://127.0.0.1:{port}/mcp"
            worker = UserWorker(
                user_id=user_id, port=port, mcp_url=mcp_url, process=proc
            )
            self._workers[user_id] = worker

        # Wait until the HTTP server accepts connections
        deadline = time.monotonic() + 25.0
        async with httpx.AsyncClient() as client:
            while time.monotonic() < deadline:
                if proc.returncode is not None:
                    raise RuntimeError(
                        f"User MCP worker exited early (code {proc.returncode})"
                    )
                try:
                    resp = await client.post(
                        mcp_url,
                        json={
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "initialize",
                            "params": {
                                "protocolVersion": "2025-03-26",
                                "capabilities": {},
                                "clientInfo": {"name": "probe", "version": "1.0"},
                            },
                        },
                        headers={
                            "Content-Type": "application/json",
                            "Accept": "application/json, text/event-stream",
                        },
                        timeout=2.0,
                    )
                    if resp.status_code in (200, 202, 400):
                        return mcp_url
                except Exception:
                    pass
                await asyncio.sleep(0.4)
        raise TimeoutError("Timed out waiting for user's LinkedIn MCP worker to start")

    async def stop_worker(self, user_id: str) -> None:
        """Terminate an active worker for this user without deleting their saved session."""
        async with self._lock:
            worker = self._workers.pop(user_id, None)
            if worker and worker.process.returncode is None:
                worker.process.terminate()
                try:
                    await asyncio.wait_for(worker.process.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    worker.process.kill()

    async def start_linkedin_login(self, user_id: str) -> dict[str, Any]:
        """Start an isolated Chromium login session for this specific user."""
        async with self._lock:
            # Stop any idle worker holding the profile lock before launching --login
            worker = self._workers.pop(user_id, None)
            if worker and worker.process.returncode is None:
                worker.process.terminate()
                try:
                    await asyncio.wait_for(worker.process.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    worker.process.kill()

            existing_login = self._login_procs.get(user_id)
            if existing_login and existing_login.returncode is None:
                return {
                    "status": "login_in_progress",
                    "mode": "novnc" if USE_LOGIN_VIEWER else "desktop_browser",
                    "viewer_url": "/novnc/login.html" if USE_LOGIN_VIEWER else None,
                    "message": "A LinkedIn login window is already open for your workspace. Complete sign-in (Email, Google, or 2FA) in the browser.",
                }

            pdir = user_profile_dir(user_id)
            env = os.environ.copy()
            env["USER_DATA_DIR"] = str(pdir)

            # 1. In local desktop mode, first try importing an existing session from a local browser
            if not USE_LOGIN_VIEWER:
                import_log = pdir.parent / "import.log"
                with open(import_log, "w", encoding="utf-8") as ilog:
                    import_proc = await asyncio.create_subprocess_exec(
                        sys.executable,
                        "-m",
                        "linkedin_mcp_server",
                        "--no-daemon",
                        "--claim-profile-root",
                        "--user-data-dir",
                        str(pdir),
                        "--import-from-browser",
                        "auto",
                        stdin=asyncio.subprocess.DEVNULL,
                        stdout=ilog,
                        stderr=asyncio.subprocess.STDOUT,
                        env=env,
                    )
                try:
                    await asyncio.wait_for(import_proc.wait(), timeout=20.0)
                except asyncio.TimeoutError:
                    import_proc.kill()
                    await import_proc.wait()

                if import_proc.returncode == 0 and has_saved_linkedin_session(user_id)["stored"]:
                    return {
                        "status": "imported",
                        "mode": "browser_import",
                        "message": "Imported your already-logged-in LinkedIn session from your browser!",
                    }

            # 2. Fallback: open the popup Chromium login window (or noVNC viewer in cloud mode)
            env["AUTO_IMPORT_FROM_BROWSER"] = "false"
            args = [
                sys.executable,
                "-m",
                "linkedin_mcp_server",
                "--no-daemon",
                "--no-auto-import",
                "--claim-profile-root",
                "--user-data-dir",
                str(pdir),
            ]
            if USE_LOGIN_VIEWER:
                args.append("--login-viewer")
            else:
                args.append("--login")

            log_path = pdir.parent / "login.log"
            log_file = open(log_path, "w", encoding="utf-8")
            proc = await asyncio.create_subprocess_exec(
                *args,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=log_file,
                stderr=asyncio.subprocess.STDOUT,
                env=env,
            )
            log_file.close()
            self._login_procs[user_id] = proc

            # Verify the login process did not exit immediately with an error
            await asyncio.sleep(1.5)
            if proc.returncode is not None:
                self._login_procs.pop(user_id, None)
                err_tail = log_path.read_text(encoding="utf-8", errors="replace")[-600:]
                return {
                    "status": "login_failed",
                    "error": err_tail or f"Login process exited with code {proc.returncode}",
                    "message": f"Failed to launch LinkedIn login window (exit {proc.returncode}).",
                }

            return {
                "status": "login_started",
                "mode": "novnc" if USE_LOGIN_VIEWER else "desktop_browser",
                "viewer_url": "/novnc/login.html" if USE_LOGIN_VIEWER else None,
                "message": "LinkedIn login window launched for your workspace. Sign in using Email or Continue with Google, then click Check Connection.",
            }

    async def disconnect_linkedin(self, user_id: str) -> None:
        """Stop user's worker/login and clear their saved LinkedIn session."""
        async with self._lock:
            for pool in (self._workers, self._login_procs):
                entry = pool.pop(user_id, None)
                proc = entry.process if isinstance(entry, UserWorker) else entry
                if proc and proc.returncode is None:
                    proc.terminate()
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=5.0)
                    except asyncio.TimeoutError:
                        proc.kill()
            pdir = user_profile_dir(user_id)
            auth_root = pdir.parent
            if auth_root.exists():
                shutil.rmtree(auth_root, ignore_errors=True)

    async def reap_idle_workers(self) -> None:
        """Background loop that terminates idle user MCP workers to free RAM."""
        while True:
            await asyncio.sleep(60)
            now = time.monotonic()
            async with self._lock:
                stale = [
                    uid
                    for uid, w in self._workers.items()
                    if now - w.last_active > WORKER_IDLE_SECONDS
                    or w.process.returncode is not None
                ]
                for uid in stale:
                    w = self._workers.pop(uid)
                    if w.process.returncode is None:
                        w.process.terminate()


worker_manager = UserWorkerManager()
