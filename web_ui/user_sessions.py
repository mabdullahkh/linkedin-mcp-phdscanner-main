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


DEFAULT_MAC_CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"


def _apply_browser_env(env: dict[str, str], pdir: Path) -> None:
    env["AUTO_IMPORT_FROM_BROWSER"] = "false"
    env["USER_DATA_DIR"] = str(pdir)
    if not env.get("CHROME_PATH") and Path(DEFAULT_MAC_CHROME).exists():
        env["CHROME_PATH"] = DEFAULT_MAC_CHROME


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


@dataclass
class UserLoginSession:
    user_id: str
    login_proc: asyncio.subprocess.Process
    ws_port: int | None = None
    aux_procs: list[asyncio.subprocess.Process] = field(default_factory=list)


class UserWorkerManager:
    """Manages isolated per-user linkedin_mcp_server workers and login flows."""

    def __init__(self) -> None:
        self._workers: dict[str, UserWorker] = {}
        self._login_sessions: dict[str, UserLoginSession] = {}
        self._next_display = 100
        self._lock = asyncio.Lock()

    def get_login_ws_port(self, user_id: str) -> int | None:
        sess = self._login_sessions.get(user_id)
        if sess and sess.login_proc.returncode is None:
            return sess.ws_port
        return None

    async def _cleanup_login_session(self, user_id: str) -> None:
        sess = self._login_sessions.pop(user_id, None)
        if not sess:
            return
        for proc in [sess.login_proc, *sess.aux_procs]:
            if proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=3.0)
                except asyncio.TimeoutError:
                    proc.kill()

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
            _apply_browser_env(env, pdir)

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

            existing = self._login_sessions.get(user_id)
            if existing and existing.login_proc.returncode is None:
                return {
                    "status": "login_in_progress",
                    "mode": "novnc" if USE_LOGIN_VIEWER else "desktop_browser",
                    "viewer_url": (
                        "/novnc/login.html?path=novnc/websockify&autoconnect=1&resize=scale"
                        if USE_LOGIN_VIEWER
                        else None
                    ),
                    "message": "A LinkedIn login window is already open for your workspace. Complete sign-in (Email, Google, or 2FA) in the browser.",
                }
            await self._cleanup_login_session(user_id)

            pdir = user_profile_dir(user_id)
            env = os.environ.copy()
            _apply_browser_env(env, pdir)

            aux_procs: list[asyncio.subprocess.Process] = []
            ws_port: int | None = None

            if USE_LOGIN_VIEWER:
                disp_num = self._next_display
                self._next_display = 100 if self._next_display >= 199 else self._next_display + 1
                disp = f":{disp_num}"
                vnc_port = _find_free_port()
                ws_port = _find_free_port()

                xvfb = await asyncio.create_subprocess_exec(
                    "Xvfb", disp, "-screen", "0", "1280x800x24",
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                aux_procs.append(xvfb)
                await asyncio.sleep(0.4)

                ob_env = env.copy()
                ob_env["DISPLAY"] = disp
                openbox = await asyncio.create_subprocess_exec(
                    "openbox",
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                    env=ob_env,
                )
                aux_procs.append(openbox)

                x11vnc = await asyncio.create_subprocess_exec(
                    "x11vnc", "-display", disp, "-rfbport", str(vnc_port),
                    "-localhost", "-nopw", "-forever", "-shared",
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                aux_procs.append(x11vnc)

                websockify = await asyncio.create_subprocess_exec(
                    "websockify", "--web", "/usr/share/novnc",
                    f"127.0.0.1:{ws_port}", f"127.0.0.1:{vnc_port}",
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                aux_procs.append(websockify)
                env["DISPLAY"] = disp
                env["HEADLESS"] = "false"

            args = [
                sys.executable,
                "-m",
                "linkedin_mcp_server",
                "--no-daemon",
                "--no-auto-import",
                "--claim-profile-root",
                "--user-data-dir",
                str(pdir),
                "--login",
            ]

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
            self._login_sessions[user_id] = UserLoginSession(
                user_id=user_id,
                login_proc=proc,
                ws_port=ws_port,
                aux_procs=aux_procs,
            )

            # Verify the login process did not exit immediately with an error
            await asyncio.sleep(1.5)
            if proc.returncode is not None:
                await self._cleanup_login_session(user_id)
                err_tail = log_path.read_text(encoding="utf-8", errors="replace")[-600:]
                return {
                    "status": "login_failed",
                    "error": err_tail or f"Login process exited with code {proc.returncode}",
                    "message": f"Failed to launch LinkedIn login window (exit {proc.returncode}).",
                }

            return {
                "status": "login_started",
                "mode": "novnc" if USE_LOGIN_VIEWER else "desktop_browser",
                "viewer_url": (
                    "/novnc/login.html?path=novnc/websockify&autoconnect=1&resize=scale"
                    if USE_LOGIN_VIEWER
                    else None
                ),
                "message": "LinkedIn login window launched for your workspace. Sign in using Email or Continue with Google.",
            }

    async def disconnect_linkedin(self, user_id: str) -> None:
        """Stop user's worker/login and clear their saved LinkedIn session."""
        async with self._lock:
            worker = self._workers.pop(user_id, None)
            if worker and worker.process.returncode is None:
                worker.process.terminate()
                try:
                    await asyncio.wait_for(worker.process.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    worker.process.kill()
            await self._cleanup_login_session(user_id)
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
