"""Interactive in-browser LinkedIn login stream over WebSocket using Patchright."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
from typing import Any

from patchright.async_api import Page, async_playwright
from starlette.websockets import WebSocket, WebSocketDisconnect

from linkedin_mcp_server.bootstrap import configure_browser_environment
from linkedin_mcp_server.profile_claim import ensure_profile_claim
from web_ui.user_sessions import user_profile_dir, worker_manager

logger = logging.getLogger(__name__)

VIEWPORT_WIDTH = 920
VIEWPORT_HEIGHT = 640

LOGGED_IN_PATHS = ("/feed", "/mynetwork", "/jobs", "/messaging", "/in/", "/notifications")


def _is_logged_in_url(url: str) -> bool:
    low = url.lower()
    if "linkedin.com" not in low:
        return False
    if any(b in low for b in ("/login", "/signup", "/checkpoint", "/uas/")):
        return False
    return any(p in low for p in LOGGED_IN_PATHS)


async def handle_linkedin_login_ws(websocket: WebSocket, user_id: str) -> None:
    """Stream an isolated headless Chromium LinkedIn login page inside the browser modal."""
    await websocket.accept()

    # Ensure no background MCP worker is holding this user's profile lock
    await worker_manager.stop_worker(user_id)

    pdir = user_profile_dir(user_id)
    auth_root = pdir.parent
    ensure_profile_claim(pdir)
    configure_browser_environment()

    await websocket.send_json(
        {"type": "status", "message": "Starting isolated browser session..."}
    )

    pw = await async_playwright().start()
    context = None
    try:
        context = await pw.chromium.launch_persistent_context(
            str(pdir),
            channel="chromium",
            headless=True,
            viewport={"width": VIEWPORT_WIDTH, "height": VIEWPORT_HEIGHT},
            args=["--disable-blink-features=AutomationControlled"],
        )
        main_page: Page = (
            context.pages[0] if context.pages else await context.new_page()
        )
        active_page: Page = main_page

        def on_new_page(popup: Page) -> None:
            nonlocal active_page
            active_page = popup

            def on_popup_close(_: Any) -> None:
                nonlocal active_page
                if active_page is popup:
                    active_page = main_page

            popup.on("close", on_popup_close)

        context.on("page", on_new_page)

        await main_page.goto("https://www.linkedin.com/login/", wait_until="domcontentloaded")
        await websocket.send_json(
            {
                "type": "status",
                "message": "Sign in using Email/Password or Continue with Google below.",
            }
        )

        stop_event = asyncio.Event()

        async def stream_frames() -> None:
            while not stop_event.is_set():
                try:
                    page = active_page if not active_page.is_closed() else main_page
                    png_or_jpg = await page.screenshot(type="jpeg", quality=75)
                    b64 = base64.b64encode(png_or_jpg).decode("ascii")
                    await websocket.send_json(
                        {"type": "frame", "data": b64, "url": page.url}
                    )
                except Exception:
                    pass
                await asyncio.sleep(0.18)

        async def check_login_loop() -> None:
            while not stop_event.is_set():
                try:
                    cookies = await context.cookies(["https://www.linkedin.com"])
                    has_li_at = any(c.get("name") == "li_at" and c.get("value") for c in cookies)
                    if has_li_at and _is_logged_in_url(main_page.url):
                        # Persist portable cookies + storage state for this user
                        (auth_root / "cookies.json").write_text(
                            json.dumps(cookies, indent=2), encoding="utf-8"
                        )
                        await context.storage_state(
                            path=str(auth_root / "storage-state.json")
                        )
                        await websocket.send_json(
                            {
                                "type": "connected",
                                "message": "LinkedIn session verified and saved!",
                            }
                        )
                        stop_event.set()
                        return
                except Exception:
                    pass
                await asyncio.sleep(1.2)

        async def receive_inputs() -> None:
            try:
                while not stop_event.is_set():
                    msg = await websocket.receive_json()
                    page = active_page if not active_page.is_closed() else main_page
                    kind = msg.get("type")
                    if kind == "click":
                        x = float(msg.get("x", 0))
                        y = float(msg.get("y", 0))
                        await page.mouse.click(x, y)
                    elif kind == "wheel":
                        dx = float(msg.get("dx", 0))
                        dy = float(msg.get("dy", 0))
                        await page.mouse.wheel(dx, dy)
                    elif kind == "type":
                        text = str(msg.get("text", ""))
                        if text:
                            await page.keyboard.insert_text(text)
                    elif kind == "key":
                        key = str(msg.get("key", ""))
                        if key:
                            await page.keyboard.press(key)
            except WebSocketDisconnect:
                stop_event.set()
            except Exception:
                stop_event.set()

        tasks = [
            asyncio.create_task(stream_frames()),
            asyncio.create_task(check_login_loop()),
            asyncio.create_task(receive_inputs()),
        ]
        await stop_event.wait()
        for t in tasks:
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t
    except Exception as exc:
        with contextlib.suppress(Exception):
            await websocket.send_json({"type": "error", "message": str(exc)})
    finally:
        if context is not None:
            with contextlib.suppress(Exception):
                await context.close()
        with contextlib.suppress(Exception):
            await pw.stop()
        with contextlib.suppress(Exception):
            await websocket.close()
