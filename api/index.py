"""Vercel serverless status endpoint.

Vercel Functions are short-lived and cannot keep a long-running Telegram
polling process, Tor circuits, ffmpeg workers or a persistent queue alive.
Use Render, Railway, a VPS or Docker for the actual bot; this endpoint only
gives Vercel a valid health/status page.
"""

import json
import os
import time

_STARTED_AT = int(time.time())


def app(environ, start_response):
    path = (environ.get("PATH_INFO") or "/").rstrip("/") or "/"
    if path in ("/", "/health", "/healthz", "/status"):
        payload = {
            "ok": True,
            "service": "harman-tg-bot",
            "status": "vercel-serverless",
            "started_at": _STARTED_AT,
            "transport_configured": bool(
                os.environ.get("API_ID")
                and os.environ.get("API_HASH")
                and (os.environ.get("BOT_TOKEN") or os.environ.get("TELEGRAM_BOT_TOKEN"))
            ),
            "message": (
                "Vercel serverless par long-running Telegram bot nahi chal sakta. "
                "Bot deploy karne ke liye Render, Railway, Docker ya VPS use karo "
                "(render.yaml / railway.json / Dockerfile repo me hain)."
            ),
        }
        status = "200 OK"
    else:
        payload = {"ok": False, "error": "not found"}
        status = "404 Not Found"
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    start_response(
        status,
        [
            ("Content-Type", "application/json; charset=utf-8"),
            ("Content-Length", str(len(body))),
            ("Cache-Control", "no-store"),
        ],
    )
    return [body]
