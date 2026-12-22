#!/usr/bin/env python3
"""
Harman Dubber Pro — Telegram Bot
================================
Same working dubbing pipeline as the Harman Dubber Pro app, wrapped in a
Telegram bot with:

  • Persistent multi-job queue (SQLite) + configurable worker threads (lanes)
  • Per-user customization (language, voice, ASR, engine, separation, parts,
    parallel parts, video mode, output quality, watermark cleaner, delivery,
    translation prompt, custom watermark box, ...)
  • Live progress messages edited in place, file delivery to Telegram
  • Guest unlimited mode with bundled/system Tor rotation + ffmpeg/ffprobe
  • Auto-installs tor / ffmpeg (pkg/apt) and telethon (pip) if missing
  • Telethon MTProto transport (API_ID + API_HASH + BOT_TOKEN) for ~2 GB
    uploads/downloads; falls back to Bot API HTTP if creds are absent

Run:
    python harman_tg_bot.py --threads 2
Credentials are read from .env / env: API_ID, API_HASH, BOT_TOKEN,
TELEGRAM_BOT_TOKEN, or token.txt.
"""
from __future__ import annotations

import argparse
import asyncio
import copy
import html
import json
import logging
import math
import os
import queue
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Optional

try:
    import requests
except Exception as exc:  # pragma: no cover
    print("ERROR: 'requests' module chahiye. Install karo: pip install requests pysocks")
    raise SystemExit(1) from exc

def _load_dotenv() -> None:
    """Load KEY=VALUE pairs from .env next to this script without overriding env."""
    env_file = Path(__file__).resolve().with_name(".env")
    if not env_file.is_file():
        return
    try:
        for raw in env_file.read_text("utf-8", errors="replace").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value
    except Exception:
        pass


_load_dotenv()


# --------------------------------------------------------------------------- #
# Configuration / option catalogs
# --------------------------------------------------------------------------- #
BOT_VERSION = "2.0"
MAX_THREADS = max(1, min(12, int(os.environ.get("BOT_MAX_THREADS", "8") or 8)))
PENDING_TTL = 600.0

DEFAULT_PROMPT = (
    "Natural conversational anime dubbing; preserve character names, "
    "honorifics, and attack names accurately."
)

SOURCE_LANGS = [
    ("auto", "Auto Detect"),
    ("ja-JP", "Japanese (ja-JP)"),
    ("en-US", "English (en-US)"),
    ("zh-CN", "Chinese (zh-CN)"),
    ("ko", "Korean (ko)"),
]
TARGET_LANGS = [
    ("hi-IN", "Hindi (hi-IN)"),
    ("en-US", "English (en-US)"),
    ("ta-IN", "Tamil (ta-IN)"),
    ("te-IN", "Telugu (te-IN)"),
    ("bn-IN", "Bengali (bn-IN)"),
    ("ur-PK", "Urdu (ur-PK)"),
]
VOICE_STYLES = [
    ("consistent", "Consistent Character Clone"),
    ("emotional", "Emotional / Expressive Clone"),
    ("smart", "Smart AI Dubbing"),
]
ASR_MODES = [
    ("pro_video", "Audio + On-Screen Subtitles (best for hardsub anime)"),
    ("pro", "Audio Only — Premium (high accuracy)"),
    ("normal", "Audio Only — Standard (lower cost)"),
]
DUB_VERSIONS = [
    ("v2", "Drama v2 (recommended anime clone)"),
    ("v2.5", "Drama v2.5 (enhanced timing)"),
    ("v3", "Drama v3 (latest multi-speaker)"),
]
SEPARATION_MODES = [
    ("vocals", "Vocals Isolation (best for anime OST/SFX)"),
    ("auto", "Auto Separation"),
]
PARALLEL_PARTS = [1, 2, 3]
CHUNK_MINUTES = [1.0, 2.0, 3.0, 5.0, 10.0]
VIDEO_MODES = [
    ("original", "Original Video + Dubbed Audio (watermark-free, best quality)"),
    ("engine", "Engine Dubbed Video + Watermark Cleaner"),
]
OUTPUT_QUALITIES = [
    ("high", "High (best quality, bigger file)"),
    ("balanced", "Balanced (recommended)"),
    ("small", "Small file"),
    ("tiny", "Tiny file (fastest)"),
]
WATERMARK_MODES = [
    ("smart", "Smart Fill — inpaint (best)"),
    ("blur", "Blur the badge area"),
    ("cover", "Solid black cover box"),
    ("crop", "Crop the watermark strip off"),
]
WATERMARK_POSITIONS = [
    ("br", "Bottom Right (default)"),
    ("bl", "Bottom Left"),
    ("tr", "Top Right"),
    ("tl", "Top Left"),
    ("bc", "Bottom Center"),
    ("custom", "Custom Box"),
]
WATERMARK_SCALES = [0.5, 0.75, 1.0, 1.25, 1.5, 2.0, 2.5]
DELIVERIES = [
    ("video", "Video (streamable, in-chat player)"),
    ("document", "File (original quality, no recompression)"),
]
BOOL_FIELDS = {
    "keep_bgm": ("Keep Anime BGM & SFX", True),
    "dynamic_duration": ("Sync Speech Speed", True),
    "reencode_split": ("Accurate Re-encode Split", False),
    "remove_watermark": ("Remove Watermark Logo", True),
}

DEFAULT_SETTINGS: dict[str, Any] = {
    "source_lang": "auto",
    "target_lang": "hi-IN",
    "voice_style": "consistent",
    "asr_mode": "pro",
    "dubbing_version": "v2",
    "separation_mode": "vocals",
    "chunk_minutes": 3.0,
    "parallel": 2,
    "keep_bgm": True,
    "dynamic_duration": True,
    "reencode_split": False,
    "translation_prompt": DEFAULT_PROMPT,
    "video_mode": "original",
    "remove_watermark": True,
    "watermark_mode": "smart",
    "watermark_pos": "br",
    "watermark_scale": 1.0,
    "wm_x": 74.5,
    "wm_y": 85.5,
    "wm_w": 25.4,
    "wm_h": 14.5,
    "output_quality": "balanced",
    "delivery": "video",
}

OPTION_FIELDS: dict[str, list[tuple[str, str]]] = {
    "source_lang": SOURCE_LANGS,
    "target_lang": TARGET_LANGS,
    "voice_style": VOICE_STYLES,
    "asr_mode": ASR_MODES,
    "dubbing_version": DUB_VERSIONS,
    "separation_mode": SEPARATION_MODES,
    "video_mode": VIDEO_MODES,
    "output_quality": OUTPUT_QUALITIES,
    "watermark_mode": WATERMARK_MODES,
    "watermark_pos": WATERMARK_POSITIONS,
    "delivery": DELIVERIES,
}

SHORT_LABELS: dict[str, dict[Any, str]] = {
    "source_lang": {"auto": "Auto", "ja-JP": "Japanese", "en-US": "English", "zh-CN": "Chinese", "ko": "Korean"},
    "target_lang": {"hi-IN": "Hindi", "en-US": "English", "ta-IN": "Tamil", "te-IN": "Telugu", "bn-IN": "Bengali", "ur-PK": "Urdu"},
    "voice_style": {"consistent": "Consistent", "emotional": "Emotional", "smart": "Smart"},
    "asr_mode": {"pro_video": "Video+Subs", "pro": "Premium", "normal": "Standard"},
    "dubbing_version": {"v2": "v2", "v2.5": "v2.5", "v3": "v3"},
    "separation_mode": {"vocals": "Vocals", "auto": "Auto"},
    "video_mode": {"original": "Original", "engine": "Engine+Cleaner"},
    "output_quality": {"high": "High", "balanced": "Balanced", "small": "Small", "tiny": "Tiny"},
    "watermark_mode": {"smart": "Smart", "blur": "Blur", "cover": "Cover", "crop": "Crop"},
    "watermark_pos": {"br": "Bottom Right", "bl": "Bottom Left", "tr": "Top Right", "tl": "Top Left", "bc": "Bottom Center", "custom": "Custom Box"},
    "delivery": {"video": "Video", "document": "File"},
}
SHORT_LABELS["target_lang"]["hi-IN"] = "Hindi"

FIELD_PAGE = {
    "source_lang": "lang", "target_lang": "lang", "voice_style": "lang", "asr_mode": "lang",
    "dubbing_version": "engine", "separation_mode": "engine", "parallel": "engine",
    "chunk_minutes": "engine", "keep_bgm": "engine", "dynamic_duration": "engine",
    "reencode_split": "engine",
    "video_mode": "video", "remove_watermark": "video", "watermark_mode": "video",
    "watermark_pos": "video", "watermark_scale": "video",
    "delivery": "out", "output_quality": "out", "threads": "out",
}

VIDEO_EXTS = {".mp4", ".mkv", ".mov", ".webm", ".m4v", ".avi", ".flv", ".ts", ".3gp"}
EMPTY_KB = {"inline_keyboard": []}
BOT_COMMANDS = [
    ("start", "Main menu"),
    ("new", "Start a new dub"),
    ("settings", "Customize all options"),
    ("queue", "Queue + running jobs"),
    ("threads", "View/set worker threads"),
    ("cancel", "Cancel a queued job"),
    ("history", "Recent jobs + resend files"),
    ("status", "Engine / ffmpeg / tor status"),
    ("prompt", "Set translation prompt"),
    ("box", "Set custom watermark box"),
    ("help", "Help & limits"),
]

hd = None  # harman_dubber_pro module (loaded after env vars are set)
log = logging.getLogger("harman_tg_bot")


def load_core():
    """Import the shared Harman Dubber Pro core module (after VMEG_DATA_DIR is set)."""
    global hd
    if hd is None:
        import harman_dubber_pro as _hd  # type: ignore
        hd = _hd
    return hd


def esc(value: Any) -> str:
    return html.escape(str(value if value is not None else ""), quote=False)


def clamp_threads(n: Any) -> int:
    try:
        n = int(n)
    except Exception:
        n = 2
    return max(1, min(MAX_THREADS, n))


def fmt_age(ts: Any) -> str:
    try:
        diff = max(0, time.time() - float(ts or 0))
    except Exception:
        return "?"
    if diff < 60:
        return "just now"
    if diff < 3600:
        return f"{int(diff // 60)} min ago"
    if diff < 86400:
        return f"{int(diff // 3600)} hr ago"
    return f"{int(diff // 86400)} d ago"


def fmt_dur(seconds: Any) -> str:
    try:
        sec = max(0, int(round(float(seconds or 0))))
    except Exception:
        return "?"
    if sec < 60:
        return f"{sec}s"
    m, s = divmod(sec, 60)
    if m < 60:
        return f"{m}m {s}s"
    h, m = divmod(m, 60)
    return f"{h}h {m}m"


def progress_bar(pct: float, width: int = 10) -> str:
    pct = max(0.0, min(100.0, float(pct)))
    filled = int(round(pct * width / 100.0))
    return "█" * filled + "░" * (width - filled)


def make_kb(rows: list[list[tuple[str, str]]]) -> dict[str, Any]:
    return {
        "inline_keyboard": [
            [{"text": label, "callback_data": data} for label, data in row]
            for row in rows
            if row
        ]
    }


def opt_label(field: str, value: Any) -> str:
    for val, label in OPTION_FIELDS.get(field, []):
        if val == value:
            return label
    return str(value)


def short_label(field: str, value: Any) -> str:
    if field in BOOL_FIELDS:
        return "ON" if value else "OFF"
    if field == "parallel":
        return f"{int(value)} part(s)"
    if field == "chunk_minutes":
        return f"{float(value):g} min"
    if field == "watermark_scale":
        return f"{float(value):g}×"
    return SHORT_LABELS.get(field, {}).get(value, str(value))


def normalize_settings(raw: Any) -> dict[str, Any]:
    s = copy.deepcopy(DEFAULT_SETTINGS)
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except Exception:
            raw = {}
    if isinstance(raw, dict):
        for k in DEFAULT_SETTINGS:
            if k in raw:
                s[k] = raw[k]
    # validate option fields
    for key, opts in OPTION_FIELDS.items():
        vals = [v for v, _ in opts]
        if s.get(key) not in vals:
            s[key] = DEFAULT_SETTINGS[key]
    for key in BOOL_FIELDS:
        s[key] = bool(s.get(key))
    if s.get("parallel") not in PARALLEL_PARTS:
        s["parallel"] = DEFAULT_SETTINGS["parallel"]
    s["parallel"] = int(s["parallel"])
    try:
        cm = float(s.get("chunk_minutes"))
    except Exception:
        cm = 3.0
    if not (0.5 <= cm <= 60.0):
        cm = 3.0
    s["chunk_minutes"] = cm
    try:
        sc = float(s.get("watermark_scale"))
    except Exception:
        sc = 1.0
    s["watermark_scale"] = max(0.5, min(2.5, sc))
    for k, lo, hi, default in (
        ("wm_x", 0.0, 99.0, 74.5),
        ("wm_y", 0.0, 99.0, 85.5),
        ("wm_w", 1.0, 100.0, 25.4),
        ("wm_h", 1.0, 100.0, 14.5),
    ):
        try:
            v = float(s.get(k))
        except Exception:
            v = default
        s[k] = max(lo, min(hi, v))
    prompt = str(s.get("translation_prompt") or "").strip()[:500]
    s["translation_prompt"] = prompt or DEFAULT_PROMPT
    return s


def settings_brief(s: dict[str, Any]) -> str:
    return " · ".join([
        short_label("target_lang", s.get("target_lang")),
        short_label("voice_style", s.get("voice_style")),
        short_label("video_mode", s.get("video_mode")),
        short_label("output_quality", s.get("output_quality")),
        f"{int(s.get('parallel', 2))}x parts",
    ])


def cycle_field_value(field: str, current: Any) -> Any:
    if field in BOOL_FIELDS:
        return not bool(current)
    if field == "parallel":
        vals = PARALLEL_PARTS
        try:
            idx = vals.index(int(current))
        except Exception:
            idx = -1
        return vals[(idx + 1) % len(vals)]
    if field == "chunk_minutes":
        vals = CHUNK_MINUTES
        try:
            idx = vals.index(float(current))
        except Exception:
            idx = -1
        return vals[(idx + 1) % len(vals)]
    if field == "watermark_scale":
        vals = WATERMARK_SCALES
        try:
            idx = vals.index(float(current))
        except Exception:
            idx = -1
        return vals[(idx + 1) % len(vals)]
    vals = [v for v, _ in OPTION_FIELDS[field]]
    try:
        idx = vals.index(current)
    except Exception:
        idx = -1
    return vals[(idx + 1) % len(vals)]


def parse_box(text: str) -> Optional[tuple[float, float, float, float]]:
    parts = [p for p in re.split(r"[\s,;]+", text.strip()) if p]
    if len(parts) != 4:
        return None
    try:
        x, y, w, h = (float(p) for p in parts)
    except ValueError:
        return None
    if not (0 <= x <= 99 and 0 <= y <= 99 and 1 <= w <= 100 and 1 <= h <= 100):
        return None
    if x + w > 100.0 + 1e-6 or y + h > 100.0 + 1e-6:
        return None
    return x, y, w, h


# --------------------------------------------------------------------------- #
# Telegram Bot API client
# --------------------------------------------------------------------------- #
class TelegramError(RuntimeError):
    def __init__(self, message: str, code: Optional[int] = None, retry_after: Optional[float] = None):
        super().__init__(message)
        self.code = code
        self.retry_after = retry_after


class TelegramAPI:
    def __init__(self, token: str, base_url: str = "https://api.telegram.org"):
        self.token = token.strip()
        self.base_url = base_url.rstrip("/")
        self.file_base = f"{self.base_url}/file/bot{self.token}"
        self._token_lock = threading.Lock()  # keeps requests module calls tidy

    def _api_url(self, method: str) -> str:
        return f"{self.base_url}/bot{self.token}/{method}"

    @staticmethod
    def _encode_params(params: Optional[dict[str, Any]]) -> dict[str, str]:
        data: dict[str, str] = {}
        for key, value in (params or {}).items():
            if value is None:
                continue
            if isinstance(value, bool):
                data[key] = "true" if value else "false"
            elif isinstance(value, (dict, list)):
                data[key] = json.dumps(value, ensure_ascii=False)
            else:
                data[key] = str(value)
        return data

    @staticmethod
    def _rewind_files(files: Optional[dict[str, Any]]) -> None:
        if not files:
            return
        for value in files.values():
            if hasattr(value, "seek"):
                try:
                    value.seek(0)
                except Exception:
                    pass
            elif isinstance(value, (tuple, list)):
                for part in value:
                    if hasattr(part, "seek"):
                        try:
                            part.seek(0)
                        except Exception:
                            pass

    def call(
        self,
        method: str,
        params: Optional[dict[str, Any]] = None,
        files: Optional[dict[str, Any]] = None,
        timeout: Optional[float] = None,
    ) -> Any:
        url = self._api_url(method)
        data = self._encode_params(params)
        attempts = 4
        last_exc: Optional[Exception] = None
        for attempt in range(attempts):
            self._rewind_files(files)
            try:
                if files:
                    resp = requests.post(url, data=data, files=files, timeout=timeout or 45)
                else:
                    resp = requests.post(url, data=data, timeout=timeout or 45)
            except requests.RequestException as exc:
                last_exc = exc
                if attempt < attempts - 1:
                    time.sleep(min(5.0, 1.2 * (attempt + 1)))
                    continue
                raise TelegramError(f"Network error calling {method}: {exc}") from exc
            try:
                payload = resp.json()
            except ValueError:
                if resp.status_code >= 500 and attempt < attempts - 1:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                raise TelegramError(
                    f"Telegram HTTP {resp.status_code}: {resp.text[:200]}",
                    code=resp.status_code,
                )
            if payload.get("ok"):
                return payload.get("result")
            code = int(payload.get("error_code") or resp.status_code or 0)
            desc = str(payload.get("description") or f"HTTP {resp.status_code}")
            retry_after = None
            if code == 429:
                try:
                    retry_after = float((payload.get("parameters") or {}).get("retry_after") or 3)
                except Exception:
                    retry_after = 3.0
                if attempt < attempts - 1:
                    time.sleep(min(30.0, retry_after + 0.5))
                    continue
            if code >= 500 and attempt < attempts - 1:
                time.sleep(1.5 * (attempt + 1))
                continue
            if "message is not modified" in desc.lower():
                return True
            raise TelegramError(desc, code=code, retry_after=retry_after)
        raise TelegramError(f"Request failed: {last_exc}")

    # -- convenience methods ------------------------------------------------ #
    def get_me(self) -> dict[str, Any]:
        return self.call("getMe") or {}

    def get_updates(self, offset: int = 0, timeout: int = 25) -> list[dict[str, Any]]:
        params = {
            "offset": offset,
            "timeout": timeout,
            "allowed_updates": ["message", "callback_query"],
        }
        result = self.call("getUpdates", params, timeout=timeout + 15)
        return result if isinstance(result, list) else []

    def send_message(
        self,
        chat_id: Any,
        text: str,
        reply_markup: Optional[dict[str, Any]] = None,
        reply_to_message_id: Optional[int] = None,
        disable_preview: bool = True,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": disable_preview,
        }
        if reply_markup is not None:
            params["reply_markup"] = reply_markup
        if reply_to_message_id:
            params["reply_to_message_id"] = reply_to_message_id
        return self.call("sendMessage", params) or {}

    def edit_message_text(
        self,
        chat_id: Any,
        message_id: int,
        text: str,
        reply_markup: Optional[dict[str, Any]] = None,
        disable_preview: bool = True,
    ) -> Any:
        params: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": disable_preview,
        }
        if reply_markup is not None:
            params["reply_markup"] = reply_markup
        return self.call("editMessageText", params)

    def answer_callback_query(self, callback_id: str, text: str = "", show_alert: bool = False) -> Any:
        params: dict[str, Any] = {"callback_query_id": callback_id}
        if text:
            params["text"] = text[:200]
            params["show_alert"] = bool(show_alert)
        try:
            return self.call("answerCallbackQuery", params)
        except Exception:
            return None

    def get_file(self, file_id: str) -> dict[str, Any]:
        return self.call("getFile", {"file_id": file_id}) or {}

    def download_file(self, file_path: str, dest: Path) -> int:
        url = f"{self.file_base}/{file_path.lstrip('/')}"
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            with requests.get(url, stream=True, timeout=(20, 180)) as resp:
                if resp.status_code != 200:
                    raise TelegramError(
                        f"File download failed (HTTP {resp.status_code})", code=resp.status_code
                    )
                total = 0
                with open(dest, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=256 * 1024):
                        if chunk:
                            fh.write(chunk)
                            total += len(chunk)
                return total
        except requests.RequestException as exc:
            raise TelegramError(f"File download network error: {exc}") from exc

    def send_video(
        self,
        chat_id: Any,
        path: Path,
        caption: str = "",
        reply_markup: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "chat_id": chat_id,
            "caption": caption[:1024],
            "parse_mode": "HTML",
            "supports_streaming": True,
        }
        if reply_markup is not None:
            params["reply_markup"] = reply_markup
        with open(path, "rb") as fh:
            files = {"video": (Path(path).name, fh, "video/mp4")}
            return self.call("sendVideo", params, files=files, timeout=900) or {}

    def send_document(
        self,
        chat_id: Any,
        path: Path,
        caption: str = "",
        reply_markup: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "chat_id": chat_id,
            "caption": caption[:1024],
            "parse_mode": "HTML",
        }
        if reply_markup is not None:
            params["reply_markup"] = reply_markup
        with open(path, "rb") as fh:
            files = {"document": (Path(path).name, fh, "application/octet-stream")}
            return self.call("sendDocument", params, files=files, timeout=900) or {}


# --------------------------------------------------------------------------- #
# Telethon MTProto adapter (API_ID + API_HASH + bot token; 2 GB files)
# --------------------------------------------------------------------------- #
class TelethonAPI:
    """Synchronous facade over a background Telethon (MTProto) event loop.

    Gives the bot the same methods as TelegramAPI but connects as a bot
    through MTProto using API_ID / API_HASH, so large uploads/downloads work
    beyond the 20 MB / 50 MB official HTTP Bot API limits.
    """

    def __init__(self, api_id: int, api_hash: str, token: str, session_dir: Path):
        try:
            from telethon import TelegramClient, events, functions, types
            from telethon.tl.custom import Button
        except Exception as exc:  # pragma: no cover
            raise TelegramError(f"Telethon missing: {exc}") from exc
        self._events = events
        self._functions = functions
        self._types = types
        self._Button = Button
        self.token = token.strip()
        self.session_dir = Path(session_dir)
        self.session_dir.mkdir(parents=True, exist_ok=True)
        bot_id = self.token.split(":", 1)[0] if ":" in self.token else "bot"
        session_path = self.session_dir / f"telethon_{bot_id}"

        self._loop = asyncio.new_event_loop()
        self._thread: Optional[threading.Thread] = None
        self._ready = threading.Event()
        self._start_error: Optional[BaseException] = None
        self._closed = False
        self._me: dict[str, Any] = {}
        self._updates: "queue.Queue[dict[str, Any]]" = queue.Queue()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self._map_lock = threading.Lock()
        self._files: dict[str, dict[str, Any]] = {}
        self._callbacks: dict[str, int] = {}

        self.client = TelegramClient(
            str(session_path),
            int(api_id),
            str(api_hash).strip(),
            loop=self._loop,
            connection_retries=5,
            retry_delay=1,
            auto_reconnect=True,
            sequential_updates=True,
        )
        self.client.add_event_handler(self._on_new_message, events.NewMessage(incoming=True))
        self.client.add_event_handler(self._on_callback, events.CallbackQuery())

    # -- lifecycle ---------------------------------------------------------- #
    def start_sync(self, timeout: float = 90.0) -> dict[str, Any]:
        self._thread = threading.Thread(target=self._thread_main, name="telethon-loop", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout):
            raise TelegramError("Telethon connect timeout")
        if self._start_error is not None:
            raise TelegramError(f"Telethon start failed: {self._start_error}")
        return dict(self._me)

    def _thread_main(self) -> None:
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._amain())
        except Exception as exc:
            self._start_error = exc
            self._ready.set()
            log.error("Telethon loop stopped: %s", exc)
        finally:
            try:
                self._loop.close()
            except Exception:
                pass

    async def _amain(self) -> None:
        try:
            await self.client.start(bot_token=self.token)
            me = await self.client.get_me()
            self._me = {
                "id": int(me.id),
                "is_bot": True,
                "username": me.username or "",
                "first_name": me.first_name or "",
            }
            log.info("Telethon connected as @%s (id=%s)", self._me.get("username"), self._me.get("id"))
            self._ready.set()
            await self.client.run_until_disconnected()
        except Exception as exc:
            self._start_error = exc
            self._ready.set()
            raise

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            async def _stop() -> None:
                await self.client.disconnect()

            if self._loop.is_running():
                asyncio.run_coroutine_threadsafe(_stop(), self._loop).result(timeout=5)
        except Exception:
            pass

    # -- helpers ------------------------------------------------------------ #
    def _next_update_id(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _queue_update(self, payload: dict[str, Any]) -> None:
        upd = {"update_id": self._next_update_id(), **payload}
        self._updates.put(upd)

    def _markup(self, kb: Optional[dict[str, Any]]) -> Any:
        if kb is None:
            return None
        if not isinstance(kb, dict):
            return None
        rows = kb.get("inline_keyboard")
        if not rows:
            return self._types.ReplyInlineMarkup([])
        out: list[list[Any]] = []
        for row in rows:
            btns = []
            for b in row or []:
                if not isinstance(b, dict):
                    continue
                text = str(b.get("text") or "")
                data = str(b.get("callback_data") or b.get("url") or "")
                if b.get("url"):
                    btns.append(self._Button.url(text, str(b["url"])))
                else:
                    btns.append(self._Button.inline(text, data))
            if btns:
                out.append(btns)
        return out if out else self._types.ReplyInlineMarkup([])

    def _run(self, coro: Any, timeout: float = 90.0) -> Any:
        if self._closed:
            coro.close()
            raise TelegramError("Telethon client closed")
        try:
            fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        except Exception as exc:
            raise TelegramError(f"Telethon schedule failed: {exc}") from exc
        try:
            return fut.result(timeout=timeout)
        except TimeoutError as exc:
            fut.cancel()
            raise TelegramError("Telethon request timed out") from exc
        except TelegramError:
            raise
        except Exception as exc:
            desc = str(exc) or exc.__class__.__name__
            code = getattr(exc, "code", None)
            if "not modified" in desc.lower() or exc.__class__.__name__ == "MessageNotModifiedError":
                raise TelegramError("Bad Request: message is not modified", code=400) from exc
            raise TelegramError(desc, code=code if isinstance(code, int) else None) from exc

    # -- inbound event conversion ------------------------------------------- #
    async def _on_new_message(self, event: Any) -> None:
        try:
            msg = event.message
            if msg is None:
                return
            chat_id = event.chat_id or getattr(msg, "chat_id", None)
            if chat_id is None:
                return
            sender_id = getattr(msg, "sender_id", None) or chat_id
            sender = getattr(msg, "sender", None)
            from_user: dict[str, Any] = {"id": int(sender_id), "is_bot": bool(getattr(sender, "bot", False))}
            if sender is not None:
                from_user["username"] = getattr(sender, "username", None) or ""
                from_user["first_name"] = getattr(sender, "first_name", None) or ""

            msg_date = getattr(msg, "date", None)
            try:
                ts = int(msg_date.timestamp()) if msg_date else int(time.time())
            except Exception:
                ts = int(time.time())
            out_msg: dict[str, Any] = {
                "message_id": int(msg.id),
                "from": from_user,
                "chat": {"id": int(chat_id), "type": "private"},
                "date": ts,
            }
            text = getattr(msg, "message", None) or ""

            media_kind = None
            if getattr(msg, "video", None):
                media_kind = "video"
            elif getattr(msg, "animation", None):
                media_kind = "animation"
            elif getattr(msg, "document", None) and not getattr(msg, "sticker", None):
                media_kind = "document"

            if media_kind:
                fobj = getattr(msg, "file", None)
                file_size = int(getattr(fobj, "size", 0) or 0) if fobj else 0
                file_name = (getattr(fobj, "name", None) if fobj else None) or ""
                mime = (getattr(fobj, "mime_type", None) if fobj else None) or ""
                if not file_name:
                    file_name = f"telegram_{msg.id}.mp4" if media_kind in ("video", "animation") or mime.startswith("video/") else f"telegram_{msg.id}"
                elif "." not in file_name and (media_kind in ("video", "animation") or mime.startswith("video/")):
                    file_name += ".mp4"
                file_id = "tel:" + uuid.uuid4().hex
                with self._map_lock:
                    self._files[file_id] = {
                        "message": msg,
                        "chat_id": int(chat_id),
                        "message_id": int(msg.id),
                        "size": file_size,
                        "name": file_name,
                        "mime": mime,
                    }
                if not mime:
                    mime = "video/mp4" if media_kind in ("video", "animation") else "application/octet-stream"
                out_msg[media_kind] = {
                    "file_id": file_id,
                    "file_unique_id": file_id,
                    "file_name": file_name,
                    "file_size": file_size,
                    "mime_type": mime,
                }
                out_msg["caption"] = text
            else:
                out_msg["text"] = text
            self._queue_update({"message": out_msg})
        except Exception:
            log.exception("Telethon _on_new_message failed")

    async def _on_callback(self, event: Any) -> None:
        try:
            query = event.query
            token = "telcb:" + uuid.uuid4().hex
            with self._map_lock:
                self._callbacks[token] = int(query.query_id)
            chat_id = event.chat_id or getattr(event.message, "chat_id", None)
            sender_id = getattr(event, "sender_id", None) or chat_id
            sender = None
            try:
                sender = await event.get_sender()
            except Exception:
                sender = None
            from_user: dict[str, Any] = {"id": int(sender_id), "is_bot": bool(getattr(sender, "bot", False))}
            if sender is not None:
                from_user["username"] = getattr(sender, "username", None) or ""
                from_user["first_name"] = getattr(sender, "first_name", None) or ""
            msg_text = ""
            try:
                m = event.message
                if m is None:
                    m = await event.get_message()
                if m is not None:
                    msg_text = getattr(m, "message", None) or ""
            except Exception:
                pass
            raw_data = getattr(query, "data", None)
            if isinstance(raw_data, bytes):
                data = raw_data.decode("utf-8", "replace")
            elif raw_data is not None:
                data = str(raw_data)
            else:
                data = ""
            self._queue_update({
                "callback_query": {
                    "id": token,
                    "from": from_user,
                    "message": {
                        "message_id": int(event.message_id),
                        "chat": {"id": int(chat_id), "type": "private"},
                        "text": msg_text,
                    },
                    "chat_instance": "telethon",
                    "data": data,
                }
            })
        except Exception:
            log.exception("Telethon _on_callback failed")

    # -- outbound methods (same interface as TelegramAPI) ------------------- #
    def get_me(self) -> dict[str, Any]:
        return dict(self._me)

    def get_updates(self, offset: int = 0, timeout: int = 25) -> list[dict[str, Any]]:
        # Inbound updates are pushed by Telethon event handlers into a queue.
        items: list[dict[str, Any]] = []
        wait_s = max(0.1, min(float(timeout or 1), 1.0))
        try:
            items.append(self._updates.get(timeout=wait_s))
        except queue.Empty:
            return []
        while True:
            try:
                items.append(self._updates.get_nowait())
            except queue.Empty:
                break
        return items

    def send_message(
        self,
        chat_id: Any,
        text: str,
        reply_markup: Optional[dict[str, Any]] = None,
        reply_to_message_id: Optional[int] = None,
        disable_preview: bool = True,
    ) -> dict[str, Any]:
        async def _do() -> Any:
            kwargs: dict[str, Any] = {
                "parse_mode": "html",
                "link_preview": not disable_preview,
            }
            if reply_markup is not None:
                kwargs["buttons"] = self._markup(reply_markup)
            if reply_to_message_id:
                kwargs["reply_to"] = int(reply_to_message_id)
            return await self.client.send_message(int(chat_id), text, **kwargs)

        msg = self._run(_do())
        return {"message_id": int(getattr(msg, "id", 0) or 0), "chat": {"id": int(chat_id)}}

    def edit_message_text(
        self,
        chat_id: Any,
        message_id: int,
        text: str,
        reply_markup: Optional[dict[str, Any]] = None,
        disable_preview: bool = True,
    ) -> Any:
        async def _do() -> Any:
            kwargs: dict[str, Any] = {
                "parse_mode": "html",
                "link_preview": not disable_preview,
            }
            if reply_markup is not None:
                kwargs["buttons"] = self._markup(reply_markup)
            try:
                msg = await self.client.edit_message(
                    int(chat_id), int(message_id), text, **kwargs
                )
                return {"message_id": int(getattr(msg, "id", message_id) or message_id)}
            except Exception as exc:
                desc = str(exc).lower()
                if "not modified" in desc or exc.__class__.__name__ == "MessageNotModifiedError":
                    return True
                raise

        return self._run(_do())

    def answer_callback_query(self, callback_id: str, text: str = "", show_alert: bool = False) -> Any:
        with self._map_lock:
            query_id = self._callbacks.pop(str(callback_id), None)
        if query_id is None:
            return None
        async def _do() -> Any:
            req = self._functions.messages.SetBotCallbackAnswerRequest(
                query_id=int(query_id),
                cache_time=0,
                alert=bool(show_alert) if show_alert else None,
                message=(text[:200] if text else None),
            )
            return await self.client(req)

        try:
            return self._run(_do(), timeout=30)
        except Exception:
            return None

    def get_file(self, file_id: str) -> dict[str, Any]:
        with self._map_lock:
            meta = self._files.get(str(file_id))
        if not meta:
            raise TelegramError("File reference expire ho gaya — video dobara bhejo.", code=400)
        return {
            "file_id": str(file_id),
            "file_size": int(meta.get("size") or 0),
            "file_path": str(file_id),
        }

    def download_file(self, file_path: str, dest: Path) -> int:
        with self._map_lock:
            meta = self._files.get(str(file_path))
        if not meta:
            raise TelegramError("File reference expire ho gaya — video dobara bhejo.", code=400)
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)

        async def _do() -> Any:
            msg = meta["message"]
            return await self.client.download_media(msg, file=str(dest))

        self._run(_do(), timeout=1200)
        with self._map_lock:
            self._files.pop(str(file_path), None)
        if not dest.is_file() or dest.stat().st_size <= 0:
            raise TelegramError("Downloaded file empty hai")
        return dest.stat().st_size

    def _send_file(
        self,
        chat_id: Any,
        path: Path,
        caption: str,
        reply_markup: Optional[dict[str, Any]],
        as_document: bool,
    ) -> dict[str, Any]:
        async def _do() -> Any:
            kwargs: dict[str, Any] = {
                "caption": (caption or "")[:1024],
                "parse_mode": "html",
            }
            if reply_markup is not None:
                kwargs["buttons"] = self._markup(reply_markup)
            if as_document:
                kwargs["force_document"] = True
            else:
                kwargs["supports_streaming"] = True
            return await self.client.send_file(int(chat_id), str(path), **kwargs)

        msg = self._run(_do(), timeout=1800)
        return {"message_id": int(getattr(msg, "id", 0) or 0), "chat": {"id": int(chat_id)}}

    def send_video(
        self,
        chat_id: Any,
        path: Path,
        caption: str = "",
        reply_markup: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        return self._send_file(chat_id, path, caption, reply_markup, as_document=False)

    def send_document(
        self,
        chat_id: Any,
        path: Path,
        caption: str = "",
        reply_markup: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        return self._send_file(chat_id, path, caption, reply_markup, as_document=True)

    def call(self, method: str, params: Optional[dict[str, Any]] = None, **_: Any) -> Any:
        if method == "setMyCommands":
            commands = (params or {}).get("commands") or []
            async def _do() -> Any:
                req = self._functions.bots.SetBotCommandsRequest(
                    scope=self._types.BotCommandScopeDefault(),
                    lang_code="",
                    commands=[
                        self._types.BotCommand(
                            command=str(c.get("command") or "")[:32],
                            description=str(c.get("description") or "")[:256],
                        )
                        for c in commands
                        if isinstance(c, dict) and c.get("command")
                    ],
                )
                return await self.client(req)

            return self._run(_do(), timeout=30)
        raise TelegramError(f"Telethon mode: unsupported method {method}", code=400)


# --------------------------------------------------------------------------- #
# SQLite storage (per-user settings + persistent job queue)
# --------------------------------------------------------------------------- #
class Database:
    JOB_COLUMNS = {
        "state", "worker", "started_at", "finished_at", "error", "output_path",
        "size_mb", "duration", "status_message_id", "result_message_id", "delivered",
        "ready",
    }

    def __init__(self, path: Path):
        self.path = str(path)
        self._init()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(self.path, timeout=30.0)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA busy_timeout=30000")
        return con

    def _init(self) -> None:
        con = self._connect()
        try:
            con.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    chat_id INTEGER,
                    username TEXT DEFAULT '',
                    first_name TEXT DEFAULT '',
                    settings TEXT NOT NULL,
                    created_at REAL,
                    updated_at REAL
                );
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    chat_id INTEGER NOT NULL,
                    status_message_id INTEGER,
                    source_label TEXT DEFAULT '',
                    input_type TEXT DEFAULT 'url',
                    input_path TEXT,
                    url TEXT,
                    config TEXT NOT NULL,
                    state TEXT NOT NULL,
                    worker INTEGER,
                    created_at REAL NOT NULL,
                    started_at REAL,
                    finished_at REAL,
                    error TEXT,
                    output_path TEXT,
                    size_mb REAL,
                    duration REAL,
                    delivered INTEGER DEFAULT 0,
                    result_message_id INTEGER,
                    ready INTEGER NOT NULL DEFAULT 1
                );
                CREATE INDEX IF NOT EXISTS idx_jobs_state_created ON jobs(state, created_at);
                CREATE INDEX IF NOT EXISTS idx_jobs_user_created ON jobs(user_id, created_at);
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT
                );
                """
            )
            cols = {r["name"] for r in con.execute("PRAGMA table_info(jobs)").fetchall()}
            if "ready" not in cols:
                con.execute("ALTER TABLE jobs ADD COLUMN ready INTEGER NOT NULL DEFAULT 1")
            con.commit()
        finally:
            con.close()

    # -- meta --------------------------------------------------------------- #
    def get_meta(self, key: str, default: Optional[str] = None) -> Optional[str]:
        con = self._connect()
        try:
            row = con.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return row["value"] if row else default
        finally:
            con.close()

    def set_meta(self, key: str, value: str) -> None:
        con = self._connect()
        try:
            con.execute(
                "INSERT INTO meta(key,value) VALUES(?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )
            con.commit()
        finally:
            con.close()

    # -- users / settings --------------------------------------------------- #
    def ensure_user(self, user_id: int, chat_id: int, username: str = "", first_name: str = "") -> dict[str, Any]:
        now = time.time()
        con = self._connect()
        try:
            row = con.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
            if row is None:
                settings = copy.deepcopy(DEFAULT_SETTINGS)
                con.execute(
                    "INSERT INTO users(user_id,chat_id,username,first_name,settings,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (user_id, chat_id, username or "", first_name or "", json.dumps(settings), now, now),
                )
                con.commit()
                return {
                    "user_id": user_id, "chat_id": chat_id, "username": username or "",
                    "first_name": first_name or "", "settings": settings,
                }
            # update identity info if changed
            if row["chat_id"] != chat_id or (username and row["username"] != username):
                con.execute(
                    "UPDATE users SET chat_id=?, username=?, first_name=?, updated_at=? WHERE user_id=?",
                    (chat_id, username or row["username"], first_name or row["first_name"], now, user_id),
                )
                con.commit()
            settings = normalize_settings(row["settings"])
            return {
                "user_id": user_id, "chat_id": chat_id,
                "username": username or row["username"] or "",
                "first_name": first_name or row["first_name"] or "",
                "settings": settings,
            }
        finally:
            con.close()

    def get_settings(self, user_id: int) -> dict[str, Any]:
        con = self._connect()
        try:
            row = con.execute("SELECT settings FROM users WHERE user_id=?", (user_id,)).fetchone()
            return normalize_settings(row["settings"] if row else None)
        finally:
            con.close()

    def save_settings(self, user_id: int, settings: dict[str, Any]) -> dict[str, Any]:
        clean = normalize_settings(settings)
        con = self._connect()
        try:
            con.execute(
                "UPDATE users SET settings=?, updated_at=? WHERE user_id=?",
                (json.dumps(clean), time.time(), user_id),
            )
            con.commit()
        finally:
            con.close()
        return clean

    # -- jobs --------------------------------------------------------------- #
    def create_job(self, job: dict[str, Any]) -> None:
        con = self._connect()
        try:
            con.execute(
                "INSERT INTO jobs(job_id,user_id,chat_id,status_message_id,source_label,input_type,"
                "input_path,url,config,state,created_at,ready) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    job["job_id"], int(job["user_id"]), int(job["chat_id"]),
                    job.get("status_message_id"), job.get("source_label") or "",
                    job.get("input_type") or "url", job.get("input_path"), job.get("url"),
                    job["config"] if isinstance(job["config"], str) else json.dumps(job["config"]),
                    job.get("state") or "queued", float(job.get("created_at") or time.time()),
                    int(job.get("ready", 1)),
                ),
            )
            con.commit()
        finally:
            con.close()

    def update_job(self, job_id: str, **fields: Any) -> None:
        cols = []
        vals = []
        for key, value in fields.items():
            if key not in self.JOB_COLUMNS:
                continue
            cols.append(f"{key}=?")
            vals.append(value)
        if not cols:
            return
        vals.append(job_id)
        con = self._connect()
        try:
            con.execute(f"UPDATE jobs SET {', '.join(cols)} WHERE job_id=?", vals)
            con.commit()
        finally:
            con.close()

    def mark_ready(self, job_id: str, status_message_id: Optional[int] = None) -> None:
        con = self._connect()
        try:
            if status_message_id:
                con.execute(
                    "UPDATE jobs SET ready=1, status_message_id=? WHERE job_id=?",
                    (int(status_message_id), job_id),
                )
            else:
                con.execute("UPDATE jobs SET ready=1 WHERE job_id=?", (job_id,))
            con.commit()
        finally:
            con.close()

    def get_job(self, job_id: str) -> Optional[dict[str, Any]]:
        con = self._connect()
        try:
            row = con.execute(
                "SELECT j.*, u.username AS username FROM jobs j "
                "LEFT JOIN users u ON u.user_id=j.user_id WHERE j.job_id=?",
                (job_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            con.close()

    def get_jobs_for_user(self, user_id: int, limit: int = 10) -> list[dict[str, Any]]:
        con = self._connect()
        try:
            rows = con.execute(
                "SELECT j.*, u.username AS username FROM jobs j "
                "LEFT JOIN users u ON u.user_id=j.user_id "
                "WHERE j.user_id=? ORDER BY j.created_at DESC LIMIT ?",
                (int(user_id), int(limit)),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            con.close()

    def get_queued_jobs(self, user_id: Optional[int] = None) -> list[dict[str, Any]]:
        con = self._connect()
        try:
            if user_id is None:
                rows = con.execute(
                    "SELECT j.*, u.username AS username FROM jobs j "
                    "LEFT JOIN users u ON u.user_id=j.user_id "
                    "WHERE j.state='queued' ORDER BY j.created_at ASC, j.rowid ASC"
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT j.*, u.username AS username FROM jobs j "
                    "LEFT JOIN users u ON u.user_id=j.user_id "
                    "WHERE j.state='queued' AND j.user_id=? ORDER BY j.created_at ASC, j.rowid ASC",
                    (int(user_id),),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            con.close()

    def list_jobs_by_state(self, state: str, limit: int = 50) -> list[dict[str, Any]]:
        con = self._connect()
        try:
            rows = con.execute(
                "SELECT j.*, u.username AS username FROM jobs j "
                "LEFT JOIN users u ON u.user_id=j.user_id "
                "WHERE j.state=? ORDER BY j.started_at ASC, j.created_at ASC LIMIT ?",
                (state, int(limit)),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            con.close()

    def counts(self) -> dict[str, int]:
        con = self._connect()
        try:
            rows = con.execute("SELECT state, COUNT(*) AS n FROM jobs GROUP BY state").fetchall()
            return {r["state"]: int(r["n"]) for r in rows}
        finally:
            con.close()

    def queue_position(self, job_id: str) -> Optional[int]:
        con = self._connect()
        try:
            rows = con.execute(
                "SELECT job_id FROM jobs WHERE state='queued' ORDER BY created_at ASC, rowid ASC"
            ).fetchall()
            for idx, row in enumerate(rows):
                if row["job_id"] == job_id:
                    return idx + 1
            return None
        finally:
            con.close()

    def claim_next_job(self, worker: int) -> Optional[dict[str, Any]]:
        con = self._connect()
        try:
            con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT * FROM jobs WHERE state='queued' AND ready=1 ORDER BY created_at ASC, rowid ASC LIMIT 1"
            ).fetchone()
            if row is None:
                con.rollback()
                return None
            now = time.time()
            con.execute(
                "UPDATE jobs SET state='running', worker=?, started_at=? "
                "WHERE job_id=? AND state='queued'",
                (worker, now, row["job_id"]),
            )
            con.commit()
            job = dict(row)
            job["state"] = "running"
            job["worker"] = worker
            job["started_at"] = now
            return job
        except Exception:
            try:
                con.rollback()
            except Exception:
                pass
            raise
        finally:
            con.close()

    def cancel_queued(self, job_id: str) -> bool:
        con = self._connect()
        try:
            cur = con.execute(
                "UPDATE jobs SET state='canceled', finished_at=?, error='Canceled by user' "
                "WHERE job_id=? AND state='queued'",
                (time.time(), job_id),
            )
            con.commit()
            return cur.rowcount > 0
        finally:
            con.close()

    def mark_interrupted(self) -> list[dict[str, Any]]:
        now = time.time()
        con = self._connect()
        try:
            rows = con.execute(
                "SELECT j.*, u.username AS username FROM jobs j "
                "LEFT JOIN users u ON u.user_id=j.user_id WHERE j.state='running'"
            ).fetchall()
            con.execute(
                "UPDATE jobs SET state='error', finished_at=?, error=?, "
                "output_path=NULL WHERE state='running'",
                (now, "Bot restart hua — job adhoora reh gaya tha."),
            )
            con.commit()
            return [dict(r) for r in rows]
        finally:
            con.close()


# --------------------------------------------------------------------------- #
# Formatters
# --------------------------------------------------------------------------- #
def who(row: dict[str, Any]) -> str:
    uname = row.get("username")
    return "@" + uname if uname else f"user {row.get('user_id')}"


def format_progress_card(job_row: dict[str, Any], live: dict[str, Any]) -> str:
    job_id = job_row["job_id"]
    lane = job_row.get("worker")
    pct = max(0.0, min(100.0, float(live.get("progress") or 0) * 100.0))
    stage = str(live.get("stage") or "working")
    msg = str(live.get("message") or "Working…")
    lines = [
        f"⏳ <b>Dubbing</b> · <code>#{esc(job_id)}</code>" + (f" · 🧵 Lane {lane}" if lane else ""),
        f"🎞 {esc(str(job_row.get('source_label') or '')[:90])}",
        f"📊 <b>{pct:.0f}%</b> <code>[{progress_bar(pct)}]</code>",
        f"🔧 Stage: <b>{esc(stage)}</b>",
        f"💬 {esc(msg[:220])}",
    ]
    parts = live.get("parts") or []
    if isinstance(parts, list) and parts:
        done = sum(1 for p in parts if isinstance(p, dict) and p.get("state") == "done")
        active = None
        for p in parts:
            if isinstance(p, dict) and p.get("state") not in ("done", "queued"):
                active = p
                break
        pl = f"🧩 Parts: {done}/{len(parts)} done"
        if active:
            try:
                apct = round(float(active.get("progress") or 0))
            except Exception:
                apct = 0
            pl += (
                f" · Part {active.get('index')}: {esc(active.get('state') or '')} {apct}%"
                f" · {esc(str(active.get('message') or '')[:70])}"
            )
        lines.append(pl)
    lines.append("<i>Live status — auto update ho raha hai…</i>")
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# Worker pool (multiple queue lanes / custom threads)
# --------------------------------------------------------------------------- #
class WorkerPool:
    def __init__(self, bot: "Bot", threads: int):
        self.bot = bot
        self.cv = threading.Condition()
        self.stop_event = threading.Event()
        self.target = clamp_threads(threads)
        self.workers: dict[int, threading.Thread] = {}

    def set_threads(self, n: int) -> int:
        n = clamp_threads(n)
        with self.cv:
            self.target = n
            for slot in range(1, n + 1):
                th = self.workers.get(slot)
                if th is None or not th.is_alive():
                    th = threading.Thread(target=self._loop, args=(slot,), name=f"lane-{slot}", daemon=True)
                    self.workers[slot] = th
                    th.start()
            self.cv.notify_all()
        return n

    def wake(self) -> None:
        with self.cv:
            self.cv.notify_all()

    def alive_count(self) -> int:
        with self.cv:
            return sum(1 for t in self.workers.values() if t.is_alive())

    def stop(self) -> None:
        self.stop_event.set()
        with self.cv:
            self.cv.notify_all()

    def _loop(self, slot: int) -> None:
        try:
            while not self.stop_event.is_set():
                with self.cv:
                    if self.stop_event.is_set():
                        return
                    if slot > self.target:
                        self.workers.pop(slot, None)
                        return
                job = None
                if slot <= self.target:
                    try:
                        job = self.bot.db.claim_next_job(slot)
                    except Exception:
                        log.exception("claim_next_job failed on lane %s", slot)
                        job = None
                if job is None:
                    with self.cv:
                        if self.stop_event.is_set():
                            return
                        if slot > self.target:
                            self.workers.pop(slot, None)
                            return
                        self.cv.wait(timeout=1.5)
                    continue
                try:
                    self.bot.run_job(job, slot)
                except Exception as exc:
                    log.exception("run_job crashed on lane %s", slot)
                    try:
                        self.bot.handle_worker_crash(job, slot, exc)
                    except Exception:
                        log.exception("handle_worker_crash failed")
                finally:
                    with self.cv:
                        self.cv.notify_all()
        finally:
            with self.cv:
                if self.workers.get(slot) is threading.current_thread():
                    self.workers.pop(slot, None)


class ProgressReporter(threading.Thread):
    def __init__(self, bot: "Bot"):
        super().__init__(name="progress-reporter", daemon=True)
        self.bot = bot
        self.stop_event = threading.Event()
        self._lock = threading.Lock()
        self.last_text: dict[str, str] = {}
        self.last_edit: dict[str, float] = {}
        self.finished: set[str] = set()

    def reset_job(self, job_id: str) -> None:
        with self._lock:
            self.finished.discard(job_id)
            self.last_text.pop(job_id, None)
            self.last_edit.pop(job_id, None)

    def mark_finished(self, job_id: str) -> None:
        with self._lock:
            self.finished.add(job_id)
            self.last_text.pop(job_id, None)
            self.last_edit.pop(job_id, None)

    def stop(self) -> None:
        self.stop_event.set()

    def run(self) -> None:
        while not self.stop_event.wait(2.0):
            try:
                rows = self.bot.db.list_jobs_by_state("running")
            except Exception:
                continue
            for row in rows:
                job_id = row["job_id"]
                with self._lock:
                    if job_id in self.finished:
                        continue
                live = self.bot.snapshot_core_job(job_id)
                if not live or live.get("state") not in ("queued", "running", "done"):
                    continue
                if live.get("state") == "done":
                    continue
                msg_id = row.get("status_message_id")
                if not msg_id:
                    continue
                try:
                    text = format_progress_card(row, live)
                except Exception:
                    continue
                now = time.time()
                with self._lock:
                    if job_id in self.finished:
                        continue
                    if self.last_text.get(job_id) == text:
                        continue
                    if now - self.last_edit.get(job_id, 0.0) < 2.0:
                        continue
                    self.last_text[job_id] = text
                    self.last_edit[job_id] = now
                try:
                    self.bot.api.edit_message_text(
                        row["chat_id"], msg_id, text, reply_markup=EMPTY_KB
                    )
                except TelegramError as exc:
                    log.debug("progress edit failed for %s: %s", job_id, exc)
                except Exception:
                    pass


# --------------------------------------------------------------------------- #
# Bot
# --------------------------------------------------------------------------- #
class Bot:
    def __init__(
        self,
        token: str,
        api_base: str,
        data_dir: Path,
        threads: Optional[int] = None,
        poll_timeout: int = 25,
        max_upload_mb: Optional[int] = None,
        max_download_mb: Optional[int] = None,
        api_client: Optional[Any] = None,
        mtproto: bool = False,
    ):
        load_core()
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.mtproto = bool(mtproto or isinstance(api_client, TelethonAPI))
        if api_client is not None:
            self.api = api_client
            self.api_base = "telethon-mtproto"
        else:
            self.api = TelegramAPI(token, api_base)
            self.api_base = api_base.rstrip("/")
        self.db = Database(self.data_dir / "bot.sqlite3")
        self.poll_timeout = max(1, int(poll_timeout))
        self.stop_event = threading.Event()
        self.bot_username = ""
        self.owner_username = ""

        official = "api.telegram.org" in self.api_base
        if self.mtproto:
            def_upload, def_download = "2000", "2000"
        else:
            def_upload = "50" if official else "2000"
            def_download = "20" if official else "2000"
        up_mb = max_upload_mb if max_upload_mb is not None else int(os.environ.get("BOT_MAX_UPLOAD_MB", def_upload) or def_upload)
        dn_mb = max_download_mb if max_download_mb is not None else int(os.environ.get("BOT_MAX_DOWNLOAD_MB", def_download) or def_download)
        self.max_upload_bytes = int(up_mb) * 1024 * 1024
        self.max_download_bytes = int(dn_mb) * 1024 * 1024

        saved_threads = self.db.get_meta("threads")
        if threads is not None:
            init_threads = int(threads)
        elif saved_threads:
            init_threads = int(saved_threads)
        else:
            init_threads = int(os.environ.get("BOT_THREADS", "2") or 2)
        self.threads = clamp_threads(init_threads)
        self.db.set_meta("threads", str(self.threads))

        self.pool = WorkerPool(self, self.threads)
        self.reporter = ProgressReporter(self)
        self.intake_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="intake")
        self.pending: dict[int, dict[str, Any]] = {}
        self.pending_lock = threading.Lock()

    # -- admin / limits ----------------------------------------------------- #
    def is_admin(self, user_id: int) -> bool:
        raw = os.environ.get("BOT_ADMIN_IDS", "")
        ids = {int(x) for x in re.split(r"[,\s;]+", raw) if x.strip().isdigit()}
        if not ids:
            return True
        return int(user_id) in ids

    # -- core helpers ------------------------------------------------------- #
    def snapshot_core_job(self, job_id: str) -> Optional[dict[str, Any]]:
        core = load_core()
        lock = getattr(core, "JOBS_LOCK", None)
        try:
            if lock is not None:
                with lock:
                    job = core.JOBS.get(job_id)
                    return copy.deepcopy(job) if job else None
            job = core.JOBS.get(job_id)
            return copy.deepcopy(job) if job else None
        except Exception:
            return None

    def set_threads(self, n: int) -> int:
        n = self.pool.set_threads(n)
        self.threads = n
        self.db.set_meta("threads", str(n))
        self.pool.wake()
        return n

    # -- edit or send ------------------------------------------------------- #
    def edit_or_send(self, chat_id: Any, message_id: Optional[int], text: str, kb: Optional[dict[str, Any]] = None) -> None:
        if message_id:
            try:
                self.api.edit_message_text(chat_id, message_id, text, reply_markup=kb)
                return
            except TelegramError as exc:
                desc = str(exc).lower()
                if "message is not modified" in desc:
                    return
                # Media messages (video caption) cannot be edited with editMessageText.
                # Fall through and send a fresh text message for those.
                if exc.code not in (400, None):
                    log.debug("edit_message_text failed (%s); sending new message", exc)
        try:
            self.api.send_message(chat_id, text, reply_markup=kb)
        except Exception:
            log.exception("send_message fallback failed")

    # -- pending text input -------------------------------------------------- #
    def set_pending(self, user_id: int, kind: str) -> None:
        with self.pending_lock:
            self.pending[int(user_id)] = {"kind": kind, "expires": time.time() + PENDING_TTL}

    def get_pending(self, user_id: int) -> Optional[dict[str, Any]]:
        with self.pending_lock:
            p = self.pending.get(int(user_id))
            if not p:
                return None
            if p.get("expires", 0) < time.time():
                self.pending.pop(int(user_id), None)
                return None
            return dict(p)

    def clear_pending(self, user_id: int) -> None:
        with self.pending_lock:
            self.pending.pop(int(user_id), None)

    # ------------------------------------------------------------------ #
    # Text/keyboard renderers
    # ------------------------------------------------------------------ #
    def main_menu(self, user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        s = user["settings"]
        counts = self.db.counts()
        queued = counts.get("queued", 0)
        running = counts.get("running", 0)
        text = (
            "🎬 <b>Harman Dubber Pro — Telegram Bot</b>\n\n"
            "Video file bhejo (MP4/MKV/MOV/WEBM) ya YouTube / video URL paste karo — baaki sab automatic:\n"
            "• Guest unlimited mode (Tor auto-rotation, no login)\n"
            "• Auto split → dub → join MP4\n"
            "• <b>Original video frames + dubbed audio</b> → watermark kabhi aata hi nahi\n\n"
            f"⚙️ <b>Current settings:</b> {esc(settings_brief(s))}\n"
            f"🧵 Worker threads: <b>{self.threads}</b> · ▶️ Running: <b>{running}</b> · 🕒 Queued: <b>{queued}</b>\n\n"
            "Neeche buttons se settings badlo ya seedha video/URL bhejo."
        )
        kb = make_kb([
            [("🎬 New Dub", "m:new"), ("⚙️ Settings", "m:settings")],
            [(f"📋 Queue ({queued})", "m:queue"), (f"🧵 Threads: {self.threads}", "m:threads_info")],
            [("📜 History", "m:history"), ("❓ Help", "m:help")],
            [("📊 Status", "m:status")],
        ])
        return text, kb

    def new_dub_prompt(self, user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        s = user["settings"]
        text = (
            "🎬 <b>New Dub</b>\n\n"
            "Ab video bhejo ya link paste karo:\n"
            "• 📎 Video file / Document (MP4, MKV, MOV, WEBM, M4V)\n"
            "• 🔗 YouTube / direct video URL\n\n"
            f"⚙️ <b>In settings ke saath chalega:</b>\n"
            f"🌐 {esc(opt_label('source_lang', s['source_lang']))} → {esc(opt_label('target_lang', s['target_lang']))}\n"
            f"🎙 {esc(opt_label('voice_style', s['voice_style']))}\n"
            f"🧠 {esc(opt_label('dubbing_version', s['dubbing_version']))} · 📝 {esc(opt_label('asr_mode', s['asr_mode']))}\n"
            f"🎬 {esc(opt_label('video_mode', s['video_mode']))}\n"
            f"💎 {esc(opt_label('output_quality', s['output_quality']))} · 📤 {esc(opt_label('delivery', s['delivery']))}\n"
            f"⚡ Parallel parts: {s['parallel']} · 🧵 Worker threads: {self.threads}\n\n"
            "💡 Settings badalne ke liye /settings dabao, phir video/URL bhejo."
        )
        kb = make_kb([[("⚙️ Settings", "m:settings"), ("🏠 Main Menu", "m:menu")]])
        return text, kb

    def settings_menu(self, user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        s = user["settings"]
        text = (
            "⚙️ <b>Settings</b> — category chuno\n\n"
            f"🌐 {esc(opt_label('source_lang', s['source_lang']))} → <b>{esc(opt_label('target_lang', s['target_lang']))}</b>\n"
            f"🎬 {esc(opt_label('video_mode', s['video_mode']))}\n"
            f"💎 {esc(opt_label('output_quality', s['output_quality']))} · 📤 {esc(opt_label('delivery', s['delivery']))}\n"
            f"⚡ Parallel parts: {s['parallel']} · 🧵 Worker threads: {self.threads}\n\n"
            "Har page par button dabane se value agle option par cycle hogi."
        )
        kb = make_kb([
            [("🗣 Language & Voice", "p:lang"), ("⚙️ Engine & Parts", "p:engine")],
            [("🎬 Video & Watermark", "p:video"), ("📦 Output & Delivery", "p:out")],
            [("✏️ Translation Prompt", "inp:prompt"), ("♻️ Reset Defaults", "reset")],
            [("🏠 Main Menu", "m:menu")],
        ])
        return text, kb

    def lang_page(self, user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        s = user["settings"]
        prompt_short = (s.get("translation_prompt") or "")[:110]
        text = (
            "🗣 <b>Language &amp; Voice</b>\n\n"
            f"• Original language: <b>{esc(opt_label('source_lang', s['source_lang']))}</b>\n"
            f"• Target dub language: <b>{esc(opt_label('target_lang', s['target_lang']))}</b>\n"
            f"• Voice style: <b>{esc(opt_label('voice_style', s['voice_style']))}</b>\n"
            f"• Speech recognition: <b>{esc(opt_label('asr_mode', s['asr_mode']))}</b>\n"
            f"• Translation prompt: <i>{esc(prompt_short)}{'…' if len(s.get('translation_prompt') or '') > 110 else ''}</i>\n\n"
            "Button dabao → agla option select hoga."
        )
        kb = make_kb([
            [(f"🗣 Source: {short_label('source_lang', s['source_lang'])}", "cyc:source_lang"),
             (f"🎯 Target: {short_label('target_lang', s['target_lang'])}", "cyc:target_lang")],
            [(f"🎙 Voice: {short_label('voice_style', s['voice_style'])}", "cyc:voice_style"),
             (f"📝 ASR: {short_label('asr_mode', s['asr_mode'])}", "cyc:asr_mode")],
            [("✏️ Translation Prompt set karo", "inp:prompt")],
            [("⬅️ Settings", "m:settings"), ("🏠 Main Menu", "m:menu")],
        ])
        return text, kb

    def engine_page(self, user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        s = user["settings"]
        text = (
            "⚙️ <b>Engine &amp; Parts</b>\n\n"
            f"• Dubbing engine model: <b>{esc(opt_label('dubbing_version', s['dubbing_version']))}</b>\n"
            f"• Background separation: <b>{esc(opt_label('separation_mode', s['separation_mode']))}</b>\n"
            f"• Parallel parts (per job): <b>{s['parallel']}</b>\n"
            f"• Part size: <b>{float(s['chunk_minutes']):g} min</b> "
            "<i>(guest unlimited mode me auto ≤50s parts banti hain)</i>\n"
            f"• Keep BGM &amp; SFX: <b>{'ON' if s['keep_bgm'] else 'OFF'}</b>\n"
            f"• Sync speech speed: <b>{'ON' if s['dynamic_duration'] else 'OFF'}</b>\n"
            f"• Accurate re-encode split: <b>{'ON' if s['reencode_split'] else 'OFF'}</b>\n\n"
            "ℹ️ Guest mode me kuch premium engine options standard mode me map ho jaate hain."
        )
        kb = make_kb([
            [(f"🧠 Engine: {short_label('dubbing_version', s['dubbing_version'])}", "cyc:dubbing_version"),
             (f"🎚 Separation: {short_label('separation_mode', s['separation_mode'])}", "cyc:separation_mode")],
            [(f"⚡ Parallel: {short_label('parallel', s['parallel'])}", "cyc:parallel"),
             (f"⏱ Part Size: {short_label('chunk_minutes', s['chunk_minutes'])}", "cyc:chunk_minutes")],
            [(f"🎵 Keep BGM: {short_label('keep_bgm', s['keep_bgm'])}", "cyc:keep_bgm"),
             (f"⏳ Sync Speech: {short_label('dynamic_duration', s['dynamic_duration'])}", "cyc:dynamic_duration")],
            [(f"🧩 Reencode Split: {short_label('reencode_split', s['reencode_split'])}", "cyc:reencode_split")],
            [("⬅️ Settings", "m:settings"), ("🏠 Main Menu", "m:menu")],
        ])
        return text, kb

    def video_page(self, user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        s = user["settings"]
        box = f"{s['wm_x']:g}, {s['wm_y']:g}, {s['wm_w']:g}, {s['wm_h']:g}"
        text = (
            "🎬 <b>Video &amp; Watermark</b>\n\n"
            f"• Output video mode: <b>{esc(opt_label('video_mode', s['video_mode']))}</b>\n"
            "  <i>Original mode = original frames + dubbed audio (watermark-free). "
            "Engine mode = engine video + cleaner.</i>\n"
            f"• Remove watermark: <b>{'ON' if s['remove_watermark'] else 'OFF'}</b>\n"
            f"• Watermark method: <b>{esc(opt_label('watermark_mode', s['watermark_mode']))}</b>\n"
            f"• Watermark position: <b>{esc(opt_label('watermark_pos', s['watermark_pos']))}</b>\n"
            f"• Cleaner coverage: <b>{float(s['watermark_scale']):g}×</b>\n"
            f"• Custom box (X, Y, W, H %): <b>{box}</b>\n\n"
            "Watermark cleaner sirf Engine Video mode me use hota hai; Original mode me watermark aata hi nahi."
        )
        kb = make_kb([
            [(f"🎬 Mode: {short_label('video_mode', s['video_mode'])}", "cyc:video_mode")],
            [(f"💧 Remove Watermark: {short_label('remove_watermark', s['remove_watermark'])}", "cyc:remove_watermark")],
            [(f"🖌 Method: {short_label('watermark_mode', s['watermark_mode'])}", "cyc:watermark_mode"),
             (f"📍 Pos: {short_label('watermark_pos', s['watermark_pos'])}", "cyc:watermark_pos")],
            [(f"🔍 Coverage: {short_label('watermark_scale', s['watermark_scale'])}", "cyc:watermark_scale"),
             (f"📐 Box: {box}", "inp:box")],
            [("⬅️ Settings", "m:settings"), ("🏠 Main Menu", "m:menu")],
        ])
        return text, kb

    def output_page(self, user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        s = user["settings"]
        counts = self.db.counts()
        text = (
            "📦 <b>Output &amp; Delivery</b>\n\n"
            f"• Delivery format: <b>{esc(opt_label('delivery', s['delivery']))}</b>\n"
            f"• Output quality: <b>{esc(opt_label('output_quality', s['output_quality']))}</b>\n"
            f"• Worker threads (parallel jobs / queue lanes): <b>{self.threads}</b> "
            f"<i>(1–{MAX_THREADS}, custom)</i>\n"
            f"• Currently: ▶️ {counts.get('running', 0)} running · 🕒 {counts.get('queued', 0)} queued\n\n"
            "Threads badhane se multiple jobs ek saath (parallel queues) chalengi. "
            "`/threads N` command se bhi set kar sakte ho."
        )
        kb = make_kb([
            [(f"📤 Delivery: {short_label('delivery', s['delivery'])}", "cyc:delivery"),
             (f"💎 Quality: {short_label('output_quality', s['output_quality'])}", "cyc:output_quality")],
            [(f"🧵 Threads: {self.threads} (tap to cycle 1–{MAX_THREADS})", "cyc:threads")],
            [("⬅️ Settings", "m:settings"), ("🏠 Main Menu", "m:menu")],
        ])
        return text, kb

    def queue_page(self) -> tuple[str, dict[str, Any]]:
        counts = self.db.counts()
        running = self.db.list_jobs_by_state("running")
        queued = self.db.get_queued_jobs()
        lines = [
            "📋 <b>Queue &amp; Workers</b>",
            f"🧵 Threads: <b>{self.threads}</b> (alive: {self.pool.alive_count()}) · "
            f"▶️ Running: <b>{len(running)}</b> · 🕒 Queued: <b>{len(queued)}</b>",
            "",
        ]
        if running:
            lines.append("▶️ <b>Running (multiple lanes)</b>")
            for row in running[:8]:
                live = self.snapshot_core_job(row["job_id"]) or {}
                pct = max(0, min(100, round(float(live.get("progress") or 0) * 100)))
                msg = str(live.get("message") or "")
                lines.append(
                    f"• <code>#{esc(row['job_id'])}</code> · 🧵 Lane {row.get('worker') or '?'} · "
                    f"<b>{pct}%</b> · {esc(who(row))}\n"
                    f"  🎞 {esc(str(row.get('source_label') or '')[:50])}\n"
                    f"  <i>{esc(msg[:100])}</i>"
                )
        else:
            lines.append("▶️ <b>Running:</b> koi job nahi")
        lines.append("")
        if queued:
            lines.append("🕒 <b>Queued</b>")
            for idx, row in enumerate(queued[:12], start=1):
                lines.append(
                    f"{idx}. <code>#{esc(row['job_id'])}</code> · {esc(who(row))} · "
                    f"{esc(str(row.get('source_label') or '')[:45])} · {fmt_age(row.get('created_at'))}"
                )
            if len(queued) > 12:
                lines.append(f"… +{len(queued) - 12} more")
        else:
            lines.append("🕒 <b>Queued:</b> koi waiting job nahi")
        rows_kb: list[list[tuple[str, str]]] = []
        for row in queued[:5]:
            rows_kb.append([(f"❌ Cancel #{row['job_id']}", f"job:cancel:{row['job_id']}")])
        rows_kb.append([("🔄 Refresh", "q:refresh"), ("🏠 Main Menu", "m:menu")])
        return "\n".join(lines), make_kb(rows_kb)

    def history_page(self, user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        jobs = self.db.get_jobs_for_user(user["user_id"], 10)
        if not jobs:
            text = "📜 <b>History</b>\n\nAbhi tak koi job nahi. Video ya URL bhejo!"
            kb = make_kb([
                [("⚙️ Settings", "m:settings"), ("🏠 Main Menu", "m:menu")],
            ])
            return text, kb
        emoji = {"done": "✅", "running": "▶️", "queued": "🕒", "error": "❌", "canceled": "🚫"}
        lines = ["📜 <b>History</b> — last 10 jobs", ""]
        for row in jobs:
            st = row.get("state") or "?"
            e = emoji.get(st, "•")
            src = str(row.get("source_label") or "")[:45]
            extra = ""
            if st == "done":
                extra = f" · {float(row.get('size_mb') or 0):.1f} MB"
            elif st == "queued":
                pos = self.db.queue_position(row["job_id"])
                extra = f" · pos {pos}" if pos else ""
            elif st == "error":
                extra = f" · {str(row.get('error') or '')[:50]}"
            lines.append(
                f"{e} <code>#{esc(row['job_id'])}</code> · {esc(src)}{extra} · {fmt_age(row.get('created_at'))}"
            )
        rows_kb: list[list[tuple[str, str]]] = []
        resend_rows: list[tuple[str, str]] = []
        for row in jobs:
            if row.get("state") == "done":
                p = Path(row.get("output_path") or "")
                if row.get("output_path") and p.is_file():
                    resend_rows.append((f"📥 Send #{row['job_id']}", f"job:resend:{row['job_id']}"))
                    if len(resend_rows) == 2:
                        rows_kb.append(resend_rows)
                        resend_rows = []
            elif row.get("state") == "queued":
                rows_kb.append([(f"❌ Cancel #{row['job_id']}", f"job:cancel:{row['job_id']}")])
        if resend_rows:
            rows_kb.append(resend_rows)
        rows_kb.append([("🔄 Refresh", "h:refresh"), ("🏠 Main Menu", "m:menu")])
        return "\n".join(lines), make_kb(rows_kb)

    def help_text(self) -> str:
        dl_mb = self.max_download_bytes // 1048576
        ul_mb = self.max_upload_bytes // 1048576
        mode_txt = "Telethon MTProto (API_ID/API_HASH)" if self.mtproto else "Bot API HTTP"
        return (
            "❓ <b>Help — Harman Dubber Pro Bot</b>\n\n"
            "🎬 <b>Kaise use kare:</b>\n"
            f"1. Video file bhejo (MP4/MKV/MOV/WEBM — abhi limit {dl_mb} MB) "
            "ya YouTube / direct video URL paste karo.\n"
            "2. Job queue me lag jayegi; /queue se live status dekho.\n"
            "3. Complete hone par dubbed MP4 chat me aa jayega "
            "(Original mode me original frames + dubbed audio = watermark-free).\n\n"
            "⚙️ <b>Commands:</b>\n"
            "/start — Main menu\n"
            "/new — Naya dub start karo\n"
            "/settings — Saare options (buttons se customize)\n"
            "/queue — Queue + running jobs (multiple lanes)\n"
            "/threads N — Worker threads / parallel jobs (1–" + str(MAX_THREADS) + ")\n"
            "/cancel [job_id] — Queued job cancel karo\n"
            "/history — Last jobs + file resend\n"
            "/prompt [text] — Translation prompt set karo (/prompt reset)\n"
            "/box X Y W H — Custom watermark box % me\n"
            "/status — ffmpeg / tor / threads status\n"
            "/help — Ye help\n\n"
            "🎛️ <b>Options:</b> source/target language, voice style, ASR mode, engine model, "
            "separation mode, parallel parts, part size, BGM/sync/reencode toggles, "
            "video mode (Original watermark-free vs Engine + Cleaner), output quality, "
            "watermark method/position/coverage/custom box, delivery as Video/Document, "
            "translation prompt, custom worker threads.\n\n"
            "ℹ️ <b>Notes:</b>\n"
            "• Guest unlimited mode: Tor auto-rotation, 50s parts me auto split → dub → join.\n"
            f"• Current Telegram mode: <b>{mode_txt}</b> — incoming {dl_mb} MB, outgoing {ul_mb} MB. "
            "Official Bot API limit 20 MB in / 50 MB out hoti hai; API_ID/API_HASH (MTProto) mode me 2 GB tak. "
            "Bade video ke liye URL bhejo ya local Bot API server use karo.\n"
            "• Multiple videos bhej sakte ho — queue me lag jayenge aur threads ke hisaab se "
            "parallel chalenge.\n"
            "• Original quality chahiye to Delivery = File (Document) select karo."
        )

    def status_text(self) -> str:
        core = load_core()
        counts = self.db.counts()
        try:
            ff = core.find_ffmpeg()
        except Exception:
            ff = None
        try:
            fp = core.find_ffprobe()
        except Exception:
            fp = None
        tor = None
        egress_txt = "unknown"
        try:
            eg = core.get_egress()
            if eg is not None:
                try:
                    tor = eg._find_tor() if hasattr(eg, "_find_tor") else None
                except Exception:
                    tor = None
                try:
                    st = eg.status() or {}
                    egress_txt = f"{st.get('mode')} · {'ready' if st.get('ready') else 'warming up'}"
                    if st.get("socks_port"):
                        egress_txt += f" · socks :{st.get('socks_port')}"
                except Exception as exc:
                    egress_txt = f"status error: {exc}"
            else:
                egress_txt = "OFF (direct IP)"
        except Exception as exc:
            egress_txt = f"error: {exc}"
        try:
            _, _, free = shutil.disk_usage(str(self.data_dir))
            free_txt = f"{free / 1073741824:.1f} GB free"
        except Exception:
            free_txt = "?"
        mode_line = "🔌 Transport: Telethon MTProto (API_ID/API_HASH)" if self.mtproto else "🔌 Transport: Bot API HTTP"
        lines = [
            "📊 <b>Bot Status</b>",
            f"🤖 Bot: @{esc(self.bot_username or '?')} · v{BOT_VERSION}",
            mode_line,
            f"🧵 Worker threads: <b>{self.threads}</b> (alive: {self.pool.alive_count()})",
            f"▶️ Running: {counts.get('running', 0)} · 🕒 Queued: {counts.get('queued', 0)} · "
            f"✅ Done: {counts.get('done', 0)} · ❌ Error: {counts.get('error', 0)}",
            f"🎬 ffmpeg: {'✅ <code>' + esc(ff) + '</code>' if ff else '❌ missing'}",
            f"🎞 ffprobe: {'✅' if fp else '❌ missing'}",
            f"🧅 Tor: {'✅ <code>' + esc(tor) + '</code>' if tor else '❌ missing'} · egress: {esc(egress_txt)}",
            f"💾 Data: <code>{esc(str(self.data_dir))}</code> ({free_txt})",
            f"📤 Upload limit: {self.max_upload_bytes // 1048576} MB · "
            f"📥 Download limit: {self.max_download_bytes // 1048576} MB",
        ]
        return "\n".join(lines)

    # ------------------------------------------------------------------ #
    # Queued card + job creation
    # ------------------------------------------------------------------ #
    def queued_card(self, job: dict[str, Any], settings: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        job_id = job["job_id"]
        pos = self.db.queue_position(job_id)
        pos_txt = f"#{pos}" if pos else "processing soon"
        src = str(job.get("source_label") or "")[:90]
        kind = "🔗 URL" if job.get("input_type") == "url" else "📎 File"
        text = (
            f"🕒 <b>Queued</b> · <code>#{esc(job_id)}</code>\n"
            f"{kind}: {esc(src)}\n"
            f"📍 Queue position: <b>{pos_txt}</b> · 🧵 Worker threads: <b>{self.threads}</b>\n"
            f"⚙️ {esc(settings_brief(settings))}\n\n"
            f"💡 <code>/cancel {esc(job_id)}</code> se queue se hatao · /settings se options badlo"
        )
        kb = make_kb([
            [("📋 Queue", "m:queue"), ("⚙️ Settings", "m:settings")],
            [(f"❌ Cancel #{job_id}", f"job:cancel:{job_id}")],
        ])
        return text, kb

    def _new_job_id(self) -> str:
        for _ in range(20):
            jid = uuid.uuid4().hex[:8]
            if self.db.get_job(jid) is None:
                return jid
        return uuid.uuid4().hex[:12]

    def _create_job_record(
        self,
        *,
        user_id: int,
        chat_id: int,
        source_label: str,
        input_type: str,
        input_path: Optional[str],
        url: str,
        settings: dict[str, Any],
        status_message_id: Optional[int] = None,
        job_id: Optional[str] = None,
    ) -> dict[str, Any]:
        job_id = job_id or self._new_job_id()
        now = time.time()
        self.db.create_job({
            "job_id": job_id,
            "user_id": user_id,
            "chat_id": chat_id,
            "status_message_id": status_message_id,
            "source_label": source_label[:120],
            "input_type": input_type,
            "input_path": input_path,
            "url": url,
            "config": json.dumps(normalize_settings(settings), ensure_ascii=False),
            "state": "queued",
            "created_at": now,
            "ready": 0,
        })
        return self.db.get_job(job_id) or {
            "job_id": job_id, "user_id": user_id, "chat_id": chat_id,
            "source_label": source_label[:120], "input_type": input_type,
            "input_path": input_path, "url": url, "state": "queued", "created_at": now,
        }

    # ------------------------------------------------------------------ #
    # Message handling
    # ------------------------------------------------------------------ #
    def handle_update(self, update: dict[str, Any]) -> None:
        if "callback_query" in update and update["callback_query"]:
            self.handle_callback(update["callback_query"])
            return
        msg = update.get("message")
        if msg:
            self.handle_message(msg)

    def handle_message(self, msg: dict[str, Any]) -> None:
        chat = msg.get("chat") or {}
        from_user = msg.get("from") or {}
        chat_id = chat.get("id")
        user_id = from_user.get("id")
        if chat_id is None or user_id is None:
            return
        if from_user.get("is_bot"):
            return
        user = self.db.ensure_user(
            int(user_id), int(chat_id),
            from_user.get("username") or "", from_user.get("first_name") or "",
        )
        text = (msg.get("text") or msg.get("caption") or "").strip()

        pending = self.get_pending(int(user_id))
        if pending and msg.get("text") and not text.startswith("/"):
            self.handle_pending_input(user, int(chat_id), pending, text)
            return
        if text.startswith("/"):
            self.handle_command(msg, user, int(chat_id), text)
            return

        video = msg.get("video")
        document = msg.get("document")
        animation = msg.get("animation")
        media = video or document or animation
        if media:
            self.handle_media(int(chat_id), user, media, msg)
            return

        if text and re.match(r"^https?://\S+$", text):
            self.handle_url(int(chat_id), user, text)
            return

        if text:
            _, kb = self.main_menu(user)
            self.api.send_message(
                int(chat_id),
                "📹 Video file bhejo (MP4/MKV/MOV/WEBM) ya YouTube / video URL paste karo.\n"
                "⚙️ Options ke liye /settings · 📋 Queue ke liye /queue",
                reply_markup=kb,
            )

    def handle_pending_input(self, user: dict[str, Any], chat_id: int, pending: dict[str, Any], text: str) -> None:
        user_id = int(user["user_id"])
        kind = pending.get("kind")
        if kind == "prompt":
            new_prompt = text.strip()[:500]
            if not new_prompt:
                return
            settings = self.db.get_settings(user_id)
            settings["translation_prompt"] = new_prompt
            settings = self.db.save_settings(user_id, settings)
            self.clear_pending(user_id)
            msg = (
                "✅ <b>Translation prompt save ho gaya:</b>\n"
                f"<i>{esc(new_prompt[:300])}</i>"
            )
            kb = make_kb([[("🗣 Language & Voice", "p:lang"), ("🏠 Main Menu", "m:menu")]])
            self.api.send_message(chat_id, msg, reply_markup=kb)
            return
        if kind == "box":
            box = parse_box(text)
            if box is None:
                self.api.send_message(
                    chat_id,
                    "❌ Format galat hai. Aise bhejo: <code>74.5 85.5 25.4 14.5</code>\n"
                    "(X Y W H — percent me; X/Y 0–99, W/H 1–100, box frame ke andar hona chahiye)\n"
                    "Cancel: /cancel",
                )
                return
            x, y, w, h = box
            settings = self.db.get_settings(user_id)
            settings.update({"wm_x": x, "wm_y": y, "wm_w": w, "wm_h": h, "watermark_pos": "custom"})
            self.db.save_settings(user_id, settings)
            self.clear_pending(user_id)
            msg = (
                "✅ <b>Custom watermark box save ho gaya</b>\n"
                f"📐 X={x:g}% · Y={y:g}% · W={w:g}% · H={h:g}%\n"
                "📍 Position: Custom Box"
            )
            kb = make_kb([[("🎬 Video & Watermark", "p:video"), ("🏠 Main Menu", "m:menu")]])
            self.api.send_message(chat_id, msg, reply_markup=kb)
            return
        self.clear_pending(user_id)

    def handle_media(self, chat_id: int, user: dict[str, Any], media: dict[str, Any], msg: dict[str, Any]) -> None:
        user_id = int(user["user_id"])
        file_id = media.get("file_id")
        file_name = str(media.get("file_name") or f"video_{int(time.time())}.mp4")
        mime = str(media.get("mime_type") or "")
        try:
            size = int(media.get("file_size") or 0)
        except Exception:
            size = 0
        ext = Path(file_name).suffix.lower()
        is_video_obj = bool(msg.get("video") or msg.get("animation"))
        if is_video_obj:
            if ext not in VIDEO_EXTS:
                ext = ".mp4"
                base = file_name.rsplit(".", 1)[0] if "." in file_name else file_name
                file_name = base + ext
        else:
            if not (mime.startswith("video/") or ext in VIDEO_EXTS):
                self.api.send_message(
                    chat_id,
                    "❌ Ye video file nahi lagti. MP4 / MKV / MOV / WEBM video bhejo, "
                    "ya YouTube / video URL paste karo.",
                )
                return
        if not file_id:
            self.api.send_message(chat_id, "❌ File id missing — dobara bhejo.")
            return
        if size and size > self.max_download_bytes:
            limit_mb = self.max_download_bytes // 1048576
            self.api.send_message(
                chat_id,
                f"❌ File <b>{size / 1048576:.1f} MB</b> hai, lekin is Telegram mode ki download limit "
                f"<b>{limit_mb} MB</b> hai.\n\n"
                "👉 Bade video ke liye YouTube / direct video URL paste karo, "
                "ya API_ID/API_HASH (MTProto) mode use karo (2 GB tak) / local Bot API server.",
            )
            return
        try:
            status = self.api.send_message(
                chat_id,
                f"📥 <b>Downloading from Telegram…</b>\n🎞 {esc(file_name[:80])}"
                + (f" · {size / 1048576:.1f} MB" if size else ""),
            )
            status_id = status.get("message_id")
        except Exception:
            log.exception("sendMessage failed in handle_media")
            status_id = None
        self.intake_pool.submit(
            self._intake_media_worker, chat_id, user_id, status_id, file_id, file_name, ext, size
        )

    def _intake_media_worker(
        self,
        chat_id: int,
        user_id: int,
        status_id: Optional[int],
        file_id: str,
        file_name: str,
        ext: str,
        size: int,
    ) -> None:
        core = load_core()
        job_id = self._new_job_id()
        dest = Path(core.UPLOADS_DIR) / f"{job_id}{ext}"
        try:
            info = self.api.get_file(file_id)
            file_path = info.get("file_path")
            if not file_path:
                raise TelegramError("Telegram se file path nahi mila")
            fsize = int(info.get("file_size") or 0)
            if fsize and fsize > self.max_download_bytes:
                raise TelegramError(
                    f"File {fsize / 1048576:.1f} MB hai — Bot API download limit "
                    f"{self.max_download_bytes // 1048576} MB se badi hai"
                )
            self.api.download_file(file_path, dest)
            if not dest.is_file() or dest.stat().st_size <= 0:
                raise TelegramError("Downloaded file empty hai")
            settings = self.db.get_settings(user_id)
            job = self._create_job_record(
                job_id=job_id,
                user_id=user_id,
                chat_id=chat_id,
                source_label=file_name,
                input_type="upload",
                input_path=str(dest),
                url="",
                settings=settings,
                status_message_id=status_id,
            )
            text, kb = self.queued_card(job, settings)
            card_id = status_id
            try:
                if status_id:
                    try:
                        self.api.edit_message_text(chat_id, status_id, text, reply_markup=kb)
                    except TelegramError:
                        sent = self.api.send_message(chat_id, text, reply_markup=kb)
                        card_id = sent.get("message_id")
                else:
                    sent = self.api.send_message(chat_id, text, reply_markup=kb)
                    card_id = sent.get("message_id")
            except Exception:
                log.exception("Could not send queued card for job %s", job_id)
            finally:
                self.db.mark_ready(job_id, card_id)
            self.pool.wake()
        except Exception as exc:
            try:
                dest.unlink(missing_ok=True)
            except Exception:
                pass
            err = str(exc)
            hint = ""
            if any(s in err.lower() for s in ("too big", "too large", "limit", "too many", "413", "file reference")):
                hint = (
                    f"\n\n💡 Is mode me file download limit {self.max_download_bytes // 1048576} MB hai. "
                    "Bade video ke liye YouTube / direct video URL bhejo ya API_ID/API_HASH (MTProto) mode use karo."
                )
            msg = f"❌ <b>Telegram file download failed</b>\n{esc(err[:400])}{hint}"
            kb = make_kb([[("🏠 Main Menu", "m:menu")]])
            if status_id:
                try:
                    self.api.edit_message_text(chat_id, status_id, msg, reply_markup=kb)
                except Exception:
                    try:
                        self.api.send_message(chat_id, msg, reply_markup=kb)
                    except Exception:
                        pass
            else:
                try:
                    self.api.send_message(chat_id, msg, reply_markup=kb)
                except Exception:
                    pass

    def handle_url(self, chat_id: int, user: dict[str, Any], url: str) -> None:
        url = url.strip()
        if len(url) > 1500:
            self.api.send_message(chat_id, "❌ URL bahut lamba hai.")
            return
        settings = self.db.get_settings(int(user["user_id"]))
        job = self._create_job_record(
            user_id=int(user["user_id"]),
            chat_id=chat_id,
            source_label=url,
            input_type="url",
            input_path=None,
            url=url,
            settings=settings,
        )
        text, kb = self.queued_card(job, settings)
        card_id = None
        try:
            sent = self.api.send_message(chat_id, text, reply_markup=kb)
            card_id = sent.get("message_id")
        except Exception:
            log.exception("Could not send queued card for URL job %s", job["job_id"])
        finally:
            self.db.mark_ready(job["job_id"], card_id)
        self.pool.wake()

    # ------------------------------------------------------------------ #
    # Commands
    # ------------------------------------------------------------------ #
    def handle_command(self, msg: dict[str, Any], user: dict[str, Any], chat_id: int, text: str) -> None:
        user_id = int(user["user_id"])
        parts = text.split(maxsplit=1)
        cmd = parts[0].split("@")[0].lower()
        arg = parts[1].strip() if len(parts) > 1 else ""

        if cmd not in ("/cancel",):
            self.clear_pending(user_id)

        if cmd in ("/start", "/menu"):
            t, kb = self.main_menu(user)
            self.api.send_message(chat_id, t, reply_markup=kb)
        elif cmd == "/new":
            t, kb = self.new_dub_prompt(user)
            self.api.send_message(chat_id, t, reply_markup=kb)
        elif cmd == "/settings":
            t, kb = self.settings_menu(user)
            self.api.send_message(chat_id, t, reply_markup=kb)
        elif cmd in ("/queue", "/jobs"):
            t, kb = self.queue_page()
            self.api.send_message(chat_id, t, reply_markup=kb)
        elif cmd == "/history":
            t, kb = self.history_page(user)
            self.api.send_message(chat_id, t, reply_markup=kb)
        elif cmd == "/status":
            self.api.send_message(chat_id, self.status_text(), reply_markup=make_kb([[("🏠 Main Menu", "m:menu")]]))
        elif cmd == "/help":
            self.api.send_message(chat_id, self.help_text(), reply_markup=make_kb([[("🏠 Main Menu", "m:menu")]]))
        elif cmd == "/threads":
            self.cmd_threads(chat_id, user_id, arg)
        elif cmd == "/cancel":
            self.cmd_cancel(chat_id, user, arg)
        elif cmd == "/prompt":
            self.cmd_prompt(chat_id, user_id, arg)
        elif cmd == "/box":
            self.cmd_box(chat_id, user_id, arg)
        elif cmd == "/reset":
            self.db.save_settings(user_id, copy.deepcopy(DEFAULT_SETTINGS))
            t, kb = self.main_menu(user)
            self.api.send_message(chat_id, "♻️ Settings reset ho gayi (threads global hain).\n\n" + t, reply_markup=kb)
        elif cmd == "/id":
            self.api.send_message(chat_id, f"👤 user_id: <code>{user_id}</code>\n💬 chat_id: <code>{chat_id}</code>")
        else:
            self.api.send_message(
                chat_id,
                "❓ Unknown command. /help dekho ya /start dabao.",
                reply_markup=make_kb([[("🏠 Main Menu", "m:menu")]]),
            )

    def cmd_threads(self, chat_id: int, user_id: int, arg: str) -> None:
        if not arg:
            counts = self.db.counts()
            self.api.send_message(
                chat_id,
                f"🧵 <b>Worker Threads</b>: <b>{self.threads}</b> "
                f"(alive workers: {self.pool.alive_count()}) · max {MAX_THREADS}\n"
                f"▶️ Running: {counts.get('running', 0)} · 🕒 Queued: {counts.get('queued', 0)}\n\n"
                f"Set karne ke liye: <code>/threads N</code> (1–{MAX_THREADS})\n"
                "Ya Settings → Output &amp; Delivery me 🧵 button se cycle karo.",
                reply_markup=make_kb([[("📦 Output & Delivery", "p:out"), ("🏠 Main Menu", "m:menu")]]),
            )
            return
        if not self.is_admin(user_id):
            self.api.send_message(chat_id, "⛔ Sirf admin worker threads change kar sakta hai (BOT_ADMIN_IDS).")
            return
        try:
            n = int(arg.strip())
        except ValueError:
            self.api.send_message(chat_id, f"❌ Number do: <code>/threads 2</code> (1–{MAX_THREADS})")
            return
        if n < 1 or n > MAX_THREADS:
            self.api.send_message(chat_id, f"❌ Threads 1 se {MAX_THREADS} ke beech hone chahiye.")
            return
        n = self.set_threads(n)
        self.api.send_message(
            chat_id,
            f"✅ Worker threads = <b>{n}</b>\n"
            f"Ab ek saath <b>{n}</b> jobs (parallel queue lanes) chal sakti hain. "
            "Queued jobs automatically uth jayengi.",
            reply_markup=make_kb([[("📋 Queue", "m:queue"), ("🏠 Main Menu", "m:menu")]]),
        )

    def cmd_cancel(self, chat_id: int, user: dict[str, Any], arg: str) -> None:
        user_id = int(user["user_id"])
        pending = self.get_pending(user_id)
        if pending and not arg:
            self.clear_pending(user_id)
            self.api.send_message(chat_id, "✖️ Pending input cancel ho gaya.")
            return
        if not arg:
            queued = self.db.get_queued_jobs(user_id)
            if not queued:
                self.api.send_message(
                    chat_id,
                    "Koi queued job nahi hai. Note: running job cancel nahi hoti — finish hone do.",
                    reply_markup=make_kb([[("📋 Queue", "m:queue"), ("🏠 Main Menu", "m:menu")]]),
                )
                return
            lines = [
                "🕒 <b>Queued jobs</b> — cancel karne ke liye button dabao ya <code>/cancel &lt;job_id&gt;</code>:",
                "",
            ]
            rows_kb: list[list[tuple[str, str]]] = []
            for row in queued[:10]:
                lines.append(
                    f"• <code>#{esc(row['job_id'])}</code> · {esc(str(row.get('source_label') or '')[:55])}"
                )
                rows_kb.append([(f"❌ Cancel #{row['job_id']}", f"job:cancel:{row['job_id']}")])
            rows_kb.append([("🏠 Main Menu", "m:menu")])
            self.api.send_message(chat_id, "\n".join(lines), reply_markup=make_kb(rows_kb))
            return
        if arg.lower() == "all":
            queued = self.db.get_queued_jobs(None if self.is_admin(user_id) else user_id)
            ok = 0
            for row in queued:
                success, _ = self.cancel_job(row["job_id"], user_id, self.is_admin(user_id), notify=False)
                if success:
                    ok += 1
            self.api.send_message(chat_id, f"🚫 {ok} queued job(s) cancel kar diye.")
            return
        job_id = arg.strip().lstrip("#").split()[0]
        success, message = self.cancel_job(job_id, user_id, self.is_admin(user_id))
        self.api.send_message(chat_id, ("✅ " if success else "❌ ") + esc(message))

    def cmd_prompt(self, chat_id: int, user_id: int, arg: str) -> None:
        settings = self.db.get_settings(user_id)
        if not arg:
            self.api.send_message(
                chat_id,
                "✏️ <b>Translation Prompt</b>\n"
                f"Current: <i>{esc(settings['translation_prompt'][:400])}</i>\n\n"
                "Badalne ke liye: <code>/prompt Your custom prompt text</code>\n"
                "Default par reset: <code>/prompt reset</code>\n"
                "Ya Settings → Language &amp; Voice → Translation Prompt button dabao.",
                reply_markup=make_kb([[("🗣 Language & Voice", "p:lang"), ("🏠 Main Menu", "m:menu")]]),
            )
            return
        if arg.lower() in ("reset", "default", "clear"):
            settings["translation_prompt"] = DEFAULT_PROMPT
            self.db.save_settings(user_id, settings)
            self.api.send_message(chat_id, "✅ Translation prompt default par reset ho gaya.")
            return
        new_prompt = arg.strip()[:500]
        settings["translation_prompt"] = new_prompt
        self.db.save_settings(user_id, settings)
        self.api.send_message(
            chat_id,
            "✅ <b>Translation prompt save ho gaya:</b>\n"
            f"<i>{esc(new_prompt[:350])}</i>",
            reply_markup=make_kb([[("🗣 Language & Voice", "p:lang"), ("🏠 Main Menu", "m:menu")]]),
        )

    def cmd_box(self, chat_id: int, user_id: int, arg: str) -> None:
        settings = self.db.get_settings(user_id)
        cur = f"{settings['wm_x']:g} {settings['wm_y']:g} {settings['wm_w']:g} {settings['wm_h']:g}"
        if not arg:
            self.api.send_message(
                chat_id,
                "📐 <b>Custom Watermark Box</b>\n"
                f"Current (X Y W H %): <code>{cur}</code> · Position: {esc(opt_label('watermark_pos', settings['watermark_pos']))}\n\n"
                "Set karne ke liye: <code>/box 74.5 85.5 25.4 14.5</code>\n"
                "(X/Y 0–99, W/H 1–100, box frame ke andar hona chahiye)",
                reply_markup=make_kb([[("🎬 Video & Watermark", "p:video"), ("🏠 Main Menu", "m:menu")]]),
            )
            return
        box = parse_box(arg)
        if box is None:
            self.api.send_message(
                chat_id,
                "❌ Invalid box. Example: <code>/box 74.5 85.5 25.4 14.5</code>\n"
                f"Current: <code>{cur}</code>",
            )
            return
        x, y, w, h = box
        settings.update({"wm_x": x, "wm_y": y, "wm_w": w, "wm_h": h, "watermark_pos": "custom"})
        self.db.save_settings(user_id, settings)
        self.api.send_message(
            chat_id,
            f"✅ Custom watermark box set: <code>{x:g} {y:g} {w:g} {h:g}</code> · Position: Custom Box",
            reply_markup=make_kb([[("🎬 Video & Watermark", "p:video"), ("🏠 Main Menu", "m:menu")]]),
        )

    # ------------------------------------------------------------------ #
    # Callback handling
    # ------------------------------------------------------------------ #
    def handle_callback(self, cb: dict[str, Any]) -> None:
        cb_id = cb.get("id") or ""
        from_user = cb.get("from") or {}
        msg = cb.get("message") or {}
        chat = msg.get("chat") or {}
        chat_id = chat.get("id")
        message_id = msg.get("message_id")
        user_id = from_user.get("id")
        if chat_id is None or user_id is None:
            self.api.answer_callback_query(cb_id)
            return
        user = self.db.ensure_user(
            int(user_id), int(chat_id),
            from_user.get("username") or "", from_user.get("first_name") or "",
        )
        data = str(cb.get("data") or "")
        self.clear_pending(int(user_id))
        try:
            self._dispatch_callback(user, cb_id, int(chat_id), message_id, data, msg)
        except Exception as exc:
            log.exception("callback failed: %s", data)
            self.api.answer_callback_query(cb_id, "Error: " + str(exc)[:150], show_alert=True)

    def _dispatch_callback(
        self,
        user: dict[str, Any],
        cb_id: str,
        chat_id: int,
        message_id: Optional[int],
        data: str,
        msg: dict[str, Any],
    ) -> None:
        user_id = int(user["user_id"])
        settings = user["settings"]

        def show(pair: tuple[str, dict[str, Any]], toast: str = "") -> None:
            text, kb = pair
            self.edit_or_send(chat_id, message_id, text, kb)
            self.api.answer_callback_query(cb_id, toast)

        if data == "m:menu" or data == "noop":
            show(self.main_menu(user), "")
            return
        if data == "m:new":
            show(self.new_dub_prompt(user), "")
            return
        if data == "m:settings":
            show(self.settings_menu(user), "")
            return
        if data == "m:help":
            show((self.help_text(), make_kb([[("🏠 Main Menu", "m:menu")]])), "")
            return
        if data == "m:status":
            show((self.status_text(), make_kb([[("🔄 Refresh", "m:status"), ("🏠 Main Menu", "m:menu")]])), "")
            return
        if data in ("m:queue", "q:refresh"):
            self.edit_or_send(chat_id, message_id, *self.queue_page())
            self.api.answer_callback_query(cb_id, "Queue refreshed" if data == "q:refresh" else "")
            return
        if data == "m:threads_info":
            self.api.answer_callback_query(
                cb_id,
                f"Worker threads = {self.threads}. Badalne ke liye /threads N (1–{MAX_THREADS}) ya Settings → Output & Delivery.",
                show_alert=True,
            )
            return
        if data == "m:history" or data == "h:refresh":
            self.edit_or_send(chat_id, message_id, *self.history_page(user))
            self.api.answer_callback_query(cb_id, "History refreshed" if data == "h:refresh" else "")
            return
        if data == "p:lang":
            show(self.lang_page(user), "")
            return
        if data == "p:engine":
            show(self.engine_page(user), "")
            return
        if data == "p:video":
            show(self.video_page(user), "")
            return
        if data == "p:out":
            show(self.output_page(user), "")
            return
        if data == "reset":
            settings = self.db.save_settings(user_id, copy.deepcopy(DEFAULT_SETTINGS))
            user["settings"] = settings
            show(self.settings_menu(user), "♻️ Defaults restore ho gaye")
            return
        if data == "inp:prompt":
            self.set_pending(user_id, "prompt")
            text = (
                "✏️ <b>Translation Prompt</b>\n\n"
                f"Current: <i>{esc(settings['translation_prompt'][:350])}</i>\n\n"
                "Naya prompt text me bhejo (max 500 chars).\n"
                "Cancel karne ke liye /cancel ya niche button."
            )
            self.edit_or_send(chat_id, message_id, text, make_kb([[("✖️ Cancel", "inp:cancel")]]))
            self.api.answer_callback_query(cb_id)
            return
        if data == "inp:box":
            self.set_pending(user_id, "box")
            text = (
                "📐 <b>Custom Watermark Box</b>\n\n"
                f"Current: <code>{settings['wm_x']:g} {settings['wm_y']:g} {settings['wm_w']:g} {settings['wm_h']:g}</code> "
                "(X Y W H %)\n\n"
                "Naya box aise bhejo: <code>74.5 85.5 25.4 14.5</code>\n"
                "X/Y 0–99, W/H 1–100, box frame ke andar hona chahiye.\n"
                "Cancel: /cancel"
            )
            self.edit_or_send(chat_id, message_id, text, make_kb([[("✖️ Cancel", "inp:cancel")]]))
            self.api.answer_callback_query(cb_id)
            return
        if data == "inp:cancel":
            self.clear_pending(user_id)
            show(self.settings_menu(user), "Cancelled")
            return
        if data.startswith("cyc:"):
            field = data.split(":", 1)[1]
            if field == "threads":
                if not self.is_admin(user_id):
                    self.api.answer_callback_query(cb_id, "Sirf admin threads change kar sakta hai.", show_alert=True)
                    return
                vals = list(range(1, MAX_THREADS + 1))
                try:
                    idx = vals.index(self.threads)
                except ValueError:
                    idx = -1
                new_threads = vals[(idx + 1) % len(vals)]
                self.set_threads(new_threads)
                self.edit_or_send(chat_id, message_id, *self.output_page(user))
                self.api.answer_callback_query(cb_id, f"🧵 Worker threads = {new_threads}")
                return
            if field in BOOL_FIELDS or field in OPTION_FIELDS or field in ("parallel", "chunk_minutes", "watermark_scale"):
                new_val = cycle_field_value(field, settings.get(field))
                settings[field] = new_val
                settings = self.db.save_settings(user_id, settings)
                user["settings"] = settings
                page = FIELD_PAGE.get(field, "settings")
                if page == "lang":
                    pair = self.lang_page(user)
                elif page == "engine":
                    pair = self.engine_page(user)
                elif page == "video":
                    pair = self.video_page(user)
                elif page == "out":
                    pair = self.output_page(user)
                else:
                    pair = self.settings_menu(user)
                label = BOOL_FIELDS[field][0] if field in BOOL_FIELDS else field
                self.edit_or_send(chat_id, message_id, *pair)
                self.api.answer_callback_query(cb_id, f"{label}: {short_label(field, new_val)}")
                return
            self.api.answer_callback_query(cb_id, "Unknown setting")
            return
        if data.startswith("job:cancel:"):
            job_id = data.split(":", 2)[2]
            success, message = self.cancel_job(job_id, user_id, self.is_admin(user_id))
            self.api.answer_callback_query(cb_id, message, show_alert=not success)
            # Refresh the view the button belonged to.
            msg_text = str(msg.get("text") or "")
            if msg_text.startswith("📋"):
                self.edit_or_send(chat_id, message_id, *self.queue_page())
            elif msg_text.startswith("📜"):
                self.edit_or_send(chat_id, message_id, *self.history_page(user))
            elif msg_text.startswith("🕒 <b>Queued"):
                self.edit_or_send(chat_id, message_id, *self.history_page(user))
            return
        if data.startswith("job:resend:"):
            job_id = data.split(":", 2)[2]
            self.api.answer_callback_query(cb_id, "📤 File bheji ja rahi hai…")
            threading.Thread(
                target=self._resend_worker,
                args=(chat_id, user_id, job_id),
                name=f"resend-{job_id}",
                daemon=True,
            ).start()
            return
        self.api.answer_callback_query(cb_id, "Unknown action")

    # ------------------------------------------------------------------ #
    # Cancel + resend
    # ------------------------------------------------------------------ #
    def cancel_job(self, job_id: str, user_id: int, admin: bool = False, notify: bool = True) -> tuple[bool, str]:
        job = self.db.get_job(job_id)
        if not job:
            return False, f"Job #{job_id} nahi mila."
        if not admin and int(job["user_id"]) != int(user_id):
            return False, "Ye job aapka nahi hai."
        if job["state"] == "running":
            return False, "Running job cancel nahi ho sakti — finish hone do."
        if job["state"] != "queued":
            return False, f"Job already {job['state']} hai."
        if not self.db.cancel_queued(job_id):
            return False, "Cancel nahi ho paya (shayad abhi start ho gaya)."
        try:
            if job.get("input_path"):
                Path(job["input_path"]).unlink(missing_ok=True)
        except Exception:
            pass
        if notify and job.get("status_message_id"):
            try:
                self.api.edit_message_text(
                    job["chat_id"], job["status_message_id"],
                    f"🚫 <b>Canceled</b> · <code>#{esc(job_id)}</code>\n"
                    f"🎞 {esc(str(job.get('source_label') or '')[:80])}\n\n"
                    "Queue se hata diya gaya.",
                    reply_markup=make_kb([[("🎬 New Dub", "m:new"), ("🏠 Main Menu", "m:menu")]]),
                )
            except Exception:
                pass
        self.pool.wake()
        return True, f"Job #{job_id} cancel ho gaya."

    def _resend_worker(self, chat_id: int, user_id: int, job_id: str) -> None:
        core = load_core()
        job = self.db.get_job(job_id)
        if not job:
            self.api.send_message(chat_id, f"❌ Job #{esc(job_id)} nahi mila.")
            return
        if not self.is_admin(user_id) and int(job["user_id"]) != int(user_id):
            self.api.send_message(chat_id, "❌ Ye job aapka nahi hai.")
            return
        out = Path(job.get("output_path") or (Path(core.DOWNLOADS_DIR) / f"{job_id}.mp4"))
        if not out.is_file():
            self.api.send_message(chat_id, "❌ File server par nahi mili (delete ho gayi hogi).")
            return
        size = out.stat().st_size
        if size > self.max_upload_bytes:
            self.api.send_message(
                chat_id,
                f"❌ File {size / 1048576:.1f} MB hai — upload limit "
                f"{self.max_upload_bytes // 1048576} MB. Server path:\n<code>{esc(str(out))}</code>",
            )
            return
        try:
            settings = normalize_settings(job.get("config"))
        except Exception:
            settings = copy.deepcopy(DEFAULT_SETTINGS)
        dur = float(job.get("duration") or 0)
        size_mb = size / 1048576
        caption = self._result_caption(job, settings, size_mb, dur, {"total_parts": 1})
        kb = make_kb([[("📜 History", "m:history"), ("🏠 Main Menu", "m:menu")]])
        try:
            if settings.get("delivery") == "document":
                self.api.send_document(chat_id, out, caption=caption, reply_markup=kb)
            else:
                try:
                    self.api.send_video(chat_id, out, caption=caption, reply_markup=kb)
                except TelegramError:
                    self.api.send_document(chat_id, out, caption=caption, reply_markup=kb)
        except Exception as exc:
            self.api.send_message(chat_id, f"❌ Resend failed: {esc(str(exc)[:300])}")

    # ------------------------------------------------------------------ #
    # Job execution (runs inside a worker lane thread)
    # ------------------------------------------------------------------ #
    def run_job(self, job: dict[str, Any], slot: int) -> None:
        core = load_core()
        job_id = job["job_id"]
        chat_id = int(job["chat_id"])
        settings = normalize_settings(job.get("config"))
        self.reporter.reset_job(job_id)

        source_path: Optional[Path] = None
        youtube_url = ""
        if job.get("input_type") == "upload":
            if not job.get("input_path") or not Path(job["input_path"]).is_file():
                self._fail_job(job, "Input video file missing (delete ho gayi). Dobara bhejo.", slot)
                return
            source_path = Path(job["input_path"])
        else:
            youtube_url = str(job.get("url") or "").strip()
            if not youtube_url:
                self._fail_job(job, "URL missing.", slot)
                return

        cfg = core.DubJobConfig(
            source_path=source_path,
            youtube_url=youtube_url,
            auth_input="",
            proj_id="",
            source_lang=settings["source_lang"],
            target_lang=settings["target_lang"],
            voice_style=settings["voice_style"],
            keep_bgm=bool(settings["keep_bgm"]),
            dynamic_duration=bool(settings["dynamic_duration"]),
            separation_mode=settings["separation_mode"],
            asr_mode=settings["asr_mode"],
            dubbing_version=settings["dubbing_version"],
            translation_prompt=str(settings.get("translation_prompt") or ""),
            chunk_minutes=float(settings["chunk_minutes"]),
            parallel=int(settings["parallel"]),
            reencode_split=bool(settings["reencode_split"]),
            video_mode=settings["video_mode"],
            remove_watermark=bool(settings["remove_watermark"]),
            watermark_mode=settings["watermark_mode"],
            watermark_pos=settings["watermark_pos"],
            watermark_scale=float(settings["watermark_scale"]),
            wm_custom=(
                float(settings["wm_x"]), float(settings["wm_y"]),
                float(settings["wm_w"]), float(settings["wm_h"]),
            ),
            output_quality=settings["output_quality"],
        )

        now = time.time()
        with core.JOBS_LOCK:
            core.JOBS[job_id] = {
                "id": job_id,
                "state": "running",
                "stage": "split",
                "progress": 0.0,
                "message": "Lane start ho gayi…",
                "parts": [],
                "logs": [],
                "created_at": now,
                "updated_at": now,
                "source": job.get("source_label") or "video",
                "kind": "url" if job.get("input_type") == "url" else "upload",
                "output": None,
            }
        try:
            core._mark_jobs_dirty()
        except Exception:
            pass

        total_parts = 0
        try:
            log.info("Job #%s started on lane %s (%s)", job_id, slot, job.get("source_label"))
            core.run_dub_pipeline(job_id, cfg)
        except Exception as exc:
            log.exception("Pipeline exception for job %s", job_id)
            live = self.snapshot_core_job(job_id) or {}
            if live.get("state") != "done":
                with core.JOBS_LOCK:
                    j = core.JOBS.setdefault(job_id, {})
                    j["state"] = "error"
                    j["stage"] = "error"
                    j["message"] = str(exc)
                    j["error"] = str(exc)
                try:
                    core._mark_jobs_dirty()
                except Exception:
                    pass

        live = self.snapshot_core_job(job_id) or {}
        state = live.get("state")
        self.reporter.mark_finished(job_id)
        out_path = Path(core.DOWNLOADS_DIR) / f"{job_id}.mp4"
        if state == "done" and out_path.is_file() and out_path.stat().st_size > 0:
            size_mb = round(out_path.stat().st_size / 1048576, 2)
            duration = float(live.get("duration") or 0.0)
            total_parts = int(live.get("total_parts") or 1)
            self.db.update_job(
                job_id,
                state="done",
                output_path=str(out_path),
                size_mb=size_mb,
                duration=duration,
                finished_at=time.time(),
                error=None,
            )
            job_row = dict(job)
            job_row.update({
                "state": "done",
                "output_path": str(out_path),
                "size_mb": size_mb,
                "duration": duration,
            })
            log.info("Job #%s finished: %.2f MB, %.1fs", job_id, size_mb, duration)
            self._deliver_result(job_row, settings, live)
        else:
            err = live.get("error") or live.get("message") or "Dubbing failed"
            log.info("Job #%s failed: %s", job_id, err)
            self._fail_job(job, str(err), slot)

    def handle_worker_crash(self, job: dict[str, Any], slot: int, exc: Exception) -> None:
        self._fail_job(job, f"Worker crash: {exc}", slot)

    def _fail_job(self, job: dict[str, Any], err: str, slot: Optional[int] = None) -> None:
        job_id = job["job_id"]
        self.reporter.mark_finished(job_id)
        try:
            self.db.update_job(
                job_id, state="error", error=str(err)[:1000],
                finished_at=time.time(), output_path=None,
            )
        except Exception:
            log.exception("DB update failed in _fail_job")
        try:
            if job.get("input_path"):
                Path(job["input_path"]).unlink(missing_ok=True)
        except Exception:
            pass
        src = str(job.get("source_label") or "")[:80]
        text = (
            f"❌ <b>Dubbing failed</b> · <code>#{esc(job_id)}</code>\n"
            f"🎞 {esc(src)}\n\n"
            f"<b>Reason:</b> {esc(str(err)[:700])}\n\n"
            "💡 Video/URL dobara bhejo ya /settings check karo."
        )
        kb = make_kb([[("🎬 New Dub", "m:new"), ("⚙️ Settings", "m:settings")], [("📋 Queue", "m:queue")]])
        status_id = job.get("status_message_id")
        try:
            if status_id:
                self.api.edit_message_text(job["chat_id"], status_id, text, reply_markup=kb)
            else:
                self.api.send_message(job["chat_id"], text, reply_markup=kb)
        except Exception:
            try:
                self.api.send_message(job["chat_id"], text, reply_markup=kb)
            except Exception:
                log.exception("Could not notify failure for job %s", job_id)

    def _result_caption(
        self,
        job: dict[str, Any],
        settings: dict[str, Any],
        size_mb: float,
        duration: float,
        live: dict[str, Any],
    ) -> str:
        parts = int(live.get("total_parts") or 1)
        src = str(job.get("source_label") or "video")[:70]
        mode = "Original frames (watermark-free)" if settings.get("video_mode") == "original" else "Engine + Cleaner"
        lines = [
            f"🎬 <b>Harman Dubber Pro</b> · <code>#{esc(job['job_id'])}</code>",
            f"🎞 {esc(src)}",
            f"🌐 {esc(opt_label('target_lang', settings.get('target_lang')))} · 🎙 {esc(short_label('voice_style', settings.get('voice_style')))}",
            f"🖼 {esc(mode)} · 💎 {esc(short_label('output_quality', settings.get('output_quality')))}",
            f"⏱ {duration:.1f}s · 📦 {size_mb:.2f} MB · 🧩 {parts} part(s)",
        ]
        return "\n".join(lines)[:1000]

    def _deliver_result(self, job: dict[str, Any], settings: dict[str, Any], live: dict[str, Any]) -> None:
        job_id = job["job_id"]
        chat_id = int(job["chat_id"])
        status_id = job.get("status_message_id")
        out = Path(job["output_path"])
        size = out.stat().st_size
        size_mb = size / 1048576
        duration = float(job.get("duration") or 0)
        caption = self._result_caption(job, settings, size_mb, duration, live)
        kb = make_kb([[("📜 History", "m:history"), ("📋 Queue", "m:queue")], [("🎬 New Dub", "m:new")]])

        if size > self.max_upload_bytes:
            limit_mb = self.max_upload_bytes // 1048576
            msg = (
                f"✅ <b>Dubbing complete</b> · <code>#{esc(job_id)}</code>\n"
                f"🎞 {esc(str(job.get('source_label') or '')[:80])}\n\n"
                f"📦 Output <b>{size_mb:.1f} MB</b> hai — Telegram upload limit ({limit_mb} MB) se bada hai, "
                "isliye file chat me nahi bheji ja saki.\n"
                f"📁 Server par saved: <code>{esc(str(out))}</code>\n\n"
                "💡 API_ID/API_HASH (MTProto) mode ya local Bot API server use karo (2 GB limit), "
                "ya /settings me quality chhoti karo."
            )
            self._edit_or_send_status(chat_id, status_id, msg, kb)
            return

        try:
            if status_id:
                self.api.edit_message_text(
                    chat_id, status_id,
                    f"📤 <b>Dubbing complete!</b> · <code>#{esc(job_id)}</code>\n"
                    f"Telegram par file bheji ja rahi hai…\n📦 {size_mb:.2f} MB · ⏱ {duration:.1f}s",
                    reply_markup=EMPTY_KB,
                )
        except Exception:
            pass

        delivered = None
        errors: list[str] = []
        delivery = settings.get("delivery", "video")
        if delivery == "document":
            try:
                delivered = self.api.send_document(chat_id, out, caption=caption, reply_markup=kb)
            except Exception as exc:
                errors.append(f"sendDocument: {exc}")
                try:
                    delivered = self.api.send_video(chat_id, out, caption=caption, reply_markup=kb)
                except Exception as exc2:
                    errors.append(f"sendVideo: {exc2}")
        else:
            try:
                delivered = self.api.send_video(chat_id, out, caption=caption, reply_markup=kb)
            except Exception as exc:
                errors.append(f"sendVideo: {exc}")
                try:
                    delivered = self.api.send_document(chat_id, out, caption=caption, reply_markup=kb)
                except Exception as exc2:
                    errors.append(f"sendDocument: {exc2}")

        if delivered:
            try:
                self.db.update_job(job_id, delivered=1, result_message_id=delivered.get("message_id"))
            except Exception:
                pass
            final = (
                f"✅ <b>Completed</b> · <code>#{esc(job_id)}</code>\n"
                f"🎞 {esc(str(job.get('source_label') or '')[:80])}\n"
                f"📦 {size_mb:.2f} MB · ⏱ {duration:.1f}s · 🧩 {int(live.get('total_parts') or 1)} part(s)\n"
                f"⚙️ {esc(settings_brief(settings))}\n"
                "📤 Result upar bhej diya gaya hai."
            )
            self._edit_or_send_status(
                chat_id, status_id, final,
                make_kb([[("📜 History", "m:history"), ("🎬 New Dub", "m:new")]]),
            )
        else:
            err = " | ".join(errors)[:700]
            msg = (
                f"⚠️ <b>Dubbing ho gayi, lekin Telegram upload fail hua</b> · <code>#{esc(job_id)}</code>\n"
                f"📁 Server path: <code>{esc(str(out))}</code>\n"
                f"<b>Error:</b> {esc(err)}\n\n"
                "💡 /history se Resend try karo ya Delivery = File select karo."
            )
            self._edit_or_send_status(
                chat_id, status_id, msg,
                make_kb([[("🔄 Resend", f"job:resend:{job_id}"), ("📜 History", "m:history")]]),
            )

    def _edit_or_send_status(self, chat_id: int, status_id: Optional[int], text: str, kb: Optional[dict[str, Any]]) -> None:
        if status_id:
            try:
                self.api.edit_message_text(chat_id, status_id, text, reply_markup=kb)
                return
            except TelegramError as exc:
                log.debug("final status edit failed: %s", exc)
        try:
            self.api.send_message(chat_id, text, reply_markup=kb)
        except Exception:
            log.exception("final status send failed")

    # ------------------------------------------------------------------ #
    # Main loop
    # ------------------------------------------------------------------ #
    def run(self) -> None:
        core = load_core()
        log.info("Starting Harman Dubber Pro Bot v%s (data=%s, threads=%s, api=%s)",
                 BOT_VERSION, self.data_dir, self.threads, self.api_base)
        me = self.api.get_me()
        if not isinstance(me, dict) or not me.get("id"):
            raise TelegramError("getMe failed — token galat lagta hai.")
        self.bot_username = str(me.get("username") or "")
        log.info("Authorized as @%s (id=%s)", self.bot_username, me.get("id"))
        runtime_status = getattr(self, "runtime_status", None)
        if isinstance(runtime_status, dict):
            runtime_status.update({
                "status": "running",
                "bot": self.bot_username,
                "transport": "telethon-mtproto" if self.mtproto else "bot-api-http",
                "threads": self.threads,
            })
        try:
            self.api.call("setMyCommands", {
                "commands": [{"command": c, "description": d} for c, d in BOT_COMMANDS]
            })
        except Exception as exc:
            log.warning("setMyCommands failed: %s", exc)

        # Mark any jobs that were running when the bot died, and notify users.
        try:
            interrupted = self.db.mark_interrupted()
        except Exception:
            interrupted = []
        for row in interrupted:
            try:
                self.api.send_message(
                    row["chat_id"],
                    f"⚠️ Bot restart hua — job <code>#{esc(row['job_id'])}</code> adhoora reh gaya tha. "
                    "Kripya video/URL dobara bhejo.",
                    reply_markup=make_kb([[("🏠 Main Menu", "m:menu")]]),
                )
            except Exception:
                pass

        # Warm up Tor egress in the background so the first job starts faster.
        def warm_egress() -> None:
            try:
                eg = core.get_egress()
                if eg is not None:
                    eg.ensure()
                    log.info("Tor egress ready")
            except Exception as exc:
                log.debug("egress warmup failed: %s", exc)

        threading.Thread(target=warm_egress, name="warm-egress", daemon=True).start()

        self.pool.set_threads(self.threads)
        self.reporter.start()
        try:
            offset = int(self.db.get_meta("update_offset", "0") or 0)
        except Exception:
            offset = 0
        log.info("Bot is running. Telegram par /start bhejo. Poll timeout=%ss", self.poll_timeout)
        try:
            while not self.stop_event.is_set():
                try:
                    updates = self.api.get_updates(offset, timeout=self.poll_timeout)
                except TelegramError as exc:
                    if exc.code in (401, 404):
                        log.error("Telegram authorization failed: %s", exc)
                        break
                    log.warning("getUpdates failed: %s", exc)
                    self.stop_event.wait(3.0)
                    continue
                except Exception as exc:
                    log.exception("getUpdates crashed: %s", exc)
                    self.stop_event.wait(3.0)
                    continue
                for upd in updates:
                    try:
                        uid = int(upd.get("update_id") or 0)
                    except Exception:
                        uid = 0
                    if uid >= offset:
                        offset = uid + 1
                    try:
                        self.handle_update(upd)
                    except Exception:
                        log.exception("Failed to handle update %s", uid)
                    try:
                        self.db.set_meta("update_offset", str(offset))
                    except Exception:
                        pass
        finally:
            self.shutdown()

    def stop(self) -> None:
        self.stop_event.set()

    def shutdown(self) -> None:
        log.info("Shutting down bot…")
        self.stop_event.set()
        try:
            self.reporter.stop()
        except Exception:
            pass
        try:
            self.pool.stop()
        except Exception:
            pass
        try:
            self.intake_pool.shutdown(wait=False, cancel_futures=True)
        except Exception:
            pass
        try:
            close = getattr(self.api, "close", None)
            if callable(close):
                close()
        except Exception:
            pass


# --------------------------------------------------------------------------- #
# Dependency bootstrap (auto-install tor / ffmpeg / telethon)
# --------------------------------------------------------------------------- #
def _find_runtime_bin(name: str, bin_dir: str = "") -> Optional[str]:
    if bin_dir:
        d = Path(bin_dir).expanduser()
        for cand in (d / f"libhc_{name}.so", d / f"lib{name}.so", d / name):
            if cand.is_file():
                return str(cand)
    exe = shutil.which(name)
    if exe:
        return exe
    for cand in (
        "/data/data/com.termux/files/usr/bin/" + name,
        "/data/user/0/ai.antigem/files/usr/bin/" + name,
        "/usr/bin/" + name,
        "/usr/local/bin/" + name,
    ):
        if Path(cand).is_file():
            return cand
    return None


def _run_install_cmd(cmd: list[str], timeout: float = 600.0) -> bool:
    log.info("Auto-install: %s", " ".join(cmd))
    env = dict(os.environ)
    env.setdefault("DEBIAN_FRONTEND", "noninteractive")
    env.setdefault("TERM", "dumb")
    env.setdefault("PIP_DISABLE_PIP_VERSION_CHECK", "1")
    try:
        res = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
            env=env,
        )
    except FileNotFoundError:
        log.warning("Auto-install command not found: %s", cmd[0])
        return False
    except subprocess.TimeoutExpired:
        log.warning("Auto-install timed out: %s", " ".join(cmd))
        return False
    except Exception as exc:
        log.warning("Auto-install failed (%s): %s", cmd[0], exc)
        return False
    if res.returncode == 0:
        log.info("Auto-install OK: %s", cmd[0])
        return True
    out = (res.stdout or "").strip().splitlines()
    tail = " | ".join(out[-3:]) if out else ""
    log.warning("Auto-install exit %s (%s): %s", res.returncode, cmd[0], tail[:300])
    return False


def _install_system_packages(packages: list[str]) -> bool:
    if not packages:
        return True
    pkg = shutil.which("pkg")
    if pkg:
        if _run_install_cmd([pkg, "install", "-y", *packages], timeout=600):
            return True
    apt_get = shutil.which("apt-get")
    if apt_get:
        _run_install_cmd([apt_get, "update", "-y"], timeout=300)
        return _run_install_cmd([apt_get, "install", "-y", *packages], timeout=600)
    log.warning(
        "Na pkg na apt-get mila — tor/ffmpeg manually install karo ya --bin-dir do."
    )
    return False


def ensure_runtime_dependencies(bin_dir: str = "", auto_install: bool = True) -> bool:
    """Ensure tor, ffmpeg and ffprobe exist; auto-install via pkg/apt if missing."""
    def missing() -> dict[str, str]:
        need: dict[str, str] = {}
        if not _find_runtime_bin("tor", bin_dir):
            need["tor"] = "tor"
        if not _find_runtime_bin("ffmpeg", bin_dir):
            need["ffmpeg"] = "ffmpeg"
        if not _find_runtime_bin("ffprobe", bin_dir):
            need["ffprobe"] = "ffmpeg"
        return need

    need = missing()
    if not need:
        log.info(
            "Runtime dependencies OK: tor=%s ffmpeg=%s ffprobe=%s",
            _find_runtime_bin("tor", bin_dir),
            _find_runtime_bin("ffmpeg", bin_dir),
            _find_runtime_bin("ffprobe", bin_dir),
        )
        return True
    packages = sorted(set(need.values()))
    log.warning("Missing runtime dependencies: %s", ", ".join(packages))
    if auto_install:
        log.info("Tor/ffmpeg missing — auto-install try kar raha hoon (%s)…", " ".join(packages))
        _install_system_packages(packages)
        need = missing()
        if not need:
            log.info("Runtime dependencies install ho gaye: tor + ffmpeg + ffprobe")
            return True
    else:
        log.warning("--no-auto-install diya gaya hai — missing deps install nahi kiye")
    if need:
        log.error(
            "Still missing: %s — install manually: pkg install -y %s (ya --bin-dir use karo)",
            ", ".join(sorted(set(need.values()))),
            " ".join(sorted(set(need.values()))),
        )
    return False


def ensure_telethon(auto_install: bool = True) -> bool:
    try:
        import telethon  # noqa: F401
        return True
    except Exception:
        pass
    if not auto_install:
        return False
    log.info("Telethon missing — pip install telethon try kar raha hoon…")
    if not _run_install_cmd([sys.executable, "-m", "pip", "install", "--quiet", "telethon"], timeout=300):
        return False
    try:
        import telethon  # noqa: F401
        return True
    except Exception:
        return False


# --------------------------------------------------------------------------- #
# HTTP health server (Render / Railway / Docker web services)
# --------------------------------------------------------------------------- #
def start_health_server(port: int, runtime_status: dict[str, Any]) -> Optional[Any]:
    """Bind a tiny HTTP health endpoint on 0.0.0.0:port in a daemon thread."""
    try:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    except Exception as exc:  # pragma: no cover
        log.warning("Health server import failed: %s", exc)
        return None

    class _Handler(BaseHTTPRequestHandler):
        def _respond(self, send_body: bool = True) -> None:
            path = self.path.split("?", 1)[0]
            if path not in ("/", "/health", "/healthz", "/status"):
                body = json.dumps({"ok": False, "error": "not found"}).encode("utf-8")
                self.send_response(404)
            else:
                body = json.dumps(runtime_status, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if send_body:
                try:
                    self.wfile.write(body)
                except Exception:
                    pass

        def do_GET(self) -> None:  # noqa: N802
            self._respond(True)

        def do_HEAD(self) -> None:  # noqa: N802
            self._respond(False)

        def log_message(self, fmt: str, *args: Any) -> None:
            log.debug("health: " + fmt, *args)

    class _Server(ThreadingHTTPServer):
        daemon_threads = True
        allow_reuse_address = True

    try:
        httpd = _Server(("0.0.0.0", int(port)), _Handler)
    except Exception as exc:
        log.warning("Health server bind failed on port %s: %s", port, exc)
        return None
    threading.Thread(target=httpd.serve_forever, name="health-http", daemon=True).start()
    log.info("Health HTTP server listening on 0.0.0.0:%s", port)
    return httpd


# --------------------------------------------------------------------------- #
# Entrypoint
# --------------------------------------------------------------------------- #
# Built-in defaults keep one-click deploys (Render / Railway / Docker) working
# without dashboard env setup. Env vars and .env still override these values.
DEFAULT_API_ID = "23991460"
DEFAULT_API_HASH = "482b9c11ca28fdff8f0d3f9223ef0ac1"
DEFAULT_BOT_TOKEN = "7795057248:AAGN-tSkP_vh38xDmAwd3ZxxVIkUC8QkaAI"


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Harman Dubber Pro — Telegram Bot")
    p.add_argument(
        "--token",
        default=(
            os.environ.get("TELEGRAM_BOT_TOKEN")
            or os.environ.get("BOT_TOKEN")
            or DEFAULT_BOT_TOKEN
        ),
        help="Telegram bot token (or env TELEGRAM_BOT_TOKEN / BOT_TOKEN / token.txt)",
    )
    p.add_argument(
        "--api-id",
        default=os.environ.get("API_ID", DEFAULT_API_ID),
        help="Telegram API_ID from my.telegram.org (env API_ID) — enables Telethon MTProto mode",
    )
    p.add_argument(
        "--api-hash",
        default=os.environ.get("API_HASH", DEFAULT_API_HASH),
        help="Telegram API_HASH from my.telegram.org (env API_HASH) — enables Telethon MTProto mode",
    )
    p.add_argument(
        "--bot-api",
        action="store_true",
        help="Force HTTP Bot API mode (skip Telethon MTProto even if API_ID/API_HASH present)",
    )
    p.add_argument(
        "--no-auto-install",
        action="store_true",
        help="Do not auto-install missing tor/ffmpeg/telethon",
    )
    p.add_argument(
        "--api-base",
        default=os.environ.get("TELEGRAM_API_BASE", "https://api.telegram.org"),
        help="Telegram Bot API base URL (local Bot API server ke liye)",
    )
    p.add_argument(
        "--data-dir",
        default=os.environ.get("BOT_DATA_DIR", str(Path.home() / "harman-tg-bot-data")),
        help="Data directory (uploads, downloads, sqlite DB)",
    )
    p.add_argument(
        "--bin-dir",
        default=os.environ.get("HARMAN_BIN_DIR", ""),
        help="Optional dir containing libhc_ffmpeg.so / libhc_ffprobe.so / libhc_tor.so",
    )
    p.add_argument("--threads", type=int, default=None, help="Worker threads / parallel queue lanes (1-%d)" % MAX_THREADS)
    p.add_argument("--poll-timeout", type=int, default=25, help="Telegram poll timeout seconds (default 25)")
    p.add_argument("--max-upload-mb", type=int, default=None, help="Max outgoing Telegram file size MB (default 50 Bot API / 2000 MTProto or local)")
    p.add_argument("--max-download-mb", type=int, default=None, help="Max incoming Telegram file size MB (default 20 Bot API / 2000 MTProto or local)")
    p.add_argument(
        "--health-port",
        type=int,
        default=None,
        help="HTTP health-check port (default: env PORT/HEALTH_PORT; 0 disables)",
    )
    p.add_argument("--log-level", default=os.environ.get("BOT_LOG_LEVEL", "INFO"))
    return p


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    data_dir = Path(args.data_dir).expanduser().resolve()
    data_dir.mkdir(parents=True, exist_ok=True)

    # Resolve token: CLI/env -> token.txt in data dir / script dir
    token = (args.token or "").strip()
    if not token:
        for tf in (data_dir / "token.txt", Path(__file__).resolve().with_name("token.txt")):
            if tf.is_file():
                token = tf.read_text("utf-8").strip()
                if token:
                    break
    if not token:
        print(
            "\nHarman Dubber Pro Telegram Bot\n"
            "==============================\n"
            "Bot token nahi mila.\n\n"
            "1) Telegram me @BotFather ko message karo -> /newbot -> naam & username do\n"
            "2) Jo token milta hai use aise chalao:\n\n"
            f"   python {Path(__file__).name} --token 123456:ABC-your-token\n\n"
            "Ya token ko env / .env me daalo:\n"
            "   BOT_TOKEN=123456:ABC-your-token\n"
            "   export BOT_TOKEN\n"
            "   python harman_tg_bot.py\n\n"
            "Ya token ko file me save karo:\n"
            f"   echo '123456:ABC-your-token' > {data_dir}/token.txt\n"
            f"   (ya {Path(__file__).resolve().parent / 'token.txt'})\n"
            f"   python {Path(__file__).name}\n"
        )
        return 2

    # Optional HTTP health server for Render/Railway/Docker web services.
    health_port = args.health_port
    if health_port is None:
        raw_port = (os.environ.get("PORT") or os.environ.get("HEALTH_PORT") or "").strip()
        try:
            health_port = int(raw_port) if raw_port else 0
        except ValueError:
            log.warning("Invalid PORT/HEALTH_PORT %r — health server disabled", raw_port)
            health_port = 0
    runtime_status: dict[str, Any] = {
        "ok": True,
        "status": "starting",
        "service": "harman-tg-bot",
        "version": BOT_VERSION,
        "bot": "",
        "transport": "starting",
        "threads": 0,
        "pid": os.getpid(),
        "started_at": int(time.time()),
    }
    health_server = start_health_server(health_port, runtime_status) if health_port else None

    # Environment for the shared pipeline module (must be set before import).
    os.environ["VMEG_DATA_DIR"] = str(data_dir)
    bin_dir = str(Path(args.bin_dir).expanduser().resolve()) if args.bin_dir else ""
    if bin_dir:
        os.environ["HARMAN_BIN_DIR"] = bin_dir
        os.environ["HARMAN_LD_LIBRARY_PATH"] = bin_dir
    os.makedirs(data_dir / "tmp", exist_ok=True)
    os.environ.setdefault("TMPDIR", str(data_dir / "tmp"))

    # Auto-install tor / ffmpeg if missing.
    ensure_runtime_dependencies(bin_dir, auto_install=not args.no_auto_install)

    # Optional Telethon MTProto transport (large files, uses API_ID + API_HASH).
    api_client: Optional[Any] = None
    mtproto = False
    api_id = 0
    try:
        api_id = int(str(args.api_id or "0").strip() or 0)
    except ValueError:
        log.warning("API_ID invalid hai: %r", args.api_id)
    api_hash = str(args.api_hash or "").strip()
    if not args.bot_api and api_id and api_hash:
        if ensure_telethon(auto_install=not args.no_auto_install):
            try:
                api_client = TelethonAPI(api_id, api_hash, token, data_dir)
                api_client.start_sync()
                mtproto = True
                log.info("Telegram transport: Telethon MTProto (API_ID=%s)", api_id)
            except Exception as exc:
                log.warning("Telethon MTProto start failed: %s — Bot API HTTP par fallback", exc)
                try:
                    if api_client is not None:
                        api_client.close()
                except Exception:
                    pass
                api_client = None
                mtproto = False
        else:
            log.warning("Telethon available nahi hai — Bot API HTTP mode use ho raha hai")
    else:
        log.info("Telegram transport: Bot API HTTP (API_ID/API_HASH set nahi ya --bot-api)")

    runtime_status["transport"] = "telethon-mtproto" if mtproto else "bot-api-http"
    bot = Bot(
        token=token,
        api_base=args.api_base,
        data_dir=data_dir,
        threads=args.threads,
        poll_timeout=args.poll_timeout,
        max_upload_mb=args.max_upload_mb,
        max_download_mb=args.max_download_mb,
        api_client=api_client,
        mtproto=mtproto,
    )
    runtime_status["threads"] = bot.threads
    bot.runtime_status = runtime_status

    def _on_signal(signum, frame):
        log.info("Signal %s received — stopping…", signum)
        bot.stop()

    try:
        signal.signal(signal.SIGINT, _on_signal)
        signal.signal(signal.SIGTERM, _on_signal)
    except Exception:
        pass

    try:
        bot.run()
    except TelegramError as exc:
        runtime_status["status"] = "error"
        runtime_status["error"] = str(exc)[:300]
        log.error("Telegram error: %s", exc)
        if exc.code == 401:
            log.error("Bot token galat hai ya revoke ho gaya. @BotFather se naya token lo.")
        return 1
    except Exception as exc:
        runtime_status["status"] = "error"
        runtime_status["error"] = str(exc)[:300]
        raise
    finally:
        try:
            if health_server is not None:
                health_server.shutdown()
                health_server.server_close()
        except Exception:
            pass
        try:
            if api_client is not None:
                api_client.close()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
