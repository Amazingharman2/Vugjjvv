#!/usr/bin/env python3
"""
Harman Dubber Pro — AI anime dubbing studio (single-file backend + mobile web UI).
Runs inside the Android APK (Chaquopy) or as a local Termux / Pydroid / desktop server.

Features:
- Single self-contained Python file (only requires `requests`; optional `imageio-ffmpeg`
  or system `ffmpeg` for splitting/joining 20-30+ minute anime episodes).
- Streaming multipart file upload to disk (safe on mobile RAM for large videos).
- Automatic splitting of long anime into parts, concurrent VMEG.ai upload/dubbing,
  result download, and seamless ffmpeg concatenation into one downloadable MP4.
- Supports authenticated VMEG.ai sessions (Cookie / Authorization token) for
  full-length multi-part dubbing.
- UNLIMITED guest mode: VMEG's landing-trial cap (3 dubs/month) is scoped to the
  *egress IP*, not the browser web-id — a fresh X-Web-Id alone still reports 0.
  This build therefore rotates egress with Tor: every guest identity gets its own
  SOCKS-auth circuit/exit IP, quota is re-probed per part, and a burned exit is
  dropped and replaced automatically. Episodes are sliced into <=60s parts (the
  trial's server-side clip cap), dubbed on many exits, then joined into one MP4.
  `VMEG_PROXIES=http://...,socks5h://...` swaps Tor for your own proxy pool;
  `--egress off` runs direct on one IP.
- Mobile-first dark anime studio UI with animated loading ring, wave visualizer,
  step-by-step progress tracker, per-part status cards, video preview, and download.
- Server-side task history: jobs keep running when the browser is closed, are
  persisted to `jobs.json`, and can be reopened/downloaded later. Downloads
  support HTTP Range resume. Set `VMEG_DATA_DIR` to a persistent volume on
  Render/Railway so history and MP4s survive restarts.
- Deploy pack included in `deploy/`: Dockerfile with tor + ffmpeg, Render
  Blueprint, Railway config, and a Vercel static UI that connects to a backend.

Run:
    pkg install tor            # or use VMEG_PROXIES=...
    pip install requests pysocks

    python vmeg_anime_dubber_unlimited.py
"""

from __future__ import annotations

import argparse
import atexit
import copy
import hashlib
import html
import json
import math
import mimetypes
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import uuid
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import parse_qs, unquote, urlparse

try:
    import requests
except ImportError:
    print("ERROR: 'requests' is required. Install it with: pip install requests", file=sys.stderr)
    sys.exit(1)


# --------------------------------------------------------------------------- #
# Configuration & Workspace Paths
# --------------------------------------------------------------------------- #
VMEG_BASE = "https://www.vmeg.ai"
CDN_DEV = "https://d1n1033a186070.cloudfront.net"
CDN_PRO = "https://cdn.vmeg.ai"
PART_SIZE = 10 * 1024 * 1024  # 10 MB S3 multipart chunk size used by VMEG
MAX_BODY_BYTES = 4 * 1024 ** 3  # 4 GB upload cap
TERMINAL_TASK_STATES = {"finished", "failed", "canceled", "cancelled"}

BASE_DIR = Path(os.environ.get("VMEG_DATA_DIR") or (Path(__file__).resolve().parent / "vmeg_dub_work"))
UPLOADS_DIR = BASE_DIR / "uploads"
DOWNLOADS_DIR = BASE_DIR / "downloads"
WORK_DIR = BASE_DIR / "jobs"
GUEST_STATE_FILE = BASE_DIR / "guest_identities.json"
PUBLIC_FILES_DIR = Path(__file__).resolve().parent / "public_files"
JOBS_STORE = BASE_DIR / "jobs.json"
for _d in (UPLOADS_DIR, DOWNLOADS_DIR, WORK_DIR, PUBLIC_FILES_DIR):
    _d.mkdir(parents=True, exist_ok=True)

JOBS: dict[str, dict[str, Any]] = {}
JOBS_LOCK = threading.Lock()
JOBS_MAX_STORED = 100
JOBS_DIRTY = threading.Event()
_JOBS_WRITER_STARTED = False
GUEST_WEB_ID = uuid.uuid4().hex

# Guest trial is capped at 60s per clip and 3 dubs per IP/month (not per web-id).
GUEST_CHUNK_SECONDS = 50
GUEST_DUBS_PER_IDENTITY = 3
GUEST_POOL_WARMUP = 4
# More attempts per part: Tor exit IPs are shared, so some circuits arrive with
# quota already burned. Rotating through more exits keeps long episodes unlimited.
GUEST_MAX_PART_ATTEMPTS = 6

_UA_POOL = (
    "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 14; SM-S918B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64; rv:126.0) Gecko/20100101 Firefox/126.0",
)


class VmegError(RuntimeError):
    """Raised on VMEG API, upload, or media processing errors."""


class GuestQuotaExceeded(VmegError):
    """Raised when the current guest identity has burned its monthly trial quota."""


class GuestEgressBlocked(VmegError):
    """Raised when a guest request is blocked on the current egress IP/circuit."""


class TorEgress:
    """Managed Tor SOCKS proxy with per-identity circuits.

    VMEG's landing-trial quota turned out to be scoped to the *client IP*, not
    just the browser web-id: every web-id on one IP reports `remaining: 0`.
    Tor gives each SOCKS username its own circuit/exit IP (IsolateSOCKSAuth),
    so binding one identity to one circuit yields a fresh 3-dub quota per part.
    """

    def __init__(
        self,
        data_dir: Path = BASE_DIR / "tor",
        socks_port: int = 9060,
        bootstrap_timeout: int = 180,
    ):
        self.data_dir = Path(data_dir)
        self.tor_bin = self._find_tor()
        self.socks_port = socks_port
        self._lock = threading.Lock()
        self._proc: Optional[subprocess.Popen[bytes]] = None
        self._ready = False
        self._bootstrap_timeout = bootstrap_timeout
        self._log_file = self.data_dir / "tor.log"

    @staticmethod
    def _find_tor() -> Optional[str]:
        bundled = _bundled_bin("tor")
        if bundled:
            return bundled
        exe = shutil.which("tor")
        if exe:
            return exe
        for candidate in (
            "/data/data/com.termux/files/usr/bin/tor",
            "/data/user/0/ai.antigem/files/usr/bin/tor",
            "/usr/bin/tor",
            "/usr/local/bin/tor",
        ):
            if Path(candidate).is_file():
                return candidate
        return None

    @staticmethod
    def _free_port(start: int) -> int:
        for port in range(start, start + 25):
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                try:
                    s.bind(("127.0.0.1", port))
                    return port
                except OSError:
                    continue
        return start

    @staticmethod
    def _is_socks(port: int) -> bool:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2) as s:
                s.sendall(b"\x05\x02\x00\x02")
                reply = s.recv(2)
                return len(reply) == 2 and reply[0] == 5
        except OSError:
            return False

    def available(self) -> bool:
        return bool(self.tor_bin)

    def ensure(self) -> bool:
        """Start tor once and wait until it has bootstrapped."""
        with self._lock:
            if self._ready:
                return True
            # Reuse a Tor left by a previous app run instead of stacking daemons.
            if self._proc is None and self._is_socks(self.socks_port):
                self._ready = True
                return True
            if not self.tor_bin:
                return False
            self.data_dir.mkdir(parents=True, exist_ok=True)
            if self._proc is None or self._proc.poll() is not None:
                if self._is_socks(self.socks_port):
                    self.socks_port = self._free_port(self.socks_port)
                self._start()
            deadline = time.time() + self._bootstrap_timeout
            while time.time() < deadline:
                try:
                    text = self._log_file.read_text("utf-8", errors="replace")
                except Exception:
                    text = ""
                if "Bootstrapped 100%" in text:
                    self._ready = True
                    return True
                if self._proc and self._proc.poll() is not None:
                    return False
                time.sleep(1.0)
            return False

    def _start(self) -> None:
        proxy = f"SocksPort 127.0.0.1:{self.socks_port}"
        torrc = self.data_dir / "torrc"
        torrc.write_text(
            "\n".join(
                [
                    proxy,
                    "ControlPort 0",
                    "CookieAuthentication 0",
                    f"DataDirectory {self.data_dir / 'data'}",
                    f"Log notice file {self._log_file}",
                    "SafeLogging 1",
                    "ClientUseIPv6 1",
                    # Tor isolates circuits per SOCKS auth username by default, so
                    # every guest identity gets its own exit IP => its own fresh
                    # 3-dub trial quota. MaxCircuitDirtiness retires old circuits
                    # so long runs keep landing on fresh (unburned) exit IPs.
                    "MaxCircuitDirtiness 900",
                ]
            )
            + "\n",
            "utf-8",
        )
        (self.data_dir / "data").mkdir(parents=True, exist_ok=True)
        self._log_file.write_text("", "utf-8")
        self._proc = subprocess.Popen(
            [str(self.tor_bin), "-f", str(torrc)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=_bin_env(),
        )
        self._ready = False

    def proxy_for(self, identity: str) -> str:
        # Unique SOCKS credentials => Tor isolates a separate circuit/exit per stream.
        user = hashlib.sha256(identity.encode()).hexdigest()[:20]
        return f"socks5h://{user}:{user}@127.0.0.1:{self.socks_port}"

    def status(self) -> dict[str, Any]:
        return {
            "mode": "tor",
            "available": self.available(),
            "ready": self._ready,
            "socks_port": self.socks_port,
        }

    def stop(self) -> None:
        proc = self._proc
        if proc and proc.poll() is None:
            proc.terminate()


class StaticEgress:
    """User-supplied proxy pool from the VMEG_PROXIES env var."""

    def __init__(self, proxies: list[str]):
        self.proxies = [p.strip() for p in proxies if p.strip()]
        self._ready = bool(self.proxies)

    def available(self) -> bool:
        return bool(self.proxies)

    def ensure(self) -> bool:
        return bool(self.proxies)

    def proxy_for(self, identity: str) -> str:
        idx = int(hashlib.sha256(identity.encode()).hexdigest()[:8], 16) % len(self.proxies)
        return self.proxies[idx]

    def status(self) -> dict[str, Any]:
        return {"mode": "static", "available": bool(self.proxies), "ready": bool(self.proxies), "count": len(self.proxies)}

    def stop(self) -> None:
        return


_EGRESS_LOCK = threading.Lock()
_EGRESS_OBJ: Optional[Any] = None
_EGRESS_BUILT = False


def get_egress() -> Optional[Any]:
    """Return the configured egress rotator (static proxies or Tor), if any."""
    global _EGRESS_OBJ, _EGRESS_BUILT
    with _EGRESS_LOCK:
        if _EGRESS_BUILT:
            return _EGRESS_OBJ
        _EGRESS_BUILT = True
        mode = os.environ.get("VMEG_EGRESS", "").strip().lower()
        raw_proxies = os.environ.get("VMEG_PROXIES", "").strip()
        if mode in ("off", "none", "direct", "0"):
            _EGRESS_OBJ = None
        elif raw_proxies:
            _EGRESS_OBJ = StaticEgress(raw_proxies.split(","))
        elif mode == "static":
            _EGRESS_OBJ = None
        else:
            tor = TorEgress()
            _EGRESS_OBJ = tor if tor.available() else None
            if _EGRESS_OBJ is not None:
                atexit.register(_EGRESS_OBJ.stop)
        return _EGRESS_OBJ


_QUOTA_CACHE: dict[str, Any] = {"quota": None, "at": 0.0}
_QUOTA_LOCK = threading.Lock()
_QUOTA_PROBING = False


def _quota_snapshot(allow_probe: bool = True) -> Optional[dict[str, Any]]:
    """Return last known guest quota; refresh in the background so /health stays fast."""
    global _QUOTA_PROBING
    now = time.time()
    with _QUOTA_LOCK:
        cached = _QUOTA_CACHE.get("quota")
        fresh = (now - float(_QUOTA_CACHE.get("at") or 0)) < 90
        probe = bool(allow_probe and not fresh and not _QUOTA_PROBING)
        if probe:
            _QUOTA_PROBING = True

    if probe:
        def _probe() -> None:
            global _QUOTA_PROBING
            q = None
            try:
                eg = get_egress()
                if eg is None:
                    q = VmegClient().get_guest_quota()
                else:
                    eg.ensure()
                    if eg.status().get("ready"):
                        q = VmegClient(
                            proxy_for=lambda wid: eg.proxy_for(wid)
                        ).get_guest_quota()
            except Exception:
                q = None
            with _QUOTA_LOCK:
                if q is not None:
                    _QUOTA_CACHE["quota"] = q
                    _QUOTA_CACHE["at"] = time.time()
                else:
                    # Let the cache age to the retry threshold instead of hammering VMEG.
                    _QUOTA_CACHE["at"] = time.time() - 60
                _QUOTA_PROBING = False

        threading.Thread(target=_probe, name="quota-probe", daemon=True).start()
    return cached


class GuestIdentityPool:
    """Disk-backed pool of throwaway VMEG guest identities.

    VMEG's landing trial keys everything (project + 3 dubs/month + 60s cap)
    on the `X-Web-Id` header, which the browser generates client-side.  A new
    web-id is therefore a brand-new guest account.  Identities are persisted so
    restarts reuse whatever quota is left instead of leaking it.
    """

    def __init__(
        self,
        state_file: Path = GUEST_STATE_FILE,
        dubs_per_identity: int = GUEST_DUBS_PER_IDENTITY,
        warmup: int = GUEST_POOL_WARMUP,
    ):
        self._lock = threading.RLock()
        self.state_file = Path(state_file)
        self.dubs_per_identity = max(1, int(dubs_per_identity))
        self._ids: list[dict[str, Any]] = []
        self._load()
        with self._lock:
            if not self._ids:
                for _ in range(max(1, warmup)):
                    self._ids.append(self._fresh_record())
                self._save()

    # -- persistence ------------------------------------------------------ #
    def _load(self) -> None:
        try:
            raw = json.loads(self.state_file.read_text("utf-8"))
        except Exception:
            return
        if isinstance(raw, list):
            self._ids = [
                r for r in raw
                if isinstance(r, dict) and isinstance(r.get("web_id"), str) and len(r["web_id"]) >= 16
            ]

    def _save(self) -> None:
        tmp = self.state_file.with_suffix(".json.tmp")
        try:
            tmp.write_text(json.dumps(self._ids, indent=1), "utf-8")
            os.replace(tmp, self.state_file)
        except Exception:
            pass

    @staticmethod
    def _fresh_record() -> dict[str, Any]:
        return {
            "web_id": uuid.uuid4().hex,
            "created": int(time.time()),
            "used": 0,
            "remaining": None,
            "dead": False,
        }

    # -- allocation ------------------------------------------------------- #
    def acquire(self, fresh: bool = False) -> str:
        """Return a web-id with quota left, minting a fresh one if needed.

        `fresh=True` always mints a brand-new identity (and therefore a new
        Tor circuit/exit) instead of packing several parts onto one identity.
        """
        with self._lock:
            now = int(time.time())
            if not fresh:
                for rec in self._ids:
                    if rec.get("dead"):
                        continue
                    if rec.get("remaining") is not None and int(rec["remaining"]) <= 0:
                        rec["dead"] = True
                        continue
                    if int(rec.get("used") or 0) >= self.dubs_per_identity:
                        rec["dead"] = True
                        continue
                    rec["used"] = int(rec.get("used") or 0) + 1
                    rec["last_used"] = now
                    self._save()
                    return str(rec["web_id"])

            rec = self._fresh_record()
            rec["used"] = 1
            rec["last_used"] = now
            self._ids.append(rec)
            self._save()
            return str(rec["web_id"])

    def release_unused(self, web_id: str) -> None:
        """Give back an allocation where the dub never got submitted."""
        with self._lock:
            rec = self._find(web_id)
            if rec and not rec.get("dead"):
                rec["used"] = max(0, int(rec.get("used") or 0) - 1)
                self._save()

    def mark_used(self, web_id: str, remaining: Optional[int] = None) -> None:
        with self._lock:
            rec = self._find(web_id)
            if not rec:
                return
            if remaining is not None:
                rec["remaining"] = int(remaining)
                if int(remaining) <= 0:
                    rec["dead"] = True
            self._save()

    def mark_exhausted(self, web_id: str) -> None:
        with self._lock:
            rec = self._find(web_id)
            if rec:
                rec["remaining"] = 0
                rec["dead"] = True
                self._save()

    def _find(self, web_id: str) -> Optional[dict[str, Any]]:
        for rec in self._ids:
            if rec.get("web_id") == web_id:
                return rec
        return None

    def stats(self) -> dict[str, Any]:
        with self._lock:
            alive = [r for r in self._ids if not r.get("dead")]
            return {
                "identities": len(self._ids),
                "alive": len(alive),
                "used": sum(int(r.get("used") or 0) for r in alive),
                "dubs_per_identity": self.dubs_per_identity,
            }


# --------------------------------------------------------------------------- #
# FFmpeg Auto-Detection & Media Helpers (Pydroid 3 + Desktop Compatible)
# --------------------------------------------------------------------------- #
def find_ffmpeg() -> Optional[str]:
    """Locate ffmpeg from the APK bundle, PATH, Termux paths, or imageio-ffmpeg."""
    bundled = _bundled_bin("ffmpeg")
    if bundled:
        return bundled
    exe = shutil.which("ffmpeg")
    if exe:
        return exe
    for candidate in (
        "/data/data/com.termux/files/usr/bin/ffmpeg",
        "/data/user/0/ai.antigem/files/usr/bin/ffmpeg",
        "/usr/bin/ffmpeg",
        "/usr/local/bin/ffmpeg",
    ):
        if Path(candidate).is_file():
            return candidate
    try:
        import imageio_ffmpeg  # type: ignore
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def find_ffprobe() -> Optional[str]:
    """Locate ffprobe if available in the APK bundle, alongside ffmpeg or on PATH."""
    bundled = _bundled_bin("ffprobe")
    if bundled:
        return bundled
    exe = shutil.which("ffprobe")
    if exe:
        return exe
    ff = find_ffmpeg()
    if ff:
        sibling = Path(ff).with_name("ffprobe" + Path(ff).suffix)
        if sibling.is_file():
            return str(sibling)
    return None


def _bundled_bin(name: str) -> Optional[str]:
    """Locate an executable bundled inside the Android APK (nativeLibraryDir)."""
    d = os.environ.get("HARMAN_BIN_DIR") or ""
    if not d:
        return None
    for cand in (f"{d}/libhc_{name}.so", f"{d}/lib{name}.so", f"{d}/{name}"):
        if Path(cand).is_file():
            return cand
    return None


def _bin_env() -> dict[str, str]:
    """Environment for ffmpeg/ffprobe/tor children (adds bundled lib path on Android)."""
    env = dict(os.environ)
    extra = os.environ.get("HARMAN_LD_LIBRARY_PATH") or ""
    if extra:
        cur = env.get("LD_LIBRARY_PATH") or ""
        env["LD_LIBRARY_PATH"] = extra + (os.pathsep + cur if cur else "")
    return env


def _run_ffmpeg(args: list[str]) -> subprocess.CompletedProcess[str]:
    ff = find_ffmpeg()
    if not ff:
        raise VmegError(
            "ffmpeg not found. On Pydroid 3 run 'pip install imageio-ffmpeg' "
            "or install ffmpeg on PATH to split/join multi-part videos."
        )
    return subprocess.run(
        [ff, "-hide_banner", "-loglevel", "error", "-y", *args],
        capture_output=True,
        text=True,
        env=_bin_env(),
    )


def get_video_duration(path: Path) -> float:
    """Return media duration in seconds using ffprobe or ffmpeg stderr fallback."""
    probe_exe = find_ffprobe()
    if probe_exe:
        res = subprocess.run(
            [
                probe_exe,
                "-v",
                "error",
                "-print_format",
                "json",
                "-show_format",
                str(path),
            ],
            capture_output=True,
            text=True,
            env=_bin_env(),
        )
        if res.returncode == 0 and res.stdout.strip():
            try:
                dur = float(json.loads(res.stdout).get("format", {}).get("duration") or 0.0)
                if dur > 0:
                    return dur
            except Exception:
                pass

    ff = find_ffmpeg()
    if not ff:
        return 0.0
    res = subprocess.run([ff, "-hide_banner", "-i", str(path)], capture_output=True, text=True, env=_bin_env())
    m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", res.stderr or "")
    if m:
        h, mn, sec = int(m.group(1)), int(m.group(2)), float(m.group(3))
        return h * 3600.0 + mn * 60.0 + sec
    return 0.0


def split_video_parts(
    src: Path,
    out_dir: Path,
    chunk_seconds: int,
    reencode: bool = False,
    on_progress: Optional[Callable[[str], None]] = None,
) -> list[Path]:
    """Split a long video into consecutive MP4 parts."""
    out_dir.mkdir(parents=True, exist_ok=True)
    total = get_video_duration(src)
    if total <= 0:
        raise VmegError(f"Could not read duration of {src.name} via ffmpeg.")

    if total <= chunk_seconds + 2:
        single = out_dir / "part_0000.mp4"
        if src.suffix.lower() == ".mp4":
            shutil.copyfile(src, single)
        else:
            res = _run_ffmpeg(["-i", str(src), "-c", "copy", "-movflags", "+faststart", str(single)])
            if res.returncode != 0:
                res = _run_ffmpeg([
                    "-i", str(src), "-c:v", "libx264", "-preset", "veryfast", "-crf", "22",
                    "-pix_fmt", "yuv420p", "-c:a", "aac", "-ar", "48000", "-ac", "2", str(single),
                ])
                if res.returncode != 0:
                    raise VmegError(f"ffmpeg remux failed: {res.stderr[:300]}")
        return [single]

    if not reencode:
        # Fast stream-copy segmenting (near-instant even on mobile Pydroid CPU)
        pattern = str(out_dir / "part_%04d.mp4")
        if on_progress:
            on_progress(f"Fast-splitting {total / 60:.1f} min video into ~{chunk_seconds}s parts...")
        res = _run_ffmpeg([
            "-i", str(src),
            "-c", "copy",
            "-map", "0:v:0",
            "-map", "0:a?",
            "-f", "segment",
            "-segment_time", str(chunk_seconds),
            "-reset_timestamps", "1",
            "-movflags", "+faststart",
            pattern,
        ])
        parts = sorted(out_dir.glob("part_*.mp4"))
        expected_min = max(2, int(total // (chunk_seconds * 1.8)))
        if (
            res.returncode == 0
            and len(parts) >= expected_min
            and all(p.stat().st_size > 0 for p in parts)
        ):
            return parts
        # Clean partial outputs and fall back to slice-by-slice re-encode
        for p in parts:
            p.unlink(missing_ok=True)

    parts: list[Path] = []
    start = 0.0
    idx = 0
    while start < total - 0.1:
        length = min(float(chunk_seconds), total - start)
        part = out_dir / f"part_{idx:04d}.mp4"
        if on_progress:
            on_progress(f"Encoding part {idx + 1} ({start / 60:.1f}m - {(start + length) / 60:.1f}m)...")
        res = _run_ffmpeg([
            "-ss", f"{start:.3f}",
            "-i", str(src),
            "-t", f"{length:.3f}",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "21",
            "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-ar", "48000", "-ac", "2",
            "-movflags", "+faststart",
            str(part),
        ])
        if res.returncode != 0 or not part.exists() or part.stat().st_size == 0:
            raise VmegError(f"ffmpeg split failed at {start:.1f}s: {res.stderr[:300]}")
        parts.append(part)
        start += length
        idx += 1
    return parts


def _has_audio_stream(path: Path) -> bool:
    ff = find_ffmpeg()
    if not ff:
        return True
    res = subprocess.run([ff, "-hide_banner", "-i", str(path)], capture_output=True, text=True, env=_bin_env())
    return "Audio:" in (res.stderr or "")


OUTPUT_QUALITY_CRF = {"high": 18, "balanced": 20, "small": 25, "tiny": 28}

# Watermark badge measured on 1080p output of the dubbing engine: bottom-right
# rounded badge (x=1440..1920, y=932..1080 at 1920x1080) => fractions below.
WATERMARK_BOX = (0.745, 0.855, 0.254, 0.145)  # x, y, w, h as fractions of frame size


def get_video_size(path: Path) -> tuple[int, int]:
    """Return (width, height) of the first video stream."""
    probe_exe = find_ffprobe()
    if probe_exe:
        res = subprocess.run(
            [probe_exe, "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=width,height", "-of", "json", str(path)],
            capture_output=True, text=True, env=_bin_env(),
        )
        if res.returncode == 0 and res.stdout.strip():
            try:
                streams = json.loads(res.stdout).get("streams") or []
                if streams:
                    return int(streams[0]["width"]), int(streams[0]["height"])
            except Exception:
                pass
    ff = find_ffmpeg()
    if ff:
        res = subprocess.run([ff, "-hide_banner", "-i", str(path)], capture_output=True, text=True, env=_bin_env())
        m = re.search(r"Video:.*?(\d{2,5})x(\d{2,5})", res.stderr or "")
        if m:
            return int(m.group(1)), int(m.group(2))
    return 1920, 1080


def _watermark_rect(
    width: int,
    height: int,
    pos: str = "br",
    scale: float = 1.0,
    custom: Optional[tuple[float, float, float, float]] = None,
) -> tuple[int, int, int, int]:
    """Compute watermark box (x, y, w, h) in pixels from the position preset."""
    if pos == "custom" and custom and len(custom) == 4:
        fx, fy, fw, fh = custom
        x = int(round(fx / 100.0 * width))
        y = int(round(fy / 100.0 * height))
        w = int(round(fw / 100.0 * width))
        h = int(round(fh / 100.0 * height))
    else:
        _, _, fw, fh = WATERMARK_BOX
        s = max(0.2, min(3.0, float(scale or 1.0)))
        w = int(round(fw * width * s))
        h = int(round(fh * height * s))
        if pos in ("bl", "tl"):
            x = 0
        elif pos == "bc":
            x = (width - w) // 2
        else:  # br / tr
            x = width - w
        if pos in ("tr", "tl"):
            y = 0
        else:  # br / bl / bc
            y = height - h
    # Keep 1px inside the frame (delogo requirement).
    x = max(1, min(x, width - 3))
    y = max(1, min(y, height - 3))
    w = max(2, min(w, width - 1 - x))
    h = max(2, min(h, height - 1 - y))
    return x, y, w, h


def remove_watermark(
    src: Path,
    dst: Path,
    *,
    mode: str = "smart",
    pos: str = "br",
    scale: float = 1.0,
    custom: Optional[tuple[float, float, float, float]] = None,
    crf: int = 20,
    on_progress: Optional[Callable[[str], None]] = None,
) -> Path:
    """Erase the engine's corner watermark badge from a dubbed MP4.

    Modes: smart (inpaint via delogo), blur, cover (solid box), crop (cut strip).
    """
    dst.parent.mkdir(parents=True, exist_ok=True)
    if mode not in ("smart", "blur", "cover", "crop"):
        mode = "smart"
    w, h = get_video_size(src)
    x, y, bw, bh = _watermark_rect(w, h, pos, scale, custom)
    if on_progress:
        on_progress(f"Cleaning watermark ({mode}) box={x},{y} {bw}x{bh} on {w}x{h}…")

    base_tail = ["-c:v", "libx264", "-preset", "veryfast", "-crf", str(crf),
                 "-pix_fmt", "yuv420p", "-c:a", "copy", "-movflags", "+faststart"]
    if mode == "crop":
        if y + bh >= h // 2 and y + bh >= h - 4:
            cut_h = max(2, y & ~1)  # bottom strip: keep everything above the badge
            args = ["-i", str(src), "-vf", f"crop={w}:{cut_h}:0:0", *base_tail, str(dst)]
        elif y + bh <= h // 2:
            top_h = max(2, (h - (y + bh)) & ~1)  # top badge: cut from the top
            args = ["-i", str(src), "-vf", f"crop={w}:{top_h}:0:{y + bh}", *base_tail, str(dst)]
        else:
            cut_h = max(2, y & ~1)
            args = ["-i", str(src), "-vf", f"crop={w}:{cut_h}:0:0", *base_tail, str(dst)]
    elif mode == "blur":
        fc = (
            f"[0:v]split=2[base][wm];"
            f"[wm]crop={bw}:{bh}:{x}:{y},boxblur=18:3[blurred];"
            f"[base][blurred]overlay={x}:{y}[v]"
        )
        args = ["-i", str(src), "-filter_complex", fc, "-map", "[v]", "-map", "0:a?", *base_tail, str(dst)]
    elif mode == "cover":
        args = ["-i", str(src), "-vf", f"drawbox=x={x}:y={y}:w={bw}:h={bh}:color=black:t=fill", *base_tail, str(dst)]
    else:  # smart inpainting
        args = ["-i", str(src), "-vf", f"delogo=x={x}:y={y}:w={bw}:h={bh}:show=0", *base_tail, str(dst)]

    res = _run_ffmpeg(args)
    if res.returncode != 0 or not dst.exists() or dst.stat().st_size == 0:
        raise VmegError(f"Watermark removal ({mode}) failed: {(res.stderr or '')[-300:]}")
    return dst


def _has_video_stream(path: Path) -> bool:
    """Return True if the file contains a video stream."""
    probe_exe = find_ffprobe()
    if probe_exe:
        res = subprocess.run(
            [probe_exe, "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=codec_name", "-of", "csv=p=0", str(path)],
            capture_output=True, text=True, env=_bin_env(),
        )
        if res.returncode == 0:
            return bool(res.stdout.strip())
    ff = find_ffmpeg()
    if ff:
        res = subprocess.run([ff, "-hide_banner", "-i", str(path)], capture_output=True, text=True, env=_bin_env())
        return "Video:" in (res.stderr or "")
    return True


def mux_original_video_with_dubbed_audio(
    orig_video: Path,
    dubbed: Path,
    out_path: Path,
    *,
    crf: int = 20,
    reencode_video: bool = False,
    on_progress: Optional[Callable[[str], None]] = None,
) -> Path:
    """Combine the ORIGINAL video frames with the dubbed audio track.

    The engine's watermarked video is discarded completely, so no watermark can
    appear in the result. The output duration is locked to the original clip so
    every part stays perfectly aligned when the parts are joined again.
    """
    out_path.parent.mkdir(parents=True, exist_ok=True)
    dur = get_video_duration(orig_video)
    if on_progress:
        on_progress(f"Muxing original video + dubbed audio ({orig_video.name})...")

    def build(reencode: bool) -> list[str]:
        args = ["-i", str(orig_video), "-i", str(dubbed), "-map", "0:v:0", "-map", "1:a:0?"]
        if reencode:
            args += ["-c:v", "libx264", "-preset", "veryfast", "-crf", str(crf), "-pix_fmt", "yuv420p"]
        else:
            args += ["-c:v", "copy"]
        args += ["-c:a", "aac", "-b:a", "192k", "-ar", "48000", "-ac", "2"]
        if dur > 0.2:
            args += ["-af", "apad", "-t", f"{dur:.3f}"]
        args += ["-movflags", "+faststart", str(out_path)]
        return args

    res = _run_ffmpeg(build(reencode_video))
    if (res.returncode != 0 or not out_path.exists() or out_path.stat().st_size == 0) and not reencode_video:
        if on_progress:
            on_progress("Stream-copy mux failed; re-encoding this part's video...")
        res = _run_ffmpeg(build(True))
    if res.returncode != 0 or not out_path.exists() or out_path.stat().st_size == 0:
        raise VmegError(f"Original-video mux failed ({orig_video.name}): {(res.stderr or '')[-300:]}")
    return out_path


def concat_video_parts_copy(
    parts: list[Path],
    out_path: Path,
    on_progress: Optional[Callable[[str], None]] = None,
    crf: int = 20,
) -> Path:
    """Join parts without re-encoding the video (stream copy) with a safe fallback."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    listing = out_path.parent / f".concat_{out_path.stem}.txt"
    lines = []
    for p in parts:
        ap = str(Path(p).resolve()).replace("'", "'\\''")
        lines.append(f"file '{ap}'")
    listing.write_text("\n".join(lines) + "\n", "utf-8")
    if on_progress:
        on_progress(f"Joining {len(parts)} muxed parts (stream copy, no quality loss)...")
    res = _run_ffmpeg([
        "-f", "concat", "-safe", "0", "-i", str(listing),
        "-c", "copy", "-movflags", "+faststart", str(out_path),
    ])
    if res.returncode != 0 or not out_path.exists() or out_path.stat().st_size == 0:
        if on_progress:
            on_progress("Stream-copy join failed; re-encoding video during join...")
        res2 = _run_ffmpeg([
            "-f", "concat", "-safe", "0", "-i", str(listing),
            "-c:v", "libx264", "-preset", "veryfast", "-crf", str(crf), "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "192k", "-ar", "48000", "-ac", "2",
            "-movflags", "+faststart", str(out_path),
        ])
        if res2.returncode != 0 or not out_path.exists() or out_path.stat().st_size == 0:
            raise VmegError(f"Joining muxed parts failed: {(res2.stderr or res.stderr or '')[-300:]}")
    listing.unlink(missing_ok=True)
    return out_path


def concat_video_parts(
    parts: list[Path],
    out_path: Path,
    on_progress: Optional[Callable[[str], None]] = None,
    crf: int = 20,
) -> Path:
    """Join dubbed MP4 parts with frame-accurate audio/video sync."""
    if not parts:
        raise VmegError("No dubbed video parts to join.")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if len(parts) == 1:
        shutil.copyfile(parts[0], out_path)
        return out_path

    if on_progress:
        on_progress(f"Joining {len(parts)} dubbed parts with A/V sync filter...")

    # Normalize resolution/fps/sample-rate across all VMEG dubbed parts so audio never drifts
    inputs: list[str] = []
    filter_chains: list[str] = []
    concat_inputs: list[str] = []
    for idx, p in enumerate(parts):
        inputs.extend(["-i", str(p)])
        filter_chains.append(f"[{idx}:v:0]setsar=1[v{idx}]")
        if _has_audio_stream(p):
            filter_chains.append(
                f"[{idx}:a:0]aresample=48000:async=1,"
                f"aformat=sample_fmts=fltp:channel_layouts=stereo[a{idx}]"
            )
        else:
            dur = max(0.5, get_video_duration(p))
            filter_chains.append(
                f"anullsrc=channel_layout=stereo:sample_rate=48000:d={dur:.3f}[a{idx}]"
            )
        concat_inputs.append(f"[v{idx}][a{idx}]")

    filter_complex = ";".join(filter_chains) + ";" + "".join(concat_inputs) + f"concat=n={len(parts)}:v=1:a=1[vout][aout]"
    res = _run_ffmpeg([
        *inputs,
        "-filter_complex", filter_complex,
        "-map", "[vout]", "-map", "[aout]",
        "-c:v", "libx264", "-preset", "veryfast", "-crf", str(crf),
        "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-b:a", "192k", "-ar", "48000", "-ac", "2",
        "-movflags", "+faststart",
        str(out_path),
    ])
    if res.returncode == 0 and out_path.exists() and out_path.stat().st_size > 0:
        return out_path

    if on_progress:
        on_progress("Filter concat fallback: trying demuxer concat...")
    listing = out_path.parent / f"{out_path.stem}_concat.txt"
    listing.write_text(
        "".join(f"file '{p.resolve().as_posix()}'\n" for p in parts),
        encoding="utf-8",
    )
    res = _run_ffmpeg([
        "-f", "concat", "-safe", "0", "-i", str(listing),
        "-c:v", "libx264", "-preset", "veryfast", "-crf", str(crf),
        "-pix_fmt", "yuv420p", "-c:a", "aac", "-ar", "48000", "-ac", "2",
        "-movflags", "+faststart", str(out_path),
    ])
    if res.returncode != 0 or not out_path.exists() or out_path.stat().st_size == 0:
        raise VmegError(f"ffmpeg concat failed: {res.stderr[:400]}")
    return out_path


# --------------------------------------------------------------------------- #
# VMEG.ai API Client (requests)
# --------------------------------------------------------------------------- #
def _md5_file(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(2 * 1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _resolve_s3_url(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    val = raw.strip()
    if not val:
        return None
    if val.startswith(("http://", "https://")):
        return val
    return val.replace("s3://s3-vmeg-dev", CDN_DEV).replace("s3://s3-vmeg-pro", CDN_PRO)


class VmegClient:
    """HTTP client for VMEG.ai anime/video dubbing endpoints."""

    def __init__(
        self,
        auth_input: str = "",
        proj_id: str = "",
        web_id: Optional[str] = None,
        timeout: int = 120,
        pool: Optional[GuestIdentityPool] = None,
        on_event: Optional[Callable[[str], None]] = None,
        proxy_for: Optional[Callable[[str], str]] = None,
    ):
        self.base_url = VMEG_BASE
        self.timeout = timeout
        self.pool = pool
        self.on_event = on_event
        self.proxy_for = proxy_for
        self.is_authenticated = bool(auth_input and auth_input.strip())
        self.web_id = web_id or (pool.acquire() if pool else GUEST_WEB_ID)
        self.proj_id = proj_id.strip() or (self.web_id if not self.is_authenticated else "")
        self.proxy_url: Optional[str] = (
            proxy_for(self.web_id) if (proxy_for and not self.is_authenticated) else None
        )
        self._local = threading.local()
        self._cookies: dict[str, str] = {}
        self._extra_headers = self._build_headers(self.web_id)

        if self.is_authenticated:
            self._parse_auth(auth_input.strip())

    # -- guest identity handling ------------------------------------------ #
    @staticmethod
    def _build_headers(web_id: str) -> dict[str, str]:
        idx = int(hashlib.sha256(web_id.encode()).hexdigest()[:8], 16) % len(_UA_POOL)
        return {
            "User-Agent": _UA_POOL[idx],
            "Origin": VMEG_BASE,
            "Referer": f"{VMEG_BASE}/tools/anime-dubbing/",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9,hi;q=0.8",
            "Sec-Fetch-Site": "same-origin",
            "Sec-Fetch-Mode": "cors",
        }

    def rotate_guest_identity(self, reason: str = "") -> str:
        """Bind this client to a brand-new (or pooled) guest browser identity."""
        if self.is_authenticated:
            return self.web_id
        new_id = self.pool.acquire(fresh=True) if self.pool else uuid.uuid4().hex
        self.web_id = new_id
        self.proj_id = new_id
        self.proxy_url = self.proxy_for(new_id) if self.proxy_for else None
        self._extra_headers = self._build_headers(new_id)
        self._local = threading.local()  # drop per-thread cookies for the old identity
        if self.on_event:
            self.on_event(f"rotated guest identity -> {new_id[:10]}… {reason}".strip())
        return new_id

    def guest_quota_remaining(self) -> Optional[int]:
        if self.is_authenticated:
            return None
        q = self.get_guest_quota()
        rem = q.get("remaining")
        if rem is None and q.get("used") is not None and q.get("limit") is not None:
            try:
                rem = int(q["limit"]) - int(q["used"])
            except Exception:
                rem = None
        try:
            return int(rem) if rem is not None else None
        except Exception:
            return None

    def prepare_guest(self) -> None:
        """Make sure the bound guest identity + egress has trial quota free."""
        if self.is_authenticated:
            return
        if self.proxy_for is None:
            # No IP rotation: VMEG's media trial is keyed to the egress IP, so a
            # fresh web-id alone cannot mint more quota. Let the caller decide.
            return
        last_reason = ""
        for _ in range(10):
            try:
                rem = self.guest_quota_remaining()
                last_reason = "quota=0"
            except VmegError as exc:
                # Dead circuit / blocked exit — burn the identity and rotate.
                rem = None
                last_reason = f"egress error ({str(exc)[:60]})"
            if rem is not None and self.pool:
                self.pool.mark_used(self.web_id, rem)
            if rem is None or rem > 0:
                return
            if self.pool:
                self.pool.mark_exhausted(self.web_id)
            self.rotate_guest_identity(last_reason)
        raise GuestQuotaExceeded(
            "No guest exit with free trial quota found after 10 rotations. "
            "Try again later or supply more proxies in VMEG_PROXIES."
        )

    def _parse_auth(self, raw: str) -> None:
        # Accepts either a full browser Cookie string ("Authorization=...; foo=bar")
        # or a raw Authorization token / JWT.
        if "=" in raw and (";" in raw or raw.lower().startswith("authorization=")):
            for part in raw.split(";"):
                if "=" not in part:
                    continue
                k, v = part.split("=", 1)
                k, v = k.strip(), v.strip()
                if k:
                    self._cookies[k] = v
        else:
            tok = raw[7:].strip() if raw.lower().startswith("bearer ") else raw
            self._cookies["Authorization"] = tok

    @property
    def session(self) -> requests.Session:
        s = getattr(self._local, "session", None)
        if s is None:
            s = requests.Session()
            s.headers.update(self._extra_headers)
            for k, v in self._cookies.items():
                s.cookies.set(k, v, domain="www.vmeg.ai")
                s.cookies.set(k, v, domain=".vmeg.ai")
            self._local.session = s
        return s

    def _req(
        self,
        method: str,
        path: str,
        *,
        params: Optional[dict[str, Any]] = None,
        json_body: Optional[dict[str, Any]] = None,
        guest: Optional[bool] = None,
        direct: bool = False,
    ) -> dict[str, Any]:
        use_guest = (not self.is_authenticated) if guest is None else guest
        q = dict(params or {})
        q["req_id"] = uuid.uuid4().hex
        headers: dict[str, str] = {}
        if use_guest:
            headers["X-Web-Id"] = self.web_id
        url = f"{self.base_url}{path}"
        proxies = None if (direct or not self.proxy_url) else {"http": self.proxy_url, "https": self.proxy_url}

        last_err: Optional[Exception] = None
        for attempt in range(4):
            try:
                resp = self.session.request(
                    method,
                    url,
                    params=q,
                    json=json_body,
                    headers=headers,
                    timeout=self.timeout,
                    proxies=proxies,
                )
            except requests.RequestException as exc:
                last_err = exc
                if attempt < 3:
                    time.sleep(2 ** attempt)
                    continue
                raise VmegError(f"Network error calling {path}: {exc}") from exc

            if resp.status_code in (429, 502, 503, 504) and attempt < 3:
                time.sleep(min(20, 2 ** attempt + 1))
                continue

            if use_guest and resp.status_code in (403, 407):
                raise GuestEgressBlocked(f"{path} blocked on this egress (HTTP {resp.status_code}).")

            try:
                payload = resp.json()
            except ValueError as exc:
                if use_guest and resp.status_code in (403, 429, 503):
                    raise GuestEgressBlocked(f"{path} blocked on this egress (HTTP {resp.status_code}).") from exc
                raise VmegError(f"{path} -> HTTP {resp.status_code}: {resp.text[:300]}") from exc

            code = payload.get("code")
            if resp.status_code == 401 or code == 401:
                raise VmegError("Authentication failed (HTTP 401).")
            if resp.status_code >= 400 or code != 0:
                err_code = payload.get("errorCode") or ""
                msg = payload.get("errorMsg") or payload.get("message") or f"HTTP {resp.status_code}"
                if err_code == "LANDING_TRIAL_EXHAUSTED" or "LANDING_TRIAL_EXHAUSTED" in str(msg):
                    raise GuestQuotaExceeded(
                        f"Guest identity {self.web_id[:10]}… used up its trial quota on this exit IP."
                    )
                raise VmegError(f"{path} failed ({err_code or code}): {msg}")
            return payload

        raise VmegError(f"{path} failed: {last_err}")

    # -- discovery & quota ------------------------------------------------ #
    @staticmethod
    def _unwrap(payload: dict[str, Any]) -> dict[str, Any]:
        data = payload.get("data") if isinstance(payload, dict) else None
        return data if isinstance(data, dict) else (payload or {})

    def get_guest_quota(self, bucket: str = "video-translation") -> dict[str, Any]:
        payload = self._req(
            "GET",
            "/api/video/guest/landing-trial/quota",
            params={"bucket": bucket},
            guest=True,
        )
        return self._unwrap(payload)

    def ensure_proj_id(self) -> str:
        if self.proj_id:
            return self.proj_id
        if not self.is_authenticated:
            self.proj_id = self.web_id
            return self.proj_id

        data = self._req("GET", "/api/project/list", params={"currentPage": 1, "pageSize": 20}, guest=False)
        node = data.get("data")
        candidates: list[dict[str, Any]] = []
        if isinstance(node, list):
            candidates = [x for x in node if isinstance(x, dict)]
        elif isinstance(node, dict):
            for key in ("records", "list", "items", "projects"):
                if isinstance(node.get(key), list):
                    candidates = [x for x in node[key] if isinstance(x, dict)]
                    break
            if not candidates and (node.get("id") or node.get("projId")):
                candidates = [node]

        for item in candidates:
            pid = item.get("projId") or item.get("id")
            if pid:
                self.proj_id = str(pid)
                return self.proj_id

        raise VmegError(
            "Could not auto-detect VMEG Project ID from /api/project/list. "
            "Please enter your Project ID (projId) manually."
        )

    def get_credit_details(self) -> dict[str, Any]:
        pid = self.ensure_proj_id()
        return self._req(
            "GET",
            "/api/project/get-subscription-plan-and-credit-details",
            params={"projId": pid},
            guest=False,
        )

    # -- upload ----------------------------------------------------------- #
    def upload_video(
        self,
        file_path: Path,
        on_progress: Optional[Callable[[float, str], None]] = None,
    ) -> dict[str, Any]:
        """Upload a local video to VMEG (direct <=10MB or multipart >10MB).

        In guest mode the upload is transparently re-bound to a fresh identity
        if the current one runs out of trial quota mid-flight.
        """
        guest = not self.is_authenticated
        size = file_path.stat().st_size
        ext = file_path.suffix.lstrip(".").lower() or "mp4"
        clean_name = re.sub(r"\s+", "", file_path.name) or f"video.{ext}"
        content_type = mimetypes.guess_type(file_path.name)[0] or "video/mp4"

        if on_progress:
            on_progress(0.05, f"Hashing {file_path.name} ({size / 1048576:.1f} MB)...")
        file_hash = _md5_file(file_path)

        attempts = GUEST_MAX_PART_ATTEMPTS if guest else 1
        last_exc: Optional[Exception] = None
        for attempt in range(1, attempts + 1):
            pid = self.ensure_proj_id()
            try:
                if size <= PART_SIZE:
                    return self._upload_direct(file_path, pid, guest, file_hash, ext, clean_name, content_type, on_progress)
                try:
                    return self._upload_multipart(file_path, pid, guest, size, file_hash, ext, clean_name, content_type, on_progress)
                except GuestQuotaExceeded:
                    raise
                except Exception as exc:
                    if on_progress:
                        on_progress(0.15, f"Multipart failed ({exc}); falling back to direct upload...")
                    return self._upload_direct(file_path, pid, guest, file_hash, ext, clean_name, content_type, on_progress)
            except GuestQuotaExceeded as exc:
                last_exc = exc
                if not guest or attempt >= attempts:
                    raise
                if self.pool:
                    self.pool.mark_exhausted(self.web_id)
                self.rotate_guest_identity("upload quota hit")
                if on_progress:
                    on_progress(0.05, f"Trial quota spent — switching to fresh identity #{attempt + 1}…")
        raise last_exc or VmegError("Guest upload failed.")

    def _upload_direct(
        self,
        file_path: Path,
        proj_id: str,
        guest: bool,
        file_hash: str,
        ext: str,
        clean_name: str,
        content_type: str,
        on_progress: Optional[Callable[[float, str], None]],
    ) -> dict[str, Any]:
        gen_path = "/api/material/guest/gen-upload-url" if guest else "/api/material/gen-upload-url"
        meta_path = "/api/material/guest/r-v-metadata" if guest else "/api/material/r-v-metadata"

        gen_res = self._req(
            "POST",
            gen_path,
            json_body={
                "projId": proj_id,
                "fileHash": file_hash,
                "extName": ext,
                "product": "video-translation",
            },
            guest=guest,
        )
        d = gen_res.get("data") or {}
        if d.get("material"):
            if on_progress:
                on_progress(1.0, "Material matched cache on server.")
            return d["material"]

        upload_url = d.get("url")
        if not upload_url:
            raise VmegError("Server did not return a presigned upload URL.")

        if on_progress:
            on_progress(0.25, f"Uploading {file_path.name} to cloud storage...")
        with open(file_path, "rb") as fh:
            put_res = requests.put(
                upload_url,
                data=fh,
                headers={"Content-Type": content_type},
                timeout=max(300, self.timeout),
            )
        if not (200 <= put_res.status_code < 300):
            raise VmegError(f"S3 upload failed ({put_res.status_code}): {put_res.text[:200]}")

        if on_progress:
            on_progress(0.85, "Validating uploaded video metadata...")
        meta_res = self._req(
            "POST",
            meta_path,
            json_body={
                "projId": proj_id,
                "product": "video-translation",
                "s3Uri": d.get("s3Uri"),
                "skipIfSameSize": True,
                "extName": ext,
                "fileName": clean_name,
                "id": d.get("id"),
                "hash": file_hash,
                "originFileName": file_path.name,
            },
            guest=guest,
        )
        if on_progress:
            on_progress(1.0, "Upload complete.")
        return meta_res.get("data") or {}

    def _upload_multipart(
        self,
        file_path: Path,
        proj_id: str,
        guest: bool,
        size: int,
        file_hash: str,
        ext: str,
        clean_name: str,
        content_type: str,
        on_progress: Optional[Callable[[float, str], None]],
    ) -> dict[str, Any]:
        init_path = "/api/material/guest/multipart/initiate" if guest else "/api/material/multipart/initiate"
        sign_path = "/api/material/guest/multipart/presign-parts" if guest else "/api/material/multipart/presign-parts"
        done_path = "/api/material/guest/multipart/complete" if guest else "/api/material/multipart/complete"

        init_res = self._req(
            "POST",
            init_path,
            json_body={
                "projId": proj_id,
                "product": "video-translation",
                "fileHash": file_hash,
                "extName": ext,
                "contentType": content_type,
                "fileSize": size,
            },
            guest=guest,
        )
        init_data = init_res.get("data") or {}
        if init_data.get("material"):
            if on_progress:
                on_progress(1.0, "Material matched cache on server.")
            return init_data["material"]

        mat_id = init_data.get("id")
        upload_id = init_data.get("uploadId")
        if not mat_id or not upload_id:
            raise VmegError("Multipart initiate did not return id/uploadId.")

        total_parts = (size + PART_SIZE - 1) // PART_SIZE
        part_nums = list(range(1, total_parts + 1))

        sign_res = self._req(
            "POST",
            sign_path,
            json_body={
                "projId": proj_id,
                "product": "video-translation",
                "id": mat_id,
                "uploadId": upload_id,
                "fileHash": file_hash,
                "extName": ext,
                "partNumbers": part_nums,
            },
            guest=guest,
        )
        urls = {item["partNumber"]: item["url"] for item in (sign_res.get("data") or {}).get("urls", [])}
        if len(urls) != total_parts:
            raise VmegError("Presigned part URLs count mismatch.")

        uploaded_parts: list[dict[str, Any]] = []
        with open(file_path, "rb") as fh:
            for pnum in part_nums:
                offset = (pnum - 1) * PART_SIZE
                fh.seek(offset)
                chunk = fh.read(PART_SIZE)
                put_res = None
                for attempt in range(3):
                    try:
                        put_res = requests.put(urls[pnum], data=chunk, timeout=300)
                        if 200 <= put_res.status_code < 300:
                            break
                    except requests.RequestException:
                        if attempt == 2:
                            raise
                        time.sleep(2 ** attempt)
                if put_res is None or not (200 <= put_res.status_code < 300):
                    code = put_res.status_code if put_res is not None else "no-response"
                    raise VmegError(f"Multipart part {pnum} upload failed ({code})")
                etag = (put_res.headers.get("ETag") or "").strip('"')
                uploaded_parts.append({"partNumber": pnum, "eTag": etag})
                if on_progress:
                    on_progress(0.1 + 0.8 * (pnum / total_parts), f"Uploaded part {pnum}/{total_parts}...")

        comp_res = self._req(
            "POST",
            done_path,
            json_body={
                "projId": proj_id,
                "product": "video-translation",
                "id": mat_id,
                "uploadId": upload_id,
                "fileHash": file_hash,
                "extName": ext,
                "fileName": clean_name,
                "originFileName": file_path.name,
                "parts": uploaded_parts,
            },
            guest=guest,
        )
        if on_progress:
            on_progress(1.0, "Multipart upload complete.")
        return comp_res.get("data") or {}

    # -- dubbing task submission & polling -------------------------------- #
    def create_dub_task(
        self,
        material: dict[str, Any],
        *,
        source_lang: str = "auto",
        target_lang: str = "hi-IN",
        voice_style: str = "consistent",
        keep_bgm: bool = True,
        dynamic_duration: bool = True,
        separation_mode: str = "vocals",
        asr_mode: str = "normal",
        dubbing_version: str = "v2",
        translation_prompt: str = "",
        youtube_url: str = "",
    ) -> str:
        pid = self.ensure_proj_id()
        guest = not self.is_authenticated

        mat_id = material.get("id")
        if not mat_id and not youtube_url:
            raise VmegError("Missing material ID from upload.")

        source_label = "auto" if source_lang == "auto" else source_lang
        target_label = "Hindi (India)" if target_lang == "hi-IN" else target_lang
        timbre_method = "smart" if voice_style in ("smart", "auto", "manual") else "clone"

        # Map ASR mode: "normal" (Audio Standard), "pro" (Audio Premium), "pro_video" (Audio + Subtitles)
        transcribe_video = asr_mode == "pro_video"
        transcribe_mode = "pro" if asr_mode in ("pro", "pro_video") and not guest else "normal"

        # Map dubbing version & contentGenre per VMEG taskFormPreset
        genre = "drama"
        voice_clone_cfg: dict[str, Any] = {
            "style": voice_style,
            "dubbing_version": "v2",
            "ref_audio": "vocal",
        }
        if not guest and dubbing_version == "v2.5":
            genre = "drama_retry"
            voice_clone_cfg["dubbing_version"] = "v2.5"
        elif not guest and dubbing_version == "v3":
            genre = "drama_v3"
            voice_clone_cfg["dubbing_version"] = "v3"
            if voice_style not in ("smart", "auto", "manual"):
                voice_clone_cfg["provider"] = "FA_CVC"
                voice_clone_cfg["mode"] = "mix"

        clean_prompt = (translation_prompt or "").strip()[:500]

        fronted_form = {
            "translationType": "video",
            "currentStep": 1,
            "materialList": [material] if material else [],
            "multiFileMaterialList": [],
            "srtFile": [],
            "targetSrtFile": [],
            "multiLanguageMode": False,
            "originalLanguage": {"label": source_label, "value": source_lang},
            "targetLanguage": {"label": target_label, "value": target_lang},
            "targetLanguages": [],
            "numberOfSpeaker": 0,
            "contentGenre": genre,
            "voiceSelectWay": voice_style,
            "youtubeUrl": youtube_url or None,
            "autoCreateFolder": True,
            "scriptList": [],
            "voiceList": [],
            "videoTemplates": [],
            "videoAnimation": None,
            "lipSync": False,
            "useHd": False,
            "thirdPartyVideoQuality": "720",
            "dynamicDuration": dynamic_duration,
            "removeOriginSubtitles": False,
            "keepOriginalVideoSound": keep_bgm,
            "enhanceTts": False,
            "systemProvided": 0,
            "folder": "default",
            "isSingleFileTranslation": True,
            "asrModel": transcribe_mode,
            "transcribeVideo": transcribe_video,
            "translationModel": "default",
            "separationModel": separation_mode,
            "translationPrompt": clean_prompt,
            "allowStutter": True,
            "withTranslate": False,
            "dubbingEngine": "vmeg",
            "cloningStrength": 7,
        }

        payload: dict[str, Any] = {
            "projId": pid,
            "config": {
                "frontedForm": json.dumps(fronted_form, separators=(",", ":")),
                "materialId": mat_id,
                "youtubeUrl": youtube_url or None,
                "thirdPartyVideoQuality": "720",
                "systemProvided": 0,
                "caption_remove": {"enable": False},
                "keep_bgm": {"enable": keep_bgm},
                "enhance": {"tts": False},
                "lipsync": {"enable": False},
                "dynamic_video_length": {"enable": dynamic_duration},
                "visual_text": {"enable": False},
                "language": {"source": source_lang, "target": target_lang},
                "transcribe": {
                    "mode": transcribe_mode,
                    "video": transcribe_video,
                    "dubbing_tags": False,
                    "singing_lyrics": False,
                },
                "translate": {
                    "mode": "default",
                    "prompt": clean_prompt,
                    "glossaryIds": [],
                    "allow_stutter": True,
                },
                "pronunciationIds": [],
                "separation": {"mode": separation_mode},
                "voice_clone": voice_clone_cfg,
                "text": {
                    "font_path": "s3://s3-vmeg-pro/materials/font/",
                    "template": None,
                    "subtitle": False,
                    "detail": "",
                },
                "voice_speakers": {
                    "speaker_num": "auto",
                    "timbre_method": timbre_method,
                    "selected_voices_public_list": [],
                    "selected_voices_clone_list": [],
                },
            },
        }
        if guest:
            payload["variant"] = "onpage_trial"

        endpoint = (
            "/api/video/translation/guest/task-instant/create"
            if guest
            else "/api/video/translation/task-instant/create"
        )
        res = self._req("POST", endpoint, json_body=payload, guest=guest)
        data = res.get("data") or {}
        task_id = data.get("id") or data.get("taskId")
        if not task_id and isinstance(data.get("taskIdList"), list) and data["taskIdList"]:
            task_id = data["taskIdList"][0]
        if not task_id:
            raise VmegError(f"Dubbing engine did not return a taskId: {json.dumps(res)[:300]}")
        return str(task_id)

    def get_task_status(self, task_id: str) -> Optional[dict[str, Any]]:
        pid = self.ensure_proj_id()
        guest = not self.is_authenticated
        endpoint = "/api/video/guest/task/list" if guest else "/api/video/task/list"
        res = self._req(
            "GET",
            endpoint,
            params={
                "projId": pid,
                "id": task_id,
                "currentPage": 1,
                "pageSize": 20,
                "orderBy": "create_time",
                "order": "desc",
            },
            guest=guest,
            direct=True,
        )
        records = ((res.get("data") or {}).get("records")) or []
        match = None
        for rec in records:
            if str(rec.get("id")) == str(task_id):
                match = rec
                break
        if match is None and records:
            match = records[0]
        if match and isinstance(match.get("childList"), list) and match["childList"]:
            children = match["childList"]
            if str(match.get("state") or "").lower() == "failed":
                fin = next((c for c in children if str(c.get("state") or "").lower() == "finished"), None)
                if fin:
                    return fin
            first_child = children[0]
            if str(first_child.get("state") or "").lower() in ("running", "pending"):
                match = dict(match)
                match["state"] = first_child.get("state")
        return match

    def get_result_media_url(self, task_id: str) -> Optional[str]:
        pid = self.ensure_proj_id()
        guest = not self.is_authenticated
        endpoint = "/api/video/guest/list" if guest else "/api/video/list"
        res = self._req(
            "GET",
            endpoint,
            params={
                "projId": pid,
                "taskId": task_id,
                "currentPage": 1,
                "pageSize": 5,
                "orderBy": "create_time",
                "order": "desc",
            },
            guest=guest,
            direct=True,
        )
        records = ((res.get("data") or {}).get("records")) or []
        if not records:
            return None
        rec = records[0]
        for key in ("addressUrl", "address", "audioUrl"):
            url = _resolve_s3_url(rec.get(key))
            if url:
                return url
        return None

    def wait_and_download(
        self,
        task_id: str,
        out_path: Path,
        *,
        poll_interval: int = 6,
        timeout: int = 3600,
        on_tick: Optional[Callable[[str, float, str], None]] = None,
    ) -> Path:
        start = time.time()
        while True:
            elapsed = time.time() - start
            if elapsed > timeout:
                raise VmegError(f"Task {task_id} timed out after {int(elapsed)}s.")

            rec = self.get_task_status(task_id)
            state = str((rec or {}).get("state") or "pending").lower()
            pct_val = 0.0
            prog = (rec or {}).get("progress")
            if isinstance(prog, list) and prog and isinstance(prog[0], dict):
                try:
                    pct_val = float(prog[0].get("progress") or 0.0)
                except Exception:
                    pct_val = 0.0

            if on_tick:
                on_tick(state, pct_val, f"Engine status: {state} ({pct_val:.0f}%) · {int(elapsed)}s")

            if state == "finished":
                media_url = None
                for _ in range(10):
                    media_url = self.get_result_media_url(task_id)
                    if not media_url and rec:
                        for key in ("addressUrl", "address"):
                            media_url = _resolve_s3_url(rec.get(key))
                            if media_url:
                                break
                    if media_url:
                        break
                    time.sleep(3)
                if not media_url:
                    raise VmegError(f"Task {task_id} finished, but no downloadable video URL was returned.")
                self._download_file(media_url, out_path)
                return out_path

            if state in ("failed", "canceled", "cancelled"):
                reason = (rec or {}).get("errorMsg") or (rec or {}).get("failReason") or state
                raise VmegError(f"Dub task {task_id} {state}: {reason}")

            time.sleep(poll_interval)

    def _download_file(self, url: str, out_path: Path) -> None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        # CDN downloads are public; go direct for full speed.
        with requests.get(url, stream=True, timeout=300) as resp:
            resp.raise_for_status()
            with open(out_path, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=1 << 18):
                    if chunk:
                        fh.write(chunk)
        if not out_path.exists() or out_path.stat().st_size == 0:
            raise VmegError(f"Downloaded empty file from {url}")


# --------------------------------------------------------------------------- #
# Pipeline Orchestrator (Split -> Upload & Dub Parts -> Join)
# --------------------------------------------------------------------------- #
@dataclass
class DubJobConfig:
    source_path: Optional[Path]
    youtube_url: str = ""
    auth_input: str = ""
    proj_id: str = ""
    source_lang: str = "auto"
    target_lang: str = "hi-IN"
    voice_style: str = "consistent"
    keep_bgm: bool = True
    dynamic_duration: bool = True
    separation_mode: str = "vocals"
    asr_mode: str = "normal"
    dubbing_version: str = "v2"
    translation_prompt: str = ""
    chunk_minutes: float = 3.0
    parallel: int = 2
    reencode_split: bool = False
    video_mode: str = "original"    # original (original frames + dubbed audio) | engine (engine video + cleaner)
    remove_watermark: bool = True
    watermark_mode: str = "smart"   # smart | blur | cover | crop
    watermark_pos: str = "br"       # br | bl | tr | tl | bc | custom
    watermark_scale: float = 1.0
    wm_custom: tuple[float, float, float, float] = (74.5, 85.5, 25.4, 14.5)  # x%, y%, w%, h%
    output_quality: str = "balanced"  # high | balanced | small | tiny


def _job_store_payload_locked() -> dict[str, Any]:
    jobs = sorted(JOBS.values(), key=lambda j: float(j.get("created_at") or 0))
    if len(jobs) > JOBS_MAX_STORED:
        jobs = jobs[-JOBS_MAX_STORED:]
    return {"version": 2, "saved_at": time.time(), "jobs": jobs}


def _write_jobs_now() -> None:
    with JOBS_LOCK:
        text = json.dumps(
            _job_store_payload_locked(),
            ensure_ascii=False,
            separators=(",", ":"),
        )
    tmp = JOBS_STORE.with_suffix(".json.tmp")
    try:
        tmp.write_text(text, "utf-8")
        os.replace(tmp, JOBS_STORE)
    except OSError:
        pass


def _jobs_writer_loop() -> None:
    while True:
        JOBS_DIRTY.wait()
        time.sleep(0.6)
        JOBS_DIRTY.clear()
        try:
            _write_jobs_now()
        except Exception:
            pass


def _mark_jobs_dirty() -> None:
    JOBS_DIRTY.set()


def _flush_jobs() -> None:
    JOBS_DIRTY.clear()
    try:
        _write_jobs_now()
    except Exception:
        pass


def _load_jobs() -> None:
    """Restore task history after a restart so the browser can be closed freely."""
    if not JOBS_STORE.is_file():
        return
    try:
        data = json.loads(JOBS_STORE.read_text("utf-8"))
    except Exception:
        return
    records = data.get("jobs") if isinstance(data, dict) else data
    if not isinstance(records, list):
        return
    now = time.time()
    with JOBS_LOCK:
        for rec in records:
            if not isinstance(rec, dict) or not rec.get("id"):
                continue
            job_id = str(rec["id"])
            if job_id in JOBS:
                continue
            rec.setdefault("created_at", now)
            rec.setdefault("updated_at", rec.get("created_at") or now)
            rec.setdefault("parts", [])
            rec.setdefault("logs", [])
            rec.setdefault("progress", 0.0)
            rec.setdefault("source", "")
            if rec.get("state") not in ("done", "error"):
                rec["state"] = "error"
                rec["stage"] = "error"
                rec["message"] = "Server restart hua, yeh task adhoora reh gaya. Dobara upload karo."
                rec["error"] = rec.get("error") or "Server restart interrupted this task."
                rec.setdefault("logs", []).append(
                    "[boot] Server restarted before this task finished."
                )
            if rec.get("output") and not (DOWNLOADS_DIR / f"{job_id}.mp4").is_file():
                rec["output"] = None
                if rec.get("state") == "done":
                    rec["state"] = "error"
                    rec["stage"] = "error"
                    rec["message"] = "Result file server se mit gaya (storage reset). Dobara dub karo."
                    rec["error"] = (
                        "Finished MP4 is no longer on the server. Re-run the dub or "
                        "mount a persistent data folder for the app."
                    )
            JOBS[job_id] = rec
    _mark_jobs_dirty()


def _start_jobs_writer() -> None:
    global _JOBS_WRITER_STARTED
    if _JOBS_WRITER_STARTED:
        return
    _JOBS_WRITER_STARTED = True
    threading.Thread(target=_jobs_writer_loop, name="jobs-writer", daemon=True).start()


def _job_summary(job: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "id", "state", "stage", "progress", "message", "created_at",
        "updated_at", "source", "output", "total_parts", "error", "kind",
    )
    snap = {k: job.get(k) for k in keys}
    job_id = str(job.get("id") or "")
    ready = bool(job.get("output") and (DOWNLOADS_DIR / f"{job_id}.mp4").is_file())
    snap["download_ready"] = ready
    if not ready:
        snap["output"] = None
    return snap


_load_jobs()
_start_jobs_writer()
atexit.register(_flush_jobs)


def _update_job(job_id: str, **fields: Any) -> None:
    with JOBS_LOCK:
        job = JOBS.get(job_id)
        if job is not None:
            job.update(fields)
            job["updated_at"] = time.time()
    _mark_jobs_dirty()


def _append_log(job_id: str, msg: str) -> None:
    stamp = time.strftime("%H:%M:%S")
    line = f"[{stamp}] {msg}"
    with JOBS_LOCK:
        job = JOBS.get(job_id)
        if job is not None:
            logs = job.setdefault("logs", [])
            logs.append(line)
            if len(logs) > 120:
                del logs[:-120]
            job["updated_at"] = time.time()
    _mark_jobs_dirty()


def _set_part(job_id: str, idx: int, **fields: Any) -> None:
    with JOBS_LOCK:
        job = JOBS.get(job_id)
        if job is not None and 0 <= idx < len(job.get("parts", [])):
            job["parts"][idx].update(fields)
            job["updated_at"] = time.time()
    _mark_jobs_dirty()


def run_dub_pipeline(job_id: str, cfg: DubJobConfig) -> None:
    work = WORK_DIR / job_id
    work.mkdir(parents=True, exist_ok=True)

    try:
        guest_mode = not (cfg.auth_input or "").strip()
        identity_pool = GuestIdentityPool() if guest_mode else None
        egress = get_egress() if guest_mode else None
        proxy_for = (lambda wid: egress.proxy_for(wid)) if egress else None
        if guest_mode:
            if egress is None:
                _append_log(
                    job_id,
                    "Guest egress rotation is OFF (no tor binary, no proxy pool). "
                    "The 3-dub trial cap is IP-scoped, so this job may hit it.",
                )
            else:
                ready = egress.ensure()
                st = egress.status()
                _append_log(
                    job_id,
                    f"Guest egress: {st.get('mode')} {'ready' if ready else 'NOT READY'} "
                    f"({st.get('count', st.get('socks_port', ''))}) — fresh IP quota per part.",
                )
        client = VmegClient(
            auth_input=cfg.auth_input,
            proj_id=cfg.proj_id,
            pool=identity_pool,
            proxy_for=proxy_for,
            on_event=(lambda m: _append_log(job_id, f"Guest pool: {m}")) if identity_pool else None,
        )

        def rotate_worthy(exc: Exception) -> bool:
            if isinstance(exc, (GuestQuotaExceeded, GuestEgressBlocked)):
                return True
            msg = str(exc).lower()
            if "dub task" in msg and any(s in msg for s in ("failed", "canceled", "cancelled")):
                return True
            return any(s in msg for s in ("network error", "http 403", "http 407", "http 429", "timed out", "blocked on this egress"))

        # Direct YouTube URL flow (single job handled by VMEG directly)
        if cfg.youtube_url and not cfg.source_path:
            _update_job(
                job_id,
                state="running",
                stage="dub",
                progress=0.15,
                message="Submitting link to the dubbing engine...",
                parts=[{"index": 1, "state": "dubbing", "progress": 10, "message": "Submitting URL"}],
            )
            _append_log(job_id, f"Submitting video URL: {cfg.youtube_url}")

            url_attempts = GUEST_MAX_PART_ATTEMPTS if (guest_mode and egress) else 1
            task_id = ""
            for attempt in range(1, url_attempts + 1):
                try:
                    if guest_mode:
                        client.prepare_guest()
                    task_id = client.create_dub_task(
                        {},
                        source_lang=cfg.source_lang,
                        target_lang=cfg.target_lang,
                        voice_style=cfg.voice_style,
                        keep_bgm=cfg.keep_bgm,
                        dynamic_duration=cfg.dynamic_duration,
                        separation_mode=cfg.separation_mode,
                        asr_mode=cfg.asr_mode,
                        dubbing_version=cfg.dubbing_version,
                        translation_prompt=cfg.translation_prompt,
                        youtube_url=cfg.youtube_url,
                    )
                    break
                except VmegError as exc:
                    if not guest_mode or attempt >= url_attempts or not rotate_worthy(exc):
                        raise
                    if isinstance(exc, GuestQuotaExceeded) and identity_pool:
                        identity_pool.mark_exhausted(client.web_id)
                    client.rotate_guest_identity("URL task quota/egress hit")
                    _append_log(job_id, f"Guest egress/identity burned, retrying URL on identity #{attempt + 1}…")

            _set_part(job_id, 0, task_id=task_id, message=f"Task {task_id}")
            _append_log(job_id, f"Created dub task: {task_id}")

            out_file = DOWNLOADS_DIR / f"{job_id}.mp4"
            client.wait_and_download(
                task_id,
                out_file,
                on_tick=lambda st, pct, msg: (
                    _set_part(job_id, 0, state=st, progress=pct, message=msg),
                    _update_job(job_id, stage="dub", progress=0.2 + 0.75 * (pct / 100.0), message=msg),
                ),
            )
            _set_part(job_id, 0, state="done", progress=100, message="Downloaded")
            url_mode = (cfg.video_mode or "original").lower()
            out_crf = OUTPUT_QUALITY_CRF.get((cfg.output_quality or "balanced").lower(), 20)
            if cfg.remove_watermark or url_mode == "original":
                # URL jobs have no local original file to mux, so clean the engine video.
                _update_job(job_id, state="running", stage="join", progress=0.97,
                            message="Cleaning watermark from output…")
                _append_log(job_id, "URL mode: cleaning watermark from downloaded video.")
                cleaned = DOWNLOADS_DIR / f".clean_{job_id}.mp4"
                remove_watermark(
                    out_file, cleaned,
                    mode=cfg.watermark_mode or "smart",
                    pos=cfg.watermark_pos or "br",
                    scale=cfg.watermark_scale,
                    custom=cfg.wm_custom,
                    crf=out_crf,
                    on_progress=lambda m: _append_log(job_id, m),
                )
                os.replace(cleaned, out_file)
            _set_part(job_id, 0, state="done", progress=100, message="Ready")
            _update_job(
                job_id,
                state="done",
                stage="done",
                progress=1.0,
                message="Dubbed video ready!",
                output=f"/download/{job_id}",
                size_mb=round(out_file.stat().st_size / 1048576, 2),
            )
            return

        if not cfg.source_path or not cfg.source_path.exists():
            raise VmegError("Uploaded source video file is missing.")

        src = cfg.source_path
        ff = find_ffmpeg()
        duration = get_video_duration(src) if ff else 0.0
        chunk_sec = int(round(max(0.0, cfg.chunk_minutes) * 60))

        # Guest trial: ignore the 3-dub wall by slicing the episode into <60s parts,
        # each handled by a fresh browser identity, then joined back into one MP4.
        if guest_mode:
            if not ff:
                raise VmegError(
                    "ffmpeg is required for unlimited dubbing: the trial engine only "
                    "accepts clips <=60s, so long episodes must be split and re-joined. "
                    "Install ffmpeg or run 'pip install imageio-ffmpeg'."
                )
            if duration <= 0:
                raise VmegError(
                    "Could not read the video duration, so it cannot be split into <=60s "
                    "guest-trial parts. Install ffprobe/ffmpeg and try again."
                )
            # Equal chunks, capped at the trial clip limit (avoids tiny tail fragments).
            n_parts = max(1, math.ceil(duration / GUEST_CHUNK_SECONDS))
            chunk_sec = max(5, int(math.ceil(duration / n_parts)))
            if duration <= GUEST_CHUNK_SECONDS:
                chunk_sec = 0  # single clip already inside the trial cap
            _append_log(
                job_id,
                f"Unlimited guest mode: {duration / 60:.1f} min → "
                f"{n_parts} part(s) of ~{chunk_sec or int(duration)}s, identities auto-rotating.",
            )

        # Step 1: Split into parts if requested & longer than chunk_sec
        if chunk_sec > 0:
            if not ff:
                _append_log(job_id, "WARNING: ffmpeg missing — skipping split/join and uploading whole file.")
                parts = [src]
            elif duration > chunk_sec + 2:
                chunk_label = f"{chunk_sec}s guest-trial parts" if guest_mode else f"~{cfg.chunk_minutes:g} min parts"
                _update_job(job_id, state="running", stage="split", progress=0.05,
                            message=f"Splitting {duration / 60:.1f} min anime into {chunk_label}...")
                _append_log(job_id, f"Splitting {src.name} ({duration / 60:.1f} min) into {chunk_sec}s chunks...")
                parts = split_video_parts(
                    src,
                    work / "parts",
                    chunk_seconds=chunk_sec,
                    reencode=cfg.reencode_split,
                    on_progress=lambda m: _append_log(job_id, m),
                )
                # VMEG's trial hard-caps clips at 60s. Stream-copy splitting only cuts
                # on keyframes, so verify and re-encode exactly if a part ran long.
                if guest_mode and len(parts) > 1:
                    oversize = [p for p in parts if get_video_duration(p) > 59.0]
                    if oversize:
                        _append_log(
                            job_id,
                            f"{len(oversize)} copy-split part(s) exceeded 60s — "
                            "re-encoding exact <=55s parts for the trial.",
                        )
                        for p in parts:
                            p.unlink(missing_ok=True)
                        parts = split_video_parts(
                            src,
                            work / "parts",
                            chunk_seconds=chunk_sec,
                            reencode=True,
                            on_progress=lambda m: _append_log(job_id, m),
                        )
                _append_log(job_id, f"Split into {len(parts)} part(s).")
            else:
                parts = [src]
        else:
            parts = [src]

        total_parts = len(parts)
        part_records = [
            {"index": i + 1, "name": p.name, "state": "queued", "progress": 0, "message": "Waiting in queue"}
            for i, p in enumerate(parts)
        ]
        _update_job(
            job_id,
            state="running",
            stage="upload",
            progress=0.10,
            duration=round(duration, 1),
            total_parts=total_parts,
            parts=part_records,
            message=f"Processing {total_parts} part(s) on Harman Cloud...",
        )

        # Ensure projId is resolved once before launching parallel workers
        client.ensure_proj_id()

        dubbed_files: dict[int, Path] = {}
        part_progress: dict[int, float] = {i: 0.0 for i in range(total_parts)}

        def refresh_overall(stage_hint: str, msg: str) -> None:
            avg = sum(part_progress.values()) / max(1, total_parts)
            # Reserve 0.10..0.90 for upload + dubbing + download, 0.90..1.00 for join
            _update_job(job_id, stage=stage_hint, progress=round(0.10 + 0.80 * avg, 4), message=msg)

        def worker_client() -> VmegClient:
            if not guest_mode:
                return client
            # One fresh identity (=> one fresh Tor circuit/exit IP) per part, so
            # parallel parts never share a guest project or an exit's quota.
            wid = identity_pool.acquire(fresh=True) if identity_pool else None
            return VmegClient(
                web_id=wid,
                pool=identity_pool,
                proxy_for=proxy_for,
                on_event=lambda m: _append_log(job_id, f"Guest pool: {m}"),
            )

        def process_one(idx: int, part_path: Path) -> Path:
            label = f"Part {idx + 1}/{total_parts}"
            attempts = GUEST_MAX_PART_ATTEMPTS if (guest_mode and egress) else 1
            last_exc: Optional[Exception] = None

            for attempt in range(1, attempts + 1):
                wc = worker_client()
                try:
                    if guest_mode:
                        # Wait for the egress rotator to be ready instead of
                        # hammering a SOCKS proxy that has not bootstrapped yet.
                        if egress is not None and not egress.status().get("ready"):
                            egress.ensure()
                        wc.prepare_guest()
                except VmegError as exc:
                    last_exc = exc
                    if guest_mode and identity_pool and isinstance(exc, GuestQuotaExceeded):
                        identity_pool.mark_exhausted(wc.web_id)
                    if attempt >= attempts or not rotate_worthy(exc):
                        raise
                    continue

                try:
                    _set_part(
                        job_id, idx, state="uploading", progress=5,
                        message=(f"Uploading to cloud (identity {wc.web_id[:8]}…)" if guest_mode else "Uploading to cloud..."),
                    )
                    _append_log(job_id, f"{label}: uploading {part_path.name} via identity {wc.web_id[:8]}…")

                    def on_up(frac: float, msg: str) -> None:
                        part_progress[idx] = 0.25 * frac
                        _set_part(job_id, idx, state="uploading", progress=round(25 * frac, 1), message=msg)
                        refresh_overall("upload", f"{label}: {msg}")

                    material = wc.upload_video(part_path, on_progress=on_up)
                    _set_part(job_id, idx, state="submitting", progress=28, message="Starting Hindi dubbing...")
                    _append_log(job_id, f"{label}: material uploaded (id={material.get('id')}), creating dub task...")

                    task_id = wc.create_dub_task(
                        material,
                        source_lang=cfg.source_lang,
                        target_lang=cfg.target_lang,
                        voice_style=cfg.voice_style,
                        keep_bgm=cfg.keep_bgm,
                        dynamic_duration=cfg.dynamic_duration,
                        separation_mode=cfg.separation_mode,
                        asr_mode=cfg.asr_mode,
                        dubbing_version=cfg.dubbing_version,
                        translation_prompt=cfg.translation_prompt,
                    )
                    _set_part(job_id, idx, task_id=task_id, state="dubbing", progress=30, message=f"Task {task_id} queued")
                    _append_log(job_id, f"{label}: dub task {task_id} started")

                    out_part = work / "dubbed" / f"dub_{idx:04d}.mp4"

                    def on_tick(st: str, pct: float, msg: str) -> None:
                        norm = 0.30 + 0.65 * (max(0.0, min(100.0, pct)) / 100.0)
                        part_progress[idx] = norm
                        _set_part(job_id, idx, state=st, progress=round(norm * 100, 1), message=msg)
                        refresh_overall("dub", f"{label}: {msg}")

                    wc.wait_and_download(task_id, out_part, on_tick=on_tick)
                    part_progress[idx] = 1.0
                    _set_part(job_id, idx, state="done", progress=100, message="Dubbed & downloaded")
                    _append_log(job_id, f"{label}: dubbed file ready ({out_part.stat().st_size / 1048576:.1f} MB)")
                    if identity_pool and guest_mode:
                        identity_pool.mark_used(wc.web_id)
                    refresh_overall("dub", f"{label} complete")
                    return out_part
                except VmegError as exc:
                    last_exc = exc
                    if identity_pool and isinstance(exc, GuestQuotaExceeded):
                        identity_pool.mark_exhausted(wc.web_id)
                    if attempt >= attempts or not rotate_worthy(exc):
                        raise
                    _append_log(
                        job_id,
                        f"{label}: identity {wc.web_id[:8]}… failed ({str(exc)[:70]}) — "
                        f"rotating egress and retrying ({attempt}/{attempts - 1}).",
                    )
                    _set_part(job_id, idx, state="uploading", progress=2, message="Rotating guest identity…")
                    continue

            raise last_exc or VmegError(f"{label} failed with no usable guest identity.")

        workers = max(1, min(4, cfg.parallel, total_parts))
        if guest_mode:
            workers = max(1, min(3, cfg.parallel, total_parts))
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futs = {executor.submit(process_one, i, p): i for i, p in enumerate(parts)}
            for fut in as_completed(futs):
                idx = futs[fut]
                try:
                    dubbed_files[idx] = fut.result()
                except Exception as exc:
                    _set_part(job_id, idx, state="error", message=str(exc))
                    raise

        ordered = [dubbed_files[i] for i in range(total_parts)]
        final_out = DOWNLOADS_DIR / f"{job_id}.mp4"
        out_crf = OUTPUT_QUALITY_CRF.get((cfg.output_quality or "balanced").lower(), 20)
        mode = (cfg.video_mode or "original").lower()
        original_mode_ok = (
            mode == "original"
            and ff is not None
            and len(parts) == total_parts
            and all(_has_video_stream(p) for p in parts)
        )
        original_done = False
        if original_mode_ok:
            try:
                _update_job(job_id, stage="join", progress=0.93,
                            message="Muxing original video + dubbed audio (watermark-free)...")
                _append_log(job_id, "Output mode: ORIGINAL video frames + dubbed audio — engine watermark is avoided completely.")
                muxed_dir = work / "muxed"
                muxed_parts: list[Path] = []
                for i in range(total_parts):
                    mp = muxed_dir / f"part_{i:04d}.mp4"
                    mux_original_video_with_dubbed_audio(
                        parts[i], ordered[i], mp, crf=out_crf,
                        on_progress=lambda m: _append_log(job_id, m),
                    )
                    muxed_parts.append(mp)
                    _update_job(job_id, stage="join",
                                progress=round(0.93 + 0.04 * (i + 1) / max(1, total_parts), 4),
                                message=f"Muxed part {i + 1}/{total_parts} (original video + dubbed audio)")
                if len(muxed_parts) == 1:
                    shutil.copyfile(muxed_parts[0], final_out)
                else:
                    concat_video_parts_copy(muxed_parts, final_out,
                                            on_progress=lambda m: _append_log(job_id, m), crf=out_crf)
                # Engine video frames were discarded entirely => no watermark to clean here.
                original_done = True
            except Exception as exc:
                _append_log(job_id, f"Original-video mux failed, falling back to engine video + cleaner: {exc}")
                original_done = False

        if not original_done:
            if mode == "original":
                _append_log(job_id, "Original frames unavailable for this input — using engine video + watermark cleaner.")
            if len(ordered) == 1:
                _update_job(job_id, stage="join", progress=0.95, message="Finalizing dubbed video...")
                shutil.copyfile(ordered[0], final_out)
            else:
                _update_job(job_id, stage="join", progress=0.93, message=f"Joining {total_parts} dubbed parts into 1 MP4...")
                _append_log(job_id, f"Joining {total_parts} dubbed MP4 parts...")
                concat_video_parts(ordered, final_out, on_progress=lambda m: _append_log(job_id, m), crf=out_crf)

            if cfg.remove_watermark or mode == "original":
                _update_job(job_id, stage="join", progress=0.97, message="Cleaning watermark from output…")
                _append_log(
                    job_id,
                    f"Watermark cleaner: mode={cfg.watermark_mode} pos={cfg.watermark_pos} ×{cfg.watermark_scale:g}",
                )
                cleaned = work / "clean_final.mp4"
                remove_watermark(
                    final_out,
                    cleaned,
                    mode=cfg.watermark_mode or "smart",
                    pos=cfg.watermark_pos or "br",
                    scale=cfg.watermark_scale,
                    custom=cfg.wm_custom,
                    crf=out_crf,
                    on_progress=lambda m: _append_log(job_id, m),
                )
                os.replace(cleaned, final_out)

        final_dur = get_video_duration(final_out) if ff else duration
        _update_job(
            job_id,
            state="done",
            stage="done",
            progress=1.0,
            duration=round(final_dur, 1),
            size_mb=round(final_out.stat().st_size / 1048576, 2),
            output=f"/download/{job_id}",
            message=f"Dubbed video ready · {final_dur / 60:.1f} min · {total_parts} part(s)",
        )
        _append_log(job_id, f"ALL DONE! Output saved to {final_out.name}")
    except Exception as exc:
        _append_log(job_id, f"ERROR: {exc}")
        _append_log(job_id, traceback.format_exc()[-800:])
        _update_job(job_id, state="error", stage="error", message=str(exc), error=str(exc))
    finally:
        # Clean up large temporary chunks on success; keep final download
        job = JOBS.get(job_id) or {}
        if job.get("state") == "done":
            shutil.rmtree(work, ignore_errors=True)
            if cfg.source_path and cfg.source_path.exists():
                cfg.source_path.unlink(missing_ok=True)


# --------------------------------------------------------------------------- #
# Streaming Multipart Parser (No `cgi` module — works on Python 3.9 - 3.14+)
# --------------------------------------------------------------------------- #
def _header_map(raw: bytes) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in raw.split(b"\r\n"):
        if b":" in line:
            k, v = line.split(b":", 1)
            out[k.strip().lower().decode("latin-1")] = v.strip().decode("utf-8", "replace")
    return out


def _disposition(value: str) -> dict[str, str]:
    params: dict[str, str] = {}
    for seg in value.split(";")[1:]:
        if "=" in seg:
            k, v = seg.split("=", 1)
            params[k.strip().lower()] = v.strip().strip('"')
    return params


def parse_multipart(rfile, boundary: bytes, save_dir: Path, length: int):
    """Stream multipart/form-data fields; file payloads go straight to disk."""
    delim = b"--" + boundary
    sep = b"\r\n" + delim
    buf = b""
    remaining = length

    def fill() -> bool:
        nonlocal buf, remaining
        if remaining <= 0:
            return False
        data = rfile.read(min(1 << 16, remaining))
        if not data:
            return False
        remaining -= len(data)
        buf += data
        return True

    while True:
        j = buf.find(delim)
        if j >= 0:
            buf = buf[j + len(delim):]
            break
        if not fill():
            return

    while True:
        while len(buf) < 2:
            if not fill():
                raise ValueError("truncated multipart body")
        if buf[:2] == b"--":
            return
        if buf[:2] == b"\r\n":
            buf = buf[2:]
        while b"\r\n\r\n" not in buf:
            if not fill():
                raise ValueError("truncated multipart headers")
        head, buf = buf.split(b"\r\n\r\n", 1)
        disp = _disposition(_header_map(head).get("content-disposition", ""))
        name = disp.get("name", "")
        filename = disp.get("filename")

        tmp_path: Optional[Path] = None
        sink = None
        if filename is not None and filename != "":
            tmp_path = save_dir / f".upload-{uuid.uuid4().hex}"
            sink = open(tmp_path, "wb")
        chunks: list[bytes] = []

        while True:
            k = buf.find(sep)
            if k >= 0:
                body = buf[:k]
                if sink:
                    sink.write(body)
                else:
                    chunks.append(body)
                buf = buf[k + len(sep):]
                break
            keep = len(sep) - 1
            if len(buf) > keep:
                body = buf[:-keep]
                if sink:
                    sink.write(body)
                else:
                    chunks.append(body)
                buf = buf[-keep:]
            if not fill():
                if sink:
                    sink.close()
                    if tmp_path:
                        tmp_path.unlink(missing_ok=True)
                raise ValueError("truncated multipart body")

        if sink:
            sink.close()
            yield name, filename, tmp_path
        else:
            yield name, None, b"".join(chunks)


# --------------------------------------------------------------------------- #
# Embedded Mobile-First Web UI (HTML + CSS + JS with Anime Loading Animation)
# --------------------------------------------------------------------------- #
HTML_UI = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
  <title>Harman Dubber Pro</title>
  <style>
    :root {
      --bg: #070913;
      --bg2: #0e1326;
      --card: rgba(16, 22, 43, 0.86);
      --border: rgba(124, 145, 255, 0.18);
      --text: #eef2ff;
      --muted: #93a1c8;
      --cyan: #22d3ee;
      --violet: #8b5cf6;
      --pink: #ec4899;
      --green: #10b981;
      --amber: #f59e0b;
      --red: #ef4444;
      --radius: 18px;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      color: var(--text);
      background:
        radial-gradient(circle at 15% 10%, rgba(139, 92, 246, 0.22), transparent 40%),
        radial-gradient(circle at 85% 15%, rgba(34, 211, 238, 0.16), transparent 42%),
        radial-gradient(circle at 50% 95%, rgba(236, 72, 153, 0.14), transparent 45%),
        linear-gradient(180deg, var(--bg), var(--bg2));
      padding: 16px 14px 48px;
    }
    .wrap { max-width: 780px; margin: 0 auto; }
    header {
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
      gap: 12px; margin-bottom: 18px;
    }
    .brand { display: flex; align-items: center; gap: 12px; }
    .logo {
      width: 44px; height: 44px; border-radius: 14px;
      background: linear-gradient(135deg, var(--cyan), var(--violet), var(--pink));
      display: grid; place-items: center; font-weight: 800; font-size: 19px;
      box-shadow: 0 8px 24px rgba(139, 92, 246, 0.4);
    }
    h1 { margin: 0; font-size: 1.25rem; letter-spacing: -0.02em; }
    .sub { color: var(--muted); font-size: 0.82rem; margin-top: 2px; }
    .pills { display: flex; flex-wrap: wrap; gap: 8px; }
    .pill {
      font-size: 0.75rem; padding: 6px 11px; border-radius: 999px;
      border: 1px solid var(--border); background: rgba(15, 23, 42, 0.75);
      color: var(--muted); display: inline-flex; align-items: center; gap: 6px;
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--amber); }
    .dot.ok { background: var(--green); box-shadow: 0 0 8px var(--green); }
    .dot.bad { background: var(--red); }

    .card {
      background: var(--card);
      backdrop-filter: blur(14px);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px;
      margin-bottom: 16px;
      box-shadow: 0 16px 40px rgba(0, 0, 0, 0.38);
    }
    .card-title {
      font-size: 0.95rem; font-weight: 700; margin: 0 0 12px;
      display: flex; align-items: center; justify-content: space-between; gap: 8px;
    }
    .notice {
      font-size: 0.8rem; line-height: 1.45; color: #c7d2fe;
      background: rgba(139, 92, 246, 0.12); border: 1px solid rgba(139, 92, 246, 0.3);
      border-radius: 12px; padding: 10px 12px; margin-bottom: 14px;
    }
    .dropzone {
      position: relative;
      border: 2px dashed rgba(34, 211, 238, 0.38);
      border-radius: 16px;
      padding: 24px 16px;
      text-align: center;
      cursor: pointer;
      transition: 0.2s ease;
      background: rgba(10, 15, 32, 0.65);
    }
    .dropzone.drag { border-color: var(--pink); background: rgba(236, 72, 153, 0.08); transform: scale(1.01); }
    .dropzone input[type=file] {
      position: absolute; top: 0; left: 0; right: 0; bottom: 0; opacity: 0; width: 100%; height: 100%; cursor: pointer;
    }
    .dz-icon { font-size: 2rem; margin-bottom: 6px; }
    .dz-main { font-weight: 600; font-size: 0.96rem; }
    .dz-sub { color: var(--muted); font-size: 0.8rem; margin-top: 4px; word-break: break-word; }

    .grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; margin-top: 14px; }
    @media (max-width: 560px) { .grid { grid-template-columns: 1fr; } }
    label { display: block; font-size: 0.78rem; color: var(--muted); margin-bottom: 5px; font-weight: 600; }
    input[type=text], input[type=password], input[type=number], select, textarea {
      width: 100%; padding: 10px 12px; border-radius: 12px;
      border: 1px solid var(--border); background: rgba(7, 10, 22, 0.85);
      color: var(--text); font-size: 0.9rem; outline: none;
    }
    input:focus, select:focus, textarea:focus { border-color: var(--cyan); box-shadow: 0 0 0 3px rgba(34, 211, 238, 0.15); }
    textarea { min-height: 66px; resize: vertical; font-family: ui-monospace, monospace; font-size: 0.78rem; }

    .chips { display: flex; flex-wrap: wrap; gap: 7px; margin-top: 6px; }
    .chip {
      border: 1px solid var(--border); background: rgba(15, 23, 42, 0.8);
      color: var(--muted); border-radius: 999px; padding: 6px 11px;
      font-size: 0.76rem; cursor: pointer; transition: 0.15s;
    }
    .chip.active {
      background: linear-gradient(135deg, rgba(34, 211, 238, 0.22), rgba(139, 92, 246, 0.25));
      color: #fff; border-color: var(--cyan);
    }

    .checks { display: flex; flex-wrap: wrap; gap: 14px; margin-top: 14px; }
    .check { display: inline-flex; align-items: center; gap: 7px; font-size: 0.84rem; color: var(--text); cursor: pointer; }
    .check input { width: 17px; height: 17px; accent-color: var(--cyan); }

    .btn {
      width: 100%; margin-top: 16px; padding: 13px 18px; border: 0; border-radius: 14px;
      font-size: 0.98rem; font-weight: 700; color: #fff; cursor: pointer;
      background: linear-gradient(135deg, var(--cyan), var(--violet), var(--pink));
      background-size: 200% 200%;
      box-shadow: 0 10px 28px rgba(139, 92, 246, 0.42);
      transition: transform 0.15s, opacity 0.15s;
    }
    .btn:hover:not(:disabled) { transform: translateY(-1px); }
    .btn:disabled { opacity: 0.55; cursor: not-allowed; }
    .btn-ghost {
      width: auto; margin-top: 0; padding: 7px 12px; font-size: 0.78rem;
      background: rgba(30, 41, 59, 0.8); border: 1px solid var(--border); box-shadow: none;
    }

    /* Loading Animation & Progress Stage */
    .hidden { display: none !important; }
    .loader-hero {
      display: flex; align-items: center; gap: 18px; padding: 12px 4px;
    }
    .orb-wrap {
      position: relative; width: 76px; height: 76px; flex-shrink: 0;
      display: grid; place-items: center;
    }
    .orb-ring {
      position: absolute; top: 0; left: 0; right: 0; bottom: 0; border-radius: 50%;
      border: 3px solid transparent;
      border-top-color: var(--cyan);
      border-right-color: var(--violet);
      animation: spin 1.15s linear infinite;
    }
    .orb-ring2 {
      position: absolute; top: 8px; left: 8px; right: 8px; bottom: 8px; border-radius: 50%;
      border: 3px solid transparent;
      border-bottom-color: var(--pink);
      border-left-color: var(--cyan);
      animation: spinRev 1.6s linear infinite;
    }
    .orb-pct { font-size: 0.92rem; font-weight: 800; color: #fff; }
    .bars {
      display: inline-flex; align-items: flex-end; gap: 3px; height: 18px; margin-left: 8px; vertical-align: middle;
    }
    .bars i {
      display: block; width: 3px; border-radius: 3px; background: var(--cyan);
      animation: wave 0.9s ease-in-out infinite;
    }
    .bars i:nth-child(2) { animation-delay: 0.15s; background: var(--violet); }
    .bars i:nth-child(3) { animation-delay: 0.30s; background: var(--pink); }
    .bars i:nth-child(4) { animation-delay: 0.45s; background: var(--cyan); }
    .paused .orb-ring, .paused .orb-ring2, .paused .bars i { animation-play-state: paused; }

    @keyframes spin { to { transform: rotate(360deg); } }
    @keyframes spinRev { to { transform: rotate(-360deg); } }
    @keyframes wave { 0%, 100% { height: 4px; } 50% { height: 18px; } }

    .pbar-track {
      width: 100%; height: 10px; border-radius: 999px; overflow: hidden;
      background: rgba(15, 23, 42, 0.9); border: 1px solid var(--border); margin: 10px 0 14px;
    }
    .pbar-fill {
      height: 100%; width: 0%; border-radius: 999px;
      background: linear-gradient(90deg, var(--cyan), var(--violet), var(--pink));
      transition: width 0.35s ease;
    }

    .steps {
      display: grid; grid-template-columns: repeat(5, 1fr); gap: 6px; margin-bottom: 14px;
    }
    .step {
      text-align: center; font-size: 0.7rem; padding: 7px 4px; border-radius: 10px;
      background: rgba(15, 23, 42, 0.7); border: 1px solid var(--border); color: var(--muted);
    }
    .step.active { border-color: var(--cyan); color: #fff; background: rgba(34, 211, 238, 0.14); }
    .step.done { border-color: rgba(16, 185, 129, 0.5); color: #a7f3d0; background: rgba(16, 185, 129, 0.12); }

    .parts-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(165px, 1fr)); gap: 9px; margin-top: 10px; }
    .part-card {
      padding: 10px; border-radius: 12px; background: rgba(9, 13, 28, 0.85);
      border: 1px solid var(--border); font-size: 0.76rem;
    }
    .part-top { display: flex; justify-content: space-between; align-items: center; font-weight: 700; margin-bottom: 5px; }
    .badge {
      padding: 2px 7px; border-radius: 999px; font-size: 0.68rem; text-transform: uppercase;
      background: rgba(139, 92, 246, 0.22); color: #ddd6fe;
    }
    .badge.done { background: rgba(16, 185, 129, 0.22); color: #a7f3d0; }
    .badge.error { background: rgba(239, 68, 68, 0.22); color: #fecaca; }

    pre.logs {
      margin: 10px 0 0; padding: 10px; border-radius: 12px; max-height: 180px; overflow: auto;
      background: #04060d; border: 1px solid var(--border); color: #a5b4fc;
      font-size: 0.73rem; line-height: 1.45; white-space: pre-wrap; word-break: break-word;
    }
    video { width: 100%; border-radius: 14px; margin-top: 10px; background: #000; max-height: 360px; }
    .dl-btn {
      display: block; text-align: center; text-decoration: none; margin-top: 12px;
      padding: 13px; border-radius: 14px; font-weight: 700; color: #052e16;
      background: linear-gradient(135deg, #34d399, #22d3ee);
    }
    .err-box {
      margin-top: 10px; padding: 11px 13px; border-radius: 12px;
      background: rgba(239, 68, 68, 0.14); border: 1px solid rgba(239, 68, 68, 0.45);
      color: #fecaca; font-size: 0.84rem;
    }

    .server-card summary { cursor: pointer; }
    .backend-row { display: flex; gap: 8px; margin-top: 8px; flex-wrap: wrap; align-items: center; }
    .backend-row input { flex: 1 1 220px; }
    .tasks-list { display: grid; gap: 8px; margin-top: 10px; }
    .task-row {
      display: flex; align-items: center; justify-content: space-between; gap: 10px;
      flex-wrap: wrap; padding: 10px 11px; border-radius: 12px;
      background: rgba(9, 13, 28, 0.85); border: 1px solid var(--border);
    }
    .task-main { min-width: 0; flex: 1 1 180px; }
    .task-title { font-weight: 700; font-size: 0.85rem; word-break: break-word; }
    .task-meta { color: var(--muted); font-size: 0.73rem; margin-top: 3px; word-break: break-word; }
    .task-actions { display: flex; gap: 6px; flex-shrink: 0; }
    .mini-btn {
      border: 1px solid var(--border); background: rgba(30, 41, 59, 0.8);
      color: var(--text); border-radius: 9px; padding: 7px 11px;
      font-size: 0.74rem; font-weight: 700; cursor: pointer; text-decoration: none;
      display: inline-block;
    }
    .mini-btn.green { color: #052e16; background: linear-gradient(135deg, #34d399, #22d3ee); border: 0; }
    .state-ok { color: #a7f3d0; }
    .state-bad { color: #fecaca; }
    .state-live { color: #a5f3fc; }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div class="brand">
        <div class="logo">あ→अ</div>
        <div>
          <h1>Harman Dubber Pro</h1>
          <div class="sub">Auto Split → AI Dub → Watermark Clean → Join MP4 · tasks server par chalte rehte hain</div>
        </div>
      </div>
      <div class="pills">
        <span class="pill" id="ff-pill"><span class="dot" id="ff-dot"></span><span id="ff-txt">Checking ffmpeg…</span></span>
        <span class="pill" id="quota-pill"><span class="dot ok"></span><span id="quota-txt">Checking guest quota…</span></span>
      </div>
    </header>

    <details class="card server-card hidden" id="server-box">
      <summary class="card-title" style="margin:0;">
        <span>⚙ Server connection</span>
        <span class="sub" id="backend-current" style="font-weight:400;">same server</span>
      </summary>
      <div class="sub" style="margin-top:8px;">
        Vercel / static page hai? Render ya Railway backend ka URL yahan paste karo.
        Same server par chal raha hai to khaali chhod do.
      </div>
      <div class="backend-row">
        <input type="text" id="backend_url" placeholder="https://your-app.onrender.com" />
        <button type="button" class="btn btn-ghost" id="save-backend">Save &amp; connect</button>
        <button type="button" class="btn btn-ghost" id="reset-backend">Use same server</button>
      </div>
      <div class="sub" id="backend-status" style="margin-top:8px;"></div>
    </details>

    <form id="dub-form" class="card" novalidate>
      <div class="card-title">
        <span>1. Source Anime</span>
      </div>

      <div class="notice">
        <strong>Unlimited Guest Mode — no login needed:</strong> No cookies, no account, no sign-in.
        Pick any anime video — Harman Dubber Pro auto-splits long episodes into short parts,
        dubs them on rotating AI identities, cleans the watermark and joins everything back
        into one MP4.
      </div>

      <div class="dropzone" id="dropzone">
        <input type="file" id="file" name="file" accept="video/*,audio/*,.mp4,.mkv,.mov,.webm,.m4v" />
        <div class="dz-icon">🎬</div>
        <div class="dz-main" id="dz-main">Tap to select Anime Video (MP4 / MKV / MOV)</div>
        <div class="dz-sub" id="dz-sub">Or drag &amp; drop · Streams directly to disk for mobile safety</div>
      </div>

      <div style="margin-top: 12px;">
        <label for="youtube_url">Or Paste Video / YouTube URL (optional if uploading a file)</label>
        <input type="text" id="youtube_url" name="youtube_url" placeholder="https://youtu.be/..." />
      </div>

      <div class="grid">
        <div>
          <label for="source_lang">Original Anime Language</label>
          <select id="source_lang" name="source_lang">
            <option value="auto" selected>Auto Detect</option>
            <option value="ja-JP">Japanese (ja-JP)</option>
            <option value="en-US">English (en-US)</option>
            <option value="zh-CN">Chinese (zh-CN)</option>
            <option value="ko">Korean (ko)</option>
          </select>
        </div>
        <div>
          <label for="target_lang">Target Dub Language</label>
          <select id="target_lang" name="target_lang">
            <option value="hi-IN" selected>Hindi (hi-IN)</option>
            <option value="en-US">English (en-US)</option>
            <option value="ta-IN">Tamil (ta-IN)</option>
            <option value="te-IN">Telugu (te-IN)</option>
            <option value="bn-IN">Bengali (bn-IN)</option>
            <option value="ur-PK">Urdu (ur-PK)</option>
          </select>
        </div>
        <div>
          <label for="voice_style">Voice Cloning Style</label>
          <select id="voice_style" name="voice_style">
            <option value="consistent" selected>Consistent Character Clone</option>
            <option value="emotional">Emotional / Expressive Clone</option>
            <option value="smart">Smart AI Dubbing</option>
          </select>
        </div>
        <div>
          <label for="asr_mode">Speech &amp; Subtitle Recognition Accuracy</label>
          <select id="asr_mode" name="asr_mode">
            <option value="pro_video">Audio + On-Screen Subtitles (Best for Hardsub Anime)</option>
            <option value="pro" selected>Audio Only — Premium (High Accuracy)</option>
            <option value="normal">Audio Only — Standard (Lower Credit Cost)</option>
          </select>
        </div>
        <div>
          <label for="dubbing_version">Dubbing Engine Model</label>
          <select id="dubbing_version" name="dubbing_version">
            <option value="v2" selected>Drama v2 (Recommended Anime Clone)</option>
            <option value="v2.5">Drama v2.5 (Enhanced Timing)</option>
            <option value="v3">Drama v3 (Latest Multi-Speaker)</option>
          </select>
        </div>
        <div>
          <label for="separation_mode">Background Music Separation</label>
          <select id="separation_mode" name="separation_mode">
            <option value="vocals" selected>Vocals Isolation (Best for Anime OST/SFX)</option>
            <option value="auto">Auto Separation</option>
          </select>
        </div>
        <div>
          <label for="parallel">Parallel Parts Upload/Dub</label>
          <select id="parallel" name="parallel">
            <option value="1">1 part at a time (safest on mobile)</option>
            <option value="2" selected>2 parts in parallel</option>
            <option value="3">3 parts in parallel</option>
          </select>
        </div>
      </div>

      <div style="margin-top: 12px;">
        <label for="translation_prompt">Translation Style / Character Prompt (optional)</label>
        <input type="text" id="translation_prompt" name="translation_prompt" value="Natural conversational anime dubbing; preserve character names, honorifics, and attack names accurately." />
      </div>

      <div style="margin-top: 14px;">
        <label>Long Anime Auto-Split Part Size (for 20–30+ min episodes)</label>
        <div class="sub" style="margin: 2px 0 8px;">Guest mode ignores this and auto-slices at ≤50s per part, rotating identities — unlimited dubs, then joined back into one MP4.</div>
        <input type="hidden" id="chunk_minutes" name="chunk_minutes" value="3" />
        <div class="chips" id="chunk-chips">
          <button type="button" class="chip" data-min="1">1 min parts</button>
          <button type="button" class="chip active" data-min="3">3 min parts (Recommended)</button>
          <button type="button" class="chip" data-min="5">5 min parts</button>
          <button type="button" class="chip" data-min="10">10 min parts</button>
          <button type="button" class="chip" data-min="0">No Split (Single clip)</button>
        </div>
      </div>

      <div class="checks">
        <label class="check"><input type="checkbox" name="keep_bgm" checked /> Keep Anime BGM &amp; SFX</label>
        <label class="check"><input type="checkbox" name="dynamic_duration" checked /> Sync Speech Speed</label>
        <label class="check"><input type="checkbox" name="reencode_split" /> Accurate Re-encode Split</label>
      </div>

      <div class="card-title" style="margin-top:16px;border-top:1px dashed rgba(124,145,255,0.25);padding-top:12px;">
        <span>✨ Customize — Output &amp; Watermark Cleaner</span>
      </div>

      <div class="grid">
        <div style="grid-column: 1 / -1;">
          <label for="video_mode">Output Video Mode</label>
          <select id="video_mode" name="video_mode">
            <option value="original" selected>Original Video + Dubbed Audio (watermark-free · best quality)</option>
            <option value="engine">Engine Dubbed Video + Watermark Cleaner</option>
          </select>
          <div class="sub" id="video-mode-hint" style="margin-top:6px;line-height:1.4;"></div>
        </div>
        <div>
          <label for="output_quality">Output Video Quality</label>
          <select id="output_quality" name="output_quality">
            <option value="high">High (best quality, bigger file)</option>
            <option value="balanced" selected>Balanced (recommended)</option>
            <option value="small">Small file</option>
            <option value="tiny">Tiny file (fastest)</option>
          </select>
        </div>
      </div>

      <div id="wm-settings" class="hidden" style="margin-top:12px;border-top:1px dashed rgba(124,145,255,0.25);padding-top:12px;">
        <div class="card-title">
          <span>Watermark Cleaner (for Engine Video mode)</span>
        </div>
        <div class="grid">
          <div>
            <label for="watermark_mode">Watermark Removal Method</label>
            <select id="watermark_mode" name="watermark_mode">
              <option value="smart" selected>Smart Fill — inpaint (best)</option>
              <option value="blur">Blur the badge area</option>
              <option value="cover">Solid black cover box</option>
              <option value="crop">Crop the watermark strip off</option>
            </select>
          </div>
          <div>
            <label for="watermark_pos">Watermark Position</label>
            <select id="watermark_pos" name="watermark_pos">
              <option value="br" selected>Bottom Right (default)</option>
              <option value="bl">Bottom Left</option>
              <option value="tr">Top Right</option>
              <option value="tl">Top Left</option>
              <option value="bc">Bottom Center</option>
              <option value="custom">Custom Box (set below)</option>
            </select>
          </div>
          <div>
            <label for="watermark_scale">Cleaner Coverage (×)</label>
            <input type="number" id="watermark_scale" name="watermark_scale" min="0.5" max="2.5" step="0.05" value="1" />
          </div>
        </div>
        <div class="checks">
          <label class="check"><input type="checkbox" name="remove_watermark" checked /> Remove watermark logo from output</label>
        </div>
        <div id="wm-custom-box" class="grid hidden" style="margin-top:8px;">
          <div><label for="wm_x">Box X (% of width)</label><input type="number" id="wm_x" name="wm_x" min="0" max="99" step="0.1" value="74.5" /></div>
          <div><label for="wm_y">Box Y (% of height)</label><input type="number" id="wm_y" name="wm_y" min="0" max="99" step="0.1" value="85.5" /></div>
          <div><label for="wm_w">Box Width (% of width)</label><input type="number" id="wm_w" name="wm_w" min="1" max="100" step="0.1" value="25.4" /></div>
          <div><label for="wm_h">Box Height (% of height)</label><input type="number" id="wm_h" name="wm_h" min="1" max="100" step="0.1" value="14.5" /></div>
        </div>
      </div>

      <button type="submit" class="btn" id="submit-btn">Start Dubbing ✨</button>
    </form>

    <section id="progress-card" class="card hidden">
      <div class="card-title">
        <span>2. Dubbing Progress <span class="bars" id="wave-bars"><i></i><i></i><i></i><i></i></span></span>
        <span class="sub" id="elapsed">00:00</span>
      </div>

      <div class="loader-hero" id="loader-hero">
        <div class="orb-wrap">
          <div class="orb-ring"></div>
          <div class="orb-ring2"></div>
          <div class="orb-pct" id="pct-txt">0%</div>
        </div>
        <div>
          <div id="stage-msg" style="font-weight:700;font-size:0.96rem;">Preparing pipeline…</div>
          <div id="stage-sub" class="sub">Uploading directly from your device</div>
        </div>
      </div>

      <div class="pbar-track"><div class="pbar-fill" id="pbar-fill"></div></div>

      <div class="steps" id="steps">
        <div class="step" data-s="split">1. Split</div>
        <div class="step" data-s="upload">2. Upload</div>
        <div class="step" data-s="dub">3. AI Dub</div>
        <div class="step" data-s="join">4. Join &amp; Clean</div>
        <div class="step" data-s="done">5. Ready</div>
      </div>

      <div id="parts-grid" class="parts-grid"></div>
      <div id="err-box" class="err-box hidden"></div>

      <div id="result-box" class="hidden">
        <video id="preview-video" controls playsinline></video>
        <a id="download-link" class="dl-btn" href="#" download>⬇ Download Dubbed MP4</a>
      </div>

      <details style="margin-top:12px;">
        <summary class="sub" style="cursor:pointer;">Live Pipeline Logs</summary>
        <pre class="logs" id="logs-box"></pre>
      </details>
    </section>

    <section id="tasks-card" class="card">
      <div class="card-title">
        <span>3. Your Tasks <span class="sub" style="font-weight:400;">(server-side)</span></span>
        <button type="button" class="btn btn-ghost" id="tasks-refresh">Refresh</button>
      </div>
      <div class="sub">
        Browser band karke wapas aao — dub server par chalta rehta hai.
        Yahan se task kholein ya finished MP4 download karein.
      </div>
      <div id="tasks-list" class="tasks-list"></div>
    </section>

    <div id="pkg-wrap" class="hidden" style="text-align:center;margin:2px 0 18px;">
      <a id="pkg-link" class="mini-btn" href="#" download>⬇ Download deploy ZIP (Render / Railway / Vercel)</a>
    </div>
  </div>

  <script>
    (function () {
      function show(msg) {
        try {
          var b = document.getElementById("js-error");
          if (!b) {
            b = document.createElement("div");
            b.id = "js-error";
            b.style.cssText = "background:#7f1d1d;color:#fff;padding:10px 12px;margin:10px;border-radius:10px;font:12px/1.4 monospace;white-space:pre-wrap;word-break:break-word;";
            document.body.insertBefore(b, document.body.firstChild);
          }
          b.textContent = "App script error: " + msg;
        } catch (e) {}
      }
      window.onerror = function (msg, src, line, col) { show(msg + " (line " + line + ")"); };
      window.addEventListener("unhandledrejection", function (e) {
        show((e.reason && (e.reason.message || e.reason)) || "Unhandled promise rejection");
      });
    })();
  </script>

  <script>
    const $ = id => document.getElementById(id);
    const form = $("dub-form");

    // API base: blank = same server. Vercel/static UI can point at a Render/Railway backend.
    const API_KEY = "harman_backend_url";
    const LAST_JOB_KEY = "harman_last_job";
    const normalizeBackend = v => String(v || "").trim().replace(/\/+$/, "");
    const _qs = new URLSearchParams(location.search);
    const qsBackend = normalizeBackend(_qs.get("backend"));
    if (qsBackend) localStorage.setItem(API_KEY, qsBackend);
    let API_BASE = normalizeBackend(qsBackend || localStorage.getItem(API_KEY) || "");
    const api = p => API_BASE + p;
    const mediaUrl = p => (p && p.startsWith("/") ? API_BASE + p : p);
    const downloadUrl = p => (p ? mediaUrl(p) + "?dl=1" : "#");
    const esc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));

    const backendInput = $("backend_url");
    const serverBox = $("server-box");
    backendInput.value = API_BASE;
    $("backend-current").textContent = API_BASE || "same server";
    serverBox.classList.remove("hidden");
    $("save-backend").addEventListener("click", () => {
      localStorage.setItem(API_KEY, normalizeBackend(backendInput.value));
      location.reload();
    });
    $("reset-backend").addEventListener("click", () => {
      localStorage.removeItem(API_KEY);
      location.reload();
    });

    // Output video mode: original frames + dubbed audio (watermark-free) vs engine video + cleaner
    const videoModeSel = $("video_mode");
    const wmSettings = $("wm-settings");
    function syncVideoMode() {
      const engineMode = videoModeSel.value === "engine";
      if (wmSettings) wmSettings.classList.toggle("hidden", !engineMode);
      const hint = $("video-mode-hint");
      if (hint) hint.textContent = engineMode
        ? "Uses the engine's dubbed video and cleans its corner watermark using the options below."
        : "Original anime video frames are kept untouched — only the dubbed audio is added, so the watermark never appears and video quality stays original.";
    }
    if (videoModeSel) {
      videoModeSel.addEventListener("change", syncVideoMode);
      syncVideoMode();
    }

    // Watermark cleaner: show the custom box fields only when "Custom Box" is chosen
    const wmPosSel = $("watermark_pos");
    if (wmPosSel) {
      wmPosSel.addEventListener("change", () => {
        $("wm-custom-box").classList.toggle("hidden", wmPosSel.value !== "custom");
      });
    }

    // Chunk selector chips
    $("chunk-chips").addEventListener("click", e => {
      const btn = e.target.closest(".chip");
      if (!btn) return;
      document.querySelectorAll("#chunk-chips .chip").forEach(c => c.classList.remove("active"));
      btn.classList.add("active");
      $("chunk_minutes").value = btn.dataset.min;
    });

    // Dropzone visual feedback
    const dz = $("dropzone");
    const fileInput = $("file");
    fileInput.addEventListener("change", () => {
      const f = fileInput.files[0];
      if (f) {
        $("dz-main").textContent = f.name;
        $("dz-sub").textContent = (f.size / 1048576).toFixed(1) + " MB · Ready to upload";
      }
    });
    dz.addEventListener("dragover", e => { e.preventDefault(); dz.classList.add("drag"); });
    dz.addEventListener("dragleave", () => dz.classList.remove("drag"));
    dz.addEventListener("drop", e => {
      e.preventDefault(); dz.classList.remove("drag");
      if (e.dataTransfer.files.length) {
        fileInput.files = e.dataTransfer.files;
        fileInput.dispatchEvent(new Event("change"));
      }
    });

    let healthTries = 0;
    function refreshHealth() {
      fetch(api("/health"), {cache: "no-store"})
        .then(function (r) {
          const ct = r.headers.get("content-type") || "";
          if (!r.ok || ct.indexOf("json") < 0) throw new Error("backend not reachable");
          return r.json();
        })
        .then(function (d) {
          $("ff-dot").className = "dot " + (d.ffmpeg ? "ok" : "bad");
          $("ff-txt").textContent = d.ffmpeg ? "ffmpeg ready" : "ffmpeg missing (single clip only)";
          $("backend-status").textContent = "Connected: " + (API_BASE || "same server");
          if (d.egress && d.egress.ready) {
            $("quota-txt").textContent = `Egress ${d.egress.mode} · unlimited · auto-rotate`;
          } else if (d.egress && d.egress.mode === "tor") {
            $("quota-txt").textContent = "Tor egress warming up…";
            if (healthTries++ < 40) setTimeout(refreshHealth, 3000);
          } else if (d.guest_pool && d.guest_pool.alive !== undefined) {
            $("quota-txt").textContent = `Guest pool: ${d.guest_pool.alive} fresh · direct IP`;
          } else if (d.guest_quota && d.guest_quota.remaining !== undefined) {
            $("quota-txt").textContent = `Guest trial: ${d.guest_quota.remaining}/${d.guest_quota.limit} left`;
          } else {
            $("quota-txt").textContent = "Guest quota checked";
          }
        })
        .catch(function (e) {
          $("ff-txt").textContent = "Backend offline";
          $("quota-txt").textContent = API_BASE ? "Backend unreachable" : "Set server URL";
          serverBox.open = true;
          $("backend-status").textContent = API_BASE
            ? "Backend se connection nahi bana — URL check karo."
            : "Static UI hai — Render/Railway backend URL daalo.";
        });
    }
    refreshHealth();

    const STAGE_ORDER = ["split", "upload", "dub", "join", "done"];
    let pollTimer = null;

    function updateSteps(stage) {
      const cur = STAGE_ORDER.indexOf(stage);
      document.querySelectorAll("#steps .step").forEach(el => {
        const idx = STAGE_ORDER.indexOf(el.dataset.s);
        el.classList.remove("active", "done");
        if (stage === "done" || (cur >= 0 && idx < cur)) el.classList.add("done");
        else if (idx === cur) el.classList.add("active");
      });
    }

    function fmtWhen(ts) {
      if (!ts) return "";
      const ms = Number(ts) * 1000;
      if (!isFinite(ms)) return "";
      const diff = Math.max(0, (Date.now() - ms) / 1000);
      if (diff < 60) return "just now";
      if (diff < 3600) return Math.floor(diff / 60) + " min ago";
      if (diff < 86400) return Math.floor(diff / 3600) + " hr ago";
      return new Date(ms).toLocaleString();
    }

    function stateLabel(s) {
      return ({queued: "QUEUED", running: "RUNNING", done: "DONE", error: "FAILED"})[s] || String(s || "").toUpperCase();
    }

    function renderJob(job) {
      const pct = Math.round((job.progress || 0) * 100);
      $("pct-txt").textContent = pct + "%";
      $("pbar-fill").style.width = pct + "%";
      $("stage-msg").textContent = job.message || job.stage || "Running…";
      $("stage-sub").textContent = job.source
        ? `${job.source}${job.total_parts ? " · " + job.total_parts + " part(s)" : ""}`
        : "Processing on Harman Cloud";
      updateSteps(job.stage);

      const created = Number(job.created_at || 0) || (Date.now() / 1000);
      const ended = (job.state === "done" || job.state === "error")
        ? (Number(job.updated_at || 0) || (Date.now() / 1000))
        : (Date.now() / 1000);
      const sec = Math.max(0, Math.floor(ended - created));
      const pad2 = n => (n < 10 ? "0" : "") + n;
      $("elapsed").textContent = pad2(Math.floor(sec / 60)) + ":" + pad2(sec % 60);

      if (Array.isArray(job.parts) && job.parts.length) {
        $("parts-grid").innerHTML = job.parts.map(p => {
          const cls = p.state === "done" ? "done" : (p.state === "error" ? "error" : "");
          return `<div class="part-card">
            <div class="part-top"><span>Part ${esc(p.index)}</span><span class="badge ${cls}">${esc(p.state || "")}</span></div>
            <div class="sub">${esc(p.message || "")}</div>
          </div>`;
        }).join("");
      }
      if (Array.isArray(job.logs)) {
        const box = $("logs-box");
        box.textContent = job.logs.join("\n");
        box.scrollTop = box.scrollHeight;
      }

      if (job.state === "done") {
        clearInterval(pollTimer);
        $("loader-hero").classList.add("paused");
        $("wave-bars").classList.add("paused");
        $("submit-btn").disabled = false;
        if (job.output) {
          $("result-box").classList.remove("hidden");
          $("preview-video").src = mediaUrl(job.output);
          $("download-link").href = downloadUrl(job.output);
        } else {
          $("result-box").classList.add("hidden");
          $("err-box").classList.remove("hidden");
          $("err-box").textContent = "Task complete, lekin MP4 server storage me nahi mila. Persistent disk lagao ya dobara dub karo.";
        }
        refreshTasks();
      } else if (job.state === "error") {
        clearInterval(pollTimer);
        $("loader-hero").classList.add("paused");
        $("wave-bars").classList.add("paused");
        $("submit-btn").disabled = false;
        $("err-box").classList.remove("hidden");
        $("err-box").textContent = job.error || job.message || "Dubbing failed.";
        refreshTasks();
      }
    }

    let tasksLoading = false;
    function refreshTasks() {
      if (tasksLoading) return Promise.resolve();
      tasksLoading = true;
      return fetch(api("/api/jobs"), {cache: "no-store"})
        .then(function (r) {
          if (!r.ok) throw new Error();
          return r.json();
        })
        .then(function (d) {
          renderTasks(Array.isArray(d.jobs) ? d.jobs : []);
        })
        .catch(function (e) {
          $("tasks-list").innerHTML = '<div class="sub">Backend se connect nahi ho paya. Server settings check karo.</div>';
        })
        .then(function () {
          tasksLoading = false;
        });
    }

    function renderTasks(jobs) {
      const box = $("tasks-list");
      if (!jobs.length) {
        box.innerHTML = '<div class="sub">Abhi koi task nahi. Pehla anime upload karo — browser band karne ke baad bhi yahan milega.</div>';
        return;
      }
      box.innerHTML = jobs.slice(0, 25).map(j => {
        const st = String(j.state || "unknown");
        const pct = Math.round(Number(j.progress || 0) * 100);
        const cls = st === "done" ? "state-ok" : (st === "error" ? "state-bad" : "state-live");
        const dl = (st === "done" && j.output)
          ? `<a class="mini-btn green" href="${esc(downloadUrl(j.output))}" download>Download</a>`
          : "";
        const meta = [stateLabel(st), pct + "%", fmtWhen(j.created_at)].filter(Boolean).join(" · ");
        return `<div class="task-row">
          <div class="task-main">
            <div class="task-title">${esc(j.source || ("Job " + j.id))}</div>
            <div class="task-meta"><span class="${cls}">${esc(meta)}</span>${j.total_parts ? " · " + Number(j.total_parts) + " parts" : ""}</div>
            <div class="task-meta">${esc(j.message || "")}</div>
          </div>
          <div class="task-actions">
            ${dl}
            <button type="button" class="mini-btn" data-open="${esc(j.id)}">Open</button>
          </div>
        </div>`;
      }).join("");
      box.querySelectorAll("[data-open]").forEach(btn => {
        btn.addEventListener("click", () => openJob(btn.dataset.open));
      });
    }

    function openJob(jobId, scroll = true) {
      $("progress-card").classList.remove("hidden");
      $("result-box").classList.add("hidden");
      $("err-box").classList.add("hidden");
      $("parts-grid").innerHTML = "";
      $("logs-box").textContent = "";
      $("loader-hero").classList.remove("paused");
      $("wave-bars").classList.remove("paused");
      $("pct-txt").textContent = "0%";
      $("pbar-fill").style.width = "0%";
      $("stage-msg").textContent = "Loading task…";
      fetch(api("/api/jobs/" + encodeURIComponent(jobId)), {cache: "no-store"})
        .then(function (r) {
          if (!r.ok) throw new Error("Task server par nahi mila.");
          return r.json();
        })
        .then(function (j) {
          localStorage.setItem(LAST_JOB_KEY, jobId);
          history.replaceState(null, "", "?job=" + encodeURIComponent(jobId));
          renderJob(j);
          if (j.state !== "done" && j.state !== "error") startPolling(jobId);
          if (scroll) $("progress-card").scrollIntoView({behavior: "smooth", block: "start"});
        })
        .catch(function (err) {
          $("err-box").classList.remove("hidden");
          $("err-box").textContent = (err && err.message) || "Task load failed.";
        });
    }

    function startPolling(jobId) {
      if (pollTimer) clearInterval(pollTimer);
      const tick = () => {
        fetch(api("/api/jobs/" + encodeURIComponent(jobId)), {cache: "no-store"})
          .then(function (r) {
            if (!r.ok) return null;
            return r.json();
          })
          .then(function (j) {
            if (j) renderJob(j);
          })
          .catch(function (e) {});
      };
      tick();
      pollTimer = setInterval(tick, 1500);
    }

    form.addEventListener("submit", e => {
      e.preventDefault();
      if (!fileInput.files.length && !$("youtube_url").value.trim()) {
        alert("Please choose a video file or paste a URL.");
        return;
      }
      if (pollTimer) clearInterval(pollTimer);
      $("submit-btn").disabled = true;
      $("submit-btn").textContent = "Starting…";
      $("progress-card").classList.remove("hidden");
      $("result-box").classList.add("hidden");
      $("err-box").classList.add("hidden");
      $("loader-hero").classList.remove("paused");
      $("wave-bars").classList.remove("paused");
      $("parts-grid").innerHTML = "";
      $("logs-box").textContent = "";
      $("pct-txt").textContent = "0%";
      $("pbar-fill").style.width = "0%";
      $("stage-msg").textContent = "Uploading video to server…";

      const fd = new FormData(form);
      // Explicit booleans for unchecked checkboxes
      fd.set("keep_bgm", form.elements.keep_bgm.checked ? "true" : "false");
      fd.set("dynamic_duration", form.elements.dynamic_duration.checked ? "true" : "false");
      fd.set("reencode_split", form.elements.reencode_split.checked ? "true" : "false");
      fd.set("remove_watermark", form.elements.remove_watermark.checked ? "true" : "false");

      const xhr = new XMLHttpRequest();
      xhr.open("POST", api("/api/jobs"));
      xhr.upload.onprogress = ev => {
        if (ev.lengthComputable) {
          const upPct = Math.round((ev.loaded / ev.total) * 100);
          $("stage-msg").textContent = `Receiving file on server (${upPct}%)…`;
          $("pct-txt").textContent = Math.min(10, Math.round(upPct / 10)) + "%";
        }
      };
      xhr.onload = () => {
        try {
          const data = JSON.parse(xhr.responseText);
          if (xhr.status >= 400) throw new Error(data.detail || "Job creation failed");
          const jobId = data.id;
          localStorage.setItem(LAST_JOB_KEY, jobId);
          history.replaceState(null, "", `?job=${encodeURIComponent(jobId)}`);
          refreshTasks();
          startPolling(jobId);
        } catch (err) {
          $("submit-btn").disabled = false;
          $("submit-btn").textContent = "Start Dubbing ✨";
          $("err-box").classList.remove("hidden");
          $("err-box").textContent = err.message;
        }
      };
      xhr.onerror = () => {
        $("submit-btn").disabled = false;
        $("submit-btn").textContent = "Start Dubbing ✨";
        $("err-box").classList.remove("hidden");
        $("err-box").textContent = "Backend upload connection failed — server URL check karo.";
      };
      xhr.send(fd);
    });

    $("tasks-refresh").addEventListener("click", refreshTasks);
    setInterval(refreshTasks, 10000);
    setInterval(refreshHealth, 60000);

    (function boot() {
      fetch(api("/api/package"), {cache: "no-store"})
        .then(function (pr) { return pr.json(); })
        .then(function (pd) {
          if (pd && pd.available) {
            $("pkg-link").href = mediaUrl(pd.url);
            $("pkg-wrap").classList.remove("hidden");
          }
        })
        .catch(function (e) {})
        .then(function () {
          return refreshTasks().catch(function () {});
        })
        .then(function () {
          const qid = new URLSearchParams(location.search).get("job");
          const last = localStorage.getItem(LAST_JOB_KEY);
          const candidate = qid || last;
          if (!candidate) return null;
          return fetch(api("/api/jobs/" + encodeURIComponent(candidate)), {cache: "no-store"})
            .then(function (r) {
              if (!r.ok) return null;
              return r.json();
            })
            .then(function (j) {
              if (!j) return;
              if (qid || (j.state !== "done" && j.state !== "error")) {
                return openJob(candidate, false);
              }
            });
        })
        .catch(function (e) {});
    })();
  </script>
</body>
</html>
"""


# --------------------------------------------------------------------------- #
# HTTP Server Handler
# --------------------------------------------------------------------------- #
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "VmegAnimeDubber/1.0"

    def log_message(self, fmt: str, *args: Any) -> None:
        pass

    def _cors_headers(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Range, X-Requested-With")
        self.send_header(
            "Access-Control-Expose-Headers",
            "Content-Length, Content-Range, Content-Disposition",
        )

    def _send(self, status: int, body: bytes, ctype: str = "application/json") -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self._cors_headers()
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, status: int, obj: Any) -> None:
        self._send(status, json.dumps(obj).encode("utf-8"), "application/json; charset=utf-8")

    def _err(self, status: int, detail: str) -> None:
        self._json(status, {"detail": detail})

    def _send_file(
        self,
        path: Path,
        download_name: Optional[str] = None,
        ctype: Optional[str] = None,
    ) -> None:
        if not path.is_file():
            return self._err(404, "File not found")

        size = path.stat().st_size
        mime = ctype or mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        start, end = 0, size - 1
        status = 200
        range_header = (self.headers.get("Range") or "").strip()
        if range_header and size > 0:
            m = re.fullmatch(r"bytes=(\d*)-(\d*)", range_header)
            if m and (m.group(1) or m.group(2)):
                if m.group(1):
                    start = int(m.group(1))
                    if m.group(2):
                        end = min(int(m.group(2)), size - 1)
                else:
                    suffix = max(1, int(m.group(2) or 0))
                    start = max(0, size - suffix)
                    end = size - 1
                if start >= size or start > end:
                    self.send_response(416)
                    self._cors_headers()
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                status = 206

        length = max(0, end - start + 1)
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Cache-Control", "no-store")
        self._cors_headers()
        if status == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        if download_name:
            safe = re.sub(r"[^A-Za-z0-9._ -]+", "_", download_name).strip() or "download"
            self.send_header("Content-Disposition", f'attachment; filename="{safe}"')
        self.end_headers()
        if self.command == "HEAD" or length <= 0:
            return
        with open(path, "rb") as fh:
            fh.seek(start)
            remaining = length
            while remaining > 0:
                chunk = fh.read(min(1 << 20, remaining))
                if not chunk:
                    break
                try:
                    self.wfile.write(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    break
                remaining -= len(chunk)

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self._cors_headers()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:
        path = unquote(urlparse(self.path).path)
        if path in ("/", "/index.html"):
            return self._send(200, HTML_UI.encode("utf-8"), "text/html; charset=utf-8")

        if path == "/health":
            quota = _quota_snapshot()
            pool_stats = None
            egress = get_egress()
            egress_status = egress.status() if egress else {"mode": "direct", "available": False, "ready": False}
            try:
                pool = GuestIdentityPool()
                pool_stats = pool.stats()
            except Exception:
                pool_stats = None
            return self._json(200, {
                "ok": True,
                "ffmpeg": bool(find_ffmpeg()),
                "ffmpeg_path": find_ffmpeg(),
                "guest_quota": quota,
                "guest_pool": pool_stats,
                "egress": egress_status,
                "jobs": len(JOBS),
            })

        if path == "/api/jobs":
            with JOBS_LOCK:
                jobs = [_job_summary(j) for j in JOBS.values()]
            jobs.sort(key=lambda j: float(j.get("created_at") or 0), reverse=True)
            active = sum(1 for j in jobs if j.get("state") not in ("done", "error"))
            return self._json(200, {"jobs": jobs[:100], "active": active})

        if path.startswith("/api/jobs/"):
            job_id = path.split("/")[-1]
            with JOBS_LOCK:
                job = JOBS.get(job_id)
                snap = copy.deepcopy(job) if job else None
            if snap and snap.get("output") and not (DOWNLOADS_DIR / f"{job_id}.mp4").is_file():
                snap["output"] = None
            return self._json(200, snap) if snap else self._err(404, "Job not found")

        if path.startswith("/download/"):
            job_id = re.sub(r"[^a-zA-Z0-9_-]", "", path.split("/")[-1])
            job_id = re.sub(r"\.mp4$", "", job_id, flags=re.IGNORECASE)
            force_dl = parse_qs(urlparse(self.path).query).get("dl", ["0"])[0].lower() in (
                "1", "true", "yes",
            )
            return self._send_file(
                DOWNLOADS_DIR / f"{job_id}.mp4",
                f"hindi_anime_{job_id}.mp4" if force_dl else None,
            )

        if path == "/api/package":
            zips = sorted(
                PUBLIC_FILES_DIR.glob("*.zip"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
            if not zips:
                return self._json(200, {"available": False})
            pkg = zips[0]
            return self._json(200, {
                "available": True,
                "url": f"/files/{pkg.name}",
                "name": pkg.name,
                "size": pkg.stat().st_size,
            })

        if path.startswith("/files/"):
            name = re.sub(r"[^A-Za-z0-9._-]", "", path.split("/")[-1])
            fp = PUBLIC_FILES_DIR / name
            if not fp.is_file() or fp.suffix.lower() not in (".zip", ".py", ".txt", ".md", ".apk"):
                return self._err(404, "File not found")
            return self._send_file(fp, name)

        self._err(404, "Not found")

    def do_POST(self) -> None:
        path = unquote(urlparse(self.path).path)
        if path == "/api/jobs":
            return self._handle_create_job()
        self._err(404, "Not found")

    def _handle_create_job(self) -> None:
        ctype = self.headers.get("Content-Type", "")
        m = re.search(r'boundary=(?:"([^"]+)"|([^;\s]+))', ctype)
        if not m:
            return self._err(400, "Expected multipart/form-data")
        boundary = (m.group(1) or m.group(2)).encode("latin-1")

        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return self._err(411, "Invalid Content-Length")
        if length <= 0 or length > MAX_BODY_BYTES:
            return self._err(413, "Upload body missing or exceeds 4 GB cap")

        fields: dict[str, str] = {}
        uploaded_path: Optional[Path] = None
        uploaded_name = ""

        try:
            for name, filename, val in parse_multipart(self.rfile, boundary, UPLOADS_DIR, length):
                if filename is not None and isinstance(val, Path):
                    uploaded_path = val
                    uploaded_name = Path(filename).name
                elif isinstance(val, bytes):
                    fields[name] = val.decode("utf-8", "replace")
        except Exception as exc:
            if uploaded_path and uploaded_path.exists():
                uploaded_path.unlink(missing_ok=True)
            return self._err(400, f"Malformed upload: {exc}")

        youtube_url = (fields.get("youtube_url") or "").strip()
        if not uploaded_path and not youtube_url:
            return self._err(400, "Provide a video file or a video URL.")

        job_id = uuid.uuid4().hex[:12]
        final_src: Optional[Path] = None
        if uploaded_path:
            ext = Path(uploaded_name).suffix or ".mp4"
            final_src = UPLOADS_DIR / f"{job_id}{ext}"
            os.replace(uploaded_path, final_src)

        def _as_bool(key: str, default: bool) -> bool:
            raw = fields.get(key)
            if raw is None:
                return default
            return raw.strip().lower() in ("1", "true", "yes", "on")

        def _as_float(key: Optional[str], default: float) -> float:
            try:
                return float(str(fields.get(key, "")).strip() or default)
            except ValueError:
                return default

        cfg = DubJobConfig(
            source_path=final_src,
            youtube_url=youtube_url,
            auth_input="",  # guest-only build: no cookie / account system
            proj_id="",
            source_lang=(fields.get("source_lang") or "auto").strip() or "auto",
            target_lang=(fields.get("target_lang") or "hi-IN").strip() or "hi-IN",
            voice_style=(fields.get("voice_style") or "consistent").strip() or "consistent",
            keep_bgm=_as_bool("keep_bgm", True),
            dynamic_duration=_as_bool("dynamic_duration", True),
            separation_mode=(fields.get("separation_mode") or "vocals").strip() or "vocals",
            asr_mode=(fields.get("asr_mode") or "pro").strip() or "pro",
            dubbing_version=(fields.get("dubbing_version") or "v2").strip() or "v2",
            translation_prompt=(fields.get("translation_prompt") or "").strip(),
            reencode_split=_as_bool("reencode_split", False),
            chunk_minutes=float(fields.get("chunk_minutes") or 3.0),
            parallel=int(fields.get("parallel") or 2),
            video_mode=(fields.get("video_mode") or "original").strip() or "original",
            remove_watermark=_as_bool("remove_watermark", True),
            watermark_mode=(fields.get("watermark_mode") or "smart").strip() or "smart",
            watermark_pos=(fields.get("watermark_pos") or "br").strip() or "br",
            watermark_scale=_as_float("watermark_scale", 1.0),
            wm_custom=(
                _as_float("wm_x", 74.5),
                _as_float("wm_y", 85.5),
                _as_float("wm_w", 25.4),
                _as_float("wm_h", 14.5),
            ),
            output_quality=(fields.get("output_quality") or "balanced").strip() or "balanced",
        )

        source_label = uploaded_name or (youtube_url[:120] if youtube_url else "video")
        now = time.time()
        with JOBS_LOCK:
            JOBS[job_id] = {
                "id": job_id,
                "state": "queued",
                "stage": "split",
                "progress": 0.0,
                "message": "Queued…",
                "parts": [],
                "logs": [],
                "created_at": now,
                "updated_at": now,
                "source": source_label,
                "kind": "url" if youtube_url else "upload",
                "output": None,
            }
        _flush_jobs()
        threading.Thread(target=run_dub_pipeline, args=(job_id, cfg), daemon=True).start()
        self._json(200, {"id": job_id, "state": "queued"})


# --------------------------------------------------------------------------- #
# Entrypoint
# --------------------------------------------------------------------------- #
def _pick_port(preferred: int) -> int:
    for port in range(preferred, preferred + 20):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("0.0.0.0", port))
                return port
            except OSError:
                continue
    return preferred


def _start_keepalive() -> None:
    """Ping our own public URL so free Render instances don't sleep mid-job."""
    base = (
        os.environ.get("KEEPALIVE_URL")
        or os.environ.get("RENDER_EXTERNAL_URL")
        or ""
    ).strip()
    if not base:
        domain = (os.environ.get("RAILWAY_PUBLIC_DOMAIN") or "").strip()
        if domain:
            base = "https://" + domain
    if not base:
        return
    url = base.rstrip("/") + "/health"

    def _loop() -> None:
        time.sleep(45)
        while True:
            try:
                requests.get(url, timeout=25)
            except Exception:
                pass
            time.sleep(240)

    threading.Thread(target=_loop, name="keepalive", daemon=True).start()
    print(f"  Keepalive: self-ping every 4 min -> {url}")


def start_server(host: str = "127.0.0.1", port: int = 8765) -> int:
    """Start the web UI server in a background thread (used by the Android APK)."""
    bound = _pick_port(port)
    server = ThreadingHTTPServer((host, bound), Handler)
    threading.Thread(target=server.serve_forever, name="harman-http", daemon=True).start()

    def _warm() -> None:
        eg = get_egress()
        if eg is not None:
            eg.ensure()

    threading.Thread(target=_warm, name="warm-egress", daemon=True).start()
    return bound


def main() -> None:
    parser = argparse.ArgumentParser(description="Harman Dubber Pro — AI Anime Dubbing Studio")
    parser.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8765, help="Port (default: 8765)")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open browser")
    parser.add_argument(
        "--egress",
        choices=("auto", "tor", "off"),
        default="auto",
        help="Guest quota egress rotation: auto (Tor if installed), tor, or off (direct IP).",
    )
    parser.add_argument(
        "--proxies",
        default="",
        help="Comma-separated proxy URLs (http:// or socks5h://) used instead of Tor.",
    )
    args = parser.parse_args()

    if args.egress == "off":
        os.environ["VMEG_EGRESS"] = "off"
    elif args.proxies.strip():
        os.environ["VMEG_PROXIES"] = args.proxies.strip()

    port = _pick_port(args.port)
    server = ThreadingHTTPServer((args.host, port), Handler)
    url = f"http://127.0.0.1:{port}"
    ff = find_ffmpeg()

    print("=" * 60)
    print("  Harman Dubber Pro — AI Anime Dubbing Studio (unlimited build)")
    print(f"  Open in browser: {url}")
    print(f"  ffmpeg detected: {ff or 'NO (install imageio-ffmpeg or ffmpeg)'}")

    def _warm_egress() -> None:
        eg = get_egress()
        if eg is None:
            print("  Guest egress: DIRECT (3-dub IP cap still applies)")
            return
        ok = eg.ensure()
        st = eg.status()
        extra = f"socks :{st.get('socks_port')}" if st.get("mode") == "tor" else f"{st.get('count')} proxies"
        print(f"  Guest egress: {st.get('mode')} {'ready' if ok else 'NOT READY'} ({extra})")
        print("  Guest dubs are unlimited while egress rotation is healthy.")

    threading.Thread(target=_warm_egress, daemon=True).start()
    _start_keepalive()
    print("  Press Ctrl+C to stop.")
    print("=" * 60)

    if not args.no_browser:
        threading.Timer(0.8, lambda: webbrowser.open(url)).start()

    def _shutdown(signum: int, _frame: Any) -> None:
        _flush_jobs()
        eg = get_egress()
        if eg is not None:
            try:
                eg.stop()
            except Exception:
                pass
        try:
            server.server_close()
        finally:
            sys.exit(0)

    for _sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(_sig, _shutdown)
        except Exception:
            pass

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
        _flush_jobs()
        server.server_close()


if __name__ == "__main__":
    main()
