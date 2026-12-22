#!/usr/bin/env python3
"""Offline end-to-end test for harman_tg_bot.py using a mock Telegram Bot API."""
from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import threading
import time
import urllib.parse
from email.parser import BytesParser
from email.policy import default as email_policy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))

TOKEN = "123456:TEST-TOKEN"


class MockTelegram:
    def __init__(self):
        self.lock = threading.Condition()
        self.updates = []
        self.next_update = 1
        self.next_message = 100
        self.calls = []
        self.messages = {}
        self.files = {}
        self.downloaded = []

    def push_update(self, payload: dict, chat_id: int, message_id: int = 0) -> int:
        with self.lock:
            uid = self.next_update
            self.next_update += 1
            upd = {"update_id": uid, **payload}
            self.updates.append(upd)
            self.lock.notify_all()
            return uid

    def send_text(self, user_id: int, text: str) -> None:
        msg = {
            "message_id": 0,
            "from": {"id": user_id, "is_bot": False, "first_name": "Test", "username": f"user{user_id}"},
            "chat": {"id": user_id, "type": "private"},
            "date": int(time.time()),
            "text": text,
        }
        self.push_update({"message": msg}, user_id)

    def send_callback(self, user_id: int, data: str, message_id: int = 1, msg_text: str = "") -> None:
        cb = {
            "id": f"cb{self.next_update}",
            "from": {"id": user_id, "is_bot": False, "first_name": "Test", "username": f"user{user_id}"},
            "message": {
                "message_id": message_id,
                "chat": {"id": user_id, "type": "private"},
                "date": int(time.time()),
                "text": msg_text or self.messages.get(message_id, {}).get("text", ""),
            },
            "chat_instance": "test",
            "data": data,
        }
        self.push_update({"callback_query": cb}, user_id)

    def send_upload(self, user_id: int, file_id: str, file_name: str, size: int, mime: str = "video/mp4", doc: bool = False) -> None:
        media = {"file_id": file_id, "file_unique_id": "u" + file_id, "file_name": file_name, "file_size": size, "mime_type": mime}
        msg = {
            "message_id": 0,
            "from": {"id": user_id, "is_bot": False, "first_name": "Test", "username": f"user{user_id}"},
            "chat": {"id": user_id, "type": "private"},
            "date": int(time.time()),
        }
        if doc:
            msg["document"] = media
        else:
            msg["video"] = media
        self.push_update({"message": msg}, user_id)

    def last_call(self, method: str):
        with self.lock:
            for c in reversed(self.calls):
                if c["method"] == method:
                    return c
        return None

    def calls_of(self, method: str):
        with self.lock:
            return [c for c in self.calls if c["method"] == method]

    def wait_for(self, predicate, timeout=15.0, desc="condition"):
        end = time.time() + timeout
        while time.time() < end:
            if predicate():
                return True
            time.sleep(0.05)
        raise AssertionError(f"Timed out waiting for {desc}")

    def _record(self, method, fields, files=None):
        with self.lock:
            c = {"method": method, "fields": fields, "files": files or {}, "time": time.time()}
            self.calls.append(c)
            return c

    def _new_msg(self, chat_id, text="", caption="", method="sendMessage"):
        with self.lock:
            self.next_message += 1
            mid = self.next_message
            self.messages[mid] = {"message_id": mid, "chat_id": chat_id, "text": text or caption, "method": method}
            return {"message_id": mid, "chat": {"id": chat_id}, "date": int(time.time()), "text": text}


def make_handler(mock: MockTelegram):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _send(self, status, body: bytes, ctype="application/json"):
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _json(self, payload):
            self._send(200, json.dumps(payload).encode())

        def do_GET(self):
            path = self.path
            if path.startswith(f"/file/bot{TOKEN}/"):
                rel = path[len(f"/file/bot{TOKEN}/"):]
                data = mock.files.get(rel)
                if data is None:
                    self._send(404, b"not found", "text/plain")
                    return
                mock.downloaded.append(rel)
                self._send(200, data, "application/octet-stream")
                return
            self._send(404, b"nope", "text/plain")

        def do_POST(self):
            method = self.path.rsplit("/", 1)[-1]
            ctype = self.headers.get("Content-Type", "")
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(length)
            fields = {}
            files = {}
            if ctype.startswith("multipart/form-data"):
                raw = b"Content-Type: " + ctype.encode() + b"\r\nMIME-Version: 1.0\r\n\r\n" + body
                msg = BytesParser(policy=email_policy).parsebytes(raw)
                for part in msg.iter_parts():
                    name = part.get_param("name", header="content-disposition")
                    fname = part.get_filename()
                    payload = part.get_payload(decode=True) or b""
                    if fname:
                        files[name] = {"filename": fname, "size": len(payload), "bytes": payload}
                    else:
                        fields[name] = payload.decode("utf-8", "replace")
            else:
                qs = urllib.parse.parse_qs(body.decode("utf-8", "replace"), keep_blank_values=True)
                fields = {k: v[-1] for k, v in qs.items()}

            if method == "getUpdates":
                offset = int(fields.get("offset", "0") or 0)
                with mock.lock:
                    if not any(u["update_id"] >= offset for u in mock.updates):
                        mock.lock.wait(timeout=0.15)
                    out = [u for u in mock.updates if u["update_id"] >= offset]
                self._json({"ok": True, "result": out})
                return

            mock._record(method, fields, files)

            if method == "getMe":
                self._json({"ok": True, "result": {"id": 999, "is_bot": True, "username": "test_dubber_bot", "first_name": "Test"}})
            elif method in ("setMyCommands", "answerCallbackQuery"):
                self._json({"ok": True, "result": True})
            elif method == "sendMessage":
                m = mock._new_msg(fields.get("chat_id"), fields.get("text", ""), method="sendMessage")
                self._json({"ok": True, "result": m})
            elif method == "editMessageText":
                mid = int(fields.get("message_id", 0) or 0)
                chat_id = int(fields.get("chat_id", 0) or 0)
                with mock.lock:
                    old = mock.messages.get(mid, {})
                    if old.get("text") == fields.get("text"):
                        self._json({"ok": False, "error_code": 400, "description": "Bad Request: message is not modified"})
                        return
                    mock.messages[mid] = {"message_id": mid, "chat_id": chat_id, "text": fields.get("text", ""), "method": "editMessageText"}
                m = {"message_id": mid, "chat": {"id": chat_id}, "text": fields.get("text", "")}
                self._json({"ok": True, "result": m})
            elif method == "getFile":
                fid = fields.get("file_id", "")
                info = mock.files.get("__meta__" + fid)
                if not info:
                    self._json({"ok": False, "error_code": 400, "description": "Bad Request: invalid file_id"})
                    return
                self._json({"ok": True, "result": {"file_id": fid, "file_size": len(info["bytes"]), "file_path": info["path"]}})
            elif method in ("sendVideo", "sendDocument"):
                mid = mock._new_msg(fields.get("chat_id"), caption=fields.get("caption", ""), method=method)["message_id"]
                with mock.lock:
                    mock.messages[mid].update({"method": method, "caption": fields.get("caption", ""), "files": {k: {"filename": v["filename"], "size": v["size"]} for k, v in files.items()}})
                self._json({"ok": True, "result": {"message_id": mid, "chat": {"id": int(fields.get("chat_id", 0) or 0)}, "caption": fields.get("caption", "")}})
            else:
                self._json({"ok": False, "error_code": 404, "description": f"unknown method {method}"})

    return Handler


def main():
    tmp = Path(tempfile.mkdtemp(prefix="tg_bot_test_"))
    data_dir = tmp / "data"
    data_dir.mkdir()
    os.environ["VMEG_DATA_DIR"] = str(data_dir)
    os.environ["BOT_ADMIN_IDS"] = "111"
    os.environ["BOT_LOG_LEVEL"] = "WARNING"

    mock = MockTelegram()
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(mock))
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()

    import harman_tg_bot as botmod
    core = botmod.load_core()

    # Fake egress so no Tor processes / network during tests.
    core.get_egress = lambda: None  # type: ignore

    stats = {"active": 0, "max_active": 0, "runs": [], "run_progress": {}}
    stats_lock = threading.Lock()
    stop_fake = threading.Event()

    def fake_pipeline(job_id, cfg):
        with stats_lock:
            stats["active"] += 1
            stats["max_active"] = max(stats["max_active"], stats["active"])
            stats["runs"].append({
                "job_id": job_id,
                "source_path": str(cfg.source_path) if cfg.source_path else None,
                "youtube_url": cfg.youtube_url,
                "config": cfg,
            })
        try:
            url = cfg.youtube_url or ""
            steps = 12 if "slow" in url else 6
            step_delay = 0.25 if "slow" in url else 0.2
            for i in range(1, steps + 1):
                pct = i / (steps + 1)
                with core.JOBS_LOCK:
                    j = core.JOBS.setdefault(job_id, {})
                    j.update({
                        "state": "running", "stage": "dub", "progress": pct,
                        "message": f"Simulated work {i}/{steps}",
                        "parts": [{"index": 1, "state": "dubbing", "progress": int(pct * 100), "message": "dub part"}],
                    })
                with stats_lock:
                    stats["run_progress"][job_id] = pct
                time.sleep(step_delay)
            if "fail" in url:
                with core.JOBS_LOCK:
                    core.JOBS[job_id].update({"state": "error", "stage": "error", "message": "Simulated pipeline failure", "error": "Simulated pipeline failure"})
                return
            out = Path(core.DOWNLOADS_DIR) / f"{job_id}.mp4"
            if "big" in url:
                out.write_bytes(b"x" * (1200 * 1024))
            else:
                out.write_bytes(b"FAKE-MP4-" + job_id.encode() + b"-" + b"z" * 2048)
            if cfg.source_path:
                try:
                    Path(cfg.source_path).unlink(missing_ok=True)
                except Exception:
                    pass
            with core.JOBS_LOCK:
                core.JOBS[job_id].update({
                    "state": "done", "stage": "done", "progress": 1.0,
                    "message": "Dubbed video ready!", "output": f"/download/{job_id}",
                    "size_mb": round(out.stat().st_size / 1048576, 2), "duration": 12.3,
                    "total_parts": 2,
                })
        finally:
            with stats_lock:
                stats["active"] -= 1

    core.run_dub_pipeline = fake_pipeline  # type: ignore

    bot = botmod.Bot(
        token=TOKEN,
        api_base=f"http://127.0.0.1:{port}",
        data_dir=data_dir,
        threads=2,
        poll_timeout=1,
        max_upload_mb=1,
        max_download_mb=1,
    )
    bot_thread = threading.Thread(target=bot.run, name="bot-run", daemon=True)
    bot_thread.start()

    def wait_msg_contains(needle, timeout=10.0):
        def pred():
            with mock.lock:
                for c in mock.calls:
                    if c["method"] in ("sendMessage", "editMessageText") and needle in c["fields"].get("text", ""):
                        return True
            return False
        mock.wait_for(pred, timeout, f"message containing {needle!r}")

    def message_with(needle):
        with mock.lock:
            for c in reversed(mock.calls):
                if c["method"] in ("sendMessage", "editMessageText") and needle in c["fields"].get("text", ""):
                    return c
        raise AssertionError(f"no message containing {needle!r}")

    try:
        # 1. start
        mock.send_text(111, "/start")
        wait_msg_contains("Harman Dubber Pro — Telegram Bot")
        wait_msg_contains("Current settings")
        print("PASS /start main menu")

        # 2. settings callback flow
        mock.send_callback(111, "p:lang")
        wait_msg_contains("Language &amp; Voice")
        mock.send_callback(111, "cyc:target_lang")
        mock.wait_for(lambda: bot.db.get_settings(111)["target_lang"] == "en-US", desc="target_lang cycle")
        mock.send_callback(111, "cyc:voice_style")
        mock.wait_for(lambda: bot.db.get_settings(111)["voice_style"] == "emotional", desc="voice_style cycle")
        wait_msg_contains("English (en-US)")
        print("PASS settings cycle + persistence")

        # prompt pending input
        mock.send_callback(111, "inp:prompt")
        mock.send_text(111, "Custom prompt: keep the anime tone!")
        mock.wait_for(lambda: bot.db.get_settings(111)["translation_prompt"] == "Custom prompt: keep the anime tone!", desc="prompt saved")
        wait_msg_contains("Translation prompt save ho gaya")
        # invalid prompt? empty ignored. media while pending should not be swallowed later

        # box invalid then valid
        mock.send_callback(111, "inp:box")
        mock.send_text(111, "not a box")
        wait_msg_contains("Format galat hai")
        assert "watermark_pos" not in ["custom"] or bot.db.get_settings(111)["watermark_pos"] == "br"
        mock.send_text(111, "10 20 30 40")
        mock.wait_for(lambda: bot.db.get_settings(111)["watermark_pos"] == "custom", desc="box saved")
        s = bot.db.get_settings(111)
        assert (s["wm_x"], s["wm_y"], s["wm_w"], s["wm_h"]) == (10.0, 20.0, 30.0, 40.0), s
        print("PASS prompt + custom watermark box")

        # callbacks pages and reset
        mock.send_callback(111, "p:engine")
        wait_msg_contains("Engine &amp; Parts")
        mock.send_callback(111, "cyc:parallel")
        mock.wait_for(lambda: bot.db.get_settings(111)["parallel"] == 3, desc="parallel cycle")
        mock.send_callback(111, "reset")
        mock.wait_for(lambda: bot.db.get_settings(111)["target_lang"] == "hi-IN", desc="settings reset")
        s = bot.db.get_settings(111)
        assert s["parallel"] == 2 and s["translation_prompt"] == botmod.DEFAULT_PROMPT and s["watermark_pos"] == "br"
        print("PASS reset defaults")

        # 3. threads admin guard + set
        mock.send_text(222, "/threads 3")
        wait_msg_contains("Sirf admin worker threads change kar sakta hai")
        mock.send_text(111, "/threads 3")
        mock.wait_for(lambda: bot.threads == 3, desc="threads set 3")
        mock.wait_for(lambda: bot.pool.alive_count() == 3, desc="3 workers alive")
        mock.send_text(111, "/threads 2")
        mock.wait_for(lambda: bot.threads == 2, desc="threads set 2")
        time.sleep(0.3)
        assert bot.pool.alive_count() <= 3
        print("PASS custom threads (admin guard)")

        # 4. URL job + live progress + delivery
        mock.send_text(111, "https://example.com/slow-video")
        mock.wait_for(lambda: bot.db.get_job_by_state if False else len(bot.db.get_jobs_for_user(111)) >= 1, desc="job created")
        job = bot.db.get_jobs_for_user(111)[0]
        jid = job["job_id"]
        mock.wait_for(lambda: bot.db.get_job(jid)["state"] == "running", desc="url job running")
        # progress card should eventually be edited
        mock.wait_for(
            lambda: any(jid in (c["fields"].get("text") or "") and "Stage:" in (c["fields"].get("text") or "")
                        for c in mock.calls_of("editMessageText")),
            timeout=8, desc="live progress edit",
        )
        mock.wait_for(lambda: bot.db.get_job(jid)["state"] == "done", timeout=12, desc="url job done")
        mock.wait_for(lambda: mock.last_call("sendVideo") is not None, desc="sendVideo called")
        vid = mock.last_call("sendVideo")
        assert str(111) == vid["fields"]["chat_id"]
        assert jid in vid["fields"]["caption"] and "Harman Dubber Pro" in vid["fields"]["caption"]
        assert "video" in vid["files"]
        assert vid["files"]["video"]["bytes"].startswith(b"FAKE-MP4-")
        # running status was updated to Completed
        wait_msg_contains("Completed")
        assert bot.db.get_job(jid)["delivered"] == 1
        print("PASS URL job + live progress + video delivery")

        # 5. multi-job parallel queues + cancel
        before = len(mock.calls_of("sendVideo"))
        # ensure threads=2
        mock.send_text(111, "/threads 2")
        mock.wait_for(lambda: bot.threads == 2, desc="threads 2")
        # submit three jobs: two fill lanes, middle gets canceled while queued
        mock.send_text(111, "https://example.com/jobA")
        mock.wait_for(lambda: len(bot.db.get_jobs_for_user(111)) >= 2, desc="job A")
        mock.send_text(222, "https://example.com/jobB")
        mock.wait_for(lambda: len(bot.db.get_jobs_for_user(222)) >= 1, desc="job B")
        mock.wait_for(lambda: bot.db.counts().get("running", 0) == 2, timeout=5, desc="2 running parallel")
        mock.send_text(222, "https://example.com/jobC")
        mock.wait_for(lambda: len(bot.db.get_jobs_for_user(222)) >= 2, desc="job C queued")
        queued = bot.db.get_queued_jobs()
        assert len(queued) >= 1
        cancel_id = queued[-1]["job_id"]
        mock.send_text(222, f"/cancel {cancel_id}")
        mock.wait_for(lambda: bot.db.get_job(cancel_id)["state"] == "canceled", desc="queued canceled")
        wait_msg_contains(f"Job #{cancel_id} cancel ho gaya.")
        mock.wait_for(lambda: bot.db.counts().get("running", 0) == 0 and bot.db.counts().get("queued", 0) == 0, timeout=15, desc="parallel jobs finish")
        assert stats["max_active"] >= 2, f"expected parallel execution, max_active={stats['max_active']}"
        assert bot.db.get_job(cancel_id)["state"] == "canceled"
        mock.wait_for(lambda: len(mock.calls_of("sendVideo")) >= before + 2, timeout=10, desc="both parallel outputs sent")
        print("PASS parallel queues + queued cancel (max_active=%d)" % stats["max_active"])

        # 6. upload flow + document delivery + oversize rejection
        mock.send_callback(222, "p:out")
        wait_msg_contains("Output &amp; Delivery")
        mock.send_callback(222, "cyc:delivery")
        mock.wait_for(lambda: bot.db.get_settings(222)["delivery"] == "document", desc="delivery document")
        fake_bytes = b"UPLOADED-VIDEO-" + b"a" * 5000
        mock.files["__meta__fid1"] = {"path": "documents/file1.mp4", "bytes": fake_bytes}
        mock.files["documents/file1.mp4"] = fake_bytes
        docs_before = len(mock.calls_of("sendDocument"))
        mock.send_upload(222, "fid1", "my_clip.mp4", len(fake_bytes), doc=True)
        mock.wait_for(lambda: len(bot.db.get_jobs_for_user(222)) >= 3, desc="upload job created")
        mock.wait_for(lambda: "documents/file1.mp4" in mock.downloaded, desc="file downloaded from Telegram")
        up_job = bot.db.get_jobs_for_user(222)[0]
        assert up_job["input_type"] == "upload", up_job
        mock.wait_for(lambda: bot.db.get_job(up_job["job_id"])["state"] == "done", timeout=12, desc="upload job done")
        mock.wait_for(lambda: len(mock.calls_of("sendDocument")) >= docs_before + 1, desc="sendDocument delivery")
        doc = mock.last_call("sendDocument")
        assert doc["files"]["document"]["bytes"].startswith(b"FAKE-MP4-")
        assert up_job["job_id"] in doc["fields"]["caption"]
        # source deleted by pipeline (fake does it)
        run_info = [r for r in stats["runs"] if r["job_id"] == up_job["job_id"]][0]
        assert run_info["source_path"] and not Path(run_info["source_path"]).exists()
        print("PASS upload download + document delivery")

        # oversize incoming rejection (limit 1MB)
        mock.send_upload(222, "fid_big", "huge.mp4", 2 * 1024 * 1024, doc=False)
        wait_msg_contains("download limit")
        assert len(bot.db.get_jobs_for_user(222)) == 3

        # oversize outgoing handled + resend attempt rejected
        mock.send_text(111, "https://example.com/big-video")
        mock.wait_for(lambda: len(bot.db.get_jobs_for_user(111)) >= 3, desc="big job created")
        big_job = bot.db.get_jobs_for_user(111)[0]
        mock.wait_for(lambda: bot.db.get_job(big_job["job_id"])["state"] == "done", timeout=12, desc="big job done")
        wait_msg_contains("Telegram upload limit (1 MB) se bada hai")
        assert bot.db.get_job(big_job["job_id"])["delivered"] == 0
        mock.send_callback(111, f"job:resend:{big_job['job_id']}")
        mock.wait_for(
            lambda: any("upload limit 1 MB" in (c["fields"].get("text") or "") for c in mock.calls_of("sendMessage")),
            timeout=5, desc="resend limit notice",
        )
        print("PASS incoming/outgoing size limit handling + resend")

        # 7. failure notification
        mock.send_text(111, "https://example.com/fail-now")
        mock.wait_for(lambda: len(bot.db.get_jobs_for_user(111)) >= 4, desc="fail job created")
        fail_job = bot.db.get_jobs_for_user(111)[0]
        mock.wait_for(lambda: bot.db.get_job(fail_job["job_id"])["state"] == "error", timeout=12, desc="fail state")
        wait_msg_contains("Dubbing failed")
        wait_msg_contains("Simulated pipeline failure")
        print("PASS pipeline failure notification")

        # 8. queue/history/status pages + resend success
        mock.send_text(111, "/queue")
        wait_msg_contains("Queue &amp; Workers")
        mock.send_text(111, "/history")
        wait_msg_contains("History")
        mock.send_text(111, "/status")
        wait_msg_contains("Bot Status")
        # resend a successful done job via callback
        videos_before = len(mock.calls_of("sendVideo"))
        mock.send_callback(111, f"job:resend:{jid}")
        mock.wait_for(lambda: len(mock.calls_of("sendVideo")) >= videos_before + 1, desc="resend video")
        print("PASS queue/history/status + resend success")

        # 9. restart + interrupted job recovery
        bot.stop()
        bot_thread.join(timeout=5)
        # Insert a running job as if bot crashed mid-run
        bot.db.create_job({
            "job_id": "crashed1", "user_id": 111, "chat_id": 111,
            "source_label": "crashed.mp4", "input_type": "url", "input_path": None,
            "url": "https://example.com/crashed", "config": botmod.DEFAULT_SETTINGS,
            "state": "running", "created_at": time.time(), "status_message_id": None,
        })
        # Start second bot on same DB
        mock2 = mock  # same server; clear callback queue by setting offset? New bot loads offset meta
        bot2 = botmod.Bot(token=TOKEN, api_base=f"http://127.0.0.1:{port}", data_dir=data_dir, max_upload_mb=1, max_download_mb=1)
        assert bot2.threads == 2
        t2 = threading.Thread(target=bot2.run, daemon=True)
        t2.start()
        wait_msg_contains("Bot restart hua")
        mock.wait_for(lambda: bot2.db.get_job("crashed1")["state"] == "error", desc="interrupted marked error")
        assert bot2.db.get_settings(111)["target_lang"] == "hi-IN"
        bot2.stop()
        t2.join(timeout=5)
        print("PASS persistence + interrupted job recovery")

        print("\nALL TESTS PASSED")
        return 0
    finally:
        try:
            bot.stop()
        except Exception:
            pass
        try:
            bot_thread.join(timeout=5)
        except Exception:
            pass
        server.shutdown()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
