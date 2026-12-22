#  — Telegram Bot

Telegram bot version of `pro.py` with the **same working dubbing
pipeline** plus Telegram-focused customization, custom worker threads and
multiple parallel queue lanes.

- **Telethon MTProto transport** using `API_ID` + `API_HASH` + bot token
  (large files up to ~2 GB), with automatic fallback to Bot API HTTP.
- **Auto-install**: missing `tor` / `ffmpeg` are installed via `pkg`/`apt-get`;
  missing `telethon` is installed via `pip` — no manual setup needed.
- **Auto Tor**: starts managed Tor and rotates a fresh circuit per guest identity.

## What it does

- Send a video file (MP4 / MKV / MOV / WEBM / M4V) or paste a video / YouTube URL.
- Guest-only VMEG dubbing with Tor per-identity rotation — no login, no cookies.
- Auto split → dub parts in parallel → join into one MP4.
- Default output mode: **Original Video + Dubbed Audio** (original video frames
  are kept; only dubbed audio is muxed in → watermark never appears).
- Engine video mode is also available, with the ffmpeg watermark cleaner
  (smart inpaint / blur / cover / crop, position, coverage scale, custom box).
- Persistent SQLite queue + multiple worker lanes (`/threads N`) so multiple
  jobs run in parallel from the same FIFO queue; queued jobs survive restarts.
- Live progress card edited in place + per-part status, then result delivered as
  streamable **Video** or original-quality **File (Document)**.
- Per-user saved settings in SQLite.

## Files

| File | Purpose |
|---|---|
| `harman_tg_bot.py` | Bot entry point (Telegram API, queue, settings, workers) |
| `harman_dubber_pro.py` | Shared dubbing core copied from the APK source |
| `run_bot.sh` | Portable launcher (`/bin/sh`) |
| `test_bot_mock.py` | Offline end-to-end test with a mock Telegram API |
| `requirements.txt` | Python dependencies (`requests`, `PySocks`, `telethon`) |
| `Dockerfile` / `.dockerignore` | Container image with Tor + ffmpeg + Python (secrets excluded) |
| `render.yaml` | Render Blueprint auto-deploy (Docker web service + `/healthz`) |
| `railway.json` / `Procfile` | Railway auto-deploy config (Dockerfile + restart policy) |
| `vercel.json` / `api/index.py` | Vercel serverless status page (bot cannot run long-lived on Vercel) |
| `.env.example` | Placeholder env file for deployment |
| `.env` (mode 600, gitignored) | Local overrides for `API_ID`, `API_HASH`, `BOT_TOKEN` |
| `render.yaml` | Render Blueprint with built-in credentials (no dashboard env needed) |
| `token.txt` (optional) | Alternative place to save just the bot token |
| `bot.log` / `bot.pid` | Runtime log and PID created when started in background |

Runtime data (default `~/harman-tg-bot-data/`):

- `bot.sqlite3` — users, settings, job queue, update offset
- `uploads/`, `downloads/`, `jobs/` — source files, finished MP4s, work dirs
- `guest_identities.json`, `tor/`, `jobs.json` — shared pipeline state

## Requirements / auto-install

- Python 3.10+ with `requests` and `PySocks` (`pip install requests pysocks`)
- `ffmpeg`, `ffprobe`, `tor` — checked on startup; if missing the script runs
  `pkg install -y tor ffmpeg` (or `apt-get` fallback) automatically. You can
  also pass `--bin-dir` pointing to the APK's bundled `jniLibs/arm64-v8a`
  folder (`libhc_ffmpeg.so`, `libhc_ffprobe.so`, `libhc_tor.so`).
- `telethon` — auto-installed via `pip` when `API_ID`/`API_HASH` are present.
- Use `--no-auto-install` to disable automatic package installation.

## Credentials setup

Credentials can be supplied via `.env` (auto-loaded from the script folder),
environment variables, or CLI flags:

```bash
# .env (create with mode 600: chmod 600 .env)
API_ID=1234567
API_HASH=your_api_hash
BOT_TOKEN=123456789:AA-your-bot-token
```

- `API_ID` + `API_HASH` from https://my.telegram.org → API development tools
  enable Telethon MTProto mode (~2 GB file support).
- `BOT_TOKEN` from **@BotFather** (`/newbot`).
- Without `API_ID`/`API_HASH` (or with `--bot-api`), the bot falls back to the
  official HTTP Bot API (20 MB incoming / 50 MB outgoing limits).
- You can also pass `--api-id`, `--api-hash`, `--token`, or use
  `TELEGRAM_BOT_TOKEN=...` / `token.txt`.

> `.env` local hai (mode 600, gitignored). Script me built-in defaults bhi hain
> (public repo me visible) — production me env vars / private repo use karo aur
> leak hone par @BotFather se `/revoke` karo.

## Run

From this device (system `ffmpeg`/`ffprobe`/`tor` are auto-detected):

```bash
cd /data/user/0/ai.antigem/files/home/projects/harman-tg-bot
python harman_tg_bot.py --threads 2
```

or:

```bash
./run_bot.sh --threads 2
```

Then open the bot in Telegram and send `/start` (or `/new`). First `/start`
registers your user; send `/id` to see your `user_id` and set
`BOT_ADMIN_IDS=<your_id>` if you want only specific users to change global
worker threads (`--threads` is accepted at startup regardless).

Run in background on the device (optional):

```bash
nohup ./run_bot.sh --threads 2 > bot.log 2>&1 &
tail -f bot.log
```

Use bundled APK binaries instead of system binaries (optional):

```bash
python harman_tg_bot.py \
  --bin-dir /data/user/0/ai.antigem/files/home/projects/new/harman_apk/app/src/main/jniLibs/arm64-v8a \
  --threads 2
```

Useful flags:

- `--threads N` — worker threads / parallel queue lanes, `1..8` (also saved in DB
  and changeable at runtime with `/threads N` by an admin, or via
  Settings → Output & Delivery → Threads)
- `--data-dir PATH` — override runtime data dir (default `~/harman-tg-bot-data`)
- `--api-id ID` / `--api-hash HASH` — Telethon MTProto credentials
- `--bot-api` — force HTTP Bot API mode even if API credentials exist
- `--no-auto-install` — skip automatic tor/ffmpeg/telethon installation
- `--health-port N` — HTTP health server on `0.0.0.0:N` (`/`, `/healthz`,
  `/health`, `/status`); defaults to env `PORT`/`HEALTH_PORT` (used by Render /
  Railway / Docker)
- `--api-base URL` — use a local Telegram Bot API server (default
  `https://api.telegram.org`)
- `--max-upload-mb N` / `--max-download-mb N` — override size limits
  (defaults: 2000 / 2000 in Telethon MTProto mode, 50 / 20 on official Bot API)
- Token resolution order: `--token`, env `TELEGRAM_BOT_TOKEN`, `data_dir/token.txt`,
  then `token.txt` next to `harman_tg_bot.py`
- `BOT_ADMIN_IDS=111,222` — comma-separated Telegram user IDs allowed to change
  global threads (if unset, any user can change it)
- `BOT_LOG_LEVEL=DEBUG` — verbose logging

## Bot commands

| Command | Description |
|---|---|
| `/start` | Main menu + queue counts |
| `/new` | Start a new dub (prompt/instructions) |
| `/settings` | All customization pages with inline buttons |
| `/queue` (or `/jobs`) | Running lanes + queued jobs + cancel buttons |
| `/threads [N]` | Show or set worker threads / parallel queue lanes (1–8) |
| `/cancel [job_id\|all]` | Cancel a queued (not running) job |
| `/history` | Last 10 jobs + resend finished files |
| `/status` | ffmpeg/ffprobe/Tor/egress/disk/limits status |
| `/prompt [text]` | Set translation prompt (`/prompt reset` for default) |
| `/box X Y W H` | Set custom watermark box in percent (e.g. `74.5 85.5 25.4 14.5`) |
| `/reset` | Reset your settings to defaults |
| `/id` | Show your user_id and chat_id |
| `/help` | Help text in chat |

## Customization options

Every option from the app UI is present, plus extra bot controls:

- **Language & Voice**: source language (`auto`, `ja-JP`, `en-US`, `zh-CN`,
  `ko`), target language (`hi-IN`, `en-US`, `ta-IN`, `te-IN`, `bn-IN`,
  `ur-PK`), voice style (`consistent`, `emotional`, `smart`), ASR mode
  (`pro_video` audio+subtitles, `pro` premium, `normal` standard), translation
  prompt.
- **Engine & Parts**: dubbing model (`v2`, `v2.5`, `v3`), separation mode
  (`vocals`, `auto`), parallel parts per job (`1/2/3`), part size
  (`1/2/3/5/10 min`; guest mode auto-splits at 50s chunks anyway), keep BGM &
  SFX, sync speech speed, accurate re-encode split.
- **Video & Watermark**: output mode (`original` original frames + dubbed audio,
  or `engine` engine video + cleaner), remove watermark toggle, cleaner method
  (`smart`, `blur`, `cover`, `crop`), position (`br`, `bl`, `tr`, `tl`, `bc`,
  `custom`), coverage scale (`0.5×`–`2.5×`), custom box (`X Y W H` percent).
- **Output & Delivery**: delivery format (`video` streamable or `document`
  original quality), output quality (`high`, `balanced`, `small`, `tiny`),
  worker threads (`1`–`8`).

Defaults: Hindi, Consistent clone, ASR Premium, Drama v2, Vocals separation,
2 parallel parts, 3 min chunks, original video mode, balanced quality, video
delivery, threads=2.

## Multiple queues / threads explained

`--threads N` (or `/threads N`) starts `N` worker lanes. All jobs go into one
persistent FIFO queue in SQLite; up to `N` jobs run at the same time (one per
lane), and the rest wait in queue. `/queue` shows each running job with its lane
number, progress and active parts, plus queued jobs in order. Each job itself
can also dub up to 3 parts in parallel (`parallel` setting), so total concurrency
is `threads × parallel` guest identities (Tor circuits). Keep it modest on
mobile (2 lanes is a good default; more lanes = more CPU/RAM/network load).

## Telegram file limits / transports

**Telethon MTProto mode** (default when `API_ID` + `API_HASH` are present):

- Uses the bot token over MTProto; supports roughly **2 GB** incoming and
  outgoing files (default limit 2000 MB).
- Session is saved as `telethon_<bot_id>.session` in the data dir, so later
  starts authenticate without re-login.

**HTTP Bot API mode** (fallback / `--bot-api`):

- Official `api.telegram.org`: incoming **20 MB max**, outgoing **50 MB max**.
- For videos larger than 20 MB use a **URL** (YouTube / direct video link)
  instead of uploading; the pipeline downloads the video itself.
- Or run a local Telegram Bot API server and pass `--api-base
  http://127.0.0.1:8081 --max-upload-mb 2000 --max-download-mb 2000`.

The bot reports the server-side path when delivery is too large; `/history` →
resend can retry later.

## Deployment (Render / Railway / Vercel / Docker)

All platforms read credentials from environment variables, and this repo also
ships built-in defaults in `harman_tg_bot.py` + `render.yaml` so Render /
Railway / Docker deploy without dashboard env setup. Env vars and local `.env`
still override the defaults. Optional variables:

| Variable | Required | Notes |
|---|---|---|
| `API_ID` | built-in default | override with your own from https://my.telegram.org |
| `API_HASH` | built-in default | override with your own from https://my.telegram.org |
| `BOT_TOKEN` | built-in default | override with your own from @BotFather |
| `BOT_THREADS` | no | worker lanes, default `2` (1–8) |
| `BOT_ADMIN_IDS` | no | comma-separated Telegram user IDs allowed to change `/threads` |
| `BOT_DATA_DIR` | Docker default `/data` | SQLite DB + uploads/downloads/jobs (mount a persistent volume here) |

> ⚠️ The built-in defaults are committed in this public repo at the owner's
> request, so the credentials are visible to anyone with repo access. Use a
> private repo or rotate credentials / use dashboard env vars for production.

The container installs `tor` + `ffmpeg` at build time and runs
`python harman_tg_bot.py --threads 2`. When `PORT` is set, a tiny health server
listens on `0.0.0.0:$PORT` (`/healthz`) so web-service health checks pass. Use
**1 instance/replica only** — two bot instances with the same token will fight
over `getUpdates`/MTProto updates and duplicate job processing.

### Render (auto-deploy)

1. Push this repo to GitHub.
2. Render Dashboard → **New → Blueprint** → connect the repo. Render reads
   `render.yaml` (Docker web service, health check `/healthz`).
3. Credentials built-in hain — koi env prompt nahi aayega, direct Deploy.
4. Free plan notes: web service sleeps after inactivity and disk is ephemeral
   (SQLite queue/session resets on redeploy/restart). For always-on + persistent
   storage, upgrade the instance and add a Render Disk mounted at `/data`.

### Railway (auto-deploy)

1. Railway → **New Project → Deploy from GitHub repo** (or `railway up`).
   Railway reads `railway.json` + `Dockerfile` (Docker builder, `/healthz`).
2. Built-in defaults se credentials automatically mil jayenge; optional
   override ke liye dashboard Variables use karo.
3. Recommended: attach a Railway Volume mounted at `/data` so
   `bot.sqlite3`, Telethon session and queued jobs survive redeploys.

### Docker (any VPS / local server)

```bash
docker build -t harman-tg-bot .
docker run -d --name harman-tg-bot --restart unless-stopped \
  -p 8080:8080 \
  -v harman_bot_data:/data \
  harman-tg-bot
curl http://127.0.0.1:8080/healthz
```

### Vercel (status page only — limitation)

`vercel.json` + `api/index.py` deploy a small JSON status page so the project
builds on Vercel, but **the Telegram bot itself cannot run on Vercel**:
serverless functions are short-lived, cannot keep Telethon polling/Tor/ffmpeg
workers alive, and have no persistent SQLite/filesystem queue. Use Render,
Railway, Docker or a VPS for the real bot. Import the repo on Vercel if you
just want the health page.

## Testing

```bash
cd /data/user/0/ai.antigem/files/home/projects/harman-tg-bot
python -m py_compile harman_tg_bot.py
python test_bot_mock.py
```

`test_bot_mock.py` runs a mock Telegram Bot API server and a simulated dubbing
pipeline; it covers `/start`, settings cycling, prompt/custom box input, reset,
admin threads guard, URL job with live progress + video delivery, parallel lanes
with queued cancel, upload download + document delivery, size-limit handling,
failure notifications, history/status/resend, persistence and interrupted-job
recovery.

## Notes / limitations

- Only guest mode is implemented (by design): no VMEG login/auth input.
- Running jobs are not killed on `/cancel` (only queued jobs are canceled) —
  let a running dub finish or wait for error/interrupt handling.
- A job interrupted by a bot crash/restart is marked failed and the chat is
  notified; source files for queued uploads remain on disk and are picked up
  after restart if still `queued`.
- `.env` is loaded automatically; explicit shell env vars and CLI flags override
  it. Tor bootstrap can take 30–120 seconds on first run.
- Generated output files are kept in `downloads/` for `/history` resend; clean
  old files from time to time if disk space is tight.
