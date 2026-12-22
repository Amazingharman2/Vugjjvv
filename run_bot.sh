#!/data/user/0/ai.antigem/files/usr/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
exec python harman_tg_bot.py "$@"
