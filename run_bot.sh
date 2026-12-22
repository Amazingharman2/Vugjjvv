#!/bin/sh
set -eu
cd "$(dirname "$0")"
exec python harman_tg_bot.py "$@"
