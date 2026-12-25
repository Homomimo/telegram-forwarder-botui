#!/usr/bin/env bash
# Run against the built image. No Telegram secrets, host data, or inbound ports.
set -euo pipefail
version=${APP_VERSION:-$(cat VERSION)}
image="telegram-relay-ci:$version"
sh -n install.sh
python3 -B -m unittest discover -s tests -p test_install.py -q
docker build --build-arg "APP_VERSION=$version" -t "$image" .
docker run --rm -i --network none --entrypoint python "$image" - <<'PY'
from datetime import datetime, timedelta
from importlib import metadata, util
from os import environ

import kuricrypt
import pyrogram
from pyrogram.crypto import aes

assert pyrogram.__version__ == metadata.version("Kurigram")
assert util.find_spec("telethon") is None
assert aes._crypto_backend is kuricrypt, "Kurigram did not load kuricrypt"
assert environ["TZ"] == "Asia/Shanghai"
assert datetime.now().astimezone().utcoffset() == timedelta(hours=8), "container timezone offset is not UTC+08:00"
PY
docker run --rm --network none --entrypoint python \
  -v "$PWD/tests:/app/tests:ro" "$image" -B -m unittest discover -s /app/tests -q
docker run --rm --network none --entrypoint sh "$image" \
  -ec 'tdl forward --help | grep -q -- "--relay-edit-target"
       tdl forward --help | grep -q -- "--relay-upload"
       tdl forward --help | grep -q -- "--relay-media-pair"
       tdl relay-identity --help | grep -q -- "Report the signed-in relay publisher"
       tdl relay-listen --help | grep -q -- "Serve channel updates"
       test -f /usr/share/doc/tdl/source/cmd/relay_listen.go'
# Production must fail closed without Telegram credentials, even on an isolated network.
if output=$(timeout 30s docker run --rm --network none "$image" 2>&1); then
  echo "Image started without required credentials" >&2
  exit 1
fi
grep -Fq '需要 BOT_TOKEN、ADMIN_IDS、API_ID、API_HASH' <<< "$output" || {
  printf '%s\n' "$output" >&2
  exit 1
}
