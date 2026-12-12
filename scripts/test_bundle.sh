#!/usr/bin/env bash
# Checks the examples against a bundle: a .tar.zst file (default dist/*.tar.zst) served on
# 127.0.0.1, or a release URL. Usage: ROC=/path/to/roc scripts/test_bundle.sh [file or URL]
set -euo pipefail
ROC="${ROC:-roc}"
cd "$(dirname "$0")/.."
export ROC_CACHE_DIR="${ROC_CACHE_DIR:-$PWD/.cache/roc}"
target="${1:-$(echo dist/*.tar.zst)}"

if [[ $target == https://* ]]; then
	url="$target"
else
	port="${PORT:-8765}"
	url="http://127.0.0.1:$port/$(basename "$target")"
	python3 -m http.server "$port" --bind 127.0.0.1 --directory "$(dirname "$target")" >/dev/null 2>&1 &
	server=$!
	trap 'kill "$server"' EXIT
	for _ in $(seq 50); do
		(: >"/dev/tcp/127.0.0.1/$port") 2>/dev/null && break
		sleep 0.1
	done
fi
# TODO(release): until the placeholder header URLs are real (see scripts/all_tests.sh),
# PF_PLATFORM and WS_PACKAGE name the platform and the package on this machine.
PF_URL='https://github.com/roc-lang/basic-cli/releases/download/TODO-RELEASE/TODO-HASH.tar.zst'
WS_URL='https://github.com/Karakatiza666/roc-websocket/releases/download/0.0.8/TODO-HASH.tar.zst'
deps=()
[[ -z ${PF_PLATFORM:-} ]] || deps+=(--replace-dep "$PF_URL" "$PF_PLATFORM")
[[ -z ${WS_PACKAGE:-} ]] || deps+=(--replace-dep "$WS_URL" "$WS_PACKAGE")
for f in examples/*.roc; do
	"$ROC" check "$f" --replace-dep ./src/main.roc "$url" ${deps[@]+"${deps[@]}"}
done
