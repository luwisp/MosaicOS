#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
if [[ -f .env.local ]]; then
    source .env.local
fi
if [[ -x .venv/bin/python ]]; then
    exec .venv/bin/python -m scripts.live "$@"
fi
exec uv run --locked python -m scripts.live "$@"
