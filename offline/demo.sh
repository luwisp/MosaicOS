#!/usr/bin/env bash
# Start a deterministic demo with three local logical nodes and no model credentials.
set -euo pipefail
cd "$(dirname "$0")/.."
args=()
case "${1:-}" in
    "") ;;
    --check) args=(--check) ;;
    *) printf 'Usage: bash offline/demo.sh [--check]\n' >&2; exit 2 ;;
esac
if (( $# > 1 )); then exit 2; fi
exec env -i PATH="$PATH" HOME="$HOME" LANG="${LANG:-C.UTF-8}" \
    PYTHON="${PYTHON:-python3.13}" MOSAIC_OFFLINE_DEMO=1 bash offline/workbench.sh "${args[@]}"
