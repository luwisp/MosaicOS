#!/usr/bin/env bash
echo "离线实验环境。百炼双机演示请用 bash offline/live.sh（模型调用会计费）。" >&2
# Set PYTHON to an absolute CPython 3.13 executable if it is not on PATH.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
interpreter="${PYTHON:-python3.13}"
"$interpreter" -I -c 'import sys,platform
if sys.version_info[:2] != (3,13) or platform.machine() != "x86_64" or sys.platform!="linux":
    raise SystemExit("The bundled wheels require Linux x86_64 and CPython 3.13.")'
runtime=$(mktemp -d "${TMPDIR:-/tmp}/mosaicos-runtime.XXXXXXXX")
cleanup_mosaic_runtime() {
    "$interpreter" -I -c 'import shutil,sys; shutil.rmtree(sys.argv[1])' "$runtime"
}
trap cleanup_mosaic_runtime EXIT
if command -v uv >/dev/null 2>&1; then
    uv venv --offline --no-cache --python "$interpreter" "$runtime"
    uv pip install --python "$runtime/bin/python" --no-cache --offline --no-index --find-links offline/wheels --require-hashes -r offline/requirements.txt
else
    "$interpreter" -I -m venv "$runtime"
    "$runtime/bin/python" -I -m pip install --disable-pip-version-check --no-index --only-binary=:all: --find-links offline/wheels --require-hashes -r offline/requirements.txt
fi
# Do not turn an offline demo into a paid request through inherited defaults.
unset MOSAIC_RUN_MODEL MOSAIC_PLANNER MOSAIC_DSH_MODE
if [[ " $* " != *" --model "* && " $* " != *" --dsh "* ]]; then
    unset DEEPSEEK_API_KEY
fi
export PYTHONDONTWRITEBYTECODE=1
if [[ ${MOSAIC_OFFLINE_DEMO:-} == 1 ]]; then
    "$runtime/bin/python" -m scripts.offline_demo "$@"
    exit
fi
"$runtime/bin/python" -m scripts.run_demo "$@"
