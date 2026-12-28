#!/usr/bin/env bash
# PATH shim for tools that invoke `hdiutil attach` directly, including
# Tauri's embedded bundle_dmg.sh. Retry only the documented transient attach
# failures through macos-hdiutil.sh; every other invocation goes straight to
# the real system binary with its original stdout, stderr and exit status.

set -euo pipefail

WRAPPER_DIR=$(cd "$(dirname "$0")" && pwd -P)
HELPER=${SAGE_HDIUTIL_HELPER:-"${WRAPPER_DIR}/macos-hdiutil.sh"}
REAL_HDIUTIL=${SAGE_HDIUTIL_REAL_BIN:-/usr/bin/hdiutil}

if [ "${1:-}" = "attach" ]; then
  # shellcheck source=macos-hdiutil.sh
  . "${HELPER}"
  shift
  export SAGE_HDIUTIL_BIN="${REAL_HDIUTIL}"
  sage_hdiutil_attach "$@"
else
  exec "${REAL_HDIUTIL}" "$@"
fi
