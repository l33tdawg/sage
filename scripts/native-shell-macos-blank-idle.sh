#!/usr/bin/env bash
# Measure settled CPU/RSS for the native shell alone, without a daemon.
# This is a diagnostic comparison for the bundled-dashboard and Explorer runs,
# not a release gate or a substitute for daemon lifecycle monitoring.
#
# Written for bash 3.2 so it runs with the system shell on an Apple runner.
set -euo pipefail

if [ "$(uname -s)" != "Darwin" ]; then
  echo "native-shell blank idle diagnostic requires macOS" >&2
  exit 1
fi
if [ "$#" -ne 1 ]; then
  echo "usage: $0 <tauri-bundle-root>" >&2
  exit 2
fi

BUNDLE_ROOT=$1
if [ ! -d "${BUNDLE_ROOT}" ]; then
  echo "native-shell bundle root does not exist: ${BUNDLE_ROOT}" >&2
  exit 1
fi
BUNDLE_ROOT=$(cd "${BUNDLE_ROOT}" && pwd -P)
REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)

list_matches() {
  local dir=$1
  shift
  if [ ! -d "${dir}" ]; then
    return 0
  fi
  find "${dir}" "$@" 2>/dev/null || true
}

exactly_one() {
  local label=$1 matches=$2 count
  count=$(printf '%s' "${matches}" | grep -c . || true)
  if [ "${count}" -ne 1 ]; then
    echo "expected exactly one ${label}, found ${count}" >&2
    return 1
  fi
  printf '%s\n' "${matches}" | head -1
}

STAGED_APP=$(exactly_one 'staged macOS app' \
  "$(list_matches "${BUNDLE_ROOT}/macos" -maxdepth 1 -type d -name '*.app')")
SMOKE_ROOT=$(cd "$(mktemp -d "${RUNNER_TEMP:-/tmp}/sage-native-shell-macos-blank.XXXXXX")" && pwd -P)
SAGE_SMOKE_HOME="${SMOKE_ROOT}/home"
DIAGNOSTICS="${SMOKE_ROOT}/diagnostics"
BLANK_APP="${SMOKE_ROOT}/blank/macos/$(basename "${STAGED_APP}")"
SHELL_EXECUTABLE="${BLANK_APP}/Contents/MacOS/sage-shell"
SHELL_LOG="${DIAGNOSTICS}/shell.log"
SAMPLES="${DIAGNOSTICS}/process-samples.txt"
mkdir -p "${SAGE_SMOKE_HOME}" "${DIAGNOSTICS}" "$(dirname "${BLANK_APP}")"
/usr/bin/ditto "${STAGED_APP}" "${BLANK_APP}"
rm -f "${BLANK_APP}/Contents/Resources/binaries/sage-gui"
test -x "${SHELL_EXECUTABLE}"

LAUNCHED_PID=
cleanup() {
  local original_status=$1
  trap - EXIT
  if [ -n "${LAUNCHED_PID}" ] && kill -0 "${LAUNCHED_PID}" 2>/dev/null; then
    kill -TERM "${LAUNCHED_PID}" 2>/dev/null || true
    sleep 0.5
    kill -KILL "${LAUNCHED_PID}" 2>/dev/null || true
  fi
  echo "native-shell macOS blank idle evidence: ${DIAGNOSTICS}"
  exit "${original_status}"
}
trap 'cleanup $?' EXIT
trap 'exit 130' INT TERM

env \
  SAGE_HOME="${SAGE_SMOKE_HOME}" \
  SAGE_NO_BROWSER=1 \
  "${SHELL_EXECUTABLE}" >> "${SHELL_LOG}" 2>&1 &
LAUNCHED_PID=$!

# Let the recovery WebView settle. With the bundled daemon absent, the shell
# shows local recovery guidance and never owns a child daemon.
sleep 5
if ! kill -0 "${LAUNCHED_PID}" 2>/dev/null; then
  echo "blank shell exited during settle" >&2
  exit 1
fi

: > "${SAMPLES}"
deadline=$((SECONDS + 12))
while [ "${SECONDS}" -lt "${deadline}" ]; do
  python3 - "${SHELL_EXECUTABLE}" >> "${SAMPLES}" 2>/dev/null <<'PY' || true
import subprocess
import sys
import time

shell_path = sys.argv[1]
try:
    listing = subprocess.run(["ps", "-Ao", "pid=,ppid=,rss=,%cpu=,comm="],
                             capture_output=True, text=True, timeout=5).stdout
except Exception:
    raise SystemExit(0)
stamp = time.monotonic()
for line in listing.splitlines():
    parts = line.strip().split(None, 4)
    if len(parts) < 5:
        continue
    pid, ppid, rss, cpu, path = parts
    if path == shell_path:
        print(f"{stamp:.3f}\tshell\t{pid}\t{ppid}\t{rss}\t{cpu}")
PY
  sleep 0.25
done

if ! kill -0 "${LAUNCHED_PID}" 2>/dev/null; then
  echo "blank shell exited during measurement" >&2
  exit 1
fi
kill -TERM "${LAUNCHED_PID}" 2>/dev/null || true
wait "${LAUNCHED_PID}" 2>/dev/null || true
LAUNCHED_PID=

python3 "${REPO_ROOT}/scripts/native-shell-perf-evaluate.py" \
  "${SAMPLES}" 204800 "${DIAGNOSTICS}/blank-idle.json" \
  "$(sw_vers -productVersion)" "$(sw_vers -buildVersion)" "$(uname -m)" \
  "blank-shell"
python3 - "${DIAGNOSTICS}/blank-idle.json" <<'PY'
import json
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
record = json.loads(path.read_text())
record["window"] = "blank_after_settle"
record["measurement_limits"].append(
    "Measured for 12 seconds after a five-second settle with the bundled "
    "daemon removed from a disposable app copy; this is a shell-only "
    "comparison, not a daemon lifecycle or release-gate result."
)
path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
PY
echo "native-shell blank shell settled idle evidence: ${DIAGNOSTICS}/blank-idle.json"
