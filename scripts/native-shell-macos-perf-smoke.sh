#!/usr/bin/env bash
# Measure the v11.11 performance rows that are observable without shell-side
# instrumentation: incremental shell RSS (blocking) and settled idle CPU
# (blocking on a named baseline).
#
# RSS blocks because it is the premise of the framework decision, not because it
# is convenient: desktop-shell-decision.md rejected Electron at 358,720 KiB
# against this exact 200 MiB ceiling and selected Tauri at 142,544 KiB. The
# other seven budgets need paint/interactive/frame signals the shell does not
# emit. See docs/native-shell-quality-gates.md.
#
# Written for bash 3.2 so it runs against the system bash on an Apple runner.
set -euo pipefail

if [ "$(uname -s)" != "Darwin" ]; then
  echo "native-shell performance smoke requires macOS" >&2
  exit 1
fi
if [ "$#" -ne 2 ] && ! { [ "$#" -eq 4 ] && [ "$3" = --baseline ] && [[ "$4" =~ [^[:space:]] ]]; }; then
  echo "usage: $0 <tauri-bundle-root> <expected-version> [--baseline NAME]" >&2
  exit 1
fi

BUNDLE_ROOT=$1
EXPECTED_VERSION=$2
shift 2
if [ ! -d "${BUNDLE_ROOT}" ]; then
  echo "native-shell bundle root does not exist: ${BUNDLE_ROOT}" >&2
  exit 1
fi
BUNDLE_ROOT=$(cd "${BUNDLE_ROOT}" && pwd -P)

# 200 MiB, the ceiling that vetoed Electron in the framework decision.
RSS_CEILING_KIB=204800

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
SHELL_EXECUTABLE="${STAGED_APP}/Contents/MacOS/sage-shell"
test -f "${SHELL_EXECUTABLE}" && test ! -L "${SHELL_EXECUTABLE}" && test -x "${SHELL_EXECUTABLE}"
BUNDLED_DAEMON="${STAGED_APP}/Contents/Resources/binaries/sage-gui"
test -x "${BUNDLED_DAEMON}"

SMOKE_ROOT=$(cd "$(mktemp -d "${RUNNER_TEMP:-/tmp}/sage-native-shell-macos-perf.XXXXXX")" && pwd -P)
SAGE_SMOKE_HOME="${SMOKE_ROOT}/home"
DIAGNOSTICS="${SMOKE_ROOT}/diagnostics"
SHELL_LOG="${DIAGNOSTICS}/shell.log"
SAMPLES="${DIAGNOSTICS}/process-samples.txt"
mkdir -p "${SAGE_SMOKE_HOME}" "${DIAGNOSTICS}"
: > "${SAMPLES}"

TRACKED_PIDS=""
SAMPLER_PID=""

track_pid() {
  case " ${TRACKED_PIDS} " in
    *" $1 "*) ;;
    *) TRACKED_PIDS="${TRACKED_PIDS} $1" ;;
  esac
}

process_path() {
  ps -p "$1" -o comm= 2>/dev/null || true
}

stop_exact_pid() {
  local pid=$1 expected=$2 actual deadline
  if ! kill -0 "${pid}" 2>/dev/null; then
    return 0
  fi
  actual=$(process_path "${pid}")
  if [ -n "${expected}" ] && [ -n "${actual}" ] && [ "${actual}" != "${expected}" ]; then
    echo "refusing to signal pid ${pid}: expected ${expected}, found ${actual}" >&2
    return 1
  fi
  kill -TERM "${pid}" 2>/dev/null || true
  deadline=$((SECONDS + 10))
  while [ "${SECONDS}" -lt "${deadline}" ] && kill -0 "${pid}" 2>/dev/null; do
    sleep 0.1
  done
  if kill -0 "${pid}" 2>/dev/null; then
    kill -KILL "${pid}" 2>/dev/null || true
  fi
}

discover_daemon_pid() {
  python3 - "${SAGE_SMOKE_HOME}/run/shell-control.sock" 2>/dev/null <<'PY' || true
import socket
import sys

try:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.settimeout(2)
        stream.connect(sys.argv[1])
        pid = int.from_bytes(stream.getsockopt(0, 2, 4), sys.byteorder)
        if pid > 0:
            print(pid)
except OSError:
    pass
PY
}

cleanup() {
  local original_status=$1 pid stray
  trap - EXIT
  set +e
  if [ -n "${SAMPLER_PID}" ] && kill -0 "${SAMPLER_PID}" 2>/dev/null; then
    kill -TERM "${SAMPLER_PID}" 2>/dev/null
  fi
  stray=$(discover_daemon_pid)
  if [ -n "${stray}" ]; then
    track_pid "${stray}"
  fi
  for pid in ${TRACKED_PIDS}; do
    kill -0 "${pid}" 2>/dev/null && kill -TERM "${pid}" 2>/dev/null
  done
  sleep 0.5
  for pid in ${TRACKED_PIDS}; do
    kill -0 "${pid}" 2>/dev/null && kill -KILL "${pid}" 2>/dev/null
  done
  echo "native-shell macOS performance evidence: ${DIAGNOSTICS}"
  exit "${original_status}"
}
trap 'cleanup $?' EXIT
trap 'exit 130' INT TERM

read -r REST_PORT RPC_PORT P2P_PORT TLS_PORT < <(python3 - <<'PY'
import socket

sockets = []
try:
    for _ in range(4):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        sockets.append(listener)
    print(*(listener.getsockname()[1] for listener in sockets))
finally:
    for listener in sockets:
        listener.close()
PY
)
EXPECTED_UI_ORIGIN="http://127.0.0.1:${REST_PORT}"

query_status() {
  python3 - "${SAGE_SMOKE_HOME}/run/shell-control.sock" "${EXPECTED_UI_ORIGIN}" "${EXPECTED_VERSION}" <<'PY'
import json
import re
import socket
import struct
import sys
import time

endpoint, expected_origin, expected_version = sys.argv[1], sys.argv[2], sys.argv[3]
request = json.dumps(
    {"control_protocol": 1, "shell_protocol": 1, "operation": "status"},
    separators=(",", ":"),
).encode()
deadline = time.monotonic() + 90
last_error = None
expected_fields = {
    "control_protocol", "daemon_version", "api_schema", "min_shell_protocol",
    "max_shell_protocol", "instance_generation", "state", "ui_origin", "startup_proof",
}


def validate(status):
    if not isinstance(status, dict) or set(status) != expected_fields:
        raise ValueError("SSCP status schema is not exact")
    if status["daemon_version"] != expected_version:
        raise ValueError(f"SSCP daemon version is unsupported: {status['daemon_version']!r}")
    if not re.fullmatch(r"[A-Za-z0-9_-]{43}", status["instance_generation"]):
        raise ValueError("SSCP generation is malformed")
    if status["state"] not in {"ready", "degraded"}:
        raise ValueError(f"SSCP daemon is not renderable: {status['state']!r}")
    if status["ui_origin"] != expected_origin:
        raise ValueError("SSCP UI origin does not match the isolated REST listener")


def read_exact(stream, size):
    chunks, remaining = [], size
    while remaining:
        chunk = stream.recv(remaining)
        if not chunk:
            raise RuntimeError("SSCP connection closed before the frame completed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


while time.monotonic() < deadline:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
            stream.settimeout(1)
            stream.connect(endpoint)
            daemon_pid = int.from_bytes(stream.getsockopt(0, 2, 4), sys.byteorder)
            stream.sendall(struct.pack(">I", len(request)) + request)
            size = struct.unpack(">I", read_exact(stream, 4))[0]
            status = json.loads(read_exact(stream, size))
            validate(status)
            print(json.dumps({"status": status, "daemon_pid": daemon_pid}, sort_keys=True))
            raise SystemExit(0)
    except (FileNotFoundError, ConnectionRefusedError, TimeoutError, OSError,
            RuntimeError, ValueError, json.JSONDecodeError) as error:
        last_error = error
        time.sleep(0.1)

raise SystemExit(f"timed out waiting for a renderable SSCP status: {last_error}")
PY
}

# Sample RSS and CPU for every process running the exact shell executable, and
# separately for the exact bundled daemon so the daemon can be excluded from the
# shell budget while still being recorded for context. Discover candidate names
# with pgrep, then read only those PIDs with ps to keep the cadence below one
# second on hosted Intel runners. Exact absolute executable path only; never a
# process name.
sample_processes() {
  local samples_file=$1
  python3 -u - "${SHELL_EXECUTABLE}" "${BUNDLED_DAEMON}" >> "${samples_file}" 2>/dev/null <<'PY' || true
import os
import subprocess
import sys
import time

shell_path, daemon_path = sys.argv[1], sys.argv[2]
names = [os.path.basename(shell_path), os.path.basename(daemon_path)]
while True:
    try:
        candidates = subprocess.run(
            ["pgrep", "-x", *names],
            capture_output=True, text=True, timeout=5
        ).stdout
        pids = sorted(
            {line.strip() for line in candidates.splitlines() if line.strip().isdigit()},
            key=int,
        )
        listing = ""
        if pids:
            listing = subprocess.run(
                ["ps", "-p", ",".join(pids), "-o", "pid=,ppid=,rss=,%cpu=,comm="],
                capture_output=True, text=True, timeout=5
            ).stdout
    except Exception:
        time.sleep(0.1)
        continue
    stamp = time.monotonic()
    rows = []
    for line in listing.splitlines():
        parts = line.strip().split(None, 4)
        if len(parts) < 5:
            continue
        pid, ppid, rss, cpu, path = parts
        if path == shell_path:
            role = "shell"
        elif path == daemon_path:
            role = "daemon"
        else:
            continue
        rows.append(f"{stamp:.3f}\t{role}\t{pid}\t{ppid}\t{rss}\t{cpu}")
    if rows:
        print("\n".join(rows), flush=True)
    time.sleep(0.1)
PY
}

launch_shell() {
  env \
    SAGE_HOME="${SAGE_SMOKE_HOME}" \
    SAGE_NO_BROWSER=1 \
    REST_ADDR="127.0.0.1:${REST_PORT}" \
    SAGE_TLS_ADDR="127.0.0.1:${TLS_PORT}" \
    SAGE_CMT_RPC_ADDR="tcp://127.0.0.1:${RPC_PORT}" \
    SAGE_CMT_P2P_ADDR="tcp://127.0.0.1:${P2P_PORT}" \
    "$@" >> "${SHELL_LOG}" 2>&1 &
  LAUNCHED_PID=$!
  track_pid "${LAUNCHED_PID}"
}

# SAGE_PERF_ROUTE is an optional diagnostic deep link (for example
# sage://explore). The shell still validates and bounds the route.
if [ -n "${SAGE_PERF_ROUTE:-}" ]; then
  launch_shell "${SHELL_EXECUTABLE}" "${SAGE_PERF_ROUTE}"
else
  launch_shell "${SHELL_EXECUTABLE}"
fi
SHELL_PID=${LAUNCHED_PID}

STATUS=$(query_status)
printf '%s\n' "${STATUS}" > "${DIAGNOSTICS}/ready-status.json"
DAEMON_PID=$(printf '%s\n' "${STATUS}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["daemon_pid"])')
track_pid "${DAEMON_PID}"
kill -0 "${SHELL_PID}"

# Keep the original 12 s evidence (including WebKit startup) and its RSS
# ceiling independent of the longer observation. Never dilute an early spike
# by pooling samples from the two runs.
measure_window() {
  local duration=$1 samples_file=$2 report=$3
  local min_samples=0 collected
  shift 3
  if [ "${1:-}" = "--sustained" ]; then
    min_samples=60
  fi
  kill -0 "${SHELL_PID}"
  if [ "${min_samples}" -gt 0 ]; then
    # Warm the process lookup before the timed window. The first lookup on a
    # loaded hosted runner can exceed one second; that cold start must not
    # create a gap between the timestamped sustained samples.
    pgrep -x "$(basename "${SHELL_EXECUTABLE}")" "$(basename "${BUNDLED_DAEMON}")" >/dev/null 2>&1 || true
    ps -p "${SHELL_PID},${DAEMON_PID}" -o pid=,ppid=,rss=,%cpu=,comm= >/dev/null 2>&1 || true
  fi
  : > "${samples_file}"
  sample_processes "${samples_file}" &
  SAMPLER_PID=$!
  sleep "${duration}"
  if [ "${min_samples}" -gt 0 ]; then
    local deadline=$((SECONDS + 15))
    while :; do
      collected=$(awk 'NF && !seen[$1]++ { n++ } END { print n+0 }' "${samples_file}")
      if [ "${collected}" -ge "${min_samples}" ] || [ "${SECONDS}" -ge "${deadline}" ]; then
        break
      fi
      sleep 1
    done
  fi
  kill -TERM "${SAMPLER_PID}" 2>/dev/null || true
  wait "${SAMPLER_PID}" 2>/dev/null || true
  SAMPLER_PID=""
  kill -0 "${SHELL_PID}"
  kill -0 "${DAEMON_PID}"
  python3 scripts/native-shell-perf-evaluate.py \
    "${samples_file}" "${RSS_CEILING_KIB}" "${report}" \
    "$(sw_vers -productVersion)" "$(sw_vers -buildVersion)" "$(uname -m)" "${EXPECTED_VERSION}" "$@"
}

measure_window 12 "${SAMPLES}" "${DIAGNOSTICS}/performance.json"
measure_window 30 "${DIAGNOSTICS}/sustained-samples.txt" "${DIAGNOSTICS}/sustained.json" --sustained "$@"
query_status | python3 -c '
import json, sys
with open(sys.argv[1]) as handle:
    initial = json.load(handle)
final = json.load(sys.stdin)
if (initial["daemon_pid"] != final["daemon_pid"] or
        initial["status"]["instance_generation"] != final["status"]["instance_generation"]):
    raise SystemExit("daemon changed during the performance observation")
' "${DIAGNOSTICS}/ready-status.json"

stop_exact_pid "${SHELL_PID}" "${SHELL_EXECUTABLE}"
wait "${SHELL_PID}" 2>/dev/null || true
stop_exact_pid "${DAEMON_PID}" ""

echo "native-shell macOS performance smoke passed"
