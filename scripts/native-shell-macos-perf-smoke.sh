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

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd -P)
# shellcheck source=native-shell-macos-host.sh
. "${SCRIPT_DIR}/native-shell-macos-host.sh"

BUNDLE_ROOT=$1
EXPECTED_VERSION=$2
HOST_MACOS_VERSION=$(sw_vers -productVersion)
HOST_MACOS_BUILD=$(sw_vers -buildVersion)
native_shell_require_supported_host_macos "${EXPECTED_VERSION}" "${HOST_MACOS_VERSION}"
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
# shell budget while still being recorded for context. Enumerate processes
# in-process with libproc. The kernel's short executable name is only a cheap
# candidate prefilter; every candidate is then matched on the exact absolute
# executable path, never accepted by process name. Interval CPU comes from
# per-PID task-time deltas.
sample_processes() {
  local samples_file=$1
  exec python3 -u - "${SHELL_EXECUTABLE}" "${BUNDLED_DAEMON}" >> "${samples_file}" 2>/dev/null <<'PY'
import ctypes
import os
import sys
import time

shell_path, daemon_path = sys.argv[1], sys.argv[2]


class TaskInfo(ctypes.Structure):
    _fields_ = [
        ("virtual_size", ctypes.c_uint64),
        ("resident_size", ctypes.c_uint64),
        ("total_user", ctypes.c_uint64),
        ("total_system", ctypes.c_uint64),
        ("threads_user", ctypes.c_uint64),
        ("threads_system", ctypes.c_uint64),
    ] + [(f"reserved_{index}", ctypes.c_int32) for index in range(12)]


class BsdInfo(ctypes.Structure):
    _fields_ = [
        ("flags", ctypes.c_uint32),
        ("status", ctypes.c_uint32),
        ("exit_status", ctypes.c_uint32),
        ("pid", ctypes.c_uint32),
        ("ppid", ctypes.c_uint32),
        ("uid", ctypes.c_uint32),
        ("gid", ctypes.c_uint32),
        ("ruid", ctypes.c_uint32),
        ("rgid", ctypes.c_uint32),
        ("svuid", ctypes.c_uint32),
        ("svgid", ctypes.c_uint32),
        ("reserved", ctypes.c_uint32),
        ("comm", ctypes.c_char * 16),
        ("name", ctypes.c_char * 32),
        ("nfiles", ctypes.c_uint32),
        ("pgid", ctypes.c_uint32),
        ("pjobc", ctypes.c_uint32),
        ("tdev", ctypes.c_uint32),
        ("tpgid", ctypes.c_uint32),
        ("nice", ctypes.c_int32),
        ("start_sec", ctypes.c_uint64),
        ("start_usec", ctypes.c_uint64),
    ]


class MachTimebase(ctypes.Structure):
    _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]


if ctypes.sizeof(TaskInfo) != 96 or ctypes.sizeof(BsdInfo) != 136:
    raise SystemExit("unexpected macOS libproc structure size")

libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
libsystem = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
libproc.proc_listallpids.argtypes = [ctypes.c_void_p, ctypes.c_int]
libproc.proc_listallpids.restype = ctypes.c_int
libproc.proc_pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
libproc.proc_pidpath.restype = ctypes.c_int
libproc.proc_pidinfo.argtypes = [
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_uint64,
    ctypes.c_void_p,
    ctypes.c_int,
]
libproc.proc_pidinfo.restype = ctypes.c_int
libsystem.mach_timebase_info.argtypes = [ctypes.POINTER(MachTimebase)]
libsystem.mach_timebase_info.restype = ctypes.c_int

PROC_PIDTBSDINFO = 3
PROC_PIDTASKINFO = 4
PATH_CAPACITY = 4096
timebase = MachTimebase()
if libsystem.mach_timebase_info(ctypes.byref(timebase)) != 0 or timebase.denom == 0:
    raise SystemExit("mach_timebase_info failed")
tick_nanoseconds = timebase.numer / timebase.denom

# These staged names (`sage-shell` and `sage-gui`) fit well inside the kernel's
# 16-byte pbi_comm field. Comm is used solely to avoid a proc_pidpath call for
# every unrelated process; exact absolute paths still decide membership.
shell_comm = os.path.basename(shell_path).encode("utf-8", "surrogateescape")[:16]
daemon_comm = os.path.basename(daemon_path).encode("utf-8", "surrogateescape")[:16]

capacity = max(libproc.proc_listallpids(None, 0) + 256, 1024)
pid_buffer = (ctypes.c_int32 * capacity)()
path_buffer = ctypes.create_string_buffer(PATH_CAPACITY)
previous = {}
next_sample = time.monotonic()

while True:
    stamp = time.monotonic()
    count = libproc.proc_listallpids(pid_buffer, ctypes.sizeof(pid_buffer))
    if count > capacity:
        capacity = count + 256
        pid_buffer = (ctypes.c_int32 * capacity)()
        count = libproc.proc_listallpids(pid_buffer, ctypes.sizeof(pid_buffer))
    rows = []
    active_keys = set()
    for index in range(max(0, min(count, capacity))):
        pid = int(pid_buffer[index])
        if pid <= 0:
            continue
        bsd = BsdInfo()
        if libproc.proc_pidinfo(
            pid, PROC_PIDTBSDINFO, 0, ctypes.byref(bsd), ctypes.sizeof(bsd)
        ) != ctypes.sizeof(bsd):
            continue
        if bsd.comm != shell_comm and bsd.comm != daemon_comm:
            continue
        length = libproc.proc_pidpath(pid, path_buffer, PATH_CAPACITY)
        if length <= 0:
            continue
        full_path = os.fsdecode(path_buffer.raw[:length])
        if full_path == shell_path:
            role = "shell"
        elif full_path == daemon_path:
            role = "daemon"
        else:
            continue
        task = TaskInfo()
        if libproc.proc_pidinfo(
            pid, PROC_PIDTASKINFO, 0, ctypes.byref(task), ctypes.sizeof(task)
        ) != ctypes.sizeof(task):
            continue
        ticks = task.total_user + task.total_system
        key = (pid, full_path, bsd.start_sec, bsd.start_usec)
        active_keys.add(key)
        last = previous.get(key)
        cpu = 0.0
        if last is not None and stamp > last[0] and ticks >= last[1]:
            cpu = (
                (ticks - last[1])
                * tick_nanoseconds
                / ((stamp - last[0]) * 1e9)
                * 100.0
            )
        previous[key] = (stamp, ticks)
        rows.append(
            f"{stamp:.3f}\t{role}\t{pid}\t{int(bsd.ppid)}\t"
            f"{task.resident_size // 1024}\t{cpu:.1f}"
        )
    previous = {key: previous[key] for key in active_keys if key in previous}
    if rows:
        print("\n".join(rows), flush=True)
    next_sample += 0.1
    now = time.monotonic()
    if next_sample <= now:
        missed = int((now - next_sample) / 0.1) + 1
        next_sample += missed * 0.1
    delay = next_sample - time.monotonic()
    if delay <= 0:
        next_sample += 0.1
        delay = next_sample - time.monotonic()
    if delay > 0:
        time.sleep(delay)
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
  : > "${samples_file}"
  sample_processes "${samples_file}" &
  SAMPLER_PID=$!
  # Wait for the first in-process sample before starting the timed observation.
  # Cold Python/libproc startup must not shrink the measured coverage window.
  ready_deadline=$((SECONDS + 5))
  while [ ! -s "${samples_file}" ] &&
    kill -0 "${SAMPLER_PID}" 2>/dev/null &&
    [ "${SECONDS}" -lt "${ready_deadline}" ]; do
    sleep 0.05
  done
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
    "${HOST_MACOS_VERSION}" "${HOST_MACOS_BUILD}" "$(uname -m)" "${EXPECTED_VERSION}" "$@"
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
