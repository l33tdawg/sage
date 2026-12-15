#!/usr/bin/env bash
# Prove the native shell boots and reaches a renderable state with no external
# network, and makes zero external requests while doing it.
#
# Enforcement note: macOS has no unprivileged per-process network namespace,
# but it provides Seatbelt through sandbox-exec. When available, this harness
# wraps the shell and its daemon in a profile that denies network-outbound
# except loopback and the exact shell-control Unix socket, which blocks DNS
# and external TCP/UDP at the kernel. It also points every proxy variable at a
# dead loopback port and continuously samples the shell's and daemon's own
# internet sockets from launch through settle. WebKit XPC processes do not
# inherit the shell profile and are outside the socket sampler; if
# sandbox-exec is unavailable, the run records that it used sampling only.
# Written for bash 3.2 so it runs against the system bash on an Apple runner.
set -euo pipefail

if [ "$(uname -s)" != "Darwin" ]; then
  echo "native-shell offline smoke requires macOS" >&2
  exit 1
fi
if [ "$#" -ne 2 ]; then
  echo "usage: $0 <tauri-bundle-root> <expected-version>" >&2
  exit 1
fi

BUNDLE_ROOT=$1
EXPECTED_VERSION=$2
if [ ! -d "${BUNDLE_ROOT}" ]; then
  echo "native-shell bundle root does not exist: ${BUNDLE_ROOT}" >&2
  exit 1
fi
BUNDLE_ROOT=$(cd "${BUNDLE_ROOT}" && pwd -P)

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
SHELL_ARCH=$(lipo -archs "${SHELL_EXECUTABLE}")
DAEMON_ARCH=$(lipo -archs "${BUNDLED_DAEMON}")
case "${SHELL_ARCH}:${DAEMON_ARCH}" in
  arm64:arm64|x86_64:x86_64)
    PAIR_ARCH=${SHELL_ARCH}
    ;;
  *)
    echo "expected a single matching macOS pair, got ${SHELL_ARCH}:${DAEMON_ARCH}" >&2
    exit 1
    ;;
esac
SHELL_SHA256=$(shasum -a 256 "${SHELL_EXECUTABLE}" | cut -d ' ' -f1)
DAEMON_SHA256=$(shasum -a 256 "${BUNDLED_DAEMON}" | cut -d ' ' -f1)

# Canonicalize: mktemp returns /var/... while the kernel reports exec'd binaries
# under /private/var, and socket ownership is matched on exact executable path.
SMOKE_ROOT=$(cd "$(mktemp -d "${RUNNER_TEMP:-/tmp}/sage-native-shell-macos-offline.XXXXXX")" && pwd -P)
SAGE_SMOKE_HOME="${SMOKE_ROOT}/home"
DIAGNOSTICS="${SMOKE_ROOT}/diagnostics"
SHELL_LOG="${DIAGNOSTICS}/shell.log"
SAMPLES="${DIAGNOSTICS}/socket-samples.txt"
SANDBOX_PROFILE="${DIAGNOSTICS}/offline.sb"
SANDBOX_EXEC=""
if command -v sandbox-exec >/dev/null 2>&1; then
  SANDBOX_EXEC=$(command -v sandbox-exec)
fi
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

require_shell_running() {
  local pid=$1 expected=$2 phase=$3 actual status=0
  if ! kill -0 "${pid}" 2>/dev/null; then
    wait "${pid}" 2>/dev/null || status=$?
    echo "native shell exited unexpectedly ${phase} (pid ${pid}, status ${status})" >&2
    return 1
  fi
  if ! jobs -pr | grep -qx "${pid}"; then
    echo "native shell is not a running child ${phase} (pid ${pid})" >&2
    return 1
  fi
  actual=$(process_path "${pid}")
  if [ "${actual}" != "${expected}" ]; then
    echo "native shell identity changed ${phase}: expected ${expected}, found ${actual:-<missing>}" >&2
    return 1
  fi
}

stop_shell() {
  local pid=$1 expected=$2 status=0
  require_shell_running "${pid}" "${expected}" 'before intentional shutdown'
  stop_exact_pid "${pid}" "${expected}"
  wait "${pid}" 2>/dev/null || status=$?
  # Clean exit, TERM, and the bounded cleanup's KILL are intentional outcomes.
  # A panic racing the final liveness check must still fail the smoke.
  case "${status}" in
    0|137|143) ;;
    *)
      echo "native shell exited unexpectedly during shutdown (pid ${pid}, status ${status})" >&2
      return 1
      ;;
  esac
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
  echo "native-shell macOS offline smoke evidence: ${DIAGNOSTICS}"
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
  python3 - "${SAGE_SMOKE_HOME}/run/shell-control.sock" "${EXPECTED_UI_ORIGIN}" "${EXPECTED_VERSION}" "${1:-0}" "${2:-}" <<'PY'
import json
import re
import socket
import struct
import sys
import time

endpoint, expected_origin, expected_version = sys.argv[1], sys.argv[2], sys.argv[3]
previous_pid = int(sys.argv[4])
previous_generation = sys.argv[5]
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
    if status["control_protocol"] != 1 or status["api_schema"] != 1:
        raise ValueError("SSCP control/API protocol mismatch")
    if status["daemon_version"] != expected_version:
        raise ValueError(f"SSCP daemon version is unsupported: {status['daemon_version']!r}")
    if not re.fullmatch(r"[A-Za-z0-9_-]{43}", status["instance_generation"]):
        raise ValueError("SSCP generation is malformed")
    if status["state"] not in {"ready", "degraded"}:
        raise ValueError(f"SSCP daemon is not renderable offline: {status['state']!r}")
    if status["ui_origin"] != expected_origin:
        raise ValueError("SSCP UI origin does not match the isolated REST listener")
    if not re.fullmatch(r"[0-9a-f]{64}", status["startup_proof"]):
        raise ValueError("SSCP startup proof is missing or malformed")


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
            if size > 16 * 1024:
                raise RuntimeError(f"oversized SSCP response: {size}")
            status = json.loads(read_exact(stream, size))
            if previous_pid and (
                daemon_pid == previous_pid
                or status.get("instance_generation") == previous_generation
            ):
                raise RuntimeError("waiting for the supervised daemon replacement")
            validate(status)
            print(json.dumps({"status": status, "daemon_pid": daemon_pid}, sort_keys=True))
            raise SystemExit(0)
    except (FileNotFoundError, ConnectionRefusedError, TimeoutError, OSError,
            RuntimeError, ValueError, json.JSONDecodeError) as error:
        last_error = error
        time.sleep(0.1)

raise SystemExit(f"timed out waiting for an offline-renderable SSCP status: {last_error}")
PY
}

run_offline_workflow() {
  local stage=$1 state=$2
  python3 - "${EXPECTED_UI_ORIGIN}" "${stage}" "${state}" <<'PY'
import json
import re
import sys
import time
import urllib.error
import urllib.request

base, stage, state_path = sys.argv[1], sys.argv[2], sys.argv[3]
task_content = "Offline persistence check"
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def request(method, path, body=None, expected=(200,)):
    data = None if body is None else json.dumps(body).encode()
    headers = {
        "Accept": "application/json",
        "Origin": base,
        "Sec-Fetch-Site": "same-origin",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with opener.open(req, timeout=15) as response:
            status = response.status
            raw = response.read()
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", "replace")[:200]
        raise SystemExit(f"{method} {path} failed: HTTP {error.code}: {detail}")
    if status not in expected:
        raise SystemExit(f"{method} {path}: expected HTTP {expected}, got {status}")
    try:
        return status, json.loads(raw or b"{}")
    except json.JSONDecodeError:
        raise SystemExit(f"{method} {path}: response was not JSON")


def wait_task(task_id):
    deadline = time.monotonic() + 60
    last = None
    while time.monotonic() < deadline:
        _, page = request("GET", "/v1/dashboard/tasks?all=true&limit=500")
        rows = page.get("tasks")
        if not isinstance(rows, list):
            raise SystemExit("task board response is missing tasks")
        matches = [row for row in rows if row.get("memory_id") == task_id]
        if len(matches) > 1:
            raise SystemExit("task board returned duplicate task rows")
        if matches and matches[0].get("memory_status") == "committed":
            row = matches[0]
            if (
                row.get("content") != "[TASK] " + task_content
                or row.get("domain_tag") != "general"
                or row.get("task_status") != "planned"
            ):
                raise SystemExit("committed task fields changed")
            return row
        last = page
        time.sleep(0.25)
    raise SystemExit(f"task did not commit offline: {last!r}")


def wait_embedding(expected_count):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        _, status = request("GET", "/v1/dashboard/embeddings/status")
        if status.get("provider") != "hash":
            raise SystemExit(
                f"offline embedding provider was {status.get('provider')!r}, expected hash"
            )
        on_hash = status.get("on_hash")
        if not isinstance(on_hash, int):
            raise SystemExit("embeddings status is missing on_hash")
        if status.get("unreadable") != 0 or status.get("errored") != 0:
            raise SystemExit(
                "offline embeddings reported unreadable or errored records: "
                f"{status.get('unreadable')!r}/{status.get('errored')!r}"
            )
        if on_hash >= expected_count:
            return status
        time.sleep(0.25)
    raise SystemExit(f"offline hash embedding count did not reach {expected_count}")


if stage == "seed":
    _, before = request("GET", "/v1/dashboard/settings/onboarding")
    if before != {"done": False}:
        raise SystemExit(f"fresh node onboarding state was {before!r}")
    _, saved = request(
        "POST", "/v1/dashboard/settings/onboarding", {"done": True}
    )
    if saved != {"done": True}:
        raise SystemExit(f"onboarding save response was {saved!r}")
    _, after = request("GET", "/v1/dashboard/settings/onboarding")
    if after != {"done": True}:
        raise SystemExit("onboarding did not persist before restart")
    _, receipt = request(
        "POST",
        "/v1/dashboard/tasks",
        {"content": task_content, "domain": "general"},
        expected=(201,),
    )
    task_id = receipt.get("memory_id", "")
    if not re.fullmatch(
        r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
        task_id,
    ):
        raise SystemExit(f"invalid offline task receipt: {receipt!r}")
    task = wait_task(task_id)
    embedding = wait_embedding(1)
    result = {
        "task_memory_id": task_id,
        "task_content": task["content"],
        "task_status": task["task_status"],
        "memory_status": task["memory_status"],
        "embedding_provider": embedding["provider"],
        "embedded_memories": embedding["on_hash"],
        "onboarding_done": True,
    }
    with open(state_path, "w") as handle:
        json.dump(result, handle, sort_keys=True, indent=2)
    print(
        f"offline onboarding, hash embedding and committed task verified: {task_id}",
        flush=True,
    )
elif stage == "verify":
    with open(state_path) as handle:
        saved_state = json.load(handle)
    _, onboarding = request("GET", "/v1/dashboard/settings/onboarding")
    if onboarding != {"done": True}:
        raise SystemExit("onboarding state was lost after restart")
    task = wait_task(saved_state["task_memory_id"])
    embedding = wait_embedding(saved_state["embedded_memories"])
    if (
        task["content"] != saved_state["task_content"]
        or task["task_status"] != saved_state["task_status"]
    ):
        raise SystemExit("task fields changed after restart")
    if (
        embedding["provider"] != saved_state["embedding_provider"]
        or embedding["on_hash"] != saved_state["embedded_memories"]
    ):
        raise SystemExit("embedding state changed after restart")
    print(
        "offline persistence survived supervised restart: "
        + saved_state["task_memory_id"],
        flush=True,
    )
else:
    raise SystemExit(f"unknown offline workflow stage: {stage}")
PY
}

# Sample the internet sockets of every process running the exact staged shell
# executable or the exact bundled daemon. Matching is on absolute executable
# path, never on a process name.
sample_sockets() {
  exec python3 - "${SHELL_EXECUTABLE}" "${BUNDLED_DAEMON}" <<'PY'
import signal
import subprocess
import sys
import time


def stop(*_args):
    raise SystemExit(0)


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)

wanted = {sys.argv[1], sys.argv[2]}
while True:
    pids = []
    try:
        listing = subprocess.run(
            ["ps", "-Ao", "pid=,comm="], capture_output=True, text=True, timeout=5
        ).stdout
        for line in listing.splitlines():
            line = line.strip()
            if not line:
                continue
            pid, _, path = line.partition(" ")
            if path.strip() in wanted and pid.isdigit():
                pids.append(pid)
        if pids:
            out = subprocess.run(
                ["lsof", "-nP", "-a", "-i", "-p", ",".join(pids)],
                capture_output=True, text=True, timeout=10
            ).stdout
            for line in out.splitlines()[1:]:
                print(line, flush=True)
    except Exception:
        pass
    time.sleep(0.2)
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
    HTTP_PROXY="http://127.0.0.1:1" HTTPS_PROXY="http://127.0.0.1:1" \
    http_proxy="http://127.0.0.1:1" https_proxy="http://127.0.0.1:1" \
    ALL_PROXY="socks5://127.0.0.1:1" NO_PROXY="" no_proxy="" \
    "$@" >> "${SHELL_LOG}" 2>&1 &
  LAUNCHED_PID=$!
  track_pid "${LAUNCHED_PID}"
}

{
  if [ -n "${SANDBOX_EXEC}" ]; then
    KERNEL_EGRESS_BLOCK=true
    NEGATIVE_CONTROL="external TCP + DNS resolver socket denied (EPERM)"
    ENFORCEMENT="sandbox-exec kernel network-outbound block (loopback + exact shell-control socket allowed) + proxy sinkhole + continuous socket sampling"
    {
      printf '(version 1)\n'
      printf '(allow default)\n'
      printf '(deny network-outbound)\n'
      printf '(allow network-outbound\n'
      printf '  (remote ip "localhost:*")\n'
      printf '  (literal "%s/run/shell-control.sock"))\n' "${SAGE_SMOKE_HOME}"
    } > "${SANDBOX_PROFILE}"
  else
    KERNEL_EGRESS_BLOCK=false
    NEGATIVE_CONTROL="not run (sandbox-exec unavailable)"
    ENFORCEMENT="proxy-sinkhole + continuous non-loopback socket sampling (sandbox-exec unavailable; no kernel egress block)"
  fi
  printf '{\n'
  printf '  "schema": "dev.sage.native-shell.macos-offline/v1",\n'
  printf '  "os_version": "%s",\n' "$(sw_vers -productVersion)"
  printf '  "os_build": "%s",\n' "$(sw_vers -buildVersion)"
  printf '  "arch": "%s",\n' "$(uname -m)"
  printf '  "pair_arch": "%s",\n' "${PAIR_ARCH}"
  printf '  "shell_sha256": "%s",\n' "${SHELL_SHA256}"
  printf '  "daemon_sha256": "%s",\n' "${DAEMON_SHA256}"
  printf '  "kernel_egress_block": %s,\n' "${KERNEL_EGRESS_BLOCK}"
  printf '  "sandbox_negative_control": "%s",\n' "${NEGATIVE_CONTROL}"
  printf '  "enforcement": "%s",\n' "${ENFORCEMENT}"
  printf '  "expected_version": "%s"\n' "${EXPECTED_VERSION}"
  printf '}\n'
} > "${DIAGNOSTICS}/preflight.json"

if [ -n "${SANDBOX_EXEC}" ]; then
  if ! "${SANDBOX_EXEC}" -f "${SANDBOX_PROFILE}" python3 - <<'PY' >"${DIAGNOSTICS}/sandbox-negative-control.txt" 2>&1
import errno
import socket


def denied(label, family, target):
    sock = socket.socket(family, socket.SOCK_STREAM)
    sock.settimeout(0.5)
    try:
        sock.connect(target)
    except OSError as error:
        if error.errno == errno.EPERM:
            print(f"{label}: EPERM")
            return
        raise SystemExit(f"{label}: expected EPERM, got {error!r}")
    finally:
        sock.close()
    raise SystemExit(f"{label}: sandbox unexpectedly allowed connection")


denied("external TCP", socket.AF_INET, ("192.0.2.1", 9))
denied("DNS resolver socket", socket.AF_UNIX, "/private/var/run/mDNSResponder")
PY
  then
    echo "offline sandbox negative control failed" >&2
    exit 1
  fi
fi

sample_sockets >> "${SAMPLES}" 2>/dev/null &
SAMPLER_PID=$!

if [ -n "${SANDBOX_EXEC}" ]; then
  launch_shell "${SANDBOX_EXEC}" -f "${SANDBOX_PROFILE}" "${SHELL_EXECUTABLE}"
else
  launch_shell "${SHELL_EXECUTABLE}"
fi
SHELL_PID=${LAUNCHED_PID}

STATUS=$(query_status)
printf '%s\n' "${STATUS}" > "${DIAGNOSTICS}/offline-status.json"
DAEMON_PID=$(printf '%s\n' "${STATUS}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["daemon_pid"])')
INSTANCE_GENERATION=$(printf '%s\n' "${STATUS}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["instance_generation"])')
track_pid "${DAEMON_PID}"
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after daemon readiness'

# Settle once before local work so delayed startup requests are still caught.
sleep 5
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after initial offline settle'

WORKFLOW_STATE="${DIAGNOSTICS}/offline-workflow.json"
run_offline_workflow seed "${WORKFLOW_STATE}"
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after offline task commit'

ACTUAL_DAEMON_PATH=$(process_path "${DAEMON_PID}")
if [ "${ACTUAL_DAEMON_PATH}" != "${BUNDLED_DAEMON}" ]; then
  echo "refusing to restart pid ${DAEMON_PID}: expected ${BUNDLED_DAEMON}, found ${ACTUAL_DAEMON_PATH:-<missing>}" >&2
  exit 1
fi
kill -KILL "${DAEMON_PID}"
RESTARTED_STATUS=$(query_status "${DAEMON_PID}" "${INSTANCE_GENERATION}")
printf '%s\n' "${RESTARTED_STATUS}" > "${DIAGNOSTICS}/offline-status-after-restart.json"
NEW_DAEMON_PID=$(printf '%s\n' "${RESTARTED_STATUS}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["daemon_pid"])')
ACTUAL_DAEMON_PATH=$(process_path "${NEW_DAEMON_PID}")
if [ "${NEW_DAEMON_PID}" = "${DAEMON_PID}" ] || [ "${ACTUAL_DAEMON_PATH}" != "${BUNDLED_DAEMON}" ]; then
  echo "supervised offline restart did not produce a new bundled daemon (old ${DAEMON_PID}, new ${NEW_DAEMON_PID}, path ${ACTUAL_DAEMON_PATH:-<missing>})" >&2
  exit 1
fi
track_pid "${NEW_DAEMON_PID}"

python3 - "${DIAGNOSTICS}/offline-status.json" "${DIAGNOSTICS}/offline-status-after-restart.json" "${SHELL_PID}" "${DIAGNOSTICS}/offline-restart.json" <<'PY'
import json
import sys

before = json.load(open(sys.argv[1]))
after = json.load(open(sys.argv[2]))
old_pid, new_pid = before["daemon_pid"], after["daemon_pid"]
old_generation = before["status"]["instance_generation"]
new_generation = after["status"]["instance_generation"]
if old_pid == new_pid or old_generation == new_generation:
    raise SystemExit("offline daemon identity did not change after supervised restart")
if after["status"]["state"] != "ready":
    raise SystemExit(f"restarted offline daemon was {after['status']['state']!r}, expected ready")
with open(sys.argv[4], "w") as handle:
    json.dump(
        {
            "shell_pid": int(sys.argv[3]),
            "before_pid": old_pid,
            "after_pid": new_pid,
            "before_generation": old_generation,
            "after_generation": new_generation,
            "state": after["status"]["state"],
        },
        handle,
        indent=2,
        sort_keys=True,
    )
PY

DAEMON_PID="${NEW_DAEMON_PID}"
run_offline_workflow verify "${WORKFLOW_STATE}"
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after offline daemon restart'

# Settle after the supervised restart and verify loopback confinement.
sleep 5
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after final offline settle'

kill -TERM "${SAMPLER_PID}" 2>/dev/null || true
wait "${SAMPLER_PID}" 2>/dev/null || true
SAMPLER_PID=""

python3 - "${SAMPLES}" <<'PY'
import re
import sys

loopback = re.compile(r"^(?:127\.\d+\.\d+\.\d+|\[?::1\]?|localhost)$")
offenders = []
seen = 0
with open(sys.argv[1]) as handle:
    for line in handle:
        line = line.rstrip("\n")
        if not line.strip():
            continue
        # lsof NAME column is the last field, e.g. 127.0.0.1:5000->127.0.0.1:6000 (ESTABLISHED)
        fields = line.split()
        name = None
        for field in fields:
            if ":" in field and ("->" in field or field.count(":") >= 1):
                name = field
        if not name:
            continue
        seen += 1
        for endpoint in name.split("->"):
            endpoint = endpoint.strip()
            if not endpoint or endpoint == "*:*":
                continue
            host = endpoint.rsplit(":", 1)[0].strip("[]")
            if host in ("*", ""):
                # A wildcard bind is an exposure, not an outbound request, but it
                # is still not loopback-confined; report it.
                offenders.append(line)
                break
            if not loopback.match(host):
                offenders.append(line)
                break

if not seen:
    raise SystemExit("offline sampler observed no sockets; cannot verify loopback startup")
if offenders:
    print(f"native-shell made or exposed {len(offenders)} non-loopback socket(s) while offline:", file=sys.stderr)
    for entry in sorted(set(offenders))[:20]:
        print(f"  {entry}", file=sys.stderr)
    raise SystemExit(1)
print(f"offline socket sampling clean: {seen} socket observations, all loopback")
PY

stop_shell "${SHELL_PID}" "${SHELL_EXECUTABLE}"
stop_exact_pid "${DAEMON_PID}" ""

echo "native-shell macOS offline smoke passed (onboarding, hash embedding, task persistence and supervised restart verified; no external sockets)"
