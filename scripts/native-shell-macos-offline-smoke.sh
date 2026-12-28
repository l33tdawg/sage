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
# internet sockets from launch through settle. The shell also installs a
# WKContentRuleList on every supported macOS version (12+) that blocks remote
# HTTP(S) and WS(S) web resource loads while allowing loopback and bundled
# origins. On macOS 14+, it additionally configures WKWebsiteDataStore with a
# failover-disabled dead loopback proxy. For SAGE v12 the harness enforces the
# macOS 26 host floor before doing any work. WebKit XPC processes do not inherit
# the shell profile; the harness attributes them to the exact app display name
# reported by LaunchServices and continuously samples their internet sockets
# as an independent check. Sampling is periodic, not a syscall trace. If
# sandbox-exec is unavailable, the run records that it used sampling only.
#
# Optional real model-backed verification (both paths required together):
#   SAGE_OFFLINE_EMBED_GGUF=/path/nomic-embed-text.gguf
#   SAGE_OFFLINE_RERANK_GGUF=/path/bge-reranker-v2-m3-Q8_0.gguf
#   SAGE_OFFLINE_LLAMA_SERVER=/path/to/llama-server
# The same Seatbelt policy wraps two disposable loopback llama-server processes,
# and the staged daemon uses semantic embedding, hybrid recall and reranking.
# Optional SAGE_OFFLINE_EMBED_SHA256 / SAGE_OFFLINE_RERANK_SHA256 pin the
# supplied weight files. This mode never downloads or writes model files.
#
# Optional complete offline-pack verification:
#   SAGE_OFFLINE_PACK_DIR=/path/to/offline-pack
# The staged native shell auto-provisions the four pinned local artifacts from
# <SAGE_HOME>/offline-pack. The harness then exercises the same dashboard setup
# endpoints a person uses to start managed Ollama and the managed reranker,
# migrates existing hash embeddings, and proves hybrid recall and restart.
# This mode is mutually exclusive with the explicit GGUF overrides above.
#
# Written for bash 3.2 so it runs against the system bash on an Apple runner.
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <tauri-bundle-root> <expected-version>" >&2
  exit 1
fi

BUNDLE_ROOT=$1
EXPECTED_VERSION=$2
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd -P)
# shellcheck source=native-shell-macos-host.sh
. "${SCRIPT_DIR}/native-shell-macos-host.sh"
if [ ! -d "${BUNDLE_ROOT}" ]; then
  echo "native-shell bundle root does not exist: ${BUNDLE_ROOT}" >&2
  exit 1
fi
BUNDLE_ROOT=$(cd "${BUNDLE_ROOT}" && pwd -P)

MODEL_BACKED=false
OFFLINE_PACK_MODE=false
OFFLINE_PACK_DIR=""
MODEL_MODE=hash
OFFLINE_EMBED_MODEL=""
OFFLINE_RERANK_MODEL=""
OFFLINE_LLAMA_SERVER=""
if [ -n "${SAGE_OFFLINE_PACK_DIR:-}" ]; then
  if [ -n "${SAGE_OFFLINE_EMBED_GGUF:-}" ] || [ -n "${SAGE_OFFLINE_RERANK_GGUF:-}" ] ||
    [ -n "${SAGE_OFFLINE_LLAMA_SERVER:-}" ]; then
    echo "SAGE_OFFLINE_PACK_DIR cannot be combined with SAGE_OFFLINE_EMBED_GGUF, SAGE_OFFLINE_RERANK_GGUF or SAGE_OFFLINE_LLAMA_SERVER" >&2
    exit 2
  fi
  case "${SAGE_OFFLINE_PACK_DIR}" in
    /*) ;;
    *)
      echo "SAGE_OFFLINE_PACK_DIR must be an absolute path" >&2
      exit 2
      ;;
  esac
  if [ ! -d "${SAGE_OFFLINE_PACK_DIR}" ]; then
    echo "offline model pack directory does not exist: ${SAGE_OFFLINE_PACK_DIR}" >&2
    exit 2
  fi
  OFFLINE_PACK_DIR=$(cd "${SAGE_OFFLINE_PACK_DIR}" && pwd -P)
  OFFLINE_EMBED_MODEL="${OFFLINE_PACK_DIR}/nomic-embed-text.gguf"
  OFFLINE_RERANK_MODEL="${OFFLINE_PACK_DIR}/bge-reranker-v2-m3-Q8_0.gguf"
  if [ ! -f "${OFFLINE_EMBED_MODEL}" ] || [ ! -f "${OFFLINE_RERANK_MODEL}" ]; then
    echo "offline model pack must contain nomic-embed-text.gguf and bge-reranker-v2-m3-Q8_0.gguf" >&2
    exit 2
  fi
  OFFLINE_PACK_MODE=true
  MODEL_BACKED=true
  MODEL_MODE=offline-pack
elif [ -n "${SAGE_OFFLINE_EMBED_GGUF:-}" ] || [ -n "${SAGE_OFFLINE_RERANK_GGUF:-}" ]; then
  if [ -z "${SAGE_OFFLINE_EMBED_GGUF:-}" ] || [ -z "${SAGE_OFFLINE_RERANK_GGUF:-}" ]; then
    echo "set both SAGE_OFFLINE_EMBED_GGUF and SAGE_OFFLINE_RERANK_GGUF for model-backed offline verification" >&2
    exit 2
  fi
  OFFLINE_EMBED_MODEL=${SAGE_OFFLINE_EMBED_GGUF}
  OFFLINE_RERANK_MODEL=${SAGE_OFFLINE_RERANK_GGUF}
  OFFLINE_LLAMA_SERVER=${SAGE_OFFLINE_LLAMA_SERVER:-}
  if [ -z "${OFFLINE_LLAMA_SERVER}" ]; then
    OFFLINE_LLAMA_SERVER=$(command -v llama-server 2>/dev/null || true)
  fi
  case "${OFFLINE_LLAMA_SERVER}" in
    /*) ;;
    *)
      echo "SAGE_OFFLINE_LLAMA_SERVER must be an absolute path to llama-server" >&2
      exit 2
      ;;
  esac
  if [ ! -x "${OFFLINE_LLAMA_SERVER}" ]; then
    echo "llama-server is not executable: ${OFFLINE_LLAMA_SERVER}" >&2
    exit 2
  fi
  if [ ! -f "${OFFLINE_EMBED_MODEL}" ] || [ ! -f "${OFFLINE_RERANK_MODEL}" ]; then
    echo "model-backed offline verification requires both local GGUF files" >&2
    exit 2
  fi
  MODEL_BACKED=true
  MODEL_MODE=llama-server
fi

if [ "$(uname -s)" != "Darwin" ]; then
  echo "native-shell offline smoke requires macOS" >&2
  exit 1
fi

OS_VERSION=$(sw_vers -productVersion)
OS_BUILD=$(sw_vers -buildVersion)
OS_MAJOR=${OS_VERSION%%.*}
native_shell_require_supported_host_macos "${EXPECTED_VERSION}" "${OS_VERSION}"
WEBKIT_PROXY_CONFINEMENT_REQUIRED=false
if [ "${OS_MAJOR}" -ge 14 ]; then
  WEBKIT_PROXY_CONFINEMENT_REQUIRED=true
fi
WEBKIT_CONTENT_RULE_CONFINEMENT_REQUIRED=true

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
WEBKIT_PROCESSES="${DIAGNOSTICS}/webkit-processes.txt"
SANDBOX_PROFILE="${DIAGNOSTICS}/offline.sb"
SANDBOX_EXEC=""
if command -v sandbox-exec >/dev/null 2>&1; then
  SANDBOX_EXEC=$(command -v sandbox-exec)
fi
mkdir -p "${SAGE_SMOKE_HOME}" "${DIAGNOSTICS}"
if [ "${OFFLINE_PACK_MODE:-false}" = true ]; then
  ln -s "${OFFLINE_PACK_DIR}" "${SAGE_SMOKE_HOME}/offline-pack"
fi
: > "${SAMPLES}"
: > "${WEBKIT_PROCESSES}"

TRACKED_PIDS=""
SAMPLER_PID=""
EMBED_SERVER_PID=""
RERANK_SERVER_PID=""
LLAMA_SERVER_SHA256=""
EMBED_MODEL_SHA256=""
RERANK_MODEL_SHA256=""
if [ "${MODEL_BACKED:-false}" = true ]; then
  if [ "${OFFLINE_PACK_MODE:-false}" != true ]; then
    LLAMA_SERVER_SHA256=$(shasum -a 256 "${OFFLINE_LLAMA_SERVER}" | cut -d ' ' -f1)
  fi
  EMBED_MODEL_SHA256=$(shasum -a 256 "${OFFLINE_EMBED_MODEL}" | cut -d ' ' -f1)
  RERANK_MODEL_SHA256=$(shasum -a 256 "${OFFLINE_RERANK_MODEL}" | cut -d ' ' -f1)
  if [ -n "${SAGE_OFFLINE_EMBED_SHA256:-}" ] && [ "${EMBED_MODEL_SHA256}" != "${SAGE_OFFLINE_EMBED_SHA256}" ]; then
    echo "embedding model sha256 mismatch: got ${EMBED_MODEL_SHA256}, expected ${SAGE_OFFLINE_EMBED_SHA256}" >&2
    exit 1
  fi
  if [ -n "${SAGE_OFFLINE_RERANK_SHA256:-}" ] && [ "${RERANK_MODEL_SHA256}" != "${SAGE_OFFLINE_RERANK_SHA256}" ]; then
    echo "reranker model sha256 mismatch: got ${RERANK_MODEL_SHA256}, expected ${SAGE_OFFLINE_RERANK_SHA256}" >&2
    exit 1
  fi
fi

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

track_managed_sidecar() {
  local pidfile=$1 pid actual
  [ -f "${pidfile}" ] || return 0
  pid=$(tr -d '[:space:]' < "${pidfile}" 2>/dev/null || true)
  case "${pid}" in
    ''|*[!0-9]*) return 0 ;;
  esac
  actual=$(process_path "${pid}")
  case "${actual}" in
    "${SAGE_SMOKE_HOME}/"*) track_pid "${pid}" ;;
  esac
}

stop_managed_sidecar_file() {
  local pidfile=$1 pid actual
  [ -f "${pidfile}" ] || return 0
  pid=$(tr -d '[:space:]' < "${pidfile}" 2>/dev/null || true)
  case "${pid}" in
    ''|*[!0-9]*) return 0 ;;
  esac
  actual=$(process_path "${pid}")
  case "${actual}" in
    "${SAGE_SMOKE_HOME}/"*) stop_exact_pid "${pid}" "${actual}" ;;
  esac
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
  track_managed_sidecar "${SAGE_SMOKE_HOME}/ollamad.pid"
  track_managed_sidecar "${SAGE_SMOKE_HOME}/rerankd.pid"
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

read -r REST_PORT RPC_PORT P2P_PORT TLS_PORT EMBED_PORT RERANK_PORT < <(python3 - <<'PY'
import socket

sockets = []
try:
    while len(sockets) < 6:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        if listener.getsockname()[1] in (11434, 8082):
            listener.close()
            continue
        sockets.append(listener)
    print(*(listener.getsockname()[1] for listener in sockets))
finally:
    for listener in sockets:
        listener.close()
PY
)
EXPECTED_UI_ORIGIN="http://127.0.0.1:${REST_PORT}"

query_status() {
  python3 - "${SAGE_SMOKE_HOME}/run/shell-control.sock" "${EXPECTED_UI_ORIGIN}" "${EXPECTED_VERSION}" "${1:-0}" "${2:-}" "${3:-90}" <<'PY'
import json
import re
import socket
import struct
import sys
import time

endpoint, expected_origin, expected_version = sys.argv[1], sys.argv[2], sys.argv[3]
previous_pid = int(sys.argv[4])
previous_generation = sys.argv[5]
timeout_seconds = int(sys.argv[6])
request = json.dumps(
    {"control_protocol": 1, "shell_protocol": 1, "operation": "status"},
    separators=(",", ":"),
).encode()
deadline = time.monotonic() + timeout_seconds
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

wait_for_model_ready() {
  local port=$1 label=$2 log=$3
  python3 - "${port}" "${label}" "${log}" <<'PY'
import json
import sys
import time
import urllib.error
import urllib.request

port, label, log_path = sys.argv[1], sys.argv[2], sys.argv[3]
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
deadline = time.monotonic() + 120
last = None
while time.monotonic() < deadline:
    try:
        with opener.open(f"http://127.0.0.1:{port}/health", timeout=3) as response:
            payload = json.load(response)
        if response.status == 200 and payload.get("status") == "ok":
            print(f"{label} model server ready on 127.0.0.1:{port}", flush=True)
            raise SystemExit(0)
        last = payload
    except (OSError, ValueError, urllib.error.URLError) as error:
        last = error
    time.sleep(0.25)
try:
    detail = open(log_path).read()[-2000:]
except OSError:
    detail = ""
raise SystemExit(
    f"{label} model server did not become ready on 127.0.0.1:{port}: {last!r}\n{detail}"
)
PY
}

run_offline_workflow() {
  local stage=$1 state=$2
  python3 - "${EXPECTED_UI_ORIGIN}" "${stage}" "${state}" \
    "${SAGE_SMOKE_HOME}" "${BUNDLED_DAEMON}" "${MODEL_MODE}" <<'PY'
import hashlib
import json
import os
import re
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

base, stage, state_path, home, daemon, workflow_mode = sys.argv[1:7]
model_backed = workflow_mode != "hash"
offline_pack = workflow_mode == "offline-pack"
task_content = "Offline persistence check"
query = "How do astronomers clean the main mirror of an observatory telescope before stargazing?"
facts = [
    "The orbital telescope primary reflector is cleaned with isopropyl alcohol before observation.",
    "For wet optical surfaces, a lint-free cloth with ninety-nine percent ethanol removes residue without scratching.",
    "SAGE serves the dashboard on localhost port 8080.",
    "The recording studio uses purple acoustic foam to damp echoes.",
]
expected_top = facts[0]
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def request(method, path, body=None, expected=(200,), retry_statuses=(), retry_seconds=10):
    if offline_pack and method == "POST" and path.partition("?")[0] == "/v1/dashboard/embeddings/reembed":
        raise SystemExit("offline pack migration must complete without a manual re-embed")
    data = None if body is None else json.dumps(body).encode()
    headers = {
        "Accept": "application/json",
        "Origin": base,
        "Sec-Fetch-Site": "same-origin",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    deadline = time.monotonic() + retry_seconds
    while True:
        try:
            with opener.open(req, timeout=15) as response:
                status = response.status
                raw = response.read()
            break
        except urllib.error.HTTPError as error:
            detail = error.read().decode("utf-8", "replace")[:200]
            if error.code in retry_statuses and time.monotonic() < deadline:
                time.sleep(0.25)
                continue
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


def wait_hash_embedding(expected_count):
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


def wait_semantic_status(expected_count=0, timeout=90):
    expected_provider = "ollama" if offline_pack else "openai-compatible"
    expected_space = "ollama" if offline_pack else "openai-compatible:nomic-embed-text:768"
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            _, status = request("GET", "/v1/dashboard/embeddings/status")
        except (SystemExit, urllib.error.URLError, TimeoutError, OSError) as error:
            last = error
            time.sleep(0.25)
            continue
        last = status
        if (
            status.get("is_semantic") is True
            and status.get("model_available") is True
            and status.get("provider") == expected_provider
            and status.get("model") == "nomic-embed-text"
            and status.get("dimension") == 768
            and status.get("vector_space") == expected_space
            and isinstance(status.get("total_memories"), int)
            and status.get("total_memories") >= expected_count
        ):
            return status
        time.sleep(0.25)
    raise SystemExit(f"offline semantic embedding status did not settle: {last!r}")


def wait_model_embeddings(expected_count, timeout=90):
    return_status = wait_semantic_status(expected_count, timeout)
    deadline = time.monotonic() + timeout
    last = return_status
    while time.monotonic() < deadline:
        try:
            _, status = request("GET", "/v1/dashboard/embeddings/status")
        except (SystemExit, urllib.error.URLError, TimeoutError, OSError) as error:
            last = error
            time.sleep(0.25)
            continue
        last = status
        if (
            status.get("is_semantic") is True
            and status.get("model_available") is True
            and status.get("provider") == return_status.get("provider")
            and status.get("model") == "nomic-embed-text"
            and status.get("dimension") == 768
            and status.get("vector_space") == return_status.get("vector_space")
            and status.get("on_hash") == 0
            and status.get("unreadable") == 0
            and status.get("errored") == 0
            and status.get("need_reembed") == 0
            and isinstance(status.get("total_memories"), int)
            and status.get("total_memories") >= expected_count
            and isinstance(status.get("on_ollama"), int)
            and status.get("on_ollama") >= expected_count
        ):
            return status
        time.sleep(0.25)
    raise SystemExit(f"offline model embeddings did not settle: {last!r}")


def wait_embedding(expected_count):
    if model_backed:
        return wait_model_embeddings(expected_count)
    return wait_hash_embedding(expected_count)


def mcp_call(tool, arguments, agent_key):
    env = os.environ.copy()
    env.pop("SAGE_IDENTITY_PATH", None)
    env.update(
        {
            "SAGE_HOME": home,
            "SAGE_API_URL": base,
            "SAGE_AGENT_KEY": agent_key,
            "SAGE_PROVIDER": "codex",
            "SAGE_PROJECT": "offline-models",
            "SAGE_RECALL_HYBRID": "1",
            "HTTP_PROXY": "http://127.0.0.1:1",
            "HTTPS_PROXY": "http://127.0.0.1:1",
            "ALL_PROXY": "socks5://127.0.0.1:1",
            "NO_PROXY": "127.0.0.1,localhost,[::1]",
            "no_proxy": "127.0.0.1,localhost,[::1]",
        }
    )
    proc = subprocess.Popen(
        [daemon, "mcp"],
        cwd=home,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    def rpc(request_id, method, params):
        proc.stdin.write(
            json.dumps(
                {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
            )
            + "\n"
        )
        proc.stdin.flush()
        while True:
            line = proc.stdout.readline()
            if not line:
                raise SystemExit(
                    f"{tool}: MCP exited before response: {proc.stderr.read()[-1000:]}"
                )
            message = json.loads(line)
            if message.get("id") == request_id:
                return message

    try:
        rpc(
            1,
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "sage-offline-models", "version": "1"},
            },
        )
        response = rpc(2, "tools/call", {"name": tool, "arguments": arguments})
    finally:
        try:
            proc.stdin.close()
        except OSError:
            pass
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
    if "error" in response:
        raise SystemExit(f"{tool} MCP error: {response['error']!r}")
    result = response.get("result") or {}
    content = result.get("content") or []
    if result.get("isError") or not content:
        raise SystemExit(f"{tool} failed: {result!r}")
    text = content[0].get("text", "")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        raise SystemExit(f"{tool} returned non-JSON text: {text[:1000]}")


def create_model_agent():
    _, created = request(
        "POST",
        "/v1/dashboard/network/agents",
        {"name": "Offline Model Reviewer", "provider": "codex"},
        expected=(201,),
    )
    agent_id = created.get("agent_id", "")
    if not re.fullmatch(r"[0-9a-f]{64}", agent_id):
        raise SystemExit(f"offline agent registration returned an invalid ID: {created!r}")
    if created.get("approval_required") is not True:
        raise SystemExit("fresh app-v23 agent was not pending explicit approval")
    _, access = request("GET", "/v1/dashboard/network/access")
    pending = [
        row
        for row in access.get("agents", [])
        if row.get("agent_id") == agent_id and row.get("needs_approval") is True
    ]
    if len(pending) != 1:
        raise SystemExit(f"expected one pending offline agent, got {pending!r}")
    revision = pending[0].get("enrollment_revision")
    _, approved = request(
        "PUT",
        f"/v1/dashboard/network/access/agents/{agent_id}/policy?pending_revision={revision}",
        {
            "role": "member",
            "profile": "standard",
            "clearance": 1,
            "capabilities": 0,
            "home_domain": "offline-home",
        },
    )
    if approved.get("ok") is not True:
        raise SystemExit(f"offline agent approval failed: {approved!r}")
    key_path = os.path.join(home, "bundles", agent_id, "agent.key")
    if not os.path.isfile(key_path):
        raise SystemExit("offline agent key was not written to the disposable bundle")
    return agent_id, key_path


def recall_hybrid(agent_key, fact_ids):
    deadline = time.monotonic() + 60
    last = None
    while time.monotonic() < deadline:
        result = mcp_call(
            "sage_recall",
            {"query": query, "domain": "offline-home", "top_k": 10},
            agent_key,
        )
        last = result
        if result.get("recall_mode") != "hybrid":
            raise SystemExit(
                f"semantic offline recall used {result.get('recall_mode')!r}, expected hybrid"
            )
        if result.get("semantic_degraded") is not False:
            raise SystemExit("hybrid recall incorrectly reported semantic degradation")
        memories = result.get("memories") or []
        ordered = [row for row in memories if row.get("memory_id") in fact_ids]
        if len(ordered) == len(fact_ids):
            return [row["memory_id"] for row in ordered], [
                row["content"] for row in ordered
            ]
        time.sleep(0.5)
    raise SystemExit(f"hybrid recall did not return all seeded facts: {last!r}")


def set_reranker(enabled):
    rerank_url = os.environ.get("SAGE_OFFLINE_RERANK_URL", "")
    _, saved = request(
        "POST",
        "/v1/dashboard/settings/reranker",
        {
            "enabled": enabled,
            "url": rerank_url if enabled else "",
            "model": "bge-reranker-v2-m3",
            "kind": "llamacpp",
        },
    )
    if saved.get("enabled") is not enabled:
        raise SystemExit(f"reranker setting did not change to {enabled}: {saved!r}")
    return saved


def reranker_ready(status):
    return (
        status.get("available") is True
        and status.get("engine_installed") is True
        and status.get("model_ready") is True
        and status.get("running") is True
        and status.get("managed") is True
        and status.get("url") == os.environ["SAGE_OFFLINE_RERANK_URL"]
    )


def wait_reranker_ready(timeout=120):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            _, status = request("GET", "/v1/dashboard/reranker/setup/status")
        except (SystemExit, urllib.error.URLError, TimeoutError, OSError) as error:
            last = type(error).__name__
            time.sleep(0.25)
            continue
        last = "not ready"
        if reranker_ready(status):
            return status
        time.sleep(0.25)
    raise SystemExit(f"managed offline reranker did not become ready: {last!r}")


def start_offline_pack_reranker(phase):
    label = f"managed reranker {phase}"
    print(f"{label}: POST start", flush=True)
    start = time.monotonic()
    def elapsed():
        return f"elapsed_ms={(time.monotonic() - start) * 1000:.1f}"
    try:
        _, result = request("POST", "/v1/dashboard/reranker/setup/start")
    except OSError as error:
        timed_out = isinstance(getattr(error, "reason", error), (socket.timeout, TimeoutError))
        reason = "timed out" if timed_out else "connection failed"
        raise SystemExit(f"{label}: POST start {reason} {elapsed()}") from None
    print(f"{label}: HTTP 200 {elapsed()}", flush=True)
    if result.get("ok") is not True or result.get("url") != os.environ["SAGE_OFFLINE_RERANK_URL"]:
        raise SystemExit(f"{label}: start did not confirm the isolated URL")
    ready = wait_reranker_ready()
    print(f"{label}: ready {elapsed()}", flush=True)
    return ready


def managed_reranker_pid():
    try:
        with open(os.path.join(home, "rerankd.pid"), "rb") as handle:
            pid = handle.read(32).strip()
    except OSError:
        raise SystemExit("missing managed reranker PID file") from None
    if not pid.isdigit() or not 1 < int(pid) < 2**31:
        raise SystemExit("invalid managed reranker PID file")
    return int(pid)


def configure_offline_pack():
    marker_path = os.path.join(home, "offline-pack.installed")
    try:
        marker_size = os.path.getsize(marker_path)
    except OSError as error:
        raise SystemExit(f"offline pack marker is missing after shell provisioning: {error}")
    if marker_size <= 0:
        raise SystemExit("offline pack marker is empty")
    embed_url = os.environ.get("SAGE_EMBEDDING_BASE_URL", "")
    rerank_url = os.environ.get("SAGE_OFFLINE_RERANK_URL", "")
    if not embed_url or not rerank_url:
        raise SystemExit("offline-pack verification requires isolated embedding and reranker URLs")
    _, initial = request("GET", "/v1/dashboard/embeddings/status")
    if initial.get("provider") != "hash" or initial.get("is_semantic") is not False:
        raise SystemExit(f"fresh offline pack node did not start in hash mode: {initial!r}")
    if initial.get("ollama_engine_installed") is not True or initial.get("ollama_binary_found") is not True:
        raise SystemExit(f"offline pack did not install managed Ollama: {initial!r}")
    binary_path = os.path.realpath(initial.get("ollama_binary_path", ""))
    home_prefix = os.path.realpath(home) + os.sep
    if not binary_path.startswith(home_prefix) or not os.path.isfile(binary_path):
        raise SystemExit(f"managed Ollama binary escaped the isolated home: {initial.get('ollama_binary_path')!r}")
    if initial.get("ollama_running") is not False or initial.get("model_available") is not False:
        raise SystemExit(f"provisioned managed Ollama was unexpectedly already running: {initial!r}")
    _, reranker_before = request("GET", "/v1/dashboard/reranker/setup/status")
    if (
        reranker_before.get("available") is not True
        or reranker_before.get("engine_installed") is not True
        or reranker_before.get("model_ready") is not True
        or reranker_before.get("running") is not False
        or reranker_before.get("managed") is not False
        or reranker_before.get("url") != rerank_url
    ):
        raise SystemExit(f"offline pack reranker was not staged on the isolated port: {reranker_before!r}")
    _, embedding_started = request("POST", "/v1/dashboard/embeddings/start-ollama")
    if embedding_started.get("ok") is not True or embedding_started.get("url") != embed_url:
        raise SystemExit(f"managed Ollama setup did not use the isolated URL: {embedding_started!r}")
    _, started_status = request("GET", "/v1/dashboard/embeddings/status")
    if (
        started_status.get("provider") != "hash"
        or started_status.get("ollama_running") is not True
        or started_status.get("model_available") is not True
    ):
        raise SystemExit(f"provisioned Ollama model was not ready without network: {started_status!r}")
    enable_status, enabled = request(
        "POST", "/v1/dashboard/embeddings/enable", expected=(200, 202)
    )
    if enabled.get("ok") is not True or enable_status != 202:
        raise SystemExit(f"smart-memory switch did not request a coordinated restart: HTTP {enable_status} {enabled!r}")
    # Model readiness may precede the watchdog's repair of the seeded task.
    # Observe both the switch and automatic migration without kicking the worker.
    migrated = wait_model_embeddings(1, timeout=90)
    reranker_status = start_offline_pack_reranker("initial")
    return {
        "marker_present": True,
        "initial_embedding_provider": initial.get("provider"),
        "ollama_binary": initial.get("ollama_binary_path"),
        "embedding_setup": {
            "started_without_download": True,
            "provider_after_switch": migrated.get("provider"),
            "vector_space": migrated.get("vector_space"),
            "on_ollama": migrated.get("on_ollama"),
            "reembed_endpoint_called": False,  # request() rejects manual repair.
        },
        "reranker_setup": {
            "staged_before_start": True,
            "url": reranker_status.get("url"),
            "running": reranker_status.get("running"),
            "managed": reranker_status.get("managed"),
        },
    }


def check_restored_reranker(previous_pid):
    # The first probe can succeed against a terminating child. Recheck once
    # after the restored ranking, without a retry that could mask its loss.
    _, status = request("GET", "/v1/dashboard/reranker/setup/status")
    if not reranker_ready(status):
        raise SystemExit("managed reranker not ready on the isolated URL after recall")
    if managed_reranker_pid() == previous_pid:
        raise SystemExit("managed reranker re-enable reused the same process")
    return {key: status[key] for key in ("running", "managed", "url")}


if stage == "seed":
    _, before = request(
        "GET",
        "/v1/dashboard/settings/onboarding",
        retry_statuses=(503,),
    )
    # The native shell may open the first-run wizard during the settle window;
    # the dashboard deliberately latches done before a setup-triggered restart
    # so the wizard does not replay. The save and post-restart persistence are
    # still verified below.
    if set(before) != {"done"} or not isinstance(before.get("done"), bool):
        raise SystemExit(f"offline onboarding state was {before!r}")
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
    result = {
        "task_memory_id": task_id,
        "task_content": task["content"],
        "task_status": task["task_status"],
        "memory_status": task["memory_status"],
        "onboarding_done": True,
        "model_backed": model_backed,
        "model_mode": workflow_mode,
    }
    if model_backed:
        if offline_pack:
            result["offline_pack_setup"] = configure_offline_pack()
        agent_id, agent_key = create_model_agent()
        memory_ids = []
        for content in facts:
            remembered = mcp_call(
                "sage_remember",
                {
                    "content": content,
                    "domain": "offline-home",
                    "type": "fact",
                    "confidence": 0.96,
                },
                agent_key,
            )
            memory_id = remembered.get("memory_id", "")
            if not re.fullmatch(
                r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
                memory_id,
            ):
                raise SystemExit(f"invalid offline fact receipt: {remembered!r}")
            memory_ids.append(memory_id)
        embedding = wait_model_embeddings(len(memory_ids) + 1)
        fact_ids = set(memory_ids)
        with_ids, with_contents = recall_hybrid(agent_key, fact_ids)
        if with_contents[0] != expected_top:
            raise SystemExit(
                f"model-backed recall returned the wrong top fact: {with_contents[0]!r}"
            )
        if offline_pack:
            previous_pid = managed_reranker_pid()
        set_reranker(False)
        without_ids, _ = recall_hybrid(agent_key, fact_ids)
        if set(without_ids) != set(with_ids) or without_ids == with_ids:
            raise SystemExit(
                "reranker ablation returned the same order; the cross-encoder did not reorder candidates"
            )
        if offline_pack:
            start_offline_pack_reranker("re-enable")
        else:
            set_reranker(True)
        restored_ids, _ = recall_hybrid(agent_key, fact_ids)
        if restored_ids != with_ids:
            raise SystemExit("re-enabled reranker did not restore the expected hybrid order")
        result.update(
            {
                "agent_id": agent_id,
                "agent_key": agent_key,
                "memory_ids": memory_ids,
                "query": query,
                "without_reranker_order": without_ids,
                "with_reranker_order": with_ids,
                "expected_top_content": expected_top,
                "vector_space": embedding["vector_space"],
                "embedded_memories": embedding["on_ollama"],
            }
        )
        if offline_pack:
            result["offline_pack_reranker_restored"] = check_restored_reranker(previous_pid)
            print(
                "offline pack auto-provisioning, managed embeddings, hybrid recall and reranker ablation verified: "
                + task_id,
                flush=True,
            )
        else:
            print(
                "offline real-model embeddings, hybrid recall and reranker ablation verified: "
                + task_id,
                flush=True,
            )
    else:
        embedding = wait_hash_embedding(1)
        result.update(
            {
                "embedding_provider": embedding["provider"],
                "embedded_memories": embedding["on_hash"],
            }
        )
        print(
            f"offline onboarding, hash embedding and committed task verified: {task_id}",
            flush=True,
        )
    with open(state_path, "w") as handle:
        json.dump(result, handle, sort_keys=True, indent=2)
elif stage == "verify":
    with open(state_path) as handle:
        saved_state = json.load(handle)
    _, onboarding = request("GET", "/v1/dashboard/settings/onboarding")
    if onboarding != {"done": True}:
        raise SystemExit("onboarding state was lost after restart")
    task = wait_task(saved_state["task_memory_id"])
    if (
        task["content"] != saved_state["task_content"]
        or task["task_status"] != saved_state["task_status"]
    ):
        raise SystemExit("task fields changed after restart")
    # A 200 alone can hide a partial download if macOS blocks sendfile.
    # Read the complete sealed response under the same network restrictions.
    export = urllib.request.Request(
        base + "/v1/dashboard/export",
        headers={"Origin": base, "Sec-Fetch-Site": "same-origin"},
    )
    with opener.open(export, timeout=15) as response:
        payload = response.read()
        backup_format = response.headers.get("X-SAGE-Backup-Format")
        declared = response.headers.get("Content-Length")
        if (response.status != 200 or backup_format != "origin-aware-v1"
                or declared != str(len(payload))):
            raise SystemExit("incomplete offline portable backup")
    exported = [json.loads(line)["memory_id"] for line in payload.splitlines()]
    expected_ids = [saved_state["task_memory_id"], *saved_state.get("memory_ids", [])]
    if len(set(exported)) != len(exported) or sorted(exported) != sorted(expected_ids):
        raise SystemExit("offline portable backup does not match the committed records")
    # Bind the exact byte stream and the unordered fixture inventory without
    # retaining the plaintext export or adding record IDs to the receipt.
    saved_state["portable_backup"] = {
        "format": backup_format,
        "content_length": int(declared),
        "received_bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "record_count": len(exported),
        "record_ids_sha256": hashlib.sha256("\n".join(sorted(exported)).encode()).hexdigest(),
    }
    print(f"verified offline portable backup: {len(payload)} bytes, {len(exported)} records", flush=True)
    if saved_state.get("model_backed") is True:
        if not model_backed:
            raise SystemExit("model-backed offline state cannot be verified in hash mode")
        if saved_state.get("model_mode") != workflow_mode:
            raise SystemExit(
                f"model-backed mode changed across restart: {saved_state.get('model_mode')!r} -> {workflow_mode!r}"
            )
        embedding = wait_model_embeddings(len(saved_state["memory_ids"]) + 1)
        if embedding.get("vector_space") != saved_state["vector_space"]:
            raise SystemExit("model-backed vector space changed after restart")
        if offline_pack:
            if not os.path.isfile(os.path.join(home, "offline-pack.installed")):
                raise SystemExit("offline pack marker disappeared across supervised restart")
            reranker_runtime = wait_reranker_ready()
            binary_path = os.path.realpath(embedding.get("ollama_binary_path", ""))
            home_prefix = os.path.realpath(home) + os.sep
            if (
                embedding.get("ollama_engine_installed") is not True
                or embedding.get("ollama_running") is not True
                or not binary_path.startswith(home_prefix)
            ):
                raise SystemExit(f"managed Ollama did not survive restart in isolation: {embedding!r}")
            saved_state["managed_runtime_after_restart"] = {
                "embedding_provider": embedding.get("provider"),
                "vector_space": embedding.get("vector_space"),
                "embedded_memories": embedding.get("on_ollama"),
                "reranker_running": reranker_runtime.get("running"),
                "reranker_managed": reranker_runtime.get("managed"),
                "reranker_url": reranker_runtime.get("url"),
            }
        _, reranker = request("GET", "/v1/dashboard/settings/reranker")
        if (
            reranker.get("enabled") is not True
            or reranker.get("url") != os.environ.get("SAGE_OFFLINE_RERANK_URL")
            or reranker.get("kind") != "llamacpp"
        ):
            raise SystemExit(f"reranker configuration did not survive restart: {reranker!r}")
        recalled_ids, recalled_contents = recall_hybrid(
            saved_state["agent_key"], set(saved_state["memory_ids"])
        )
        if (
            recalled_ids != saved_state["with_reranker_order"]
            or recalled_contents[0] != saved_state["expected_top_content"]
        ):
            raise SystemExit("semantic hybrid recall order changed after supervised restart")
        if offline_pack:
            print(
                "offline pack managed embeddings, hybrid recall and reranker survived supervised restart: "
                + saved_state["task_memory_id"],
                flush=True,
            )
        else:
            print(
                "offline real-model embeddings, hybrid recall and reranker survived supervised restart: "
                + saved_state["task_memory_id"],
                flush=True,
            )
    else:
        embedding = wait_hash_embedding(saved_state["embedded_memories"])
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
    # Keep the backup receipt for every mode, including hash-only CI. Do
    # not mark a restart verified until its embedding/recall checks finish.
    saved_state["verified_after_restart"] = True
    with open(state_path, "w") as handle:
        json.dump(saved_state, handle, sort_keys=True, indent=2)
else:
    raise SystemExit(f"unknown offline workflow stage: {stage}")
PY
}

# Sample the internet sockets of every process running the exact staged shell
# executable or the exact bundled daemon, plus the WebKit XPC services that
# LaunchServices attributes to this exact application display name. Process
# matching never relies on the generic WebKit service name alone.
sample_sockets() {
  exec python3 - "${SHELL_EXECUTABLE}" "${BUNDLED_DAEMON}" "${SAGE_SMOKE_HOME}" \
    "${EMBED_SERVER_PID}" "${RERANK_SERVER_PID}" "${WEBKIT_PROCESSES}" <<'PY'
import os
import pathlib
import plistlib
import re
import signal
import subprocess
import sys
import time


def stop(*_args):
    raise SystemExit(0)


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)

wanted = {sys.argv[1], sys.argv[2]}
home_prefix = os.path.realpath(sys.argv[3]) + os.sep
model_pids = {pid for pid in sys.argv[4:6] if pid}
webkit_log = sys.argv[6]


def application_name():
    executable = pathlib.Path(sys.argv[1]).resolve()
    for parent in executable.parents:
        if parent.suffix != ".app":
            continue
        plist_path = parent / "Contents" / "Info.plist"
        try:
            with plist_path.open("rb") as handle:
                plist = plistlib.load(handle)
            for key in ("CFBundleName", "CFBundleDisplayName"):
                value = plist.get(key)
                if isinstance(value, str) and value.strip():
                    return value.strip()
        except Exception:
            pass
        return parent.stem
    return ""


owner = application_name()
WEBKIT_ROLE_NAMES = {
    "com.apple.WebKit.Networking": "Networking",
    "com.apple.WebKit.GPU": "Graphics and Media",
    "com.apple.WebKit.WebContent": "Web Content",
}
entry_pattern = re.compile(r'^\d+\) "(.*?)" ASN:')
bundle_pattern = re.compile(
    r'^\s+bundleID="(com\.apple\.WebKit\.(?:Networking|GPU|WebContent))"'
)
pid_pattern = re.compile(r"^\s+pid = (\d+)")


def discover_attributed_webkit():
    found = {}
    if not owner:
        return found
    listing = subprocess.run(
        ["lsappinfo", "list"], capture_output=True, text=True, timeout=10
    ).stdout
    entry_name = None
    bundle_id = None
    for line in listing.splitlines():
        entry = entry_pattern.match(line)
        if entry:
            entry_name = entry.group(1)
            bundle_id = None
            continue
        bundle = bundle_pattern.match(line)
        if bundle:
            bundle_id = bundle.group(1)
            continue
        pid = pid_pattern.match(line)
        if pid and entry_name and bundle_id:
            role = WEBKIT_ROLE_NAMES.get(bundle_id)
            if role and entry_name == f"{owner} {role}":
                found[pid.group(1)] = (entry_name, bundle_id)
    return found


try:
    baseline_webkit = set(discover_attributed_webkit())
except Exception:
    baseline_webkit = set()
attributed_webkit = {}
logged_webkit = set()
with open(webkit_log, "w") as webkit_handle:
    webkit_handle.flush()
    while True:
        pids = []
        try:
            for pid, (name, bundle_id) in discover_attributed_webkit().items():
                if pid in baseline_webkit:
                    continue
                attributed_webkit[pid] = (name, bundle_id)
                if pid not in logged_webkit:
                    webkit_handle.write(f"{pid}\t{bundle_id}\t{name}\n")
                    webkit_handle.flush()
                    logged_webkit.add(pid)
            listing = subprocess.run(
                ["ps", "-Ao", "pid=,comm="], capture_output=True, text=True, timeout=5
            ).stdout
            for line in listing.splitlines():
                line = line.strip()
                if not line:
                    continue
                pid, _, path = line.partition(" ")
                executable = path.strip()
                if pid.isdigit() and (
                    executable in wanted
                    or executable.startswith(home_prefix)
                    or pid in model_pids
                ):
                    pids.append(pid)
            for pid in attributed_webkit:
                if pid not in pids:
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
    ENFORCEMENT="sandbox-exec kernel network-outbound block for shell/daemon/models (loopback + exact shell-control socket allowed) + proxy sinkhole + continuous socket sampling of shell, daemon, models and LaunchServices-attributed WebKit XPC processes"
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
    ENFORCEMENT="proxy-sinkhole + continuous non-loopback socket sampling of shell, daemon, models and LaunchServices-attributed WebKit XPC processes (sandbox-exec unavailable; no kernel egress block)"
  fi
  printf '{\n'
  printf '  "schema": "dev.sage.native-shell.macos-offline/v1",\n'
  printf '  "os_version": "%s",\n' "${OS_VERSION}"
  printf '  "os_build": "%s",\n' "${OS_BUILD}"
  printf '  "arch": "%s",\n' "$(uname -m)"
  printf '  "pair_arch": "%s",\n' "${PAIR_ARCH}"
  printf '  "shell_sha256": "%s",\n' "${SHELL_SHA256}"
  printf '  "daemon_sha256": "%s",\n' "${DAEMON_SHA256}"
  printf '  "kernel_egress_block": %s,\n' "${KERNEL_EGRESS_BLOCK}"
  printf '  "sandbox_negative_control": "%s",\n' "${NEGATIVE_CONTROL}"
  printf '  "enforcement": "%s",\n' "${ENFORCEMENT}"
  printf '  "expected_version": "%s",\n' "${EXPECTED_VERSION}"
  printf '  "model_mode": "%s",\n' "${MODEL_MODE}"
  if [ "${MODEL_BACKED}" = true ]; then
    printf '  "model_backed": true,\n'
    if [ "${OFFLINE_PACK_MODE}" = true ]; then
      printf '  "offline_pack": true,\n'
    else
      printf '  "llama_server_sha256": "%s",\n' "${LLAMA_SERVER_SHA256}"
    fi
    printf '  "embedding_model_sha256": "%s",\n' "${EMBED_MODEL_SHA256}"
    printf '  "reranker_model_sha256": "%s",\n' "${RERANK_MODEL_SHA256}"
  else
    printf '  "model_backed": false,\n'
  fi
  printf '  "webkit_content_rule_confinement": false,\n'
  printf '  "webkit_content_rule_confinement_required": %s,\n' "${WEBKIT_CONTENT_RULE_CONFINEMENT_REQUIRED}"
  printf '  "webkit_proxy_confinement": false,\n'
  printf '  "webkit_proxy_confinement_required": %s\n' "${WEBKIT_PROXY_CONFINEMENT_REQUIRED}"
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

if [ "${MODEL_BACKED}" = true ] && [ "${OFFLINE_PACK_MODE}" != true ]; then
  if [ -n "${SANDBOX_EXEC}" ]; then
    "${SANDBOX_EXEC}" -f "${SANDBOX_PROFILE}" "${OFFLINE_LLAMA_SERVER}" \
      --model "${OFFLINE_EMBED_MODEL}" --host 127.0.0.1 --port "${EMBED_PORT}" \
      --embedding --pooling mean --ctx-size 2048 --parallel 1 -t 2 --no-webui \
      >> "${DIAGNOSTICS}/embed-model.log" 2>&1 &
  else
    "${OFFLINE_LLAMA_SERVER}" \
      --model "${OFFLINE_EMBED_MODEL}" --host 127.0.0.1 --port "${EMBED_PORT}" \
      --embedding --pooling mean --ctx-size 2048 --parallel 1 -t 2 --no-webui \
      >> "${DIAGNOSTICS}/embed-model.log" 2>&1 &
  fi
  EMBED_SERVER_PID=$!
  track_pid "${EMBED_SERVER_PID}"
  if [ -n "${SANDBOX_EXEC}" ]; then
    "${SANDBOX_EXEC}" -f "${SANDBOX_PROFILE}" "${OFFLINE_LLAMA_SERVER}" \
      --model "${OFFLINE_RERANK_MODEL}" --host 127.0.0.1 --port "${RERANK_PORT}" \
      --rerank --ctx-size 2048 --parallel 1 -t 2 --no-webui \
      >> "${DIAGNOSTICS}/rerank-model.log" 2>&1 &
  else
    "${OFFLINE_LLAMA_SERVER}" \
      --model "${OFFLINE_RERANK_MODEL}" --host 127.0.0.1 --port "${RERANK_PORT}" \
      --rerank --ctx-size 2048 --parallel 1 -t 2 --no-webui \
      >> "${DIAGNOSTICS}/rerank-model.log" 2>&1 &
  fi
  RERANK_SERVER_PID=$!
  track_pid "${RERANK_SERVER_PID}"
  wait_for_model_ready "${EMBED_PORT}" embedding "${DIAGNOSTICS}/embed-model.log"
  wait_for_model_ready "${RERANK_PORT}" reranker "${DIAGNOSTICS}/rerank-model.log"
  export SAGE_EMBEDDING_PROVIDER=openai-compatible
  export SAGE_EMBEDDING_BASE_URL="http://127.0.0.1:${EMBED_PORT}"
  export SAGE_EMBEDDING_MODEL=nomic-embed-text
  export SAGE_EMBEDDING_DIMENSION=768
  export SAGE_EMBEDDING_TIMEOUT=30s
  export SAGE_RERANK_ENABLED=1
  export SAGE_RERANK_KIND=llamacpp
  export SAGE_RERANK_URL="http://127.0.0.1:${RERANK_PORT}"
  export SAGE_RERANK_MODEL=bge-reranker-v2-m3
  export SAGE_RERANK_TIMEOUT_MS=15000
  export SAGE_RERANK_MAX_CANDIDATES=8
  export SAGE_OFFLINE_RERANK_URL="${SAGE_RERANK_URL}"
fi

if [ "${OFFLINE_PACK_MODE}" = true ]; then
  # Keep the clean-profile rehearsal off the host's normal Ollama/reranker
  # ports. The staged shell provisions first, then the workflow turns these
  # managed runtimes on through the dashboard setup endpoints.
  export SAGE_EMBEDDING_BASE_URL="http://127.0.0.1:${EMBED_PORT}"
  export SAGE_EMBEDDING_MODEL=nomic-embed-text
  export SAGE_EMBEDDING_DIMENSION=768
  export SAGE_EMBEDDING_TIMEOUT=30s
  export SAGE_RERANK_KIND=llamacpp
  export SAGE_RERANK_URL="http://127.0.0.1:${RERANK_PORT}"
  export SAGE_RERANK_MODEL=bge-reranker-v2-m3
  export SAGE_RERANK_TIMEOUT_MS=15000
  export SAGE_RERANK_MAX_CANDIDATES=8
  export SAGE_OFFLINE_RERANK_URL="${SAGE_RERANK_URL}"
fi

sample_sockets >> "${SAMPLES}" 2>/dev/null &
SAMPLER_PID=$!

if [ -n "${SANDBOX_EXEC}" ]; then
  launch_shell "${SANDBOX_EXEC}" -f "${SANDBOX_PROFILE}" "${SHELL_EXECUTABLE}"
else
  launch_shell "${SHELL_EXECUTABLE}"
fi
SHELL_PID=${LAUNCHED_PID}

INITIAL_STATUS_TIMEOUT=90
if [ "${OFFLINE_PACK_MODE}" = true ]; then
  INITIAL_STATUS_TIMEOUT=180
fi
STATUS=$(query_status 0 "" "${INITIAL_STATUS_TIMEOUT}")
printf '%s\n' "${STATUS}" > "${DIAGNOSTICS}/offline-status.json"
DAEMON_PID=$(printf '%s\n' "${STATUS}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["daemon_pid"])')
INSTANCE_GENERATION=$(printf '%s\n' "${STATUS}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["instance_generation"])')
track_pid "${DAEMON_PID}"
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after daemon readiness'
WEBKIT_PROXY_CONFINEMENT=false
if grep -Fq 'native-shell: WebKit non-loopback network confinement active' "${SHELL_LOG}" 2>/dev/null; then
  WEBKIT_PROXY_CONFINEMENT=true
fi
WEBKIT_CONTENT_RULE_CONFINEMENT=false
if grep -Fq 'native-shell: WebKit non-loopback content rule active' "${SHELL_LOG}" 2>/dev/null; then
  WEBKIT_CONTENT_RULE_CONFINEMENT=true
fi
if [ "${WEBKIT_PROXY_CONFINEMENT_REQUIRED}" = true ] && [ "${WEBKIT_PROXY_CONFINEMENT}" != true ]; then
  echo "native shell did not activate required WKWebView non-loopback proxy confinement" >&2
  exit 1
fi
if [ "${WEBKIT_CONTENT_RULE_CONFINEMENT_REQUIRED}" = true ] && [ "${WEBKIT_CONTENT_RULE_CONFINEMENT}" != true ]; then
  echo "native shell did not activate required WKWebView non-loopback content-rule confinement" >&2
  exit 1
fi
python3 - "${DIAGNOSTICS}/preflight.json" "${WEBKIT_PROXY_CONFINEMENT}" "${WEBKIT_CONTENT_RULE_CONFINEMENT}" <<'PY'
import json
import os
import sys

path = sys.argv[1]
proxy_active = sys.argv[2] == "true"
content_rule_active = sys.argv[3] == "true"
with open(path) as handle:
    document = json.load(handle)
document["webkit_proxy_confinement"] = proxy_active
document["webkit_content_rule_confinement"] = content_rule_active
if proxy_active:
    document["enforcement"] += (
        " + failover-disabled WKWebsiteDataStore proxy confinement for "
        "LaunchServices-managed WebKit XPC non-loopback traffic"
    )
if content_rule_active:
    document["enforcement"] += (
        " + WKContentRuleList denial of non-loopback HTTP(S) and WS(S) web "
        "resource loads, with loopback and bundled origins allowed"
    )
import tempfile
fd, temporary = tempfile.mkstemp(dir=os.path.dirname(path) or ".", prefix="." + os.path.basename(path) + ".", suffix=".tmp")
try:
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(document, handle, indent=2)
        handle.write("\n")
    os.replace(temporary, path)
except Exception:
    try:
        os.unlink(temporary)
    except OSError:
        pass
    raise
PY
if [ "${OFFLINE_PACK_MODE}" = true ] && [ ! -s "${SAGE_SMOKE_HOME}/offline-pack.installed" ]; then
  echo "native shell reached readiness without writing the offline pack install marker" >&2
  exit 1
fi

# Settle once before local work so delayed startup requests are still caught.
sleep 5
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after initial offline settle'

WORKFLOW_STATE="${DIAGNOSTICS}/offline-workflow.json"
run_offline_workflow seed "${WORKFLOW_STATE}"
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after offline task commit'

restart_offline_daemon() {
  ACTUAL_DAEMON_PATH=$(process_path "${DAEMON_PID}")
  if [ "${ACTUAL_DAEMON_PATH}" != "${BUNDLED_DAEMON}" ]; then
    echo "refusing to restart pid ${DAEMON_PID}: expected ${BUNDLED_DAEMON}, found ${ACTUAL_DAEMON_PATH:-<missing>}" >&2
    exit 1
  fi
  kill -KILL "${DAEMON_PID}"
  RESTART_TIMEOUT=90
  if [ "${OFFLINE_PACK_MODE}" = true ]; then
    RESTART_TIMEOUT=180
  fi
  RESTARTED_STATUS=$(query_status "${DAEMON_PID}" "${INSTANCE_GENERATION}" "${RESTART_TIMEOUT}")
  NEW_DAEMON_PID=$(printf '%s\n' "${RESTARTED_STATUS}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["daemon_pid"])')
  ACTUAL_DAEMON_PATH=$(process_path "${NEW_DAEMON_PID}")
  if [ "${NEW_DAEMON_PID}" = "${DAEMON_PID}" ] || [ "${ACTUAL_DAEMON_PATH}" != "${BUNDLED_DAEMON}" ]; then
    echo "supervised offline restart did not produce a new bundled daemon (old ${DAEMON_PID}, new ${NEW_DAEMON_PID}, path ${ACTUAL_DAEMON_PATH:-<missing>})" >&2
    exit 1
  fi
  track_pid "${NEW_DAEMON_PID}"
  DAEMON_PID="${NEW_DAEMON_PID}"
  INSTANCE_GENERATION=$(printf '%s\n' "${RESTARTED_STATUS}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["instance_generation"])')
}

check_pack_repair() {
  python3 - "${SAGE_SMOKE_HOME}" "${DIAGNOSTICS}/offline-pack-repair.json" "$1" "$2" <<'PY'
import hashlib
import json
import os
import sys

home, output_path, fault, phase = sys.argv[1:]
ollama_runtime = os.path.join(home, "ollama", "ollama")
reranker_runtime = os.path.join(home, "llama.cpp", "llama-server")
blob = os.path.join(
    home,
    "ollama-models",
    "blobs",
    "sha256-970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6",
)
reranker = os.path.join(home, "models", "bge-reranker-v2-m3-Q8_0.gguf")


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


runtimes = {"ollama_runtime": ollama_runtime, "reranker_runtime": reranker_runtime}
files = {**runtimes, "embedding_blob": blob, "reranker_model": reranker}
for name, path in files.items():
    if (not os.path.isfile(path) or os.path.realpath(path) != path
            or os.stat(path).st_nlink != 1 or not os.path.getsize(path)):
        raise SystemExit(f"expected a private regular file for {name} {phase} {fault}")
    if name in runtimes and not os.access(path, os.X_OK):
        raise SystemExit(f"managed {name} was not executable {phase} {fault}")
if os.path.getsize(blob) != 274290656 or os.path.getsize(reranker) != 635676416:
    raise SystemExit(f"managed model sizes were incorrect {phase} {fault}")

actual = {name + "_sha256": sha256(path) for name, path in files.items()}
if fault == "ollama_runtime" and phase == "before":
    receipt = {
        **actual,
        "embedding_blob_sha256": "970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6",
        "reranker_model_sha256": "a43c7c9b11a4c1517e5bf95151960e1621d1b72f7a493364b01e386cf1aaa1d3",
        "isolated_runtime_repairs": {},
    }
else:
    with open(output_path) as handle:
        receipt = json.load(handle)
if actual != {key: receipt[key] for key in actual}:
    raise SystemExit(f"installed hashes mismatch {phase} {fault}: {actual!r}")

if phase == "before":
    if fault == "combined":
        os.remove(ollama_runtime)
        os.remove(blob)
        for path in (reranker_runtime, reranker):
            os.truncate(path, 1)
        receipt.update(ollama_runtime_removed=True, embedding_blob_removed=True,
                       reranker_runtime_truncated_bytes=1, reranker_model_truncated_bytes=1)
    else:
        os.truncate(runtimes[fault], 1)
elif fault == "combined":
    receipt.update({name + "_restored": True for name in files})
    receipt.update(recovered_sha256=actual, passed=True)
else:
    receipt["isolated_runtime_repairs"][fault] = {
        "truncated_bytes": 1, "restored_sha256": actual[fault + "_sha256"],
    }
    print(f"verified supervised repair of {fault} alone")
with open(output_path, "w") as handle:
    json.dump(receipt, handle, sort_keys=True, indent=2)
PY
}

if [ "${OFFLINE_PACK_MODE}" = true ]; then
  # Missing weights alone force reprovisioning. Prove each runtime independently
  # triggers it before exercising the combined failure on the third restart.
  for fault in ollama_runtime reranker_runtime combined; do
    stop_managed_sidecar_file "${SAGE_SMOKE_HOME}/rerankd.pid"
    stop_managed_sidecar_file "${SAGE_SMOKE_HOME}/ollamad.pid"
    check_pack_repair "${fault}" before
    restart_offline_daemon
    check_pack_repair "${fault}" after
  done
else
  restart_offline_daemon
fi
printf '%s\n' "${RESTARTED_STATUS}" > "${DIAGNOSTICS}/offline-status-after-restart.json"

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

run_offline_workflow verify "${WORKFLOW_STATE}"
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after offline daemon restart'

if [ "${OFFLINE_PACK_MODE}" = true ]; then
  python3 - "${SAGE_SMOKE_HOME}" "${DIAGNOSTICS}/offline-pack-runtime.json" \
    "${EMBED_PORT}" "${RERANK_PORT}" "${OFFLINE_PACK_DIR}" <<'PY'
import hashlib
import json
import os
import subprocess
import sys

home = os.path.realpath(sys.argv[1])
output_path = sys.argv[2]
ports = {"ollama": int(sys.argv[3]), "reranker": int(sys.argv[4])}
pack_dir = os.path.realpath(sys.argv[5])
home_prefix = home + os.sep


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


ollama_candidates = [
    os.path.join(home, "ollama", "ollama"),
    os.path.join(home, "ollama", "bin", "ollama"),
    os.path.join(home, "ollama", "ollama", "ollama"),
]
ollama_path = next((path for path in ollama_candidates if os.path.isfile(path)), None)
reranker_path = os.path.join(home, "llama.cpp", "llama-server")
if ollama_path is None:
    raise SystemExit("managed Ollama binary was not installed under the isolated SAGE home")
if not os.path.isfile(reranker_path):
    raise SystemExit("managed llama-server binary was not installed under the isolated SAGE home")


def managed_process(pidfile, binary, port):
    raw = open(pidfile).read().strip()
    if not raw.isdigit() or int(raw) <= 1:
        raise SystemExit(f"invalid managed pid file: {pidfile}")
    pid = int(raw)
    try:
        os.kill(pid, 0)
    except OSError as error:
        raise SystemExit(f"managed sidecar is not running for {pidfile}: {error}")
    actual = subprocess.check_output(
        ["ps", "-p", str(pid), "-o", "comm="], text=True
    ).strip()
    resolved = os.path.realpath(actual)
    if not resolved.startswith(home_prefix) or not os.path.isfile(resolved):
        raise SystemExit(
            f"managed process {pid} escaped isolated home: {actual!r}"
        )
    return {
        "pid": pid,
        "installed_binary": os.path.relpath(binary, home),
        "installed_binary_sha256": sha256(binary),
        "running_executable": os.path.relpath(resolved, home),
        "port": port,
    }


marker_path = os.path.join(home, "offline-pack.installed")
if not os.path.isfile(marker_path):
    raise SystemExit("offline pack marker is missing")
pack_artifacts = []
for name in sorted(os.listdir(pack_dir)):
    path = os.path.join(pack_dir, name)
    if name.startswith(".") or not os.path.isfile(path):
        continue
    pack_artifacts.append({
        "name": name,
        "size_bytes": os.path.getsize(path),
        "sha256": sha256(path),
    })
if not pack_artifacts:
    raise SystemExit("offline pack contained no regular artifacts")

evidence = {
    "schema": "dev.sage.native-shell.macos-offline-pack-installed/v1",
    "marker_sha256": sha256(marker_path),
    "pack_artifacts": pack_artifacts,
    "managed_ollama": managed_process(
        os.path.join(home, "ollamad.pid"), ollama_path, ports["ollama"]
    ),
    "managed_reranker": managed_process(
        os.path.join(home, "rerankd.pid"), reranker_path, ports["reranker"]
    ),
}
with open(output_path, "w") as handle:
    json.dump(evidence, handle, sort_keys=True, indent=2)
PY
fi

# Settle after the supervised restart and verify loopback confinement.
sleep 5
require_shell_running "${SHELL_PID}" "${SHELL_EXECUTABLE}" 'after final offline settle'

kill -TERM "${SAMPLER_PID}" 2>/dev/null || true
wait "${SAMPLER_PID}" 2>/dev/null || true
SAMPLER_PID=""

python3 - "${SAMPLES}" "${OFFLINE_PACK_MODE:-false}" "${WEBKIT_PROCESSES}" <<'PY'
import re
import sys

loopback = re.compile(r"^(?:127\.\d+\.\d+\.\d+|\[?::1\]?|localhost)$")
offline_pack = sys.argv[2] == "true"
webkit_pids = set()
webkit_bundles = set()
try:
    with open(sys.argv[3]) as handle:
        for line in handle:
            fields = line.rstrip("\n").split("\t")
            if len(fields) >= 2 and fields[0].isdigit():
                webkit_pids.add(fields[0])
                webkit_bundles.add(fields[1])
except FileNotFoundError:
    pass
offenders = []
seen = 0
webkit_seen = 0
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
        fields = line.split()
        if len(fields) > 1 and fields[1] in webkit_pids:
            webkit_seen += 1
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
            raw_port = endpoint.rsplit(":", 1)[1]
            port_match = re.match(r"\d+", raw_port)
            if offline_pack and port_match and int(port_match.group(0)) in (11434, 8082):
                # The offline-pack rehearsal deliberately leaves the host's
                # existing Ollama/reranker ports alone.
                offenders.append(line)
                break

if not seen:
    raise SystemExit("offline sampler observed no sockets; cannot verify loopback startup")
if "com.apple.WebKit.Networking" not in webkit_bundles:
    raise SystemExit(
        "offline sampler attributed no WebKit Networking XPC process; "
        "cannot verify loopback confinement of the shell's browser networking"
    )
if offenders:
    print(f"native-shell made or exposed {len(offenders)} disallowed socket(s) while offline:", file=sys.stderr)
    for entry in sorted(set(offenders))[:20]:
        print(f"  {entry}", file=sys.stderr)
    raise SystemExit(1)
if offline_pack:
    print(
        f"offline socket sampling clean: {seen} socket observations, all loopback on isolated managed ports; "
        f"{len(webkit_pids)} attributed WebKit XPC process(es), {webkit_seen} socket observation(s)"
    )
else:
    print(
        f"offline socket sampling clean: {seen} socket observations, all loopback; "
        f"{len(webkit_pids)} attributed WebKit XPC process(es), {webkit_seen} socket observation(s)"
    )
PY

stop_shell "${SHELL_PID}" "${SHELL_EXECUTABLE}"
stop_exact_pid "${DAEMON_PID}" ""
if [ "${OFFLINE_PACK_MODE:-false}" = true ]; then
  stop_managed_sidecar_file "${SAGE_SMOKE_HOME}/rerankd.pid"
  stop_managed_sidecar_file "${SAGE_SMOKE_HOME}/ollamad.pid"
fi

if [ "${MODEL_BACKED:-false}" = true ]; then
  if [ "${OFFLINE_PACK_MODE:-false}" = true ]; then
    echo "native-shell macOS offline smoke passed (complete offline pack auto-provisioning, managed embeddings, hybrid recall, reranker ablation, coordinated provider restart, task persistence, artifact-loss repair and supervised recovery verified; no external sockets or shared default ports)"
  else
    echo "native-shell macOS offline smoke passed (real local embeddings, hybrid recall, reranker ablation, task persistence and supervised restart verified; no external sockets)"
  fi
else
  echo "native-shell macOS offline smoke passed (onboarding, hash embedding, task persistence and supervised restart verified; no external sockets)"
fi
