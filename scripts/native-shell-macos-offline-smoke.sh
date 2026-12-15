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

MODEL_BACKED=false
OFFLINE_EMBED_MODEL=""
OFFLINE_RERANK_MODEL=""
OFFLINE_LLAMA_SERVER=""
if [ -n "${SAGE_OFFLINE_EMBED_GGUF:-}" ] || [ -n "${SAGE_OFFLINE_RERANK_GGUF:-}" ]; then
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
fi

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
EMBED_SERVER_PID=""
RERANK_SERVER_PID=""
LLAMA_SERVER_SHA256=""
EMBED_MODEL_SHA256=""
RERANK_MODEL_SHA256=""
if [ "${MODEL_BACKED:-false}" = true ]; then
  LLAMA_SERVER_SHA256=$(shasum -a 256 "${OFFLINE_LLAMA_SERVER}" | cut -d ' ' -f1)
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

read -r REST_PORT RPC_PORT P2P_PORT TLS_PORT EMBED_PORT RERANK_PORT < <(python3 - <<'PY'
import socket

sockets = []
try:
    for _ in range(6):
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
    "${SAGE_SMOKE_HOME}" "${BUNDLED_DAEMON}" "${MODEL_BACKED}" <<'PY'
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

base, stage, state_path, home, daemon, model_mode = sys.argv[1:7]
model_backed = model_mode == "true"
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


def wait_model_embeddings(expected_count):
    deadline = time.monotonic() + 60
    last = None
    while time.monotonic() < deadline:
        _, status = request("GET", "/v1/dashboard/embeddings/status")
        last = status
        if (
            status.get("is_semantic") is True
            and status.get("model_available") is True
            and status.get("provider") == "openai-compatible"
            and status.get("model") == "nomic-embed-text"
            and status.get("dimension") == 768
            and status.get("vector_space") == "openai-compatible:nomic-embed-text:768"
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
    result = {
        "task_memory_id": task_id,
        "task_content": task["content"],
        "task_status": task["task_status"],
        "memory_status": task["memory_status"],
        "onboarding_done": True,
        "model_backed": model_backed,
    }
    if model_backed:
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
        set_reranker(False)
        without_ids, _ = recall_hybrid(agent_key, fact_ids)
        if set(without_ids) != set(with_ids) or without_ids == with_ids:
            raise SystemExit(
                "reranker ablation returned the same order; the cross-encoder did not reorder candidates"
            )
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
    if saved_state.get("model_backed") is True:
        if not model_backed:
            raise SystemExit("model-backed offline state cannot be verified in hash mode")
        embedding = wait_model_embeddings(len(saved_state["memory_ids"]) + 1)
        if embedding.get("vector_space") != saved_state["vector_space"]:
            raise SystemExit("model-backed vector space changed after restart")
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
else:
    raise SystemExit(f"unknown offline workflow stage: {stage}")
PY
}

# Sample the internet sockets of every process running the exact staged shell
# executable or the exact bundled daemon. Matching is on absolute executable
# path, never on a process name.
sample_sockets() {
  exec python3 - "${SHELL_EXECUTABLE}" "${BUNDLED_DAEMON}" \
    "${EMBED_SERVER_PID}" "${RERANK_SERVER_PID}" <<'PY'
import signal
import subprocess
import sys
import time


def stop(*_args):
    raise SystemExit(0)


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)

wanted = {sys.argv[1], sys.argv[2]}
model_pids = {pid for pid in sys.argv[3:5] if pid}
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
            if pid.isdigit() and (path.strip() in wanted or pid in model_pids):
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
  printf '  "expected_version": "%s",\n' "${EXPECTED_VERSION}"
  if [ "${MODEL_BACKED}" = true ]; then
    printf '  "model_backed": true,\n'
    printf '  "llama_server_sha256": "%s",\n' "${LLAMA_SERVER_SHA256}"
    printf '  "embedding_model_sha256": "%s",\n' "${EMBED_MODEL_SHA256}"
    printf '  "reranker_model_sha256": "%s"\n' "${RERANK_MODEL_SHA256}"
  else
    printf '  "model_backed": false\n'
  fi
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

if [ "${MODEL_BACKED}" = true ]; then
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

if [ "${MODEL_BACKED:-false}" = true ]; then
  echo "native-shell macOS offline smoke passed (real local embeddings, hybrid recall, reranker ablation, task persistence and supervised restart verified; no external sockets)"
else
  echo "native-shell macOS offline smoke passed (onboarding, hash embedding, task persistence and supervised restart verified; no external sockets)"
fi
