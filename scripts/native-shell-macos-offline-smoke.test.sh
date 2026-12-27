#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
HARNESS="${ROOT}/scripts/native-shell-macos-offline-smoke.sh"
bash -n "${HARNESS}"

for required in \
  'native-shell-macos-host.sh' \
  'native_shell_require_supported_host_macos' \
  'sample_sockets' \
  'lsof' \
  'HTTPS_PROXY' \
  'ALL_PROXY' \
  'SSCP daemon is not renderable offline' \
  'non-loopback socket' \
  'SAGE_TLS_ADDR=' \
  'Contents/MacOS/sage-shell' \
  'stop_exact_pid' \
  'discover_daemon_pid' \
  'socket-samples.txt' \
  'webkit-processes.txt' \
  'lsappinfo' \
  'discover_attributed_webkit' \
  'baseline_webkit' \
  'entry_name == f"{owner} {role}"' \
  'com.apple.WebKit.Networking' \
  'offline sampler attributed no WebKit Networking XPC process' \
  'sandbox-exec' \
  'kernel_egress_block' \
  'webkit_content_rule_confinement' \
  'webkit_content_rule_confinement_required' \
  'WEBKIT_CONTENT_RULE_CONFINEMENT_REQUIRED=true' \
  'WKContentRuleList' \
  'native-shell: WebKit non-loopback content rule active' \
  'native shell did not activate required WKWebView non-loopback content-rule confinement' \
  'webkit_proxy_confinement' \
  'WKWebsiteDataStore proxy confinement' \
  'native shell did not activate required WKWebView non-loopback proxy confinement' \
  'shell-control.sock' \
  'deny network-outbound' \
  'sandbox-negative-control.txt' \
  'EPERM' \
  'flush=True' \
  'pair_arch' \
  'shell_sha256' \
  'run_offline_workflow' \
  'Offline persistence check' \
  '/v1/dashboard/settings/onboarding' \
  'embedding_provider' \
  'supervised daemon replacement' \
  'offline-status-after-restart.json' \
  'kill -KILL "${DAEMON_PID}"' \
  'run_offline_workflow verify' \
  'SAGE_OFFLINE_EMBED_GGUF' \
  'SAGE_OFFLINE_RERANK_GGUF' \
  'SAGE_OFFLINE_LLAMA_SERVER' \
  '--embedding --pooling mean' \
  '--rerank --ctx-size 2048' \
  'SAGE_EMBEDDING_PROVIDER=openai-compatible' \
  'SAGE_OFFLINE_PACK_DIR' \
  'offline-pack.installed' \
  '/v1/dashboard/embeddings/start-ollama' \
  '/v1/dashboard/reranker/setup/start' \
  'offline-pack-repair.json' \
  'embedding_blob_removed' \
  'complete offline pack auto-provisioning' \
  'retry_statuses=(503,)' \
  'reranker ablation returned the same order'; do
  grep -Fq -- "${required}" "${HARNESS}"
done

if grep -Fq 'list_matches "${STAGED_APP}/Contents/MacOS" -maxdepth 1 -type f' "${HARNESS}"; then
  echo 'macOS offline harness treats every MacOS file as the shell executable' >&2
  exit 1
fi

# The sampler must run continuously, not once: a single end-state check cannot
# see a transient boot-time request.
if ! grep -q 'while True:' "${HARNESS}"; then
  echo 'offline harness does not sample sockets continuously' >&2
  exit 1
fi

# A settle window after ready is required so a delayed phone-home is still seen.
if ! grep -Eq 'sleep 5' "${HARNESS}"; then
  echo 'offline harness does not settle after reaching ready' >&2
  exit 1
fi

# Same containment rule as the lifecycle harness: exact executable paths only.
if grep -Eq 'pkill|killall|/proc/' "${HARNESS}"; then
  echo 'offline harness contains broad process-name cleanup' >&2
  exit 1
fi

if grep -Eq '(^|[^[:alnum:]_])(mapfile|readarray)([^[:alnum:]_]|$)' "${HARNESS}"; then
  echo 'offline harness uses bash 4 builtins unavailable on the system bash' >&2
  exit 1
fi

if ! grep -Eq 'SMOKE_ROOT=\$\(cd "\$\(mktemp -d.*\)" && pwd -P\)' "${HARNESS}"; then
  echo 'offline harness does not canonicalize its smoke root' >&2
  exit 1
fi

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-offline-fixture.XXXXXX")
trap 'rm -rf "${fixture}"' EXIT INT TERM

# Run the same seed/verify workflow used on hosted Macs without a GUI or
# network. A successful download alone is not a successful restart.
python3 - "${HARNESS}" "${fixture}/workflow.json" <<'PY'
import hashlib
import io
import json
import socket
import sys
import urllib.error
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

source, state = map(Path, sys.argv[1:])
workflow = source.read_text().split("run_offline_workflow() {", 1)[1].split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
task_id = "55555555-aaaa-4444-9999-111111111111"
record = {"memory_id": task_id}
task = dict(record, domain_tag="general", task_status="planned", memory_status="committed",
            content="[TASK] Offline persistence check")
payload = json.dumps(record).encode() + b"\n"
embeddings = {"provider": "hash", "on_hash": 1, "unreadable": 0, "errored": 0}


def respond(req, timeout):
    path = req.selector.split("?")[0].split("/v1/dashboard/")[1]
    body = {"tasks": record if req.get_method() == "POST" else {"tasks": [task]},
            "settings/onboarding": {"done": True}, "embeddings/status": embeddings,
            "export": None}[path]
    response = io.BytesIO(payload if path == "export" else json.dumps(body).encode())
    response.status = 201 if body is record else 200
    response.headers = {"Content-Length": str(len(payload)), "X-SAGE-Backup-Format": "origin-aware-v1"}
    return response


def run(stage):
    args = ["-", "http://127.0.0.1:1", stage, str(state), "", "", "hash"]
    with patch("urllib.request.build_opener") as opener, patch.object(sys, "argv", args):
        opener.return_value.open.side_effect = respond
        exec(workflow, {})


run("seed")
seed = state.read_bytes()
run("verify")
saved = json.loads(state.read_text())
assert saved.get("verified_after_restart") is True, "missing hash-mode restart evidence"
assert saved["portable_backup"] == {
    "format": "origin-aware-v1", "content_length": len(payload), "received_bytes": len(payload),
    "sha256": hashlib.sha256(payload).hexdigest(), "record_count": 1,
    "record_ids_sha256": hashlib.sha256(task_id.encode()).hexdigest(),
}
state.write_bytes(seed)
embeddings["errored"] = 1
try:
    run("verify")
except SystemExit as error:
    assert "unreadable or errored" in str(error), error
else:
    raise AssertionError("a failed post-download embedding check passed")
assert state.read_bytes() == seed, "a failed restart must not persist a success receipt"

# Ollama can become ready before the automatic repair worker migrates the
# existing task. Exercise the real pack setup with no manual repair endpoint.
def pack_setup(stalled, fault=None):
    home = state.parent
    (home / "offline-pack.installed").write_text("fixture")
    embed_url, rerank_url = "http://127.0.0.1:50001", "http://127.0.0.1:50002"
    initial = dict(provider="hash", is_semantic=False, ollama_engine_installed=True,
                   ollama_binary_found=True, ollama_binary_path=str(state), on_hash=1,
                   ollama_running=False, model_available=False)
    pending = dict(provider="ollama", is_semantic=True, model_available=True,
                   model="nomic-embed-text", dimension=768, vector_space="ollama",
                   total_memories=1, need_reembed=1, on_hash=1, on_ollama=0,
                   unreadable=0, errored=0)
    ready = dict(pending, need_reembed=0, on_hash=0, on_ollama=1)
    statuses = iter([initial, dict(initial, ollama_running=True, model_available=True),
                     pending, pending])
    reranker = dict(available=True, engine_installed=True, model_ready=True, url=rerank_url)
    healthy = dict(reranker, running=True, managed=True)
    stages = iter([dict(reranker, running=False, managed=False), healthy, healthy,
                   dict(healthy, running=fault != "lost", url=embed_url if fault == "wrong" else rerank_url)])
    starts = iter(["initial", "re-enable"])

    def respond_pack(req, timeout):
        path = req.selector.removeprefix("/v1/dashboard/")
        code = 200
        if req.get_method() == "GET":
            if path == "embeddings/status":
                body = next(statuses, pending if stalled else ready)
            else:
                assert path == "reranker/setup/status", path
                body = next(stages)
        else:
            assert req.get_method() == "POST", req.get_method()
            assert path in ("embeddings/start-ollama", "embeddings/enable", "reranker/setup/start"), path
            if path == "reranker/setup/start":
                phase = next(starts)
                assert timeout == 15
                if fault == phase:
                    error = socket.timeout("private timeout detail")
                    raise error if phase == "initial" else urllib.error.URLError(error)
                pidfile = home / "rerankd.pid"
                if phase == "re-enable" and fault == "missing":
                    pidfile.unlink()
                else:
                    pidfile.write_text("57123" if phase == "initial" or fault == "stale" else "57124")
            code = 202 if path == "embeddings/enable" else 200
            body = {"ok": True, "url": rerank_url if path.startswith("reranker/") else embed_url}
        response = io.BytesIO(json.dumps(body).encode())
        response.status = code
        return response

    args = ["-", "http://127.0.0.1:1", "seed", str(state), str(home), "", "offline-pack"]
    env = {"SAGE_EMBEDDING_BASE_URL": embed_url, "SAGE_OFFLINE_RERANK_URL": rerank_url}
    with patch("urllib.request.build_opener") as opener, patch.object(sys, "argv", args), patch.dict("os.environ", env):
        opener.return_value.open.side_effect = respond_pack
        pack = {}
        exec(workflow.split('if stage == "seed":', 1)[0], pack)
        with patch("time.monotonic", side_effect=range(1000)), patch("time.sleep"):
            result = pack["configure_offline_pack"]()["embedding_setup"]
            previous = pack["managed_reranker_pid"]()
            pack["start_offline_pack_reranker"]("re-enable")
            pack["check_restored_reranker"](previous)
        try:
            pack["request"]("POST", "/v1/dashboard/embeddings/reembed")
        except SystemExit as error:
            assert "without a manual re-embed" in str(error), error
        else:
            raise AssertionError("manual migration was not blocked")
        return result


for fault, expected in [("initial", "initial"), ("re-enable", "re-enable"),
                        ("stale", "same process"), ("missing", "PID file"),
                        ("lost", "after recall"), ("wrong", "after recall")]:
    try:
        with redirect_stdout(io.StringIO()):
            pack_setup(False, fault)
    except SystemExit as error:
        message = str(error)
        assert expected in message, message
        if fault in ("initial", "re-enable"):
            assert "timed out" in message and "elapsed_ms=" in message, message
        assert not any(x in message for x in ("private timeout", str(state.parent), "57123", "57124"))
    else:
        raise AssertionError(f"reranker {fault} passed")
progress = io.StringIO()
with redirect_stdout(progress):
    setup = pack_setup(False)
for phase in ("initial", "re-enable"):
    assert f"reranker {phase}: POST" in progress.getvalue()
    assert f"reranker {phase}: HTTP 200 elapsed_ms=" in progress.getvalue()
    assert f"reranker {phase}: ready elapsed_ms=" in progress.getvalue()
assert not any(x in progress.getvalue() for x in (str(state.parent), "57123", "57124"))
print("managed reranker: both starts timed; rejected timeout, reused or missing PID and lost or misrouted readiness")
assert setup["reembed_endpoint_called"] is False and setup["on_ollama"] == 1
try:
    pack_setup(True)
except SystemExit as error:
    assert "offline model embeddings did not settle" in str(error), error
else:
    raise AssertionError("a stuck automatic embedding migration passed")
print("offline pack required automatic migration and rejected manual repair and a stuck task")
PY

# Run the real post-ready settle/cleanup section with harmless owned children.
# No app, daemon, socket, or GUI is launched. In particular, a ready daemon must
# not let a shell that exits during settle turn into a successful offline smoke.
python3 - "${HARNESS}" "${fixture}/liveness.sh" <<'PY'
import re
import sys
from pathlib import Path

source = Path(sys.argv[1]).read_text()
functions = []
for name in ("track_pid", "process_path", "stop_exact_pid", "launch_shell",
             "require_shell_running", "stop_shell"):
    match = re.search(rf"^{name}\(\) \{{\n.*?^\}}", source, re.M | re.S)
    if match:
        functions.append(match.group())
tail = source[source.index("# Settle after the supervised restart and verify loopback confinement."):]
Path(sys.argv[2]).write_text('''#!/usr/bin/env bash
set -euo pipefail
''' + "\n\n".join(functions) + '''
scenario=$1
SAGE_SMOKE_HOME=$2
SHELL_LOG=${SAGE_SMOKE_HOME}/shell.log
SAMPLES=${SAGE_SMOKE_HOME}/socket-samples.txt
WEBKIT_PROCESSES=${SAGE_SMOKE_HOME}/webkit-processes.txt
EXIT_MARKER=${SAGE_SMOKE_HOME}/exit
REST_PORT=0 RPC_PORT=0 P2P_PORT=0 TLS_PORT=0
TRACKED_PIDS=""
mkdir -p "${SAGE_SMOKE_HOME}"
if [ "${scenario}" = unsampled ]; then
  : > "${SAMPLES}"
  : > "${WEBKIT_PROCESSES}"
elif [ "${scenario}" = no-webkit ]; then
  echo "fixture TCP 127.0.0.1:5000 (LISTEN)" > "${SAMPLES}"
  : > "${WEBKIT_PROCESSES}"
else
  echo "fixture TCP 127.0.0.1:5000 (LISTEN)" > "${SAMPLES}"
  printf '4242\tcom.apple.WebKit.Networking\tSAGE Networking\n' > "${WEBKIT_PROCESSES}"
fi
cleanup_children() {
  local pid
  for pid in ${TRACKED_PIDS}; do
    kill -TERM "${pid}" 2>/dev/null || true
    wait "${pid}" 2>/dev/null || true
  done
}
trap cleanup_children EXIT
if [ "${scenario}" = alive ] || [ "${scenario}" = unsampled ] || [ "${scenario}" = no-webkit ]; then
  STUB_EXECUTABLE=/bin/sleep
  launch_shell /bin/sleep 30
else
  STUB_EXECUTABLE=/bin/sh
  launch_shell /bin/sh -c '
    while [ ! -e "$1" ]; do sleep 0.01; done
    exit "$2"
  ' stub-shell "${EXIT_MARKER}" "${scenario##*-}"
fi
SHELL_PID=${LAUNCHED_PID}
# env must exec the native binary in place; a live launcher is insufficient.
SHELL_EXECUTABLE=${STUB_EXECUTABLE}
if [ "$(uname -s)" != Darwin ]; then
  SHELL_EXECUTABLE=${STUB_EXECUTABLE##*/}
fi
deadline=$((SECONDS + 5))
until [ "$(process_path "${SHELL_PID}")" = "${SHELL_EXECUTABLE}" ]; do
  test "${SECONDS}" -lt "${deadline}"
  command sleep 0.01
done
kill -0 "${SHELL_PID}"
/bin/sleep 30 &
SAMPLER_PID=$!
track_pid "${SAMPLER_PID}"
/bin/sleep 30 &
DAEMON_PID=$!
track_pid "${DAEMON_PID}"
sleep() {
  if [ "$1" = 5 ]; then
    case "${scenario}" in settle-*) : > "${EXIT_MARKER}" ;; esac
    command sleep 0.2
  else
    command sleep "$@"
  fi
}
case "${scenario}" in shutdown-*)
  # Control the exit after the last running check, before intentional TERM.
  stop_exact_pid() {
    if [ "$1" != "${SHELL_PID}" ]; then
      kill -TERM "$1" 2>/dev/null || true
      return 0
    fi
    if [ "${scenario}" = shutdown-137 ]; then
      kill -KILL "${SHELL_PID}"
    else
      : > "${EXIT_MARKER}"
      while kill -0 "${SHELL_PID}" 2>/dev/null; do command sleep 0.01; done
    fi
  }
  ;;
esac
''' + tail)
PY

if bash "${fixture}/liveness.sh" unsampled "${fixture}/unsampled" >"${fixture}/empty.out" 2>&1; then
  echo "offline harness accepted a run without socket evidence" >&2
  exit 1
fi
if ! grep -Fq 'observed no sockets' "${fixture}/empty.out"; then
  cat "${fixture}/empty.out" >&2
  exit 1
fi

if bash "${fixture}/liveness.sh" no-webkit "${fixture}/no-webkit" >"${fixture}/no-webkit.out" 2>&1; then
  echo "offline harness accepted a run without WebKit XPC attribution" >&2
  exit 1
fi
if ! grep -Fq 'attributed no WebKit Networking XPC process' "${fixture}/no-webkit.out"; then
  cat "${fixture}/no-webkit.out" >&2
  exit 1
fi

for scenario in settle-134 settle-0 shutdown-134; do
  if bash "${fixture}/liveness.sh" "${scenario}" "${fixture}/${scenario}" \
    >"${fixture}/${scenario}.stdout" 2>"${fixture}/${scenario}.stderr"; then
    echo "offline harness accepted unexpected shell exit: ${scenario}" >&2
    cat "${fixture}/${scenario}.stdout" >&2
    exit 1
  fi
  grep -Eq 'shell.*exited unexpectedly' "${fixture}/${scenario}.stderr"
  echo "offline liveness rejected unexpected shell exit: ${scenario}"
done
for scenario in alive shutdown-0 shutdown-137; do
  bash "${fixture}/liveness.sh" "${scenario}" "${fixture}/${scenario}" \
    >"${fixture}/${scenario}.stdout" 2>"${fixture}/${scenario}.stderr"
  grep -Fq 'native-shell macOS offline smoke passed' "${fixture}/${scenario}.stdout"
  echo "offline liveness accepted intentional shutdown: ${scenario}"
done

if SAGE_OFFLINE_EMBED_GGUF="${fixture}/embed.gguf" \
  "${HARNESS}" "${fixture}" 11.11.0-contract >"${fixture}/model-missing.stdout" 2>"${fixture}/model-missing.stderr"; then
  echo "offline harness unexpectedly accepted only one model path" >&2
  exit 1
fi
grep -Fq 'set both SAGE_OFFLINE_EMBED_GGUF and SAGE_OFFLINE_RERANK_GGUF' \
  "${fixture}/model-missing.stderr"
echo "offline harness requires both local model artifacts together"

if SAGE_OFFLINE_PACK_DIR="${fixture}" \
  SAGE_OFFLINE_EMBED_GGUF="${fixture}/embed.gguf" \
  "${HARNESS}" "${fixture}" 11.11.0-contract \
  >"${fixture}/pack-conflict.stdout" 2>"${fixture}/pack-conflict.stderr"; then
  echo "offline harness unexpectedly accepted conflicting pack and explicit model inputs" >&2
  exit 1
fi
grep -Fq 'cannot be combined with SAGE_OFFLINE_EMBED_GGUF' \
  "${fixture}/pack-conflict.stderr"
echo "offline harness rejects conflicting pack and explicit model inputs"

if SAGE_OFFLINE_PACK_DIR="relative/offline-pack" \
  "${HARNESS}" "${fixture}" 11.11.0-contract \
  >"${fixture}/pack-relative.stdout" 2>"${fixture}/pack-relative.stderr"; then
  echo "offline harness unexpectedly accepted a relative offline pack path" >&2
  exit 1
fi
grep -Fq 'SAGE_OFFLINE_PACK_DIR must be an absolute path' \
  "${fixture}/pack-relative.stderr"
echo "offline harness requires an absolute offline pack path"

if "${HARNESS}" "${fixture}" 11.11.0-contract >"${fixture}/stdout" 2>"${fixture}/stderr"; then
  echo "offline harness unexpectedly accepted an empty bundle" >&2
  exit 1
fi
if [ "$(uname -s)" = "Darwin" ]; then
  grep -Fq 'expected exactly one staged macOS app' "${fixture}/stderr"
else
  grep -Fq 'requires macOS' "${fixture}/stderr"
fi

echo "native-shell macOS offline harness contract tests passed"
