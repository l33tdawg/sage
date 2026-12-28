#!/usr/bin/env bash
# Prove the installed macOS package lifecycle: mount the built DMG, install the
# app by copying it out, and drive launch/relaunch/close/uninstall/reinstall
# against an isolated SAGE_HOME. Written for bash 3.2 so it runs against the
# system bash on an Apple runner.
set -euo pipefail

if [ "$(uname -s)" != "Darwin" ]; then
  echo "native-shell installed runtime smoke requires macOS" >&2
  exit 1
fi
if [ "$#" -ne 2 ] && [ "$#" -ne 3 ]; then
  echo "usage: $0 <tauri-bundle-root> <expected-version> [bridge.app]" >&2
  exit 1
fi

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd -P)
# shellcheck source=macos-hdiutil.sh
. "${SCRIPT_DIR}/macos-hdiutil.sh"
# shellcheck source=native-shell-macos-host.sh
. "${SCRIPT_DIR}/native-shell-macos-host.sh"

if [ "${SAGE_CHECK_INSTALLED_RECOVERY:-0}" = 1 ]; then
  if [ "$#" != 2 ] || [ "${SAGE_CHECK_WARM_FOCUS:-0}" != 1 ] || [ -z "${SAGE_PERFORMANCE_BASELINE:-}" ]; then
    echo "Installed recovery requires a fresh lifecycle, warm focus and SAGE_PERFORMANCE_BASELINE" >&2
    exit 1
  fi
fi

# The test-only passphrase stays out of arguments, environment and diagnostics.
unset explorer_fixture
if [ "${SAGE_CHECK_EXPLORER_LOCK:-0}" = 1 ]; then
  if [ "${SAGE_CHECK_EXPLORER_BROWSER:-0}" != 1 ] || [ "$#" != 2 ]; then
    echo "Encrypted Explorer checks require the browser journey and a fresh profile" >&2
    exit 1
  fi
  set +x
  explorer_fixture=$(openssl rand -hex 32)
fi

BUNDLE_ROOT=$1
EXPECTED_VERSION=$2
HOST_MACOS_VERSION=$(sw_vers -productVersion)
HOST_MACOS_BUILD=$(sw_vers -buildVersion)
native_shell_require_supported_host_macos "${EXPECTED_VERSION}" "${HOST_MACOS_VERSION}"
BRIDGE_APP=${3:-}
BRIDGE_VERSION=
if [ -n "${BRIDGE_APP}" ]; then
  test -d "${BRIDGE_APP}/Contents" || {
    echo "bridge app does not exist: ${BRIDGE_APP}" >&2
    exit 1
  }
  BRIDGE_VERSION=$(plutil -extract CFBundleShortVersionString raw "${BRIDGE_APP}/Contents/Info.plist")
  if [ -z "${BRIDGE_VERSION}" ]; then
    echo "bridge app has no CFBundleShortVersionString: ${BRIDGE_APP}" >&2
    exit 1
  fi
fi
if [ ! -d "${BUNDLE_ROOT}" ]; then
  echo "native-shell bundle root does not exist: ${BUNDLE_ROOT}" >&2
  exit 1
fi
BUNDLE_ROOT=$(cd "${BUNDLE_ROOT}" && pwd -P)

# list_matches tolerates a missing directory: under `set -o pipefail` a failing
# find would otherwise abort the script before any diagnostic could be printed.
list_matches() {
  local dir=$1
  shift
  if [ ! -d "${dir}" ]; then
    return 0
  fi
  find "${dir}" "$@" 2>/dev/null || true
}

# exactly_one <label> <newline-separated matches>
exactly_one() {
  local label=$1 matches=$2 count
  count=$(printf '%s' "${matches}" | grep -c . || true)
  if [ "${count}" -ne 1 ]; then
    echo "expected exactly one ${label}, found ${count}" >&2
    return 1
  fi
  printf '%s\n' "${matches}" | head -1
}

DMG_PACKAGE=$(exactly_one 'DMG package' \
  "$(list_matches "${BUNDLE_ROOT}/dmg" -maxdepth 1 -type f -name '*.dmg')")

STAGED_APP=$(exactly_one 'staged macOS app' \
  "$(list_matches "${BUNDLE_ROOT}/macos" -maxdepth 1 -type d -name '*.app')")

# Canonicalize immediately: mktemp hands back the unresolved /var form while the
# kernel reports exec'd binaries under /private/var, and the daemon-identity
# check below compares those paths literally.
SMOKE_ROOT=$(cd "$(mktemp -d "${RUNNER_TEMP:-/tmp}/sage-native-shell-macos-runtime.XXXXXX")" && pwd -P)
SAGE_SMOKE_HOME="${SMOKE_ROOT}/home"
# Darwin sockaddr_un.sun_path includes the trailing NUL. A long CI workspace
# otherwise starts the daemon, then spends the timeout waiting for no socket.
SOCKET_BYTES=$(printf '%s' "${SAGE_SMOKE_HOME}/run/shell-control.sock" | wc -c)
if [ "${SOCKET_BYTES}" -ge 104 ]; then
  rmdir "${SMOKE_ROOT}"
  echo "macOS control socket path exceeds 103 bytes; set RUNNER_TEMP to a shorter directory" >&2
  exit 1
fi
INSTALL_ROOT="${SMOKE_ROOT}/Applications"
MOUNT_POINT="${SMOKE_ROOT}/mnt"
DIAGNOSTICS="${SMOKE_ROOT}/diagnostics"
SHELL_LOG="${DIAGNOSTICS}/shell.log"
mkdir -p "${SAGE_SMOKE_HOME}" "${INSTALL_ROOT}" "${DIAGNOSTICS}"
printf 'native-shell-uninstall-preservation\n' > "${SAGE_SMOKE_HOME}/preserve.sentinel"

MOUNTED=0
TRACKED_PIDS=""
FIRST_AX_PID=""
FIRST_INSTALL_PENDING=0

track_pid() {
  case " ${TRACKED_PIDS} " in
    *" $1 "*) ;;
    *) TRACKED_PIDS="${TRACKED_PIDS} $1" ;;
  esac
}

process_path() {
  ps -p "$1" -o comm= 2>/dev/null || true
}

# stop_exact_pid mirrors the Windows harness Stop-ExactTree containment rule:
# never signal a PID whose executable path is not the exact one we launched or
# derived from the control socket.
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

detach_dmg() {
  if [ "${MOUNTED}" -eq 1 ]; then
    hdiutil detach "${MOUNT_POINT}" -quiet 2>/dev/null ||
      hdiutil detach "${MOUNT_POINT}" -force -quiet 2>/dev/null || true
    MOUNTED=0
  fi
}

# discover_daemon_pid derives a serving daemon PID from the control socket alone,
# with no status validation. Cleanup needs this because an early failure (the
# daemon came up but never reported a valid status) would otherwise leak the
# process it started: the PID is only tracked once query_status returns.
discover_daemon_pid() {
  python3 - "${SAGE_SMOKE_HOME}/run/shell-control.sock" 2>/dev/null <<'PY' || true
import socket
import sys

SOL_LOCAL = 0
LOCAL_PEERPID = 2
try:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.settimeout(2)
        stream.connect(sys.argv[1])
        pid = int.from_bytes(stream.getsockopt(SOL_LOCAL, LOCAL_PEERPID, 4), sys.byteorder)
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
  if [ "${FIRST_INSTALL_PENDING}" = 1 ]; then
    # No trusted SSCP peer yet. A failed observation may leave a daemon
    # before it binds the socket, or even if that socket never opens.
    trap '' INT TERM
    exec 8>&- 9<&-
    # A signal can arrive between the background fork and storing $!.
    if [ -z "${LAUNCHED_PID}" ] && [ -n "${FIRST_AX_PID}" ] && [ "$!" != "${FIRST_AX_PID}" ]; then
      LAUNCHED_PID=$!
    fi
    python3 -IB "${SCRIPT_DIR}/native-shell-macos-recovery.py" --abort-first-install \
      "${INSTALLED_EXECUTABLE}" "${LAUNCHED_PID:-0}" "${FIRST_AX_PID:-0}" || original_status=1
    detach_dmg
    echo "native-shell macOS runtime smoke evidence: ${DIAGNOSTICS}"
    exit "${original_status}"
  fi
  stray=$(discover_daemon_pid)
  if [ -n "${stray}" ]; then
    track_pid "${stray}"
  fi
  for pid in ${TRACKED_PIDS}; do
    if kill -0 "${pid}" 2>/dev/null; then
      kill -TERM "${pid}" 2>/dev/null
    fi
  done
  sleep 0.5
  for pid in ${TRACKED_PIDS}; do
    if kill -0 "${pid}" 2>/dev/null; then
      kill -KILL "${pid}" 2>/dev/null
    fi
  done
  detach_dmg
  echo "native-shell macOS runtime smoke evidence: ${DIAGNOSTICS}"
  exit "${original_status}"
}
trap 'cleanup $?' EXIT
trap 'exit 130' INT TERM

read -r REST_PORT RPC_PORT P2P_PORT TLS_PORT EMBED_PORT < <(python3 - <<'PY'
import socket

sockets = []
try:
    for _ in range(5):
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
if [ "${SAGE_CHECK_INSTALLED_RECOVERY:-0}" = 1 ]; then
  # Keep the fresh wizard off the operator's Ollama and route update
  # checks to a sink. This is not the separate offline qualification.
  export SAGE_EMBEDDING_BASE_URL="http://127.0.0.1:${EMBED_PORT}"
  export HTTP_PROXY="http://127.0.0.1:1" HTTPS_PROXY="http://127.0.0.1:1"
  export http_proxy="${HTTP_PROXY}" https_proxy="${HTTPS_PROXY}"
  export NO_PROXY="127.0.0.1,localhost,[::1]" no_proxy="127.0.0.1,localhost,[::1]"
fi

# query_status validates the exact SSCP status schema and additionally derives
# the serving daemon PID from the connected socket with LOCAL_PEERPID -- the
# macOS analogue of GetNamedPipeServerProcessId. Nothing here matches on a
# process name.
query_status() {
  python3 -IB "${SCRIPT_DIR}/native_shell_macos_status.py" \
    "${SAGE_SMOKE_HOME}/run/shell-control.sock" "${EXPECTED_UI_ORIGIN}" "${1:-${EXPECTED_VERSION}}"
}

status_generation() {
  python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["instance_generation"])'
}

status_daemon_pid() {
  python3 -c 'import json,sys; print(json.load(sys.stdin)["daemon_pid"])'
}

# Bind the socket peer to this specific copy of the app while it is running.
# Retain the package path, not the runner's absolute working directory.
record_runtime_status() {
  local phase=$1 app=$2 pid=$3 actual digest
  actual=$(process_path "${pid}")
  if [ "${actual}" != "${app}/Contents/Resources/binaries/sage-gui" ]; then
    echo "${phase} shell served SSCP from an unexpected daemon: ${actual}" >&2
    return 1
  fi
  digest=$(shasum -a 256 "${actual}" | cut -d ' ' -f1)
  if [ "${digest}" != "${DAEMON_HASH}" ]; then
    echo "${phase} daemon differs from the installed candidate" >&2
    return 1
  fi
  if [ "${phase}" = first-install ] && [ "${SAGE_CHECK_INSTALLED_RECOVERY:-0}" = 1 ]; then
    if [ "$(ps -p "${pid}" -o ppid= | tr -d ' ')" != "${INSTALLED_SHELL_PID}" ]; then
      echo "first-launch AX window and serving daemon have different owners" >&2
      return 1
    fi
    set -- "${FIRST_LAUNCH_NS}" "${FIRST_STARTING_NS}"
  else
    set --
  fi
  python3 -c '
import json, sys
record = json.load(sys.stdin)
if record["daemon_pid"] != int(sys.argv[1]):
    raise SystemExit("SSCP peer PID does not match measured daemon")
record.update(daemon_package_path=sys.argv[2], daemon_sha256=sys.argv[3])
if len(sys.argv) > 4:
    launch, starting = map(int, sys.argv[4:])
    if not 0 < launch < starting < 2**64:
        raise SystemExit("Invalid first-launch AX observations")
    record["first_launch"] = dict(generation=record["status"]["instance_generation"],
                                  launch_ns=launch, starting_ns=starting)
print(json.dumps(record, sort_keys=True))
' "${pid}" "${app##*/}/Contents/Resources/binaries/sage-gui" "${digest}" "$@" > "${DIAGNOSTICS}/${phase}.json"
}

with_shell_env() {
  exec env \
    SAGE_UI_DIR="" \
    SAGE_HOME="${SAGE_SMOKE_HOME}" \
    SAGE_NO_BROWSER=1 \
    REST_ADDR="127.0.0.1:${REST_PORT}" \
    SAGE_TLS_ADDR="127.0.0.1:${TLS_PORT}" \
    SAGE_CMT_RPC_ADDR="tcp://127.0.0.1:${RPC_PORT}" \
    SAGE_CMT_P2P_ADDR="tcp://127.0.0.1:${P2P_PORT}" \
    "$@"
}

launch_shell() {
  # Keep the tracked PID on the actual binary, not a background function.
  ( with_shell_env "$@" ) >> "${SHELL_LOG}" 2>&1 &
  LAUNCHED_PID=$!
  track_pid "${LAUNCHED_PID}"
}

require_relaunch_exit() {
  local pid=$1 deadline=$((SECONDS + 20)) status
  while kill -0 "${pid}" 2>/dev/null && [ "${SECONDS}" -lt "${deadline}" ]; do
    sleep 0.1
  done
  if kill -0 "${pid}" 2>/dev/null; then
    echo "second native-shell launch did not hand off to the existing instance" >&2
    return 1
  fi
  set +e
  wait "${pid}"
  status=$?
  set -e
  if [ "${status}" -ne 0 ]; then
    echo "second native-shell launch exited with status ${status}" >&2
    return 1
  fi
}

require_socket_gone() {
  local deadline=$((SECONDS + 10))
  while [ "${SECONDS}" -lt "${deadline}" ] && [ -S "${SAGE_SMOKE_HOME}/run/shell-control.sock" ]; do
    sleep 0.1
  done
  if [ -S "${SAGE_SMOKE_HOME}/run/shell-control.sock" ]; then
    echo "control socket outlived the daemon it belonged to" >&2
    return 1
  fi
}

app_executable() {
  local app=$1
  local executable="${app}/Contents/MacOS/sage-shell"
  if [ ! -f "${executable}" ] || [ -L "${executable}" ] || [ ! -x "${executable}" ]; then
    echo "installed app is missing executable Contents/MacOS/sage-shell: ${app}" >&2
    return 1
  fi
  printf '%s\n' "${executable}"
}

bridge_launch_paths() {
  local app=$1
  local shell="${app}/Contents/MacOS/sage-shell"
  local bundled_daemon="${app}/Contents/Resources/binaries/sage-gui"
  local legacy_tray="${app}/Contents/MacOS/sage-tray"
  local legacy_daemon="${app}/Contents/MacOS/sage-gui"
  if [ -f "${shell}" ] && [ ! -L "${shell}" ] && [ -x "${shell}" ] &&
    [ -f "${bundled_daemon}" ] && [ ! -L "${bundled_daemon}" ] && [ -x "${bundled_daemon}" ]; then
    printf '%s\n%s\n' "${shell}" "${bundled_daemon}"
    return 0
  fi
  if [ -f "${legacy_tray}" ] && [ ! -L "${legacy_tray}" ] && [ -x "${legacy_tray}" ] &&
    [ -f "${legacy_daemon}" ] && [ ! -L "${legacy_daemon}" ] && [ -x "${legacy_daemon}" ]; then
    # The published v11 Swift tray opens a browser after startup. Drive its
    # bundled daemon directly for stopped-profile compatibility so the test
    # never steals focus or opens a browser tab; this does not qualify tray UI.
    printf '%s\n%s\n' "${legacy_daemon}" "${legacy_daemon}"
    return 0
  fi
  echo "bridge app has neither a v12 native-shell layout nor the v11 tray/daemon layout: ${app}" >&2
  return 1
}

install_from_dmg() {
  local mounted_app
  detach_dmg
  rm -rf "${MOUNT_POINT}"
  mkdir -p "${MOUNT_POINT}"
  sage_hdiutil_attach "${DMG_PACKAGE}" -nobrowse -readonly -noautoopen -mountpoint "${MOUNT_POINT}" >/dev/null
  MOUNTED=1
  mounted_app=$(exactly_one 'app inside the DMG' \
    "$(list_matches "${MOUNT_POINT}" -maxdepth 1 -type d -name '*.app')")
  rm -rf "${INSTALL_ROOT:?}/$(basename "${mounted_app}")"
  ditto "${mounted_app}" "${INSTALL_ROOT}/$(basename "${mounted_app}")"
  detach_dmg
  printf '%s\n' "${INSTALL_ROOT}/$(basename "${mounted_app}")"
}

{
  printf '{\n'
  printf '  "schema": "dev.sage.native-shell.macos-runtime/v1",\n'
  printf '  "os_version": "%s",\n' "${HOST_MACOS_VERSION}"
  printf '  "os_build": "%s",\n' "${HOST_MACOS_BUILD}"
  printf '  "arch": "%s",\n' "$(uname -m)"
  printf '  "webkit_system_version": "%s",\n' \
    "$(defaults read /System/Library/Frameworks/WebKit.framework/Resources/Info.plist CFBundleVersion 2>/dev/null || echo unknown)"
  printf '  "expected_version": "%s"\n' "${EXPECTED_VERSION}"
  printf '}\n'
} > "${DIAGNOSTICS}/preflight.json"

# Use the dashboard's board API, never a database write. A historical block
# pins the saved board to the original chain, not just an equivalent new board.
check_board() {
  python3 - "$1" "${REST_PORT}" "${RPC_PORT}" "${DIAGNOSTICS}" <<'PY'
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import sys
import time

phase, rest, rpc, directory = sys.argv[1:]
path = Path(directory) / "board.json"
tasks = "/v1/dashboard/tasks"


def request(port, route, method="GET", data=None, status=200):
    conn = HTTPConnection("127.0.0.1", int(port), timeout=15)
    try:
        conn.request(method, route, json.dumps(data) if data else None,
                     {"Content-Type": "application/json", "Origin": "http://127.0.0.1:" + port})
        response = conn.getresponse()
        if response.status != status:
            raise SystemExit(f"{phase}: {method} {route} returned {response.status}")
        return json.load(response)
    finally:
        conn.close()


def board():
    rows = request(rest, tasks + "?all=true")["tasks"]
    return sorted(rows, key=lambda row: row["memory_id"])


def require_committed(ids):
    # Done on the board doesn't mean committed. v11 only exposes the
    # latter on the memory map, so check the same map in every phase.
    for _ in range(65):
        graph = request(rest, "/v1/dashboard/memory/graph?status=committed")
        committed = {r["id"] for r in graph["nodes"] or [] if r["status"] == "committed"}
        if set(ids) <= committed:
            return
        time.sleep(1)
    raise SystemExit(f"{phase}: tasks missing from committed memory map")


def block(route):
    result = request(rpc, route)["result"]
    header = result["block"]["header"]
    return {"height": int(header["height"]), "chain": header["chain_id"],
            "hash": result["block_id"]["hash"]}


for _ in range(100):
    version = int(request(rpc, "/abci_info")["result"]["response"].get("app_version", 0))
    if version >= 30:
        break
    time.sleep(.2)
else:
    raise SystemExit(f"{phase}: app-v30 not active")

if phase == "seed":
    if board():
        raise SystemExit("expected a fresh board")
    expected = {}
    for state, title in [("done", "Confirm inventory"), ("planned", "Review forecast")]:
        receipt = request(rest, tasks, "POST", {"content": title, "domain": "general"}, 201)
        key = receipt["memory_id"]
        if not re.fullmatch(r"[0-9a-f-]{36}", key) or key in expected:
            raise SystemExit("invalid task receipt")
        if state == "done":
            request(rest, tasks + "/" + key + "/status", "PUT", {"task_status": state})
        expected[key] = ("[TASK] " + title, state)
    require_committed(expected)
    rows = board()
    if len(rows) != 2 or {r["memory_id"]: (r["content"], r["task_status"]) for r in rows} != expected:
        raise SystemExit("seeded board does not match receipts")
    if any(not r["submitting_agent"] or r["domain_tag"] != "general" for r in rows):
        raise SystemExit("missing author or incorrect topic")
    anchor = block("/block")
    if not anchor["hash"] or not anchor["chain"] or anchor["height"] < 1:
        raise SystemExit("missing committed block")
    path.write_text(json.dumps({"rows": rows, "anchor": anchor, "version": version}))
else:
    original = json.loads(path.read_text())
    anchor = original["anchor"]
    if block("/block?height=" + str(anchor["height"])) != anchor:
        raise SystemExit(f"{phase}: original block changed")
    expected = original["rows"]
    if phase == "upgrade":
        # Distinguish the upgraded profile from the stopped rollback copy.
        title = "Review upgraded inventory"
        receipt = request(rest, tasks, "POST", {"content": title, "domain": "general"}, 201)
        key = receipt["memory_id"]
        require_committed([key])
        added, = [r for r in board() if r["memory_id"] == key]
        if (added.pop("memory_status") != "committed" or added["content"] != "[TASK] " + title
                or added["task_status"] != "planned" or added["submitting_agent"] != receipt["submitting_agent"]):
            raise SystemExit("new task did not match upgraded receipt")
        (path.parent / "added.json").write_text(json.dumps(added))
    if phase != "rollback":
        expected.append(json.loads((path.parent / "added.json").read_text()))
        expected.sort(key=lambda row: row["memory_id"])
    require_committed([r["memory_id"] for r in expected])
    rows = board()
    if phase != "rollback":
        for row in rows:
            if row.pop("memory_status") != "committed":
                raise SystemExit(f"{phase}: task is not committed")
    if rows != expected:
        raise SystemExit(f"{phase}: task board changed")
    if phase == "rollback" and version != original["version"]:
        raise SystemExit("rollback did not recover the old application version")
print(f"{phase}: {len(rows)} tasks, app-v{version}, original block {anchor['height']} verified")
PY
}

run_bridge() {
  local phase=$1 app bridge_paths executable daemon_path status shell_pid daemon_pid
  local bridge_challenge=
  app="${INSTALL_ROOT}/$(basename "${STAGED_APP}")"
  test ! -e "${app}"
  ditto "${BRIDGE_APP}" "${app}"
  bridge_paths=$(bridge_launch_paths "${app}")
  executable=$(printf '%s\n' "${bridge_paths}" | sed -n '1p')
  daemon_path=$(printf '%s\n' "${bridge_paths}" | sed -n '2p')
  test -x "${executable}"
  test -x "${daemon_path}"
  if [ "${executable}" = "${daemon_path}" ]; then
    # Supply the daemon's inherited one-shot startup challenge so the same
    # strict SSCP proof schema is checked without involving the Swift tray.
    bridge_challenge="${SMOKE_ROOT}/bridge-startup-challenge"
    head -c 32 /dev/urandom > "${bridge_challenge}"
    chmod 600 "${bridge_challenge}"
    (
      export SAGE_SHELL_STARTUP_CHALLENGE=1
      with_shell_env "${executable}" serve < "${bridge_challenge}"
    ) >> "${SHELL_LOG}" 2>&1 &
    LAUNCHED_PID=$!
    track_pid "${LAUNCHED_PID}"
  else
    launch_shell "${executable}"
  fi
  shell_pid=${LAUNCHED_PID}
  status=$(query_status "${BRIDGE_VERSION}")
  if [ -n "${bridge_challenge}" ]; then rm -f "${bridge_challenge}"; fi
  daemon_pid=$(printf '%s\n' "${status}" | status_daemon_pid)
  track_pid "${daemon_pid}"
  test "$(process_path "${daemon_pid}")" = "${daemon_path}"
  check_board "${phase}"
  kill -0 "${shell_pid}"
  stop_exact_pid "${shell_pid}" "${executable}"
  wait "${shell_pid}" 2>/dev/null || true
  if [ "${daemon_pid}" != "${shell_pid}" ]; then
    stop_exact_pid "${daemon_pid}" "${daemon_path}"
  fi
  require_socket_gone
}

if [ -n "${BRIDGE_APP}" ]; then
  run_bridge seed
  ditto "${SAGE_SMOKE_HOME}" "${SMOKE_ROOT}/before-upgrade"
fi

INSTALLED_APP=$(install_from_dmg)
INSTALLED_EXECUTABLE=$(app_executable "${INSTALLED_APP}")
INSTALLED_DAEMON="${INSTALLED_APP}/Contents/Resources/binaries/sage-gui"
test -x "${INSTALLED_DAEMON}"

# Bind the lifecycle run to the same pair on disk and in the staged app.
# uname alone describes the runner, not the executables running under Rosetta.
STAGED_EXECUTABLE=$(app_executable "${STAGED_APP}")
check_installed_pair() {
  local app=$1 executable=$2
  cmp "${executable}" "${STAGED_EXECUTABLE}"
  cmp "${app}/Contents/Resources/binaries/sage-gui" "${STAGED_APP}/Contents/Resources/binaries/sage-gui"
}
check_installed_pair "${INSTALLED_APP}" "${INSTALLED_EXECUTABLE}"
SHELL_ARCH=$(lipo -archs "${INSTALLED_EXECUTABLE}")
DAEMON_ARCH=$(lipo -archs "${INSTALLED_DAEMON}")
case "${SHELL_ARCH}:${DAEMON_ARCH}" in
  arm64:arm64|x86_64:x86_64) ;;
  *) echo "expected a single matching Mac architecture, got ${SHELL_ARCH}:${DAEMON_ARCH}" >&2; exit 1 ;;
esac
HOST_ARCH=$(uname -m)
if [ "$(sysctl -in sysctl.proc_translated 2>/dev/null || true)" = 1 ]; then
  HOST_ARCH=arm64
fi
DMG_HASH=$(shasum -a 256 "${DMG_PACKAGE}" | cut -d ' ' -f1)
SHELL_HASH=$(shasum -a 256 "${INSTALLED_EXECUTABLE}" | cut -d ' ' -f1)
DAEMON_HASH=$(shasum -a 256 "${INSTALLED_DAEMON}" | cut -d ' ' -f1)
{
  printf '{\n'
  printf '  "host_arch": "%s",\n' "${HOST_ARCH}"
  printf '  "pair_arch": "%s",\n' "${SHELL_ARCH}"
  printf '  "dmg_sha256": "%s",\n' "${DMG_HASH}"
  printf '  "shell_sha256": "%s",\n' "${SHELL_HASH}"
  printf '  "daemon_sha256": "%s"\n' "${DAEMON_HASH}"
  printf '}\n'
} > "${DIAGNOSTICS}/runtime-pair.json"
echo "macOS runtime host=${HOST_ARCH} pair=${SHELL_ARCH}"

# Both FIFOs are open before the fork so even an observer that dies before
# exec cannot strand the harness in open(2). We hold the event FIFO open,
# so check for observer exit while waiting for a complete event.
read_first_event() {
  local state deadline=$((SECONDS + $2))
  while [ "${SECONDS}" -lt "${deadline}" ]; do
    if read -r -t 1 state FIRST_EVENT_NS <&9; then
      [[ ${state} = "$1" && ${FIRST_EVENT_NS} =~ ^[1-9][0-9]*$ ]]
      return
    fi
    builtin kill -0 "${FIRST_AX_PID}" 2>/dev/null || return 1
  done
  return 1
}

# Use the very first launch of the installed copy, not a second launch on
# another profile. The observer only releases us once AX inspection is ready.
launch_first_install() {
  if [ "${SAGE_CHECK_INSTALLED_RECOVERY:-0}" != 1 ]; then
    launch_shell "${INSTALLED_EXECUTABLE}"
    return
  fi
  swiftc "${SCRIPT_DIR}/native-shell-macos-recovery.swift" -o "${SMOKE_ROOT}/recovery-ax"
  python3 -IB "${SCRIPT_DIR}/native-shell-macos-recovery.py" --preflight "${INSTALLED_EXECUTABLE}"
  mkfifo "${SMOKE_ROOT}/ax-command" "${SMOKE_ROOT}/ax-event"
  LAUNCHED_PID=""
  FIRST_INSTALL_PENDING=1
  exec 8<>"${SMOKE_ROOT}/ax-command" 9<>"${SMOKE_ROOT}/ax-event"
  "${SMOKE_ROOT}/recovery-ax" "${INSTALLED_EXECUTABLE}" --first-install \
    < "${SMOKE_ROOT}/ax-command" > "${SMOKE_ROOT}/ax-event" 8>&- 9>&- &
  FIRST_AX_PID=$!
  if ! read_first_event ready 15; then
    echo "First-launch AX observer unavailable" >&2
    return 1
  fi
  FIRST_LAUNCH_NS=$FIRST_EVENT_NS
  launch_shell "${INSTALLED_EXECUTABLE}" 8>&- 9<&-
  printf 'watch %s\n' "${LAUNCHED_PID}" >&8
  exec 8>&-
  if ! read_first_event starting 12; then
    echo "Missing first-launch Starting AX evidence" >&2
    return 1
  fi
  FIRST_STARTING_NS=$FIRST_EVENT_NS
  exec 9<&-
  wait "${FIRST_AX_PID}" || return 1
  FIRST_AX_PID=""
}

# --- installed DMG copy: launch, relaunch handoff, close, daemon survival ---
launch_first_install
INSTALLED_SHELL_PID=${LAUNCHED_PID}
FIRST_STATUS=$(query_status)
FIRST_GENERATION=$(printf '%s\n' "${FIRST_STATUS}" | status_generation)
FIRST_DAEMON_PID=$(printf '%s\n' "${FIRST_STATUS}" | status_daemon_pid)
track_pid "${FIRST_DAEMON_PID}"
kill -0 "${INSTALLED_SHELL_PID}"

record_runtime_status first-install "${INSTALLED_APP}" "${FIRST_DAEMON_PID}" <<< "${FIRST_STATUS}"
FIRST_INSTALL_PENDING=0

test -d "${SAGE_SMOKE_HOME}/run"
test ! -L "${SAGE_SMOKE_HOME}/run"
test "$(stat -f '%A' "${SAGE_SMOKE_HOME}/run")" = 700
test -S "${SAGE_SMOKE_HOME}/run/shell-control.sock"
test ! -L "${SAGE_SMOKE_HOME}/run/shell-control.sock"
test "$(stat -f '%A' "${SAGE_SMOKE_HOME}/run/shell-control.sock")" = 600
if [ -n "${BRIDGE_APP}" ]; then check_board upgrade; fi

# Use the verified bundled daemon and embedded UI only. A bridge profile
# belongs to the separate board migration check and must not be modified.
check_explorer() {
  if [ "${SAGE_CHECK_EXPLORER_BROWSER:-0}" = 1 ]; then
    test -z "${BRIDGE_APP}"
    printf '%s' "${explorer_fixture:-}" | node "$(dirname "$0")/../web/testdata/explorer-installed.mjs" \
      "${EXPECTED_UI_ORIGIN}" "${DIAGNOSTICS}/explorer.json" "$1"
  fi
}

# Opt in on an unlocked desktop that already grants Accessibility access.
# Keep headless package checks independent of the user's system preferences.
if [ "${SAGE_CHECK_EXPLORER_AX:-0}" = 1 ]; then
  test -z "${BRIDGE_APP}"
  swiftc "$(dirname "$0")/native-shell-macos-explorer.swift" -o "${SMOKE_ROOT}/explorer-ax"
  "${SMOKE_ROOT}/explorer-ax" \
    "${INSTALLED_SHELL_PID}" "${INSTALLED_EXECUTABLE}" install |
    tee "${DIAGNOSTICS}/explorer-ax-install.log"
fi

# Bind the probe output here, while the installed pair and its verified
# first-install SSCP generation are known. Keep probe and writer exits distinct:
# only the probe can report a completed warm-focus budget miss (42).
BUDGET_STATUS=0
record_warm_focus() {
  local status=0 raw="${SMOKE_ROOT}/warm-focus-raw.json"
  ( with_shell_env "${SMOKE_ROOT}/warm-focus" "${INSTALLED_SHELL_PID}" "${INSTALLED_EXECUTABLE}" focus ) > "${raw}" || status=$?
  python3 -IB - "${EXPECTED_VERSION}" "${SHELL_HASH}" "${DAEMON_HASH}" "${FIRST_GENERATION}" "${DMG_HASH}" \
    "${SCRIPT_DIR}" "${raw}" "${DIAGNOSTICS}/warm-focus.json" "${status}" <<'PY' || return 1
import json, pathlib, runpy, sys
version, shell, daemon, generation, dmg, scripts, raw, path, status = sys.argv[1:]
gate = runpy.run_path(str(pathlib.Path(scripts) / "evaluate-native-shell-macos-performance.py"))
report = gate["read_json_file"](pathlib.Path(raw), strict_keys=True)
candidate = dict(shell_sha256=shell, daemon_sha256=daemon, dmg_sha256=dmg)
report.update(schema=gate["WARM_FOCUS_SCHEMA"], version=version, run_id=generation, **candidate)
output = pathlib.Path(path)
with output.open("x") as stream:
    json.dump(report, stream, allow_nan=False)
if status in ("0", "42"):
    focus, _ = gate["evaluate_warm_focus"](output, version, candidate)
    missed = focus["worst_p95_ms"] > gate["BUDGETS"]["warm_focus_p95_ms"]
    gate["require"](missed == (status == "42"), "Warm focus exit disagrees with raw timings")
PY
  if [ "${status}" -eq 42 ] && [ "${SAGE_CHECK_INSTALLED_RECOVERY:-0}" = 1 ]; then
    BUDGET_STATUS=${status}
    echo "Warm focus failed; collecting installed recovery diagnostics before failing the run" >&2
    return 0
  fi
  return "${status}"
}

check_explorer install
if [ "${SAGE_CHECK_WARM_FOCUS:-0}" = 1 ] || [ "${SAGE_COMPARE_RESTORE:-0}" = 1 ]; then
  test -z "${BRIDGE_APP}"
  swiftc "$(dirname "$0")/native-shell-macos-explorer.swift" -o "${SMOKE_ROOT}/warm-focus"
  if [ "${SAGE_COMPARE_RESTORE:-0}" = 1 ]; then
    ( with_shell_env "${SMOKE_ROOT}/warm-focus" "${INSTALLED_SHELL_PID}" "${INSTALLED_EXECUTABLE}" compare ) > "${DIAGNOSTICS}/restore-control.json"
  fi
fi
if [ "${SAGE_CHECK_WARM_FOCUS:-0}" = 1 ]; then
  record_warm_focus
fi
launch_shell "${INSTALLED_EXECUTABLE}"
require_relaunch_exit "${LAUNCHED_PID}"
SECOND_GENERATION=$(query_status | status_generation)
test "${SECOND_GENERATION}" = "${FIRST_GENERATION}"
kill -0 "${INSTALLED_SHELL_PID}"

stop_exact_pid "${INSTALLED_SHELL_PID}" "${INSTALLED_EXECUTABLE}"
wait "${INSTALLED_SHELL_PID}" 2>/dev/null || true
test "$(query_status | status_generation)" = "${FIRST_GENERATION}"

# --- uninstall: app removed, ~/.sage preserved, daemon untouched ---
rm -rf "${INSTALLED_APP}"
test ! -e "${INSTALLED_EXECUTABLE}"
test ! -e "${INSTALLED_APP}"
grep -Fxq 'native-shell-uninstall-preservation' "${SAGE_SMOKE_HOME}/preserve.sentinel"
test "$(query_status | status_generation)" = "${FIRST_GENERATION}"

stop_exact_pid "${FIRST_DAEMON_PID}" ""
require_socket_gone

# --- staged .app bundle: a distinct generation proves a genuinely new daemon ---
launch_shell "${STAGED_EXECUTABLE}"
STAGED_SHELL_PID=${LAUNCHED_PID}
STAGED_STATUS=$(query_status)
STAGED_GENERATION=$(printf '%s\n' "${STAGED_STATUS}" | status_generation)
STAGED_DAEMON_PID=$(printf '%s\n' "${STAGED_STATUS}" | status_daemon_pid)
track_pid "${STAGED_DAEMON_PID}"
kill -0 "${STAGED_SHELL_PID}"
test "${STAGED_GENERATION}" != "${FIRST_GENERATION}"
test "${STAGED_DAEMON_PID}" != "${FIRST_DAEMON_PID}"
record_runtime_status staged "${STAGED_APP}" "${STAGED_DAEMON_PID}" <<< "${STAGED_STATUS}"
if [ -n "${BRIDGE_APP}" ]; then check_board staged; fi

launch_shell "${STAGED_EXECUTABLE}"
require_relaunch_exit "${LAUNCHED_PID}"
test "$(query_status | status_generation)" = "${STAGED_GENERATION}"
kill -0 "${STAGED_SHELL_PID}"

stop_exact_pid "${STAGED_SHELL_PID}" "${STAGED_EXECUTABLE}"
wait "${STAGED_SHELL_PID}" 2>/dev/null || true
test "$(query_status | status_generation)" = "${STAGED_GENERATION}"
# Optional second shell with a different release version. The staged daemon
# is still running. Do not supply the operator's personal application here.
if [ -n "${SAGE_CHECK_MISMATCH_APP:-}" ]; then
  mismatch_executable=$(app_executable "${SAGE_CHECK_MISMATCH_APP}")
  test -x "${mismatch_executable}"
  launch_log="${SAGE_SMOKE_HOME}/logs/sage.log"
  marker='--- SAGE native shell daemon launch ---'
  launches=$(grep -Fxc -- "${marker}" "${launch_log}")
  SHELL_LOG="${DIAGNOSTICS}/mismatch.log"
  launch_shell "${mismatch_executable}"
  mismatch_pid=${LAUNCHED_PID}
  SHELL_LOG="${DIAGNOSTICS}/shell.log"
  deadline=$((SECONDS + 15))
  until grep -Fq 'SAGE shell: requested version mismatch recovery' "${DIAGNOSTICS}/mismatch.log"; do
    kill -0 "${mismatch_pid}"
    if [ "${SECONDS}" -ge "${deadline}" ]; then
      echo "expected an incompatible shell to request version recovery" >&2
      exit 1
    fi
    sleep 0.1
  done
  mismatch_status=$(query_status)
  test "$(printf '%s' "${mismatch_status}" | status_generation)" = "${STAGED_GENERATION}"
  test "$(printf '%s' "${mismatch_status}" | status_daemon_pid)" = "${STAGED_DAEMON_PID}"
  test "$(grep -Fxc -- "${marker}" "${launch_log}")" = "${launches}"
fi
stop_exact_pid "${STAGED_DAEMON_PID}" ""
require_socket_gone
if [ -n "${SAGE_CHECK_MISMATCH_APP:-}" ]; then
  # Allow several control polls after an administrative stop. A second
  # launch attempt leaves a marker even if the process exits immediately.
  sleep 2
  kill -0 "${mismatch_pid}"
  test ! -S "${SAGE_SMOKE_HOME}/run/shell-control.sock"
  test "$(grep -Fxc -- "${marker}" "${launch_log}")" = "${launches}"
  stop_exact_pid "${mismatch_pid}" "${mismatch_executable}"
  wait "${mismatch_pid}" 2>/dev/null || true
  echo "PASS: version recovery preserved the running daemon and respected its stop"
fi

# --- reinstall over preserved state ---
REINSTALLED_APP=$(install_from_dmg)
REINSTALLED_EXECUTABLE=$(app_executable "${REINSTALLED_APP}")
test -x "${REINSTALLED_EXECUTABLE}"
check_installed_pair "${REINSTALLED_APP}" "${REINSTALLED_EXECUTABLE}"
grep -Fxq 'native-shell-uninstall-preservation' "${SAGE_SMOKE_HOME}/preserve.sentinel"

launch_shell "${REINSTALLED_EXECUTABLE}"
REINSTALLED_SHELL_PID=${LAUNCHED_PID}
REINSTALLED_STATUS=$(query_status)
REINSTALLED_GENERATION=$(printf '%s\n' "${REINSTALLED_STATUS}" | status_generation)
REINSTALLED_DAEMON_PID=$(printf '%s\n' "${REINSTALLED_STATUS}" | status_daemon_pid)
track_pid "${REINSTALLED_DAEMON_PID}"
kill -0 "${REINSTALLED_SHELL_PID}"
test "${REINSTALLED_GENERATION}" != "${FIRST_GENERATION}"
test "${REINSTALLED_GENERATION}" != "${STAGED_GENERATION}"
record_runtime_status reinstall "${REINSTALLED_APP}" "${REINSTALLED_DAEMON_PID}" <<< "${REINSTALLED_STATUS}"
if [ -n "${BRIDGE_APP}" ]; then check_board reinstall; fi
if [ "${SAGE_CHECK_EXPLORER_AX:-0}" = 1 ]; then
  printf '%s' "${explorer_fixture:-}" | "${SMOKE_ROOT}/explorer-ax" \
    "${REINSTALLED_SHELL_PID}" "${REINSTALLED_EXECUTABLE}" reinstall |
    tee "${DIAGNOSTICS}/explorer-ax-reinstall.log"
fi
check_explorer reinstall

stop_exact_pid "${REINSTALLED_SHELL_PID}" "${REINSTALLED_EXECUTABLE}"
wait "${REINSTALLED_SHELL_PID}" 2>/dev/null || true
test "$(query_status | status_generation)" = "${REINSTALLED_GENERATION}"
stop_exact_pid "${REINSTALLED_DAEMON_PID}" ""
require_socket_gone
TRACKED_PIDS=""

# Only after every lifecycle process has exited. The probe measures a fresh
# profile on this same installed copy, never the retained upgrade store.
if [ "${SAGE_CHECK_INSTALLED_RECOVERY:-0}" = 1 ]; then
  check_installed_pair "${REINSTALLED_APP}" "${REINSTALLED_EXECUTABLE}"
  (
    SAGE_SMOKE_HOME="${SMOKE_ROOT}/r"
    with_shell_env python3 -IB "${SCRIPT_DIR}/native-shell-macos-recovery.py" \
      "${REINSTALLED_EXECUTABLE}" "${DMG_PACKAGE}" "${SAGE_PERFORMANCE_BASELINE}"
  ) || {
    BUDGET_STATUS=$?
    if [ "${BUDGET_STATUS}" -ne 42 ]; then exit "${BUDGET_STATUS}"; fi
  }
fi

rm -rf "${REINSTALLED_APP}"
test ! -e "${REINSTALLED_EXECUTABLE}"
grep -Fxq 'native-shell-uninstall-preservation' "${SAGE_SMOKE_HOME}/preserve.sentinel"

if [ -n "${BRIDGE_APP}" ]; then
  # Never give an older binary a newer database. Keep both profiles isolated.
  mv "${SAGE_SMOKE_HOME}" "${SMOKE_ROOT}/after-upgrade"
  mv "${SMOKE_ROOT}/before-upgrade" "${SAGE_SMOKE_HOME}"
  run_bridge rollback
fi

if [ -f "${SHELL_LOG}" ]; then
  tail -n 400 "${SHELL_LOG}" > "${DIAGNOSTICS}/shell-tail.log"
fi

# Never publish a passed lifecycle result after a deferred budget failure.
if [ "${BUDGET_STATUS}" -ne 0 ]; then
  exit "${BUDGET_STATUS}"
fi

python3 - "$DIAGNOSTICS/runtime-result.json" "$EXPECTED_VERSION" "$HOST_ARCH" "$SHELL_ARCH" \
  "$HOST_MACOS_VERSION" "$HOST_MACOS_BUILD" "$DMG_HASH" "$SHELL_HASH" "$DAEMON_HASH" \
  "$FIRST_GENERATION" "$STAGED_GENERATION" "$REINSTALLED_GENERATION" <<'PYRESULT'
import json
import pathlib
import sys

(output, version, host_arch, pair_arch, os_version, os_build,
 dmg_sha256, shell_sha256, daemon_sha256,
 install_generation, staged_generation, reinstall_generation) = sys.argv[1:]
record = {
    "schema": "dev.sage.native-shell.macos-runtime-result/v1",
    "status": "passed",
    "version": version,
    "host_arch": host_arch,
    "pair_arch": pair_arch,
    "os_version": os_version,
    "os_build": os_build,
    "dmg_sha256": dmg_sha256,
    "shell_sha256": shell_sha256,
    "daemon_sha256": daemon_sha256,
    "generations": {
        "install": install_generation,
        "staged": staged_generation,
        "reinstall": reinstall_generation,
    },
}
pathlib.Path(output).write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
PYRESULT

echo "native-shell macOS installed runtime smoke passed dmg=${FIRST_GENERATION} app=${STAGED_GENERATION} reinstall=${REINSTALLED_GENERATION}"
