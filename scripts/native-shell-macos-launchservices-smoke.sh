#!/usr/bin/env bash
# Exercise macOS LaunchServices registration, cold-start and warm deep links,
# repeated-launch focus, and route restoration against a disposable app.
#
# The candidate must use a non-production bundle identifier. The script copies
# it into a temporary directory, registers only that copy, and launches it with
# an isolated SAGE_HOME and loopback ports. It never targets /Applications/SAGE.app.
set -euo pipefail

if [ "$(uname -s)" != "Darwin" ]; then
  echo "native-shell macOS LaunchServices smoke requires macOS" >&2
  exit 1
fi
if [ "$#" -ne 2 ]; then
  echo "usage: $0 <disposable-app> <expected-version>" >&2
  exit 1
fi

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd -P)
# shellcheck source=native-shell-macos-host.sh
. "${SCRIPT_DIR}/native-shell-macos-host.sh"

SOURCE_APP=$1
EXPECTED_VERSION=$2
HOST_MACOS_VERSION=$(sw_vers -productVersion)
HOST_MACOS_BUILD=$(sw_vers -buildVersion)
native_shell_require_supported_host_macos "${EXPECTED_VERSION}" "${HOST_MACOS_VERSION}"
if [ ! -d "${SOURCE_APP}/Contents" ]; then
  echo "disposable app does not exist: ${SOURCE_APP}" >&2
  exit 1
fi
SOURCE_APP=$(cd "${SOURCE_APP}" && pwd -P)
case "${SOURCE_APP}" in
  /Applications/*)
    echo "LaunchServices smoke refuses to use an app installed in /Applications" >&2
    exit 1
    ;;
esac

PLIST="${SOURCE_APP}/Contents/Info.plist"
BUNDLE_IDENTIFIER=$(plutil -extract CFBundleIdentifier raw "${PLIST}")
BUNDLE_VERSION=$(plutil -extract CFBundleShortVersionString raw "${PLIST}")
BUNDLE_EXECUTABLE=$(plutil -extract CFBundleExecutable raw "${PLIST}")
if [ "${BUNDLE_IDENTIFIER}" = "com.sage.brain" ]; then
  echo "LaunchServices smoke requires a disposable bundle identifier, not com.sage.brain" >&2
  exit 1
fi
if [ "${BUNDLE_VERSION}" != "${EXPECTED_VERSION}" ]; then
  echo "disposable app version ${BUNDLE_VERSION} does not match expected ${EXPECTED_VERSION}" >&2
  exit 1
fi
if [ "${BUNDLE_EXECUTABLE}" != "sage-shell" ]; then
  echo "disposable app must use sage-shell as CFBundleExecutable" >&2
  exit 1
fi
python3 - "${PLIST}" <<'PYSCHEME'
import plistlib
import sys

with open(sys.argv[1], "rb") as handle:
    plist = plistlib.load(handle)
schemes = {
    scheme
    for item in plist.get("CFBundleURLTypes", [])
    for scheme in item.get("CFBundleURLSchemes", [])
}
if "sage" not in schemes:
    raise SystemExit("disposable app does not declare the sage URL scheme")
PYSCHEME

LSREGISTER=/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister
python3 - <<'PYLS'
import os
import sys

if not os.path.isfile("/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister"):
    sys.exit("macOS LaunchServices registry tool is unavailable")
PYLS

SMOKE_ROOT=$(cd "$(mktemp -d "${RUNNER_TEMP:-/tmp}/sage-native-shell-macos-runtime.XXXXXX")" && pwd -P)
SAGE_SMOKE_HOME="${SMOKE_ROOT}/home"
INSTALL_ROOT="${SMOKE_ROOT}/Applications"
DIAGNOSTICS="${SMOKE_ROOT}/diagnostics"
APP="${INSTALL_ROOT}/$(basename "${SOURCE_APP}")"
SHELL_EXE="${APP}/Contents/MacOS/sage-shell"
DAEMON_EXE="${APP}/Contents/Resources/binaries/sage-gui"
SOCKET_PATH="${SAGE_SMOKE_HOME}/run/shell-control.sock"
if [ "$(printf '%s' "${SOCKET_PATH}" | wc -c)" -ge 104 ]; then
  rmdir "${SMOKE_ROOT}"
  echo "macOS control socket path exceeds 103 bytes; set RUNNER_TEMP to a shorter directory" >&2
  exit 1
fi
mkdir -p "${SAGE_SMOKE_HOME}" "${INSTALL_ROOT}" "${DIAGNOSTICS}"
ditto "${SOURCE_APP}" "${APP}"
test -x "${SHELL_EXE}"
test -x "${DAEMON_EXE}"

SHELL_PID=
DAEMON_PID=

process_path() {
  ps -p "$1" -o comm= 2>/dev/null | sed 's/^[[:space:]]*//;s/[[:space:]]*$//' || true
}

exact_pids() {
  python3 - "$1" <<'PY'
import subprocess
import sys

expected = sys.argv[1]
for line in subprocess.check_output(["/bin/ps", "ax", "-o", "pid=,comm="], text=True).splitlines():
    parts = line.strip().split(None, 1)
    if len(parts) == 2 and parts[1] == expected:
        print(parts[0])
PY
}

stop_exact_pid() {
  local pid=$1 expected=$2 actual deadline
  if ! kill -0 "${pid}" 2>/dev/null; then
    return 0
  fi
  actual=$(process_path "${pid}")
  if [ -z "${expected}" ] || [ "${actual}" != "${expected}" ]; then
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

cleanup() {
  local status=$1 pid
  trap - EXIT
  set +e
  if [ -n "${SHELL_PID}" ]; then
    stop_exact_pid "${SHELL_PID}" "${SHELL_EXE}"
  fi
  for pid in $(exact_pids "${SHELL_EXE}"); do
    stop_exact_pid "${pid}" "${SHELL_EXE}"
  done
  if [ -n "${DAEMON_PID}" ]; then
    stop_exact_pid "${DAEMON_PID}" "${DAEMON_EXE}"
  fi
  for pid in $(exact_pids "${DAEMON_EXE}"); do
    stop_exact_pid "${pid}" "${DAEMON_EXE}"
  done
  "${LSREGISTER}" -u "${APP}" >/dev/null 2>&1
  echo "native-shell macOS LaunchServices smoke evidence: ${DIAGNOSTICS}"
  exit "${status}"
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
  python3 - "${SOCKET_PATH}" "${EXPECTED_UI_ORIGIN}" "${EXPECTED_VERSION}" <<'PY'
import json
import re
import socket
import struct
import sys
import time

endpoint, expected_origin, expected_version = sys.argv[1:]
SOL_LOCAL = 0
LOCAL_PEERPID = 2
request = json.dumps(
    {"control_protocol": 1, "shell_protocol": 1, "operation": "status"},
    separators=(",", ":"),
).encode()
deadline = time.monotonic() + 60
last_error = None
expected_fields = {
    "control_protocol",
    "daemon_version",
    "api_schema",
    "min_shell_protocol",
    "max_shell_protocol",
    "instance_generation",
    "state",
    "ui_origin",
    "startup_proof",
}
canonical_generation_last = set("AEIMQUYcgkosw048")


def validate(status):
    if not isinstance(status, dict) or set(status) != expected_fields:
        raise ValueError("SSCP status schema is not exact")
    if type(status["control_protocol"]) is not int or type(status["api_schema"]) is not int:
        raise ValueError("SSCP control/API protocol has the wrong type")
    if status["control_protocol"] != 1 or status["api_schema"] != 1:
        raise ValueError("SSCP control/API protocol mismatch")
    minimum = status["min_shell_protocol"]
    maximum = status["max_shell_protocol"]
    if type(minimum) is not int or type(maximum) is not int or not (minimum <= 1 <= maximum):
        raise ValueError("SSCP shell protocol is incompatible")
    if minimum > maximum:
        raise ValueError("SSCP shell protocol range is inverted")
    version = status["daemon_version"]
    if not isinstance(version, str) or version != expected_version:
        raise ValueError(f"SSCP daemon version is unsupported: {version!r}")
    generation = status["instance_generation"]
    if not isinstance(generation, str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}", generation):
        raise ValueError("SSCP generation is malformed")
    if generation[-1] not in canonical_generation_last:
        raise ValueError("SSCP generation is not canonical base64url")
    if status["state"] not in {"ready", "degraded"}:
        raise ValueError(f"SSCP daemon is not renderable: {status['state']!r}")
    if status["ui_origin"] != expected_origin:
        raise ValueError("SSCP UI origin does not match the isolated REST listener")
    proof = status["startup_proof"]
    if not isinstance(proof, str) or not re.fullmatch(r"[0-9a-f]{64}", proof):
        raise ValueError("SSCP startup proof is missing or malformed")


def read_exact(stream, size):
    chunks = []
    remaining = size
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
            raw_pid = stream.getsockopt(SOL_LOCAL, LOCAL_PEERPID, 4)
            daemon_pid = int.from_bytes(raw_pid, sys.byteorder)
            if daemon_pid <= 0:
                raise RuntimeError("SSCP peer pid is not derivable")
            stream.sendall(struct.pack(">I", len(request)) + request)
            size = struct.unpack(">I", read_exact(stream, 4))[0]
            if size > 16 * 1024:
                raise RuntimeError(f"oversized SSCP response: {size}")
            status = json.loads(read_exact(stream, size))
            validate(status)
            print(json.dumps({"status": status, "daemon_pid": daemon_pid}, sort_keys=True))
            raise SystemExit(0)
    except (FileNotFoundError, ConnectionRefusedError, TimeoutError, OSError, RuntimeError, ValueError, json.JSONDecodeError) as error:
        last_error = error
        time.sleep(0.1)

raise SystemExit(f"timed out waiting for authenticated SSCP status: {last_error}")
PY
}

status_generation() {
  python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["instance_generation"])'
}

status_daemon_pid() {
  python3 -c 'import json,sys; print(json.load(sys.stdin)["daemon_pid"])'
}

wait_for_one_shell() {
  local deadline=$((SECONDS + 60)) pids count
  while [ "${SECONDS}" -lt "${deadline}" ]; do
    pids=$(exact_pids "${SHELL_EXE}")
    count=$(printf '%s' "${pids}" | grep -c . || true)
    if [ "${count}" -eq 1 ]; then
      printf '%s\n' "${pids}"
      return 0
    fi
    if [ "${count}" -gt 1 ]; then
      echo "found ${count} shell processes for the disposable app" >&2
      return 1
    fi
    sleep 0.2
  done
  echo "timed out waiting for the disposable LaunchServices shell" >&2
  return 1
}

{
  printf '{\n'
  printf '  "schema": "dev.sage.native-shell.macos-launchservices/v1",\n'
  printf '  "os_version": "%s",\n' "${HOST_MACOS_VERSION}"
  printf '  "os_build": "%s",\n' "${HOST_MACOS_BUILD}"
  printf '  "arch": "%s",\n' "$(uname -m)"
  printf '  "webkit_system_version": "%s",\n' \
    "$(defaults read /System/Library/Frameworks/WebKit.framework/Resources/Info.plist CFBundleVersion 2>/dev/null || echo unknown)"
  printf '  "expected_version": "%s",\n' "${EXPECTED_VERSION}"
  printf '  "bundle_identifier": "%s"\n' "${BUNDLE_IDENTIFIER}"
  printf '}\n'
} > "${DIAGNOSTICS}/preflight.json"

APP_CODESIGN_VALID=false
if codesign --verify --deep --strict "${APP}" >/dev/null 2>&1; then
  APP_CODESIGN_VALID=true
fi
codesign -dv --verbose=4 "${APP}" > "${DIAGNOSTICS}/codesign.txt" 2>&1 || true
SHELL_HASH=$(shasum -a 256 "${SHELL_EXE}" | cut -d ' ' -f1)
DAEMON_HASH=$(shasum -a 256 "${DAEMON_EXE}" | cut -d ' ' -f1)
{
  printf '{\n'
  printf '  "bundle_identifier": "%s",\n' "${BUNDLE_IDENTIFIER}"
  printf '  "version": "%s",\n' "${EXPECTED_VERSION}"
  printf '  "url_scheme": "sage",\n'
  printf '  "app_codesign_valid": %s,\n' "${APP_CODESIGN_VALID}"
  printf '  "shell_sha256": "%s",\n' "${SHELL_HASH}"
  printf '  "daemon_sha256": "%s"\n' "${DAEMON_HASH}"
  printf '}\n'
} > "${DIAGNOSTICS}/pair.json"

mkdir -p "${SMOKE_ROOT}/swift-module-cache"
swiftc -module-cache-path "${SMOKE_ROOT}/swift-module-cache" \
  "$(dirname "$0")/native-shell-macos-launchservices.swift" -o "${SMOKE_ROOT}/launchservices-ax"
AX_HELPER="${SMOKE_ROOT}/launchservices-ax"

"${LSREGISTER}" -f -R "${APP}" >/dev/null 2>&1
/usr/bin/open -a "${APP}" \
  --env "SAGE_HOME=${SAGE_SMOKE_HOME}" \
  --env "SAGE_NO_BROWSER=1" \
  --env "SAGE_UI_DIR=" \
  --env "REST_ADDR=127.0.0.1:${REST_PORT}" \
  --env "SAGE_TLS_ADDR=127.0.0.1:${TLS_PORT}" \
  --env "SAGE_CMT_RPC_ADDR=tcp://127.0.0.1:${RPC_PORT}" \
  --env "SAGE_CMT_P2P_ADDR=tcp://127.0.0.1:${P2P_PORT}" \
  -u "sage://search/agent-cold"

SHELL_PID=$(wait_for_one_shell)
FIRST_STATUS=$(query_status)
printf '%s\n' "${FIRST_STATUS}" > "${DIAGNOSTICS}/first-status.json"
DAEMON_PID=$(printf '%s\n' "${FIRST_STATUS}" | status_daemon_pid)
FIRST_GENERATION=$(printf '%s\n' "${FIRST_STATUS}" | status_generation)
if [ "$(process_path "${DAEMON_PID}")" != "${DAEMON_EXE}" ]; then
  echo "disposable shell served SSCP from an unexpected daemon: $(process_path "${DAEMON_PID}")" >&2
  exit 1
fi

"${AX_HELPER}" route "${SHELL_PID}" "${SHELL_EXE}" "CEREBRUM - Search" "agent-cold" true \
  > "${DIAGNOSTICS}/route-cold.json"

"${AX_HELPER}" warm "${SHELL_PID}" "${SHELL_EXE}" "${APP}" "sage://tasks" "CEREBRUM - Tasks" - \
  > "${DIAGNOSTICS}/warm-tasks.json"
"${AX_HELPER}" warm "${SHELL_PID}" "${SHELL_EXE}" "${APP}" "sage://admin/root" "CEREBRUM - Tasks" - \
  > "${DIAGNOSTICS}/invalid-route.json"
"${AX_HELPER}" warm "${SHELL_PID}" "${SHELL_EXE}" "${APP}" "sage://search/agent-warm" "CEREBRUM - Search" "agent-warm" \
  > "${DIAGNOSTICS}/warm-search.json"
"${AX_HELPER}" warm "${SHELL_PID}" "${SHELL_EXE}" "${APP}" "sage://search/agent-warm-2" "CEREBRUM - Search" "agent-warm-2" \
  > "${DIAGNOSTICS}/warm-search-replace.json"
"${AX_HELPER}" reopen "${SHELL_PID}" "${SHELL_EXE}" "${APP}" "CEREBRUM - Search" "agent-warm-2" \
  > "${DIAGNOSTICS}/reopen-minimized.json"
"${AX_HELPER}" warm "${SHELL_PID}" "${SHELL_EXE}" "${APP}" "sage://explore" "CEREBRUM - Memory explorer" - \
  > "${DIAGNOSTICS}/warm-explore.json"
"${AX_HELPER}" warm "${SHELL_PID}" "${SHELL_EXE}" "${APP}" "sage://search/agent-restart" "CEREBRUM - Search" "agent-restart" \
  > "${DIAGNOSTICS}/warm-search-restart.json"

if [ "$(process_path "${SHELL_PID}")" != "${SHELL_EXE}" ]; then
  echo "shell changed during warm LaunchServices checks" >&2
  exit 1
fi
if [ "$(printf '%s' "$(exact_pids "${SHELL_EXE}")" | grep -c . || true)" -ne 1 ]; then
  echo "more than one disposable shell is running" >&2
  exit 1
fi

OLD_DAEMON_PID=${DAEMON_PID}
kill -KILL "${OLD_DAEMON_PID}"
RESTART_STATUS=$(query_status)
printf '%s\n' "${RESTART_STATUS}" > "${DIAGNOSTICS}/restart-status.json"
DAEMON_PID=$(printf '%s\n' "${RESTART_STATUS}" | status_daemon_pid)
RESTART_GENERATION=$(printf '%s\n' "${RESTART_STATUS}" | status_generation)
if [ "${DAEMON_PID}" = "${OLD_DAEMON_PID}" ] || [ "${RESTART_GENERATION}" = "${FIRST_GENERATION}" ]; then
  echo "daemon restart did not produce a new process generation" >&2
  exit 1
fi
if [ "$(process_path "${DAEMON_PID}")" != "${DAEMON_EXE}" ]; then
  echo "replacement daemon is not the bundled disposable daemon" >&2
  exit 1
fi
if [ "$(process_path "${SHELL_PID}")" != "${SHELL_EXE}" ]; then
  echo "shell did not remain alive across daemon restart" >&2
  exit 1
fi

"${AX_HELPER}" route "${SHELL_PID}" "${SHELL_EXE}" "CEREBRUM - Search" "agent-restart" false \
  > "${DIAGNOSTICS}/route-restart.json"

python3 - "${DIAGNOSTICS}" "${SHELL_PID}" "${OLD_DAEMON_PID}" "${DAEMON_PID}" \
  "${FIRST_GENERATION}" "${RESTART_GENERATION}" <<'PYRESULT'
import json
import pathlib
import sys

(directory, shell_pid, old_daemon_pid, new_daemon_pid,
 first_generation, restart_generation) = sys.argv[1:]
root = pathlib.Path(directory)
preflight = json.loads((root / "preflight.json").read_text())
pair = json.loads((root / "pair.json").read_text())
names = [
    "route-cold.json",
    "warm-tasks.json",
    "invalid-route.json",
    "warm-search.json",
    "warm-search-replace.json",
    "reopen-minimized.json",
    "warm-explore.json",
    "warm-search-restart.json",
    "route-restart.json",
]
record = {
    "schema": "dev.sage.native-shell.macos-launchservices-result/v1",
    "status": "passed",
    "os_version": preflight["os_version"],
    "os_build": preflight["os_build"],
    "arch": preflight["arch"],
    "webkit_system_version": preflight["webkit_system_version"],
    "expected_version": preflight["expected_version"],
    "bundle_identifier": pair["bundle_identifier"],
    "url_scheme": pair["url_scheme"],
    "app_codesign_valid": pair["app_codesign_valid"],
    "shell_sha256": pair["shell_sha256"],
    "daemon_sha256": pair["daemon_sha256"],
    "single_shell_pid": int(shell_pid),
    "daemon_restart": {
        "before_pid": int(old_daemon_pid),
        "after_pid": int(new_daemon_pid),
        "before_generation": first_generation,
        "after_generation": restart_generation,
    },
    "observations": [json.loads((root / name).read_text()) for name in names],
}
(root / "launchservices-result.json").write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
PYRESULT

stop_exact_pid "${SHELL_PID}" "${SHELL_EXE}"
stop_exact_pid "${DAEMON_PID}" "${DAEMON_EXE}"
echo "native-shell macOS LaunchServices smoke passed bundle=${BUNDLE_IDENTIFIER} version=${EXPECTED_VERSION}"
