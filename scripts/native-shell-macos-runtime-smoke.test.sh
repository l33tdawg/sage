#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
HARNESS="${ROOT}/scripts/native-shell-macos-runtime-smoke.sh"
STATUS="${ROOT}/scripts/native_shell_macos_status.py"
bash -n "${HARNESS}"

for required in \
  'macos-hdiutil.sh' \
  'native-shell-macos-host.sh' \
  'native_shell_require_supported_host_macos' \
  'HOST_MACOS_VERSION=$(sw_vers -productVersion)' \
  'HOST_MACOS_BUILD=$(sw_vers -buildVersion)' \
  'sage_hdiutil_attach' \
  'hdiutil detach' \
  'LOCAL_PEERPID' \
  'ditto' \
  'SAGE_CMT_RPC_ADDR=' \
  'SAGE_CMT_P2P_ADDR=' \
  'SSCP status schema is not exact' \
  'SSCP daemon is not renderable' \
  'SSCP startup proof is missing or malformed' \
  'SSCP peer pid is not derivable' \
  'shell-control.sock' \
  "stat -f '%A'" \
  'instance_generation' \
  'require_relaunch_exit' \
  'require_socket_gone' \
  'SAGE_TLS_ADDR=' \
  'stop_exact_pid' \
  'discover_daemon_pid' \
  'refusing to signal pid' \
  'preserve.sentinel' \
  'Contents/Resources/binaries/sage-gui' \
  'Contents/MacOS/sage-shell' \
  'explorer-ax-install.log' \
  'explorer-ax-reinstall.log' \
  'record_runtime_status first-install' \
  'record_runtime_status staged' \
  'record_runtime_status reinstall' \
  'runtime-result.json' \
  'dev.sage.native-shell.macos-runtime-result/v1' \
  '"os_version": os_version' \
  '"os_build": os_build' \
  'served SSCP from an unexpected daemon' \
  'STAGED_GENERATION' \
  'REINSTALLED_GENERATION' \
  'BRIDGE_VERSION=$(plutil -extract CFBundleShortVersionString raw' \
  'query_status "${BRIDGE_VERSION}"' \
  'bridge_launch_paths' \
  'Contents/MacOS/sage-tray' \
  'Contents/MacOS/sage-gui' \
  'neither a v12 native-shell layout nor the v11 tray/daemon layout'; do
  grep -Fq "${required}" "${HARNESS}" "${STATUS}"
done

if grep -Fq 'query_status 11.26.1' "${HARNESS}"; then
  echo 'macOS runtime harness hardcodes the prior bridge version' >&2
  exit 1
fi

if grep -Fq 'list_matches "${app}/Contents/MacOS" -maxdepth 1 -type f' "${HARNESS}"; then
  echo 'macOS runtime harness treats every MacOS file as the shell executable' >&2
  exit 1
fi

# Containment: the harness must never reach for a process by name, and must not
# fall back to the Linux-only /proc environment scan.
if grep -Eq 'pkill|killall|-o comm=[[:space:]]*\|[[:space:]]*grep|/proc/' "${HARNESS}"; then
  echo 'macOS runtime harness contains broad process-name cleanup' >&2
  exit 1
fi

# bash 3.2 is the system bash on an Apple runner; these builtins are not there.
if grep -Eq '(^|[^[:alnum:]_])(mapfile|readarray)([^[:alnum:]_]|$)' "${HARNESS}"; then
  echo 'macOS runtime harness uses bash 4 builtins unavailable on the system bash' >&2
  exit 1
fi

# The isolated install root must never be the real /Applications.
if grep -Eq 'INSTALL_ROOT=["'"'"']?/Applications' "${HARNESS}"; then
  echo 'macOS runtime harness installs into the shared /Applications root' >&2
  exit 1
fi

# Regression: mktemp reports the unresolved /var path while the kernel reports
# exec'd binaries under /private/var, so an uncanonicalized smoke root makes the
# daemon-identity comparison fail on every run.
if ! grep -Eq 'SMOKE_ROOT=\$\(cd "\$\(mktemp -d.*\)" && pwd -P\)' "${HARNESS}"; then
  echo 'macOS runtime harness does not canonicalize its smoke root' >&2
  exit 1
fi

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-macos-fixture.XXXXXX")
trap 'rm -rf "${fixture}"' EXIT INT TERM

# Exercise the real launch barrier and status writer without a GUI, system AX
# access, or a live PID. Only the observer and launch side effects are stubs.
cat > "${fixture}/observer" <<'SH'
#!/bin/sh
set -eu
test "$2" = --first-install
test ! -e "${SMOKE_ROOT}/launched"
test "${mode}" != denied || exit 2
if [ "${mode}" = lost ]; then
  exec 0<&-
  echo 'ready 9007199254740995'
  exit 1
fi
printf 'ready 9007199254740995\n'
read -r request
test "${request}" = "watch 321"
test -e "${SMOKE_ROOT}/launched"
case "${mode}" in
  skipped) echo 'dashboard 9007199354740995'; exit 0 ;;
  reversed) echo 'starting 9007199254740994'; exit 0 ;;
esac
echo 'starting 9007199354740995'
test "${mode}" != failed
SH
chmod +x "${fixture}/observer"
sed -n '/^read_first_event() {/,/^}/p; /^launch_first_install() {/,/^}/p; /^record_runtime_status() {/,/^}/p; /^cleanup() {/,/^}/p' \
  "${HARNESS}" > "${fixture}/launch.sh"
cat >> "${fixture}/launch.sh" <<'SH'
set -euo pipefail
SCRIPT_DIR=$1
export mode=$2 SMOKE_ROOT=$1/$2
DIAGNOSTICS=$SMOKE_ROOT
INSTALLED_EXECUTABLE="${SMOKE_ROOT}/Test App.app/Contents/MacOS/sage-shell"
daemon="${SMOKE_ROOT}/Test App.app/Contents/Resources/binaries/sage-gui"
mkdir -p "$(dirname "${daemon}")"
echo fixture > "${daemon}"
DAEMON_HASH=$(shasum -a 256 "${daemon}" | cut -d ' ' -f1)
SAGE_CHECK_INSTALLED_RECOVERY=1
if [ "${mode}" = default ]; then unset SAGE_CHECK_INSTALLED_RECOVERY; fi
python3() {
  if [ "$1" = -c ]; then command python3 "$@"; return; fi
  if [ "$3" = --abort-first-install ]; then
    [ "$4" = "${INSTALLED_EXECUTABLE}" ] && [ "$5" = "${LAUNCHED_PID:-0}" ] &&
      [ "$6" = "${FIRST_AX_PID:-0}" ] && touch "${SMOKE_ROOT}/aborted"
    return
  fi
  test "$3" = --preflight
  test "$4" = "${INSTALLED_EXECUTABLE}"
  touch "${SMOKE_ROOT}/preflight"
}
swiftc() { cp "${SCRIPT_DIR}/observer" "$3"; }
launch_shell() {
  test "$1" = "${INSTALLED_EXECUTABLE}"
  if [ "${mode}" != default ]; then test -f "${SMOKE_ROOT}/preflight"; fi
  mkdir "${SMOKE_ROOT}/launched"
  LAUNCHED_PID=321
  if [ "${mode}" = interrupt ]; then builtin kill -TERM "$$"; fi
}
process_path() { echo "${daemon}"; }
ps() { if [ "${mode}" = wrongowner ]; then echo 322; else echo 321; fi; }
discover_daemon_pid() { touch "${SMOKE_ROOT}/socket-lookup"; }
detach_dmg() { :; }
sleep() { :; }
kill() { exit 99; }
FIRST_INSTALL_PENDING=0
FIRST_AX_PID=""
TRACKED_PIDS=""
trap 'cleanup $?' EXIT
trap 'exit 130' TERM
launch_first_install
INSTALLED_SHELL_PID=$LAUNCHED_PID
record_runtime_status first-install "${SMOKE_ROOT}/Test App.app" 123 \
  <<< '{"daemon_pid":123,"status":{"instance_generation":"A"}}'
FIRST_INSTALL_PENDING=0
SH
for mode in default ok denied lost skipped failed interrupt reversed wrongowner; do
  result=0
  bash "${fixture}/launch.sh" "${fixture}" "${mode}" >"${fixture}/${mode}.log" 2>&1 || result=$?
  case "${mode}" in
    default|ok) test "${result}" = 0 || { cat "${fixture}/${mode}.log" >&2; exit 1; } ;;
    *)
      test "${result}" != 0 || { echo "accepted ${mode} AX evidence" >&2; exit 1; }
      test -f "${fixture}/${mode}/aborted" || { cat "${fixture}/${mode}.log" >&2; exit 1; }
      test ! -e "${fixture}/${mode}/socket-lookup"
      ;;
  esac
done
test ! -e "${fixture}/default/recovery-ax"
test ! -e "${fixture}/denied/launched"
python3 - "${fixture}" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
assert "first_launch" not in json.loads((root / "default/first-install.json").read_text())
assert json.loads((root / "ok/first-install.json").read_text())["first_launch"] == dict(
    generation="A", launch_ns=9007199254740995, starting_ns=9007199354740995)
PY

# An identical binary in a different app is not proof of the staged launch.
(
  eval "$(sed -n '/^record_runtime_status() {/,/^}/p' "${HARNESS}")"
  DIAGNOSTICS=$fixture
  app="${fixture}/staged bundle/SAGE.app"
  daemon="${app}/Contents/Resources/binaries/sage-gui"
  mkdir -p "$(dirname "${daemon}")"
  printf 'fixture daemon\n' > "${daemon}"
  DAEMON_HASH=$(shasum -a 256 "${daemon}" | cut -d ' ' -f1)
  raw='{"daemon_pid":123,"status":{"daemon_version":"12.0.0","state":"ready"}}'
  process_path() { printf '%s\n' "${daemon}"; }
  if record_runtime_status staged "${fixture}/other/SAGE.app" 123 <<< "${raw}" 2>/dev/null; then
    echo "staged daemon accepted from a different app" >&2
    exit 1
  fi
  if record_runtime_status staged "${app}" 124 <<< "${raw}" 2>/dev/null; then
    echo "daemon PID differs from the socket peer" >&2
    exit 1
  fi
  record_runtime_status staged "${app}" 123 <<< "${raw}"
  python3 - "${fixture}/staged.json" "${DAEMON_HASH}" <<'PY'
import json, sys
with open(sys.argv[1]) as stream:
    assert json.load(stream) == {
        "daemon_pid": 123,
        "status": {"daemon_version": "12.0.0", "state": "ready"},
        "daemon_sha256": sys.argv[2],
        "daemon_package_path": "SAGE.app/Contents/Resources/binaries/sage-gui",
    }
PY
  printf 'changed\n' >> "${daemon}"
  if record_runtime_status staged "${app}" 123 <<< "${raw}" 2>/dev/null; then
    echo "staged daemon accepted after a binary change" >&2
    exit 1
  fi
)

# A failing probe still reports all of its observations. Recording the tested
# pair must neither lose those timings nor turn the failing exit into success.
(
  eval "$(sed -n '/^record_warm_focus() {/,/^}/p' "${HARNESS}")"
  SCRIPT_DIR="${ROOT}/scripts"
  SMOKE_ROOT=$fixture
  DIAGNOSTICS=$fixture
  INSTALLED_SHELL_PID=123
  INSTALLED_EXECUTABLE=/fixture/sage-shell
  EXPECTED_VERSION=12.0.0-beta.4
  SHELL_HASH=$(printf '%064d' 1)
  DAEMON_HASH=$(printf '%064d' 2)
  DMG_HASH=$(printf '%064d' 4)
  FIRST_GENERATION=$(printf '%042dA' 3)
  with_shell_env() {
    printf '%s\n' '{"background":{"samples_ms":[45.5]},"minimized":{"samples_ms":[597.374]},"direct_restore_ms":[542.92]}'
    return 1
  }
  if record_warm_focus; then
    echo "failed warm-focus probe was accepted" >&2
    exit 1
  fi
  python3 - "${fixture}/warm-focus.json" <<'PY'
import json, sys
with open(sys.argv[1]) as stream:
    assert json.load(stream) == {
        "schema": "dev.sage.native-shell.macos-warm-focus/v1",
        "version": "12.0.0-beta.4",
        "shell_sha256": "1".zfill(64),
        "daemon_sha256": "2".zfill(64),
        "dmg_sha256": "4".zfill(64),
        "run_id": "3".zfill(42) + "A",
        "background": {"samples_ms": [45.5]},
        "minimized": {"samples_ms": [597.374]},
        "direct_restore_ms": [542.92],
    }
PY

  # Only the completed, attested budget miss may reach the recovery step.
  # Use the real evaluator and final exit guard but no Mac application or AX.
  python3 - "${fixture}" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
series = dict(samples_ms=[50] * 20, exit_ms=[70] * 20)
def write(name, minimized):
    (root / name).write_text(json.dumps(dict(background=series, minimized=minimized,
                                             direct_restore_ms=[550] * 20)))
case = dict(samples_ms=[500] * 19 + [600], exit_ms=[80] * 20, unminimized_ms=[490] * 20)
write("limit", case)
case["samples_ms"][18] = 500.001
write("miss", case)
write("short", dict(case, exit_ms=[80] * 19))
write("invalid", dict(case, unminimized_ms=[510] * 20))
PY
  guard=$(sed -n '/^if \[ "${BUDGET_STATUS}" -ne 0 \]; then$/,/^fi$/p' "${HARNESS}")
  with_shell_env() { cat "${fixture}/${series}"; return "${probe_exit}"; }
  check_focus() {
    local series=$1 probe_exit=$2 SAGE_CHECK_INSTALLED_RECOVERY=$3
    local expected_exit=$4 observed=$5 actual=0
    local DIAGNOSTICS="${fixture}/case-$1-$2-$3-${6:-ok}"
    mkdir "${DIAGNOSTICS}"
    if [ "${6:-}" = unwritable ]; then
      mkdir "${DIAGNOSTICS}/warm-focus.json"
    fi
    (
      BUDGET_STATUS=0
      record_warm_focus || exit $?
      if [ "${SAGE_CHECK_INSTALLED_RECOVERY}" = 1 ]; then
        touch "${DIAGNOSTICS}/recovery"
      fi
      eval "${guard}"
      touch "${DIAGNOSTICS}/runtime-result.json"
    ) 2>"${DIAGNOSTICS}/stderr" || actual=$?
    test "${actual}" -eq "${expected_exit}"
    if [ "${observed}" = recovery ]; then
      test -f "${DIAGNOSTICS}/recovery"
      test -s "${DIAGNOSTICS}/warm-focus.json"
    else
      test ! -e "${DIAGNOSTICS}/recovery"
    fi
    if [ "${actual}" -ne 0 ]; then
      test ! -e "${DIAGNOSTICS}/runtime-result.json"
    else
      test -f "${DIAGNOSTICS}/runtime-result.json"
    fi
  }
  check_focus limit   0 1  0 recovery
  check_focus miss   42 1 42 recovery
  check_focus miss   42 0 42 abort
  check_focus miss    1 1  1 abort
  check_focus miss    0 1  1 abort
  check_focus limit  42 1  1 abort
  check_focus short  42 1  1 abort
  check_focus invalid 42 1 1 abort
  check_focus miss   42 1  1 abort unwritable
)

mkdir -p "${fixture}/SAGE.app/Contents/MacOS"
printf '#!/bin/sh\nexit 0\n' > "${fixture}/SAGE.app/Contents/MacOS/sage-shell"
printf '#!/bin/sh\nexit 0\n' > "${fixture}/SAGE.app/Contents/MacOS/sage-update-helper"
chmod +x "${fixture}/SAGE.app/Contents/MacOS/sage-shell" "${fixture}/SAGE.app/Contents/MacOS/sage-update-helper"
eval "$(sed -n '/^app_executable() {/,/^}/p' "${HARNESS}")"
eval "$(sed -n '/^bridge_launch_paths() {/,/^}/p' "${HARNESS}")"
test "$(app_executable "${fixture}/SAGE.app")" = "${fixture}/SAGE.app/Contents/MacOS/sage-shell"
mkdir -p "${fixture}/Legacy.app/Contents/MacOS"
printf '#!/bin/sh\nexit 0\n' > "${fixture}/Legacy.app/Contents/MacOS/sage-tray"
printf '#!/bin/sh\nexit 0\n' > "${fixture}/Legacy.app/Contents/MacOS/sage-gui"
chmod +x "${fixture}/Legacy.app/Contents/MacOS/sage-tray" "${fixture}/Legacy.app/Contents/MacOS/sage-gui"
test "$(bridge_launch_paths "${fixture}/Legacy.app")" = "$(printf '%s\n%s' \
  "${fixture}/Legacy.app/Contents/MacOS/sage-gui" \
  "${fixture}/Legacy.app/Contents/MacOS/sage-gui")"

if "${HARNESS}" "${fixture}" 11.11.0-contract >"${fixture}/stdout" 2>"${fixture}/stderr"; then
  echo "runtime harness unexpectedly accepted an empty bundle" >&2
  exit 1
fi
if [ "$(uname -s)" = "Darwin" ]; then
  grep -Fq 'expected exactly one DMG package' "${fixture}/stderr"
else
  grep -Fq 'requires macOS' "${fixture}/stderr"
fi

echo "native-shell macOS runtime harness contract tests passed"
