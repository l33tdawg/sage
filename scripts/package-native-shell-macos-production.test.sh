#!/usr/bin/env bash

set -euo pipefail

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
FIXTURE=$(cd "$(mktemp -d "${TMPDIR:-/tmp}/sage-native-production-package-test.XXXXXX")" && pwd -P)
cleanup() {
  rm -rf -- "${FIXTURE}"
}
trap cleanup EXIT INT TERM

PACKAGE="${FIXTURE}/scripts/package-native-shell-macos-production.sh"
VERIFY="${FIXTURE}/scripts/verify-native-shell-bundle.sh"
PATCH_MINOS="${FIXTURE}/scripts/patch-test-macho-minos.py"
STAGER="${FIXTURE}/scripts/stage-native-shell-daemon.sh"
HDIUTIL_HELPER="${FIXTURE}/scripts/macos-hdiutil.sh"
BASE_CONFIG="${FIXTURE}/desktop/sage-shell/tauri.conf.json"
OVERLAY="${FIXTURE}/desktop/sage-shell/tauri.production.conf.json"
ENTITLEMENTS="${FIXTURE}/desktop/sage-shell/Entitlements.plist"
MOCK_BIN="${FIXTURE}/mock-bin"
COMMAND_LOG="${FIXTURE}/commands.log"
ATTACH_COUNT="${FIXTURE}/attach-attempts.count"
OUTPUT_ROOT="${FIXTURE}/output"
TEMPLATE_DAEMON="${FIXTURE}/template-daemon"
TEMPLATE_SHELL="${FIXTURE}/template-shell"
mkdir -p \
  "${FIXTURE}/scripts" \
  "${FIXTURE}/desktop/sage-shell/ui" \
  "${FIXTURE}/cmd/sage-update-helper" \
  "${MOCK_BIN}"
printf 'module fixture\n\ngo 1.26\n' > "${FIXTURE}/go.mod"

cp "${REPO_ROOT}/scripts/package-native-shell-macos-production.sh" "${PACKAGE}"
cp "${REPO_ROOT}/scripts/verify-native-shell-bundle.sh" "${VERIFY}"
cp "${REPO_ROOT}/scripts/patch-test-macho-minos.py" "${PATCH_MINOS}"
cp "${REPO_ROOT}/scripts/macos-hdiutil.sh" "${HDIUTIL_HELPER}"
cp "${REPO_ROOT}/desktop/sage-shell/tauri.production.conf.json" "${OVERLAY}"
cp "${REPO_ROOT}/desktop/sage-shell/Entitlements.plist" "${ENTITLEMENTS}"
chmod +x "${PACKAGE}" "${VERIFY}"
printf '<!doctype html><title>SAGE</title>\n' > "${FIXTURE}/desktop/sage-shell/ui/index.html"
printf 'body { margin: 0; }\n' > "${FIXTURE}/desktop/sage-shell/ui/recovery.css"
printf 'window.reportRecovery = () => {};\n' > "${FIXTURE}/desktop/sage-shell/ui/recovery.js"
cat > "${FIXTURE}/cmd/sage-update-helper/main.go" <<'GO'
package main
func main() {}
GO
cat > "${BASE_CONFIG}" <<'CONFIG'
{
  "productName": "SAGE Native Preview",
  "version": "12.0.0-rc.1",
  "identifier": "com.sage.native-preview",
  "build": { "frontendDist": "ui" },
  "bundle": {
    "active": true,
    "macOS": { "entitlements": "Entitlements.plist" },
    "resources": ["binaries/*"]
  },
  "plugins": {
    "deep-link": { "desktop": { "schemes": ["sage"] } }
  }
}
CONFIG
cat > "${FIXTURE}/daemon.go" <<'GO'
package main
var version = "dev"
func main() {}
GO
cat > "${FIXTURE}/shell.go" <<'GO'
package main
func main() {}
GO
env CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 \
  GOCACHE="${FIXTURE}/gocache" \
  GOPATH="${FIXTURE}/gopath" \
  go build -ldflags "-X main.version=12.0.0-rc.1" -o "${TEMPLATE_DAEMON}" "${FIXTURE}/daemon.go"
env CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 \
  GOCACHE="${FIXTURE}/gocache" \
  GOPATH="${FIXTURE}/gopath" \
  go build -o "${TEMPLATE_SHELL}" "${FIXTURE}/shell.go"
python3 "${PATCH_MINOS}" "${TEMPLATE_DAEMON}" 26.0
python3 "${PATCH_MINOS}" "${TEMPLATE_SHELL}" 26.0

cat > "${STAGER}" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
test "$#" -eq 1
test -n "${SAGE_DAEMON_VERSION:-}"
test -n "${SAGE_TEST_DAEMON_BIN:-}"
test -n "${SAGE_TEST_COMMAND_LOG:-}"
mkdir -p "$(dirname "$0")/../desktop/sage-shell/binaries"
cp "${SAGE_TEST_DAEMON_BIN}" "$(dirname "$0")/../desktop/sage-shell/binaries/sage-gui"
printf 'stager target=%s version=%s\n' "$1" "${SAGE_DAEMON_VERSION}" >> "${SAGE_TEST_COMMAND_LOG}"
SH
chmod +x "${STAGER}"

cat > "${MOCK_BIN}/cargo" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
test "${1:-}" = tauri
test "${2:-}" = build
printf 'cargo %s\n' "$*" >> "${SAGE_TEST_COMMAND_LOG}"
target=
config=
shift 2
while [ "$#" -gt 0 ]; do
  case "$1" in
    --target) target=$2; shift 2 ;;
    --config) config=$2; shift 2 ;;
    *) shift ;;
  esac
done
test -n "${target}"
test -n "${config}"
app="${PWD}/target/${target}/release/bundle/macos/SAGE.app"
rm -rf -- "${PWD}/target/${target}/release/bundle/macos"
mkdir -p "${app}/Contents/MacOS" "${app}/Contents/Resources/binaries"
cp "${SAGE_TEST_SHELL_BIN}" "${app}/Contents/MacOS/sage-shell"
cp "${PWD}/binaries/sage-gui" "${app}/Contents/Resources/binaries/sage-gui"
python3 - "${SAGE_TEST_BASE_CONFIG}" "${config}" "${app}/Contents/Info.plist" <<'PY'
import json, pathlib, plistlib, sys
base = json.loads(pathlib.Path(sys.argv[1]).read_text())
overlay = json.loads(pathlib.Path(sys.argv[2]).read_text())
def merge(dst, src):
    for key, value in src.items():
        if isinstance(value, dict) and isinstance(dst.get(key), dict):
            merge(dst[key], value)
        else:
            dst[key] = value
merge(base, overlay)
info = {
    "CFBundleExecutable": "sage-shell",
    "CFBundleIdentifier": base["identifier"],
    "CFBundleName": base["productName"],
    "CFBundleVersion": base["version"],
    "CFBundleShortVersionString": base["version"],
    "CFBundlePackageType": "APPL",
    "LSMinimumSystemVersion": base["bundle"]["macOS"]["minimumSystemVersion"],
    "CFBundleURLTypes": [{"CFBundleURLSchemes": base["plugins"]["deep-link"]["desktop"]["schemes"]}],
}
with open(sys.argv[3], "wb") as stream:
    plistlib.dump(info, stream)
PY
SH

cat > "${MOCK_BIN}/codesign" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'codesign %s\n' "$*" >> "${SAGE_TEST_COMMAND_LOG}"
last=
for arg in "$@"; do last=$arg; done
case " $* " in
  *" --sign "*)
    # Real codesigning changes executable bytes. Pre-signing hashes must
    # never be published as the installed binary identities.
    case "${last}" in
      *.app) printf 'fixture-signature' >> "${last}/Contents/MacOS/sage-shell" ;;
      */sage-update-helper|*/sage-gui) printf 'fixture-signature' >> "${last}" ;;
    esac
    ;;
  *" -dv "*)
    case "${last}" in
      */sage-update-helper) identifier=sage-update-helper ;;
      */sage-gui) identifier=sage-gui ;;
      *) identifier=com.sage.brain ;;
    esac
    echo "Identifier=${identifier}"
    echo "TeamIdentifier=2N7GKZ8D8Z"
    if [ "${SAGE_TEST_OMIT_RUNTIME_FLAG:-0}" != "1" ]; then
      echo "CodeDirectory v=20500 size=100 flags=0x10000(runtime) hashes=1+2 location=embedded"
    else
      echo "CodeDirectory v=20500 size=100 flags=0x0(none) hashes=1+2 location=embedded"
    fi
    ;;
  *" -d --entitlements - --xml "*)
    if [ "${SAGE_TEST_DISALLOWED_ENTITLEMENT:-0}" = "1" ]; then
      printf '<?xml version="1.0" encoding="UTF-8"?><plist><dict><key>com.apple.security.get-task-allow</key><true/></dict></plist>\n'
    else
      printf '<?xml version="1.0" encoding="UTF-8"?><plist><dict></dict></plist>\n'
    fi
    ;;
esac
SH

cat > "${MOCK_BIN}/xcrun" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'xcrun %s\n' "$*" >> "${SAGE_TEST_COMMAND_LOG}"
case "${1:-} ${2:-}" in
  "notarytool submit")
    case " $* " in
      *" --wait "*) ;;
      *) echo "notarytool submission omitted --wait" >&2; exit 1 ;;
    esac
    ;;
  "stapler staple"|"stapler validate") ;;
  *) echo "unexpected xcrun invocation: $*" >&2; exit 1 ;;
esac
SH

cat > "${MOCK_BIN}/spctl" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'spctl %s\n' "$*" >> "${SAGE_TEST_COMMAND_LOG}"
test "${1:-}" = --assess
SH

cat > "${MOCK_BIN}/sw_vers" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
case "${1:-}" in
  -productVersion) printf '%s\n' "${SAGE_TEST_HOST_MACOS_VERSION:-27.2.1}" ;;
  -buildVersion) printf '%s\n' "${SAGE_TEST_HOST_MACOS_BUILD:-26B131}" ;;
  *) exit 2 ;;
esac
SH

cat > "${MOCK_BIN}/hdiutil" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'hdiutil %s\n' "$*" >> "${SAGE_TEST_COMMAND_LOG}"
operation=${1:-}
shift || true
case "${operation}" in
  create)
    source=
    previous=
    output=
    for arg in "$@"; do
      if [ "${previous}" = -srcfolder ]; then source=$arg; fi
      previous=$arg
      output=$arg
    done
    test -d "${source}"
    rm -rf -- "${output}.payload"
    /usr/bin/ditto "${source}" "${output}.payload"
    printf 'fixture dmg\n' > "${output}"
    ;;
  attach)
    attach_attempt=0
    if [ -f "${SAGE_TEST_ATTACH_COUNT_FILE:-}" ]; then
      read -r attach_attempt < "${SAGE_TEST_ATTACH_COUNT_FILE}"
    fi
    attach_attempt=$((attach_attempt + 1))
    if [ -n "${SAGE_TEST_ATTACH_COUNT_FILE:-}" ]; then
      printf '%s\n' "${attach_attempt}" > "${SAGE_TEST_ATTACH_COUNT_FILE}"
    fi
    if [ "${attach_attempt}" -le "${SAGE_TEST_TRANSIENT_ATTACH_FAILURES:-0}" ]; then
      printf 'hdiutil: attach failed - Resource temporarily unavailable\n' >&2
      exit 1
    fi
    mount=
    dmg=
    previous=
    for arg in "$@"; do
      if [ "${previous}" = -mountpoint ]; then mount=$arg; fi
      case "${arg}" in
        *.dmg) dmg=$arg ;;
      esac
      previous=$arg
    done
    test -d "${mount}"
    test -d "${dmg}.payload"
    if [ -e "${SAGE_TEST_ATTACH_COUNT_FILE}.mounted" ]; then
      echo 'hdiutil: attach failed - Resource busy' >&2
      exit 1
    fi
    printf '%s\n' "${mount}" > "${SAGE_TEST_ATTACH_COUNT_FILE}.mounted"
    /usr/bin/ditto "${dmg}.payload" "${mount}"
    if [ "${SAGE_TEST_CORRUPT_ATTACH:-0}" = 1 ]; then
      printf 'corrupt' >> "${mount}/SAGE.app/Contents/Info.plist"
    fi
    ;;
  detach)
    test "$(cat "${SAGE_TEST_ATTACH_COUNT_FILE}.mounted")" = "$1"
    rm "${SAGE_TEST_ATTACH_COUNT_FILE}.mounted"
    ;;
  *) echo "unexpected hdiutil invocation: ${operation}" >&2; exit 1 ;;
esac
SH
chmod +x "${MOCK_BIN}"/*

run_package() {
  local target=$1 daemon=$2 shell=$3
  env \
    PATH="${MOCK_BIN}:${PATH}" \
    SIGN_IDENTITY="Developer ID Application: SAGE Test (2N7GKZ8D8Z)" \
    APPLE_TEAM_ID=2N7GKZ8D8Z \
    APPLE_ID=test@example.invalid \
    APPLE_PASSWORD=test-password \
    SAGE_OUTPUT_ROOT="${OUTPUT_ROOT}" \
    GOCACHE="${FIXTURE}/gocache" \
    GOPATH="${FIXTURE}/gopath" \
    SAGE_TEST_DAEMON_BIN="${daemon}" \
    SAGE_TEST_SHELL_BIN="${shell}" \
    SAGE_TEST_BASE_CONFIG="${BASE_CONFIG}" \
    SAGE_TEST_COMMAND_LOG="${COMMAND_LOG}" \
    SAGE_TEST_HOST_MACOS_VERSION="${SAGE_TEST_HOST_MACOS_VERSION:-27.2.1}" \
    SAGE_TEST_HOST_MACOS_BUILD="${SAGE_TEST_HOST_MACOS_BUILD:-26B131}" \
    SAGE_TEST_ATTACH_COUNT_FILE="${ATTACH_COUNT}" \
    SAGE_TEST_TRANSIENT_ATTACH_FAILURES="${SAGE_TEST_TRANSIENT_ATTACH_FAILURES:-0}" \
    SAGE_HDIUTIL_ATTACH_RETRY_SECONDS="${SAGE_HDIUTIL_ATTACH_RETRY_SECONDS:-0}" \
    SAGE_TEST_CORRUPT_ATTACH="${SAGE_TEST_CORRUPT_ATTACH:-0}" \
    "${PACKAGE}" "${target}"
}

if env PATH="${MOCK_BIN}:${PATH}" APPLE_TEAM_ID=WRONG \
  SIGN_IDENTITY="Developer ID Application: SAGE Test (2N7GKZ8D8Z)" \
  APPLE_ID=test@example.invalid APPLE_PASSWORD=test-password \
  "${PACKAGE}" aarch64-apple-darwin >"${FIXTURE}/rejected.out" 2>&1; then
  echo "production packager accepted a wrong Apple team" >&2
  exit 1
fi
grep -Fq 'APPLE_TEAM_ID must be 2N7GKZ8D8Z' "${FIXTURE}/rejected.out"

if SAGE_TEST_HOST_MACOS_VERSION=15.8.3 \
  run_package aarch64-apple-darwin "${TEMPLATE_DAEMON}" "${TEMPLATE_SHELL}" \
  >"${FIXTURE}/old-host.stdout" 2>"${FIXTURE}/old-host.stderr"; then
  echo "production packager accepted a host below macOS 26" >&2
  exit 1
fi
grep -Fq 'v12 production macOS packaging requires macOS 26 or later' \
  "${FIXTURE}/old-host.stderr"

printf 'unexpected\n' > "${FIXTURE}/desktop/sage-shell/ui/extra.txt"
if run_package aarch64-apple-darwin "${TEMPLATE_DAEMON}" "${TEMPLATE_SHELL}" \
  >"${FIXTURE}/unexpected-ui.stdout" 2>"${FIXTURE}/unexpected-ui.stderr"; then
  echo "production packager accepted an unexpected shell UI asset" >&2
  exit 1
fi
grep -Fq 'shell recovery UI inventory mismatch' "${FIXTURE}/unexpected-ui.stderr"
rm -f -- "${FIXTURE}/desktop/sage-shell/ui/extra.txt"

rm -f -- "${ATTACH_COUNT}" "${COMMAND_LOG}"
SAGE_TEST_TRANSIENT_ATTACH_FAILURES=1 \
  run_package aarch64-apple-darwin "${TEMPLATE_DAEMON}" "${TEMPLATE_SHELL}" \
  >"${FIXTURE}/retry.stdout" 2>"${FIXTURE}/retry.stderr"
test "$(grep -Ec '^hdiutil attach ' "${COMMAND_LOG}")" = 3
grep -Fq 'hit transient macOS resource contention; retrying in 0s' "${FIXTURE}/retry.stderr"

OUTPUT="${OUTPUT_ROOT}/v12.0.0-rc.1/arm64"
DMG_NAME=SAGE-v12.0.0-rc.1-macOS-arm64.dmg
test -s "${OUTPUT}/${DMG_NAME}"
test -s "${OUTPUT}/${DMG_NAME}.sha256"
test -s "${OUTPUT}/production-evidence.json"
test -s "${OUTPUT}/release-pair-app.json"
test -s "${OUTPUT}/release-pair-dmg.json"
(
  cd "${OUTPUT}"
  shasum -a 256 -c "${DMG_NAME}.sha256"
)

python3 - "${OUTPUT}" "${DMG_NAME}" "${FIXTURE}/desktop/sage-shell/ui" <<'PY'
import hashlib, json, pathlib, sys
out = pathlib.Path(sys.argv[1])
dmg_name = sys.argv[2]
ui = pathlib.Path(sys.argv[3])
evidence = json.loads((out / "production-evidence.json").read_text())
assert evidence["schema"] == "dev.sage.native-shell.macos-production/v1"
assert evidence["target"] == "aarch64-apple-darwin"
assert evidence["architecture"] == "arm64"
assert evidence["version"] == "12.0.0-rc.1"
assert evidence["bundle_identifier"] == "com.sage.brain"
assert evidence["minimum_macos"] == "26.0"
assert evidence["team_id"] == "2N7GKZ8D8Z"
assert evidence["shell_artifact"]["package_path"] == dmg_name
assert evidence["bundled_daemon"]["identifier"] == "sage-gui"
assert evidence["update_helper"]["identifier"] == "sage-update-helper"
assert evidence["shell_ui_sha256"] == {
    path.name: hashlib.sha256(path.read_bytes()).hexdigest()
    for path in sorted(ui.iterdir())
}
assert len(evidence["shell_artifact"]["sha256"]) == 64
assert all(evidence["verified"].values())
assert evidence["verified"]["writable_copy"] is True
for name in ("release-pair-app.json", "release-pair-dmg.json"):
    pair = json.loads((out / name).read_text())
    assert pair["schema"] == "dev.sage.native-shell.release-pair/v1"
    signed = "shell_executable" if name == "release-pair-app.json" else "shell_artifact"
    assert pair["shell_artifact"]["sha256"] == evidence[signed]["sha256"]
    assert pair["bundled_daemon"]["sha256"] == evidence["bundled_daemon"]["sha256"]
    assert pair["update_helper"]["sha256"] == evidence["update_helper"]["sha256"]
PY

grep -F 'cargo tauri build --ci --no-sign' "${COMMAND_LOG}" >/dev/null
grep -F -- '-- --locked' "${COMMAND_LOG}" >/dev/null
grep -F -- "--config ${OVERLAY}" "${COMMAND_LOG}" >/dev/null
grep -F -- '--identifier sage-gui --sign Developer ID Application: SAGE Test (2N7GKZ8D8Z)' "${COMMAND_LOG}" >/dev/null
grep -F -- '--identifier sage-update-helper --sign Developer ID Application: SAGE Test (2N7GKZ8D8Z)' "${COMMAND_LOG}" >/dev/null
grep -F -- '--identifier com.sage.brain --entitlements' "${COMMAND_LOG}" >/dev/null
grep -F 'xcrun notarytool submit' "${COMMAND_LOG}" >/dev/null
grep -F 'xcrun stapler staple' "${COMMAND_LOG}" >/dev/null
grep -F 'xcrun stapler validate' "${COMMAND_LOG}" >/dev/null
grep -F 'spctl --assess --type execute' "${COMMAND_LOG}" >/dev/null

OLD_FLOOR_SHELL="${FIXTURE}/template-shell-old-macos"
cp "${TEMPLATE_SHELL}" "${OLD_FLOOR_SHELL}"
python3 "${PATCH_MINOS}" "${OLD_FLOOR_SHELL}" 25.0
if run_package aarch64-apple-darwin "${TEMPLATE_DAEMON}" "${OLD_FLOOR_SHELL}" \
  >"${FIXTURE}/old-floor.stdout" 2>"${FIXTURE}/old-floor.stderr"; then
  echo "production packager accepted an executable below the macOS 26 floor" >&2
  exit 1
fi
grep -Fq 'sage-shell executable minimum macOS' "${FIXTURE}/old-floor.stderr"

if SAGE_TEST_CORRUPT_ATTACH=1 run_package aarch64-apple-darwin "${TEMPLATE_DAEMON}" "${TEMPLATE_SHELL}" \
  >"${FIXTURE}/corrupt-dmg.stdout" 2>"${FIXTURE}/corrupt-dmg.stderr"; then
  echo "production packager accepted a DMG whose mounted app drifted" >&2
  exit 1
fi
grep -Fq 'DMG contents differ from the signed app' "${FIXTURE}/corrupt-dmg.stderr"

if run_package x86_64-apple-darwin "${TEMPLATE_DAEMON}" "${TEMPLATE_SHELL}" \
  >"${FIXTURE}/x86.stdout" 2>"${FIXTURE}/x86.stderr"; then
  echo "v12 production packager accepted Intel x86_64" >&2
  exit 1
fi
grep -Fq 'usage: ' "${FIXTURE}/x86.stderr"
test ! -e "${OUTPUT_ROOT}/v12.0.0-rc.1/x86_64"

if SAGE_TEST_OMIT_RUNTIME_FLAG=1 run_package aarch64-apple-darwin "${TEMPLATE_DAEMON}" "${TEMPLATE_SHELL}" \
  >"${FIXTURE}/no-runtime.stdout" 2>"${FIXTURE}/no-runtime.stderr"; then
  echo "production packager accepted a binary without Hardened Runtime" >&2
  exit 1
fi
grep -Fq 'Hardened Runtime flag missing' "${FIXTURE}/no-runtime.stderr"

if SAGE_TEST_DISALLOWED_ENTITLEMENT=1 run_package aarch64-apple-darwin "${TEMPLATE_DAEMON}" "${TEMPLATE_SHELL}" \
  >"${FIXTURE}/bad-entitlement.stdout" 2>"${FIXTURE}/bad-entitlement.stderr"; then
  echo "production packager accepted a disallowed entitlement" >&2
  exit 1
fi
grep -Fq 'disallowed debug or code-signing relaxation entitlement' "${FIXTURE}/bad-entitlement.stderr"

echo "native-shell production macOS packaging tests passed"
