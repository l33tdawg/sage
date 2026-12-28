#!/usr/bin/env bash

set -euo pipefail

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
FIXTURE_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-bundle-test.XXXXXX")
cleanup() {
  rm -rf -- "${FIXTURE_ROOT}"
}
trap cleanup EXIT INT TERM

APP_PATH=${FIXTURE_ROOT}/bundle/macos/SAGE.app
DAEMON_PATH=${APP_PATH}/Contents/Resources/binaries/sage-gui
SHELL_PATH=${APP_PATH}/Contents/MacOS/sage-shell
HELPER_PATH=${APP_PATH}/Contents/MacOS/sage-update-helper
EVIDENCE_PATH=${FIXTURE_ROOT}/bundle/native-shell-pair.json
CONFIG=${FIXTURE_ROOT}/desktop/sage-shell/tauri.conf.json
PRODUCTION_OVERLAY=${FIXTURE_ROOT}/desktop/sage-shell/tauri.production.conf.json
VERIFY=${FIXTURE_ROOT}/scripts/verify-native-shell-bundle.sh
PATCH_MINOS=${FIXTURE_ROOT}/scripts/patch-test-macho-minos.py
HDIUTIL_HELPER=${FIXTURE_ROOT}/scripts/macos-hdiutil.sh
mkdir -p "$(dirname "${DAEMON_PATH}")" "$(dirname "${SHELL_PATH}")" "$(dirname "${CONFIG}")" "$(dirname "${VERIFY}")"
cp "${REPO_ROOT}/scripts/verify-native-shell-bundle.sh" "${VERIFY}"
cp "${REPO_ROOT}/scripts/patch-test-macho-minos.py" "${PATCH_MINOS}"
cp "${REPO_ROOT}/scripts/macos-hdiutil.sh" "${HDIUTIL_HELPER}"
cat > "${CONFIG}" <<'CONFIG'
{"version":"12.0.0-rc.1","productName":"SAGE","identifier":"com.sage.fixture","bundle":{"macOS":{"minimumSystemVersion":"26.0"}},"plugins":{"deep-link":{"desktop":{"schemes":["fixture"]}}}}
CONFIG
cat > "${PRODUCTION_OVERLAY}" <<'CONFIG'
{"productName":"SAGE","identifier":"com.sage.brain","bundle":{"macOS":{"minimumSystemVersion":"26.0"}},"plugins":{"deep-link":{"desktop":{"schemes":["sage"]}}}}
CONFIG
plist() {
  python3 - "${APP_PATH}/Contents/Info.plist" "${1:-com.sage.fixture}" "${2:-12.0.0-rc.1}" "${3:-fixture}" "${4:-26.0}" <<'PYMAC'
import plistlib, sys
identifier, version, scheme, minimum = sys.argv[2:]
with open(sys.argv[1], 'wb') as output:
    data = dict(CFBundleExecutable='sage-shell', CFBundleIdentifier=identifier,
        CFBundleName='SAGE', CFBundleVersion=version, CFBundleShortVersionString=version,
        CFBundlePackageType='APPL', CFBundleURLTypes=[dict(CFBundleURLSchemes=[scheme])])
    if minimum:
        data['LSMinimumSystemVersion'] = minimum
    plistlib.dump(data, output)
PYMAC
}
printf '%s\n' 'package main' 'var version string' 'func main(){println(version)}' > "${FIXTURE_ROOT}/fixture.go"
build() {
  env CGO_ENABLED=0 GOOS=darwin GOARCH="$1" go build -ldflags "-X main.version=$2" -o "$3" "${FIXTURE_ROOT}/fixture.go"
  python3 "${PATCH_MINOS}" "$3" "${4:-26.0}"
}
verify() {
  "${VERIFY}" "$1-apple-darwin" "${FIXTURE_ROOT}/bundle" 12.0.0-rc.1 "${EVIDENCE_PATH}"
}
verify_production() {
  SAGE_NATIVE_SHELL_CONFIG_OVERLAY="${PRODUCTION_OVERLAY}" \
    SAGE_REQUIRE_NATIVE_UPDATE_HELPER=1 \
    "${VERIFY}" "${1:-aarch64}-apple-darwin" "${FIXTURE_ROOT}/bundle" 12.0.0-rc.1 "${EVIDENCE_PATH}"
}
reject() {
  if verify aarch64 > "${FIXTURE_ROOT}/error" 2>&1; then
    echo "accepted mismatch: $1" >&2
    exit 1
  fi
  if ! grep -F "$1" "${FIXTURE_ROOT}/error" >/dev/null; then
    cat "${FIXTURE_ROOT}/error" >&2
    exit 1
  fi
}
reject_production() {
  if verify_production aarch64 > "${FIXTURE_ROOT}/error" 2>&1; then
    echo "accepted production mismatch: $1" >&2
    exit 1
  fi
  if ! grep -F "$1" "${FIXTURE_ROOT}/error" >/dev/null; then
    cat "${FIXTURE_ROOT}/error" >&2
    exit 1
  fi
}
reject_production_leaf_floor() {
  local fixture=$1 name=$2
  for version in 25.0 27.0; do
    python3 "${PATCH_MINOS}" "${fixture}" "${version}"
    if verify_production aarch64 > "${FIXTURE_ROOT}/error" 2>&1; then
      echo "accepted ${name} minos ${version} for v12" >&2
      exit 1
    fi
    if ! grep -F "${name} executable minimum macOS" "${FIXTURE_ROOT}/error" >/dev/null; then
      cat "${FIXTURE_ROOT}/error" >&2
      exit 1
    fi
  done
  python3 "${PATCH_MINOS}" "${fixture}" 26.0
}

plist
build arm64 12.0.0-rc.1 "${DAEMON_PATH}"
cp "${DAEMON_PATH}" "${SHELL_PATH}"
verify aarch64
grep -F '"schema": "dev.sage.native-shell.release-pair/v1"' "${EVIDENCE_PATH}" >/dev/null
grep -F '"build_version": "12.0.0-rc.1"' "${EVIDENCE_PATH}" >/dev/null
grep -F '"kind": "app-executable"' "${EVIDENCE_PATH}" >/dev/null
grep -F '"path": "macos/SAGE.app/Contents/MacOS/sage-shell"' "${EVIDENCE_PATH}" >/dev/null
grep -F '"package_path": "SAGE.app/Contents/Resources/binaries/sage-gui"' "${EVIDENCE_PATH}" >/dev/null
grep -E '"sha256": "[0-9a-f]{64}"' "${EVIDENCE_PATH}" >/dev/null

# Trimmed Go builds omit -ldflags from go version -m. A matching explicit
# marker is required; the app's Info.plist is not proof of the daemon version.
build_trimmed() {
  env CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -trimpath \
    -tags "$1" -ldflags "-X main.version=$2" -o "${DAEMON_PATH}" "${FIXTURE_ROOT}/fixture.go"
  python3 "${PATCH_MINOS}" "${DAEMON_PATH}" 26.0
}
build_trimmed sage_version_12.0.0_dash_rc.1 12.0.0-rc.1
verify aarch64
build_trimmed sage_version_12.0.0_dash_rc.10 12.0.0-rc.10
reject 'daemon metadata version mismatch'
build_trimmed unrelated 12.0.0-rc.1
reject 'daemon metadata version mismatch'

# A real prerelease containing "t" catches the BSD sed bracket-expression
# difference on macOS. Verify the full version, not just its prefix.
sed 's/12\.0\.0-rc\.1/12.0.0-beta.1/' "${CONFIG}" > "${CONFIG}.beta"
mv "${CONFIG}" "${CONFIG}.rc"
mv "${CONFIG}.beta" "${CONFIG}"
plist com.sage.fixture 12.0.0-beta.1
build arm64 12.0.0-beta.1 "${DAEMON_PATH}"
"${VERIFY}" aarch64-apple-darwin "${FIXTURE_ROOT}/bundle" 12.0.0-beta.1 "${EVIDENCE_PATH}"
grep -F '"build_version": "12.0.0-beta.1"' "${EVIDENCE_PATH}" >/dev/null
mv "${CONFIG}.rc" "${CONFIG}"
build arm64 12.0.0-rc.1 "${DAEMON_PATH}"

plist com.sage.other
reject CFBundleIdentifier
plist com.sage.fixture 12.0.0
reject CFBundleShortVersionString
plist com.sage.fixture 12.0.0-rc.1 other
reject 'URL schemes'
plist
build arm64 12.0.0 "${DAEMON_PATH}"
reject 'daemon metadata version mismatch'
build amd64 12.0.0-rc.1 "${DAEMON_PATH}"
reject 'sage-gui executable architecture'
cp "${DAEMON_PATH}" "${SHELL_PATH}"
reject 'sage-shell executable architecture'
verify x86_64
grep -F '"target": "x86_64-apple-darwin"' "${EVIDENCE_PATH}" >/dev/null

build arm64 12.0.0-rc.1 "${DAEMON_PATH}"
cp "${DAEMON_PATH}" "${SHELL_PATH}"
plist com.sage.brain 12.0.0-rc.1 sage 26.0
if [ -e "${HELPER_PATH}" ]; then
  echo "production fixture unexpectedly retained an update helper" >&2
  exit 1
fi
reject_production 'missing executable sage-update-helper'

build arm64 12.0.0-rc.1 "${HELPER_PATH}"
verify_production aarch64
grep -F '"package_path": "SAGE.app/Contents/MacOS/sage-update-helper"' "${EVIDENCE_PATH}" >/dev/null
grep -F '"name": "sage-update-helper"' "${EVIDENCE_PATH}" >/dev/null
reject_production_leaf_floor "${DAEMON_PATH}" sage-gui
reject_production_leaf_floor "${SHELL_PATH}" sage-shell
reject_production_leaf_floor "${HELPER_PATH}" sage-update-helper

printf '#!/bin/sh\nexit 0\n' > "${APP_PATH}/Contents/MacOS/sage-gui"
chmod +x "${APP_PATH}/Contents/MacOS/sage-gui"
reject_production 'unsupported MacOS entry: sage-gui'
rm "${APP_PATH}/Contents/MacOS/sage-gui"

plist com.sage.brain 12.0.0-rc.1 sage 11.0
reject_production 'LSMinimumSystemVersion'
plist com.sage.brain 12.0.0-rc.1 sage 25.0
python3 - "${PRODUCTION_OVERLAY}" <<'PYCONFIG'
import json, pathlib, sys
path = pathlib.Path(sys.argv[1])
document = json.loads(path.read_text())
document["bundle"]["macOS"]["minimumSystemVersion"] = "25.0"
path.write_text(json.dumps(document) + "\n")
PYCONFIG
if verify_production aarch64 >"${FIXTURE_ROOT}/error" 2>&1; then
  echo "accepted production bundle below macOS 26" >&2
  exit 1
fi
grep -F 'v12 minimum macOS' "${FIXTURE_ROOT}/error" >/dev/null
python3 - "${PRODUCTION_OVERLAY}" <<'PYCONFIG'
import json, pathlib, sys
document = {
    "productName": "SAGE",
    "identifier": "com.sage.brain",
    "bundle": {"macOS": {"minimumSystemVersion": "26.0"}},
    "plugins": {"deep-link": {"desktop": {"schemes": ["sage"]}}},
}
pathlib.Path(sys.argv[1]).write_text(json.dumps(document) + "\n")
PYCONFIG
plist com.sage.brain 12.0.0-rc.1 sage 26.0

build amd64 12.0.0-rc.1 "${HELPER_PATH}"
reject_production 'sage-update-helper executable architecture'
build arm64 12.0.0-rc.1 "${HELPER_PATH}"
if verify_production x86_64 >"${FIXTURE_ROOT}/error" 2>&1; then
  echo "accepted Intel x86_64 v12 production bundle" >&2
  exit 1
fi
grep -F 'v12 production architecture' "${FIXTURE_ROOT}/error" >/dev/null

APPIMAGE_PATH=${FIXTURE_ROOT}/bundle/appimage/SAGE_11.11.0-test.1_amd64.AppImage
APPIMAGE_EVIDENCE_PATH=${FIXTURE_ROOT}/bundle/native-shell-pair-appimage.json
mkdir -p "$(dirname "${APPIMAGE_PATH}")"
printf '%s\n' \
  '#!/usr/bin/env bash' \
  'test "${1:-}" = "--appimage-extract"' \
  'mkdir -p squashfs-root/usr/lib/SAGE/binaries' \
  'printf '\''%s\n'\'' '\''#!/usr/bin/env bash'\'' '\''echo "sage-gui 11.11.0-test.1 (commit fixture, built fixture)"'\'' > squashfs-root/usr/lib/SAGE/binaries/sage-gui' \
  'chmod +x squashfs-root/usr/lib/SAGE/binaries/sage-gui' > "${APPIMAGE_PATH}"
chmod +x "${APPIMAGE_PATH}"

"${REPO_ROOT}/scripts/verify-native-shell-bundle.sh" \
  x86_64-unknown-linux-gnu \
  "${FIXTURE_ROOT}/bundle" \
  11.11.0-test.1 \
  "${APPIMAGE_EVIDENCE_PATH}" \
  appimage

test -s "${APPIMAGE_EVIDENCE_PATH}"
grep -F '"kind": "appimage"' "${APPIMAGE_EVIDENCE_PATH}" >/dev/null
grep -F '"path": "appimage/SAGE_11.11.0-test.1_amd64.AppImage"' "${APPIMAGE_EVIDENCE_PATH}" >/dev/null
grep -F '"package_path": "usr/lib/SAGE/binaries/sage-gui"' "${APPIMAGE_EVIDENCE_PATH}" >/dev/null
