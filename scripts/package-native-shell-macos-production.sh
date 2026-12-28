#!/usr/bin/env bash
# Build, sign, notarize, staple, and verify one production macOS SAGE shell.
#
# Required environment:
#   SIGN_IDENTITY   Developer ID Application identity for team 2N7GKZ8D8Z
#   APPLE_TEAM_ID   Must equal 2N7GKZ8D8Z
#   APPLE_ID        Apple notarization account
#   APPLE_PASSWORD  App-specific password for that account
#
# Optional environment:
#   SAGE_OUTPUT_ROOT  Artifact directory (default: dist/native-shell-production)
#   GOCACHE           Go build cache

set -euo pipefail

usage() {
  echo "usage: $0 <aarch64-apple-darwin>" >&2
}

die() {
  echo "macOS production packaging failed: $*" >&2
  exit 1
}

if [ "$#" -eq 1 ] && { [ "$1" = "-h" ] || [ "$1" = "--help" ]; }; then
  usage
  exit 0
fi
if [ "$#" -ne 1 ]; then
  usage
  exit 2
fi

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
TARGET_TRIPLE=$1
case "${TARGET_TRIPLE}" in
  aarch64-apple-darwin)
    GO_ARCH=arm64
    ARCH_LABEL=arm64
    ;;
  *)
    usage
    exit 2
    ;;
esac

EXPECTED_TEAM_ID=2N7GKZ8D8Z
EXPECTED_IDENTIFIER=com.sage.brain
EXPECTED_PRODUCT_NAME=SAGE
EXPECTED_MINIMUM_MACOS=26.0
CONFIG="${REPO_ROOT}/desktop/sage-shell/tauri.conf.json"
OVERLAY="${REPO_ROOT}/desktop/sage-shell/tauri.production.conf.json"
ENTITLEMENTS="${REPO_ROOT}/desktop/sage-shell/Entitlements.plist"
VERIFY="${REPO_ROOT}/scripts/verify-native-shell-bundle.sh"
STAGER="${REPO_ROOT}/scripts/stage-native-shell-daemon.sh"
HDIUTIL_HELPER="${REPO_ROOT}/scripts/macos-hdiutil.sh"

for required in SIGN_IDENTITY APPLE_TEAM_ID; do
  if [ -z "$(printenv "${required}" 2>/dev/null || true)" ]; then
    die "${required} is required"
  fi
done
if [ -n "${NOTARY_KEYCHAIN_PROFILE:-}" ]; then
  :
elif [ -n "${APPLE_API_KEY_PATH:-}" ]; then
  for required in APPLE_API_KEY_ID APPLE_API_ISSUER; do
    if [ -z "$(printenv "${required}" 2>/dev/null || true)" ]; then
      die "${required} is required when APPLE_API_KEY_PATH is set"
    fi
  done
else
  for required in APPLE_ID APPLE_PASSWORD; do
    if [ -z "$(printenv "${required}" 2>/dev/null || true)" ]; then
      die "${required} is required (or set NOTARY_KEYCHAIN_PROFILE / APPLE_API_KEY_PATH)"
    fi
  done
fi
if [ "${APPLE_TEAM_ID}" != "${EXPECTED_TEAM_ID}" ]; then
  die "APPLE_TEAM_ID must be ${EXPECTED_TEAM_ID}, got ${APPLE_TEAM_ID}"
fi
case "${SIGN_IDENTITY}" in
  "Developer ID Application: "*) ;;
  *) die "SIGN_IDENTITY must name a Developer ID Application certificate" ;;
esac

for required in cargo codesign go hdiutil python3 shasum spctl sw_vers xcrun; do
  command -v "${required}" >/dev/null 2>&1 || die "required command is unavailable: ${required}"
done
HOST_MACOS_VERSION=$(sw_vers -productVersion)
HOST_MACOS_MAJOR=${HOST_MACOS_VERSION%%.*}
case "${HOST_MACOS_MAJOR}" in
  ''|*[!0-9]*) die "cannot determine host macOS version: ${HOST_MACOS_VERSION}" ;;
esac
if [ "${HOST_MACOS_MAJOR}" -lt 26 ]; then
  die "v12 production macOS packaging requires macOS 26 or later (host ${HOST_MACOS_VERSION})"
fi
for required in "${CONFIG}" "${OVERLAY}" "${ENTITLEMENTS}" "${VERIFY}" "${STAGER}" \
  "${HDIUTIL_HELPER}" "${REPO_ROOT}/cmd/sage-update-helper/main.go"; do
  test -f "${required}" || die "required packaging input is unavailable: ${required}"
done
# shellcheck source=macos-hdiutil.sh
. "${HDIUTIL_HELPER}"

VERSION=$(python3 - "${CONFIG}" "${OVERLAY}" <<'PYCONFIG'
import json
import pathlib
import re
import sys

base = json.loads(pathlib.Path(sys.argv[1]).read_text())
overlay = json.loads(pathlib.Path(sys.argv[2]).read_text())

def merge(destination, source):
    for key, value in source.items():
        if isinstance(value, dict) and isinstance(destination.get(key), dict):
            merge(destination[key], value)
        else:
            destination[key] = value

version = base["version"]
merge(base, overlay)
if version != base["version"]:
    raise SystemExit("production overlay must not override the checked-in version")
if not re.fullmatch(r"12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?", version):
    raise SystemExit("production macOS package requires a 12.0.x release version")
if base.get("productName") != "SAGE":
    raise SystemExit("production productName must be SAGE")
if base.get("identifier") != "com.sage.brain":
    raise SystemExit("production bundle identifier must be com.sage.brain")
if base.get("bundle", {}).get("macOS", {}).get("minimumSystemVersion") != "26.0":
    raise SystemExit("production minimumSystemVersion must be 26.0")
schemes = base.get("plugins", {}).get("deep-link", {}).get("desktop", {}).get("schemes", [])
if schemes != ["sage"]:
    raise SystemExit("production deep-link scheme must be sage")
print(version)
PYCONFIG
) || die "production config validation failed"

SAGE_OUTPUT_ROOT=${SAGE_OUTPUT_ROOT:-"${REPO_ROOT}/dist/native-shell-production"}
OUTPUT_DIR="${SAGE_OUTPUT_ROOT}/v${VERSION}/${ARCH_LABEL}"
DMG_NAME="SAGE-v${VERSION}-macOS-${ARCH_LABEL}.dmg"
WORK_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-production.XXXXXX")
DMG_MOUNT=
cleanup() {
  if [ -n "${DMG_MOUNT}" ] && [ -d "${DMG_MOUNT}" ]; then
    hdiutil detach "${DMG_MOUNT}" -quiet 2>/dev/null ||
      hdiutil detach "${DMG_MOUNT}" -force -quiet 2>/dev/null || true
    DMG_MOUNT=
  fi
  rm -rf -- "${WORK_ROOT}"
}
trap cleanup EXIT INT TERM

echo "==> Building SAGE ${VERSION} production shell for ${TARGET_TRIPLE}"
SAGE_DAEMON_VERSION="${VERSION}" "${STAGER}" "${TARGET_TRIPLE}"
mkdir -p "${WORK_ROOT}/bin"
(
  cd "${REPO_ROOT}"
  env CGO_ENABLED=1 GOOS=darwin GOARCH="${GO_ARCH}" \
    MACOSX_DEPLOYMENT_TARGET=26.0 \
    CGO_CFLAGS=-mmacosx-version-min=26.0 \
    CGO_LDFLAGS=-mmacosx-version-min=26.0 \
    GOCACHE="${GOCACHE:-${WORK_ROOT}/gocache}" \
    go build -trimpath -ldflags "-s -w -linkmode=external -extldflags=-mmacosx-version-min=26.0" \
    -o "${WORK_ROOT}/bin/sage-update-helper" \
    ./cmd/sage-update-helper
)

BUNDLE_ROOT="${REPO_ROOT}/desktop/sage-shell/target/${TARGET_TRIPLE}/release/bundle"
if [ -L "${BUNDLE_ROOT}/macos" ] || { [ -e "${BUNDLE_ROOT}/macos" ] && [ ! -d "${BUNDLE_ROOT}/macos" ]; }; then
  die "generated macOS bundle path is not a real directory: ${BUNDLE_ROOT}/macos"
fi
rm -rf -- "${BUNDLE_ROOT}/macos"

(
  cd "${REPO_ROOT}/desktop/sage-shell"
  env -u APPLE_SIGNING_IDENTITY -u APPLE_CERTIFICATE -u APPLE_CERTIFICATE_PASSWORD \
    cargo tauri build --ci --no-sign \
      --target "${TARGET_TRIPLE}" \
      --bundles app \
      --config "${OVERLAY}" \
      -- --locked
)

APP_PATH="${BUNDLE_ROOT}/macos/${EXPECTED_PRODUCT_NAME}.app"
DAEMON_PATH="${APP_PATH}/Contents/Resources/binaries/sage-gui"
HELPER_PATH="${APP_PATH}/Contents/MacOS/sage-update-helper"
SHELL_PATH="${APP_PATH}/Contents/MacOS/sage-shell"
test -d "${APP_PATH}" || die "Tauri build did not produce ${APP_PATH}"
test -x "${SHELL_PATH}" || die "Tauri build did not produce sage-shell"
test -x "${DAEMON_PATH}" || die "Tauri build did not embed the staged daemon"
test -d "${APP_PATH}/Contents/MacOS" || die "Tauri build omitted Contents/MacOS"
test -d "${APP_PATH}/Contents/Resources/binaries" || die "Tauri build omitted bundled resources"

install -m 0755 "${WORK_ROOT}/bin/sage-update-helper" "${HELPER_PATH}"

PAIR_APP_EVIDENCE="${BUNDLE_ROOT}/production-release-pair-app.json"
DMG_EVIDENCE_ROOT="${WORK_ROOT}/dmg-evidence"
PAIR_DMG_EVIDENCE="${WORK_ROOT}/production-release-pair-dmg.json"
SAGE_NATIVE_SHELL_CONFIG_OVERLAY="${OVERLAY}" \
  SAGE_REQUIRE_NATIVE_UPDATE_HELPER=1 \
  "${VERIFY}" "${TARGET_TRIPLE}" "${BUNDLE_ROOT}" "${VERSION}" "${WORK_ROOT}/unsigned-app.json" app

echo "==> Signing bundled executables and application"
codesign --force --options runtime --timestamp \
  --identifier sage-gui --sign "${SIGN_IDENTITY}" "${DAEMON_PATH}"
codesign --force --options runtime --timestamp \
  --identifier sage-update-helper --sign "${SIGN_IDENTITY}" "${HELPER_PATH}"
if [ -d "${APP_PATH}/Contents/Frameworks" ]; then
  find "${APP_PATH}/Contents/Frameworks" -mindepth 1 -maxdepth 1 -type d -name '*.framework' -print |
    LC_ALL=C sort |
    while IFS= read -r framework; do
      codesign --force --options runtime --timestamp \
        --sign "${SIGN_IDENTITY}" "${framework}"
    done
fi
codesign --force --options runtime --timestamp \
  --identifier "${EXPECTED_IDENTIFIER}" \
  --entitlements "${ENTITLEMENTS}" \
  --sign "${SIGN_IDENTITY}" "${APP_PATH}"

verify_hardened_runtime_and_entitlements() {
  local target=$1 identity=$2 entitlements
  printf '%s\n' "${identity}" | grep -Eq '^CodeDirectory .*flags=0x[0-9a-fA-F]+\([^)]*\bruntime\b[^)]*\)' ||
    die "Hardened Runtime flag missing on ${target}"
  entitlements=$(codesign -d --entitlements - --xml "${target}" 2>/dev/null) ||
    die "failed to inspect entitlements on ${target}"
  if printf '%s\n' "${entitlements}" | grep -Eq 'com\.apple\.security\.(get-task-allow|cs\.disable-library-validation|cs\.allow-unsigned-executable-memory|cs\.allow-dyld-environment-variables)'; then
    die "disallowed debug or code-signing relaxation entitlement found on ${target}"
  fi
}

verify_signatures() {
  local app_path=$1 identity
  codesign --verify --deep --strict --verbose=2 "${app_path}"
  identity=$(codesign -dv --verbose=4 "${app_path}" 2>&1)
  printf '%s\n' "${identity}" | grep -Fx "Identifier=${EXPECTED_IDENTIFIER}" >/dev/null ||
    die "application identifier is not ${EXPECTED_IDENTIFIER}"
  printf '%s\n' "${identity}" | grep -Fx "TeamIdentifier=${APPLE_TEAM_ID}" >/dev/null ||
    die "application is not signed by team ${APPLE_TEAM_ID}"
  verify_hardened_runtime_and_entitlements "${app_path}" "${identity}"
  for leaf_spec in \
    "${app_path}/Contents/MacOS/sage-shell:${EXPECTED_IDENTIFIER}" \
    "${app_path}/Contents/MacOS/sage-update-helper:sage-update-helper" \
    "${app_path}/Contents/Resources/binaries/sage-gui:sage-gui"; do
    leaf=${leaf_spec%:*}
    expected_identifier=${leaf_spec##*:}
    test -f "${leaf}" && test ! -L "${leaf}" && test -x "${leaf}" ||
      die "signed leaf is missing or invalid: ${leaf}"
    test "$(stat -f '%Lp' "${leaf}")" = 755 ||
      die "signed leaf must have mode 0755: ${leaf}"
    codesign --verify --strict --verbose=2 "${leaf}"
    identity=$(codesign -dv --verbose=4 "${leaf}" 2>&1)
    printf '%s\n' "${identity}" | grep -Fx "Identifier=${expected_identifier}" >/dev/null ||
      die "leaf identifier mismatch: ${leaf}"
    printf '%s\n' "${identity}" | grep -Fx "TeamIdentifier=${APPLE_TEAM_ID}" >/dev/null ||
      die "leaf signing team mismatch: ${leaf}"
    verify_hardened_runtime_and_entitlements "${leaf}" "${identity}"
  done
}
verify_signatures "${APP_PATH}"

# Signing rewrites the Mach-O files. Bind the release receipt to the exact
# signed shell, daemon and helper that will be copied into the disk image.
SAGE_NATIVE_SHELL_CONFIG_OVERLAY="${OVERLAY}" \
  SAGE_REQUIRE_NATIVE_UPDATE_HELPER=1 \
  "${VERIFY}" "${TARGET_TRIPLE}" "${BUNDLE_ROOT}" "${VERSION}" "${PAIR_APP_EVIDENCE}" app

echo "==> Creating and signing ${DMG_NAME}"
DMG_STAGE="${WORK_ROOT}/dmg-stage"
mkdir -p "${DMG_STAGE}"
/usr/bin/ditto "${APP_PATH}" "${DMG_STAGE}/${EXPECTED_PRODUCT_NAME}.app"
ln -s /Applications "${DMG_STAGE}/Applications"
mkdir -p "${DMG_EVIDENCE_ROOT}/dmg"
DMG_PATH="${DMG_EVIDENCE_ROOT}/dmg/${DMG_NAME}"
hdiutil create -size 1024m -volname "SAGE ${VERSION}" \
  -srcfolder "${DMG_STAGE}" -ov -format UDZO "${DMG_PATH}"
codesign --force --timestamp --sign "${SIGN_IDENTITY}" "${DMG_PATH}"
codesign --verify --strict --verbose=2 "${DMG_PATH}"

echo "==> Notarizing and stapling ${DMG_NAME}"
if [ -n "${NOTARY_KEYCHAIN_PROFILE:-}" ]; then
  notary_args=(--keychain-profile "${NOTARY_KEYCHAIN_PROFILE}")
  if [ -n "${NOTARY_KEYCHAIN_PATH:-}" ]; then
    notary_args+=(--keychain "${NOTARY_KEYCHAIN_PATH}")
  fi
  xcrun notarytool submit "${DMG_PATH}" "${notary_args[@]}" --wait
elif [ -n "${APPLE_API_KEY_PATH:-}" ]; then
  xcrun notarytool submit "${DMG_PATH}" \
    --key "${APPLE_API_KEY_PATH}" \
    --key-id "${APPLE_API_KEY_ID}" \
    --issuer "${APPLE_API_ISSUER}" \
    --wait
else
  xcrun notarytool submit "${DMG_PATH}" \
    --apple-id "${APPLE_ID}" \
    --team-id "${APPLE_TEAM_ID}" \
    --password "${APPLE_PASSWORD}" \
    --wait
fi
xcrun stapler staple "${DMG_PATH}"
xcrun stapler validate "${DMG_PATH}"

echo "==> Verifying the signed, stapled DMG and installed copy"
DMG_MOUNT="${WORK_ROOT}/verify-mount"
mkdir -p "${DMG_MOUNT}"
sage_hdiutil_attach "${DMG_PATH}" -nobrowse -readonly -noautoopen \
  -mountpoint "${DMG_MOUNT}" >/dev/null
MOUNTED_APP="${DMG_MOUNT}/${EXPECTED_PRODUCT_NAME}.app"
test -d "${MOUNTED_APP}" || die "signed DMG does not contain ${EXPECTED_PRODUCT_NAME}.app"
verify_signatures "${MOUNTED_APP}"
spctl --assess --type execute --verbose=4 "${MOUNTED_APP}"

COPY_ROOT="${WORK_ROOT}/installed-copy"
mkdir -p "${COPY_ROOT}"
/usr/bin/ditto "${MOUNTED_APP}" "${COPY_ROOT}/${EXPECTED_PRODUCT_NAME}.app"
verify_signatures "${COPY_ROOT}/${EXPECTED_PRODUCT_NAME}.app"
spctl --assess --type execute --verbose=4 "${COPY_ROOT}/${EXPECTED_PRODUCT_NAME}.app"

bundle_byte_manifest() {
  local bundle_root=$1
  (
    cd "${bundle_root}"
    find . -type f -print | LC_ALL=C sort | while IFS= read -r rel; do
      hash=$(shasum -a 256 "${rel}" | awk '{print $1}')
      mode=$(stat -f '%Lp' "${rel}")
      printf 'F %s %s %s\n' "${mode}" "${hash}" "${rel}"
    done
    find . -type l -print | LC_ALL=C sort | while IFS= read -r rel; do
      mode=$(stat -f '%Lp' "${rel}")
      printf 'L %s %s -> %s\n' "${mode}" "${rel}" "$(readlink "${rel}")"
    done
  )
}
bundle_byte_manifest "${APP_PATH}" > "${WORK_ROOT}/built.manifest"
bundle_byte_manifest "${MOUNTED_APP}" > "${WORK_ROOT}/mounted.manifest"
bundle_byte_manifest "${COPY_ROOT}/${EXPECTED_PRODUCT_NAME}.app" > "${WORK_ROOT}/copied.manifest"
diff -u "${WORK_ROOT}/built.manifest" "${WORK_ROOT}/mounted.manifest" ||
  die "DMG contents differ from the signed app"
diff -u "${WORK_ROOT}/mounted.manifest" "${WORK_ROOT}/copied.manifest" ||
  die "writable app copy differs from the mounted signed app"

# The independent verifier mounts this image itself. macOS refuses a
# second concurrent attach even if the two mount points are different.
hdiutil detach "${DMG_MOUNT}" >/dev/null
DMG_MOUNT=

SAGE_NATIVE_SHELL_CONFIG_OVERLAY="${OVERLAY}" \
  SAGE_REQUIRE_NATIVE_UPDATE_HELPER=1 \
  "${VERIFY}" "${TARGET_TRIPLE}" "${DMG_EVIDENCE_ROOT}" "${VERSION}" "${PAIR_DMG_EVIDENCE}" dmg

echo "==> Publishing local production evidence"
mkdir -p "${OUTPUT_DIR}"
cp -f "${DMG_PATH}" "${OUTPUT_DIR}/${DMG_NAME}"
cp -f "${PAIR_APP_EVIDENCE}" "${OUTPUT_DIR}/release-pair-app.json"
cp -f "${PAIR_DMG_EVIDENCE}" "${OUTPUT_DIR}/release-pair-dmg.json"
PRODUCTION_EVIDENCE="${OUTPUT_DIR}/production-evidence.json"
python3 - \
  "${PRODUCTION_EVIDENCE}" \
  "${TARGET_TRIPLE}" \
  "${ARCH_LABEL}" \
  "${VERSION}" \
  "${APPLE_TEAM_ID}" \
  "${OUTPUT_DIR}/${DMG_NAME}" \
  "${APP_PATH}/Contents/MacOS/sage-shell" \
  "${APP_PATH}/Contents/Resources/binaries/sage-gui" \
  "${APP_PATH}/Contents/MacOS/sage-update-helper" \
  "${REPO_ROOT}/desktop/sage-shell/ui" <<'PYEVIDENCE'
import hashlib
import json
import os
import pathlib
import sys

evidence_path, target, arch, version, team = sys.argv[1:6]
dmg, shell, daemon, helper, ui_root = [pathlib.Path(item) for item in sys.argv[6:11]]

def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()

def record(path, package_path, identifier):
    return {
        "package_path": package_path,
        "identifier": identifier,
        "size_bytes": path.stat().st_size,
        "sha256": sha256(path),
    }

if not ui_root.is_dir() or ui_root.is_symlink():
    raise SystemExit(f"shell recovery UI directory is unavailable: {ui_root}")
expected_ui = ("index.html", "recovery.css", "recovery.js")
actual_ui = tuple(sorted(path.name for path in ui_root.iterdir()))
if actual_ui != expected_ui:
    raise SystemExit(f"shell recovery UI inventory mismatch: expected {expected_ui}, got {actual_ui}")
shell_ui_sha256 = {}
for name in expected_ui:
    path = ui_root / name
    if not path.is_file() or path.is_symlink():
        raise SystemExit(f"shell recovery UI asset is not a regular file: {name}")
    shell_ui_sha256[name] = sha256(path)

evidence = {
    "schema": "dev.sage.native-shell.macos-production/v1",
    "target": target,
    "architecture": arch,
    "version": version,
    "bundle_identifier": "com.sage.brain",
    "minimum_macos": "26.0",
    "team_id": team,
    "shell_ui_sha256": shell_ui_sha256,
    "shell_artifact": record(dmg, dmg.name, "com.sage.brain"),
    "shell_executable": record(shell, "SAGE.app/Contents/MacOS/sage-shell", "com.sage.brain"),
    "bundled_daemon": record(daemon, "SAGE.app/Contents/Resources/binaries/sage-gui", "sage-gui"),
    "update_helper": record(helper, "SAGE.app/Contents/MacOS/sage-update-helper", "sage-update-helper"),
    "verified": {
        "codesign": True,
        "gatekeeper": True,
        "notarized": True,
        "stapled": True,
        "bundle_layout": True,
        "writable_copy": True,
    },
}
import tempfile
evidence_dest = pathlib.Path(evidence_path)
fd, tmp_name = tempfile.mkstemp(dir=evidence_dest.parent, prefix=f".{evidence_dest.name}.", suffix=".tmp")
try:
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(evidence, indent=2) + "\n")
    os.replace(tmp_name, evidence_dest)
except Exception:
    try:
        os.unlink(tmp_name)
    except OSError:
        pass
    raise
PYEVIDENCE

(
  cd "${OUTPUT_DIR}"
  shasum -a 256 "${DMG_NAME}" > "${DMG_NAME}.sha256"
  shasum -a 256 -c "${DMG_NAME}.sha256"
)

echo "production macOS shell verified:"
echo "  dmg: ${OUTPUT_DIR}/${DMG_NAME}"
echo "  evidence: ${PRODUCTION_EVIDENCE}"
