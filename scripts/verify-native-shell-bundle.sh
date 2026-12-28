#!/usr/bin/env bash
# Inspect a completed Tauri package and prove it contains exactly one bundled
# sage-gui executable whose embedded version matches the shell build version.
#
# Optional verification inputs:
#   SAGE_NATIVE_SHELL_CONFIG_OVERLAY  Tauri JSON/JSON5 config overlay to merge
#                                    with the checked-in preview config.
#   SAGE_REQUIRE_NATIVE_UPDATE_HELPER
#                                    Require the separately signed
#                                    Contents/MacOS/sage-update-helper leaf.

set -euo pipefail

if [ "$#" -lt 3 ] || [ "$#" -gt 5 ]; then
  echo "usage: $0 <rust-target-triple> <bundle-root> <expected-version> [evidence-json] [package-kind]" >&2
  exit 2
fi

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd -P)
# shellcheck source=macos-hdiutil.sh
. "${SCRIPT_DIR}/macos-hdiutil.sh"

TARGET_TRIPLE=$1
BUNDLE_ROOT=$2
EXPECTED_VERSION=$3
EVIDENCE_JSON=${4:-}
PACKAGE_KIND=${5:-}

if [ ! -d "${BUNDLE_ROOT}" ]; then
  echo "native-shell bundle root does not exist: ${BUNDLE_ROOT}" >&2
  exit 1
fi
BUNDLE_ROOT=$(cd "${BUNDLE_ROOT}" && pwd -P)

EXTRACT_ROOT=
DMG_MOUNT=
cleanup() {
  if [ -n "${DMG_MOUNT}" ] && [ -d "${DMG_MOUNT}" ]; then
    hdiutil detach "${DMG_MOUNT}" -quiet 2>/dev/null ||
      hdiutil detach "${DMG_MOUNT}" -force -quiet 2>/dev/null || true
    DMG_MOUNT=
  fi
  if [ -n "${EXTRACT_ROOT}" ] && [ -d "${EXTRACT_ROOT}" ]; then
    rm -rf -- "${EXTRACT_ROOT}"
  fi
}
trap cleanup EXIT INT TERM

case "${TARGET_TRIPLE}" in
  aarch64-apple-darwin|x86_64-apple-darwin)
    EXPECTED_GOOS=darwin
    EXPECTED_GOARCH=arm64
    if [ "${TARGET_TRIPLE}" = x86_64-apple-darwin ]; then EXPECTED_GOARCH=amd64; fi
    DAEMON_NAME=sage-gui
    DAEMON_PATTERN='*/Contents/Resources/binaries/sage-gui'
    case "${PACKAGE_KIND:-app}" in
      app)
        SEARCH_ROOT=${BUNDLE_ROOT}/macos
        ;;
      dmg)
        command -v hdiutil >/dev/null
        PACKAGE_COUNT=$(find "${BUNDLE_ROOT}/dmg" -maxdepth 1 -type f -name '*.dmg' 2>/dev/null | wc -l | tr -d ' ')
        if [ "${PACKAGE_COUNT}" -ne 1 ]; then
          echo "native-shell bundle must contain exactly one DMG; found ${PACKAGE_COUNT}" >&2
          exit 1
        fi
        PACKAGE=$(find "${BUNDLE_ROOT}/dmg" -maxdepth 1 -type f -name '*.dmg' | head -1)
        EXTRACT_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-dmg.XXXXXX")
        DMG_MOUNT=${EXTRACT_ROOT}/mnt
        mkdir -p "${DMG_MOUNT}"
        sage_hdiutil_attach "${PACKAGE}" -nobrowse -readonly -noautoopen -mountpoint "${DMG_MOUNT}" >/dev/null
        SEARCH_ROOT=${DMG_MOUNT}
        ;;
      *)
        echo "unsupported package kind for ${TARGET_TRIPLE}: ${PACKAGE_KIND}" >&2
        exit 2
        ;;
    esac
    APP_COUNT=$(find "${SEARCH_ROOT}" -maxdepth 1 -type d -name '*.app' 2>/dev/null | wc -l | tr -d ' ')
    if [ "${APP_COUNT}" -ne 1 ]; then
      echo "native-shell bundle must contain exactly one macOS app; found ${APP_COUNT}" >&2
      exit 1
    fi
    APP_PATH=$(find "${SEARCH_ROOT}" -maxdepth 1 -type d -name '*.app' | head -1)
    SHELL_PATH=${APP_PATH}/Contents/MacOS/sage-shell
    UPDATE_HELPER_PATH=${APP_PATH}/Contents/MacOS/sage-update-helper
    if [ ! -f "${SHELL_PATH}" ] || [ -L "${SHELL_PATH}" ] || [ ! -x "${SHELL_PATH}" ]; then
      echo "native-shell macOS app must contain one regular executable sage-shell" >&2
      exit 1
    fi
    for entry in "${APP_PATH}/Contents/MacOS"/* "${APP_PATH}/Contents/MacOS"/.*; do
      base=$(basename "${entry}")
      if [ "${base}" = "." ] || [ "${base}" = ".." ]; then
        continue
      fi
      test -e "${entry}" || test -L "${entry}" || continue
      case "${base}" in
        sage-shell) ;;
        sage-update-helper)
          if [ -L "${entry}" ] || [ ! -f "${entry}" ] || [ ! -x "${entry}" ]; then
            echo "native-shell macOS update helper must be a real executable file" >&2
            exit 1
          fi
          ;;
        *)
          echo "native-shell macOS app contains unsupported MacOS entry: $(basename "${entry}")" >&2
          exit 1
          ;;
      esac
    done
    if [ "${SAGE_REQUIRE_NATIVE_UPDATE_HELPER:-0}" = 1 ] &&
       { [ ! -f "${UPDATE_HELPER_PATH}" ] || [ -L "${UPDATE_HELPER_PATH}" ] || [ ! -x "${UPDATE_HELPER_PATH}" ]; }; then
      echo "native-shell macOS production bundle is missing executable sage-update-helper" >&2
      exit 1
    fi
    # Inspect the installed layout inside the image, not just the filename
    # of the image or the build info of the daemon next to the shell.
    CONFIG=$(dirname "$0")/../desktop/sage-shell/tauri.conf.json
    CONFIG_OVERLAY=${SAGE_NATIVE_SHELL_CONFIG_OVERLAY:-}
    python3 - "${APP_PATH}" "${CONFIG}" "${EXPECTED_VERSION#v}" "${EXPECTED_GOARCH}" "${CONFIG_OVERLAY}" <<'PYMAC'
import json, os, pathlib, plistlib, struct, sys

app = pathlib.Path(sys.argv[1]).resolve()
config_path = pathlib.Path(sys.argv[2])
config = json.loads(config_path.read_text())
version, arch, overlay_path = sys.argv[3:]
if overlay_path:
    overlay = json.loads(pathlib.Path(overlay_path).read_text())

    def merge(base, override):
        for key, value in override.items():
            if isinstance(value, dict) and isinstance(base.get(key), dict):
                merge(base[key], value)
            else:
                base[key] = value

    merge(config, overlay)
contents = app / "Contents"
with (contents / "Info.plist").open("rb") as stream:
    info = plistlib.load(stream)

def require(ok, field):
    if not ok:
        sys.exit("macOS bundle mismatch: " + field)

require(config["version"] == version, "configured version")
require(app.name == config["productName"] + ".app", "application name")
for key, expected in {
    "CFBundleIdentifier": config["identifier"],
    "CFBundleName": config["productName"],
    "CFBundleShortVersionString": version,
    "CFBundleVersion": config["bundle"]["macOS"].get("bundleVersion", version),
    "CFBundlePackageType": "APPL",
    "CFBundleExecutable": "sage-shell",
}.items():
    require(info.get(key) == expected, key)
schemes = [scheme for entry in info.get("CFBundleURLTypes", [])
           for scheme in entry.get("CFBundleURLSchemes", [])]
require(sorted(schemes) == sorted(config["plugins"]["deep-link"]["desktop"]["schemes"]), "URL schemes")
minimum_system_version = config.get("bundle", {}).get("macOS", {}).get("minimumSystemVersion")
if minimum_system_version:
    require(info.get("LSMinimumSystemVersion") == minimum_system_version,
            "LSMinimumSystemVersion")
required_executable_macos = None
if version.startswith("12."):
    require(minimum_system_version == "26.0", "v12 minimum macOS")
    required_executable_macos = 26 << 16
    if config.get("identifier") == "com.sage.brain":
        require(arch == "arm64", "v12 production architecture")

# These are single-architecture packages. MH_MAGIC_64, cputype, cpusubtype,
# MH_EXECUTE. Inspect both files without launching either on the build host.
cpu = {"arm64": 0x0100000c, "amd64": 0x01000007}[arch]
executables = [contents / "MacOS/sage-shell", contents / "Resources/binaries/sage-gui"]
helper = contents / "MacOS/sage-update-helper"
if helper.exists() or helper.is_symlink():
    executables.append(helper)
for path in executables:
    require(path.resolve() == path and path.is_file() and os.access(path, os.X_OK), str(path))
    with path.open("rb") as binary:
        header = binary.read(32)
        require(len(header) == 32, path.name + " executable architecture")
        magic, binary_cpu, _, filetype, command_count, command_bytes, _, _ = struct.unpack(
            "<IIIIIIII", header)
        require((magic, binary_cpu, filetype) == (0xFEEDFACF, cpu, 2),
                path.name + " executable architecture")
        if required_executable_macos is not None:
            commands = binary.read(command_bytes)
            require(len(commands) == command_bytes, path.name + " load commands")
            offset = 0
            minimums = []
            for _ in range(command_count):
                require(offset + 8 <= len(commands), path.name + " load commands")
                command, size = struct.unpack_from("<II", commands, offset)
                require(size >= 8 and offset + size <= len(commands),
                        path.name + " load commands")
                if command == 0x32:
                    require(size >= 24, path.name + " load commands")
                    platform, minimum = struct.unpack_from("<II", commands, offset + 8)
                    if platform == 1:
                        minimums.append(minimum)
                elif command == 0x24:
                    require(size >= 16, path.name + " load commands")
                    minimums.append(struct.unpack_from("<I", commands, offset + 8)[0])
                offset += size
            require(bool(minimums), path.name + " executable minimum macOS")
            require(all(value == required_executable_macos for value in minimums),
                    path.name + " executable minimum macOS must be 26.0")
PYMAC
    if [ "${PACKAGE_KIND:-app}" = dmg ]; then
      SHELL_ARTIFACT=${PACKAGE}
      SHELL_ARTIFACT_KIND=dmg
    else
      SHELL_ARTIFACT=${SHELL_PATH}
      SHELL_ARTIFACT_KIND=app-executable
    fi
    ;;
  x86_64-unknown-linux-gnu)
    EXPECTED_GOOS=linux
    EXPECTED_GOARCH=amd64
    DAEMON_NAME=sage-gui
    DAEMON_PATTERN='*/binaries/sage-gui'
    case "${PACKAGE_KIND:-deb}" in
      deb)
        command -v dpkg-deb >/dev/null
        PACKAGE_COUNT=$(find "${BUNDLE_ROOT}/deb" -maxdepth 1 -type f -name '*.deb' 2>/dev/null | wc -l | tr -d ' ')
        if [ "${PACKAGE_COUNT}" -ne 1 ]; then
          echo "native-shell bundle must contain exactly one Debian package; found ${PACKAGE_COUNT}" >&2
          exit 1
        fi
        PACKAGE=$(find "${BUNDLE_ROOT}/deb" -maxdepth 1 -type f -name '*.deb' | head -1)
        EXTRACT_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-deb.XXXXXX")
        dpkg-deb -x "${PACKAGE}" "${EXTRACT_ROOT}"
        SEARCH_ROOT=${EXTRACT_ROOT}
        SHELL_ARTIFACT=${PACKAGE}
        SHELL_ARTIFACT_KIND=deb
        ;;
      appimage)
        PACKAGE_COUNT=$(find "${BUNDLE_ROOT}/appimage" -maxdepth 1 -type f -name '*.AppImage' 2>/dev/null | wc -l | tr -d ' ')
        if [ "${PACKAGE_COUNT}" -ne 1 ]; then
          echo "native-shell bundle must contain exactly one AppImage; found ${PACKAGE_COUNT}" >&2
          exit 1
        fi
        PACKAGE=$(find "${BUNDLE_ROOT}/appimage" -maxdepth 1 -type f -name '*.AppImage' | head -1)
        if [ ! -x "${PACKAGE}" ]; then
          echo "native-shell AppImage is not executable: ${PACKAGE}" >&2
          exit 1
        fi
        EXTRACT_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-appimage.XXXXXX")
        (
          cd "${EXTRACT_ROOT}"
          "${PACKAGE}" --appimage-extract >/dev/null
        )
        SEARCH_ROOT=${EXTRACT_ROOT}/squashfs-root
        SHELL_ARTIFACT=${PACKAGE}
        SHELL_ARTIFACT_KIND=appimage
        ;;
      *)
        echo "unsupported package kind for ${TARGET_TRIPLE}: ${PACKAGE_KIND}" >&2
        exit 2
        ;;
    esac
    ;;
  x86_64-pc-windows-msvc)
    if [ -n "${PACKAGE_KIND}" ] && [ "${PACKAGE_KIND}" != nsis ]; then
      echo "unsupported package kind for ${TARGET_TRIPLE}: ${PACKAGE_KIND}" >&2
      exit 2
    fi
    EXPECTED_GOOS=windows
    EXPECTED_GOARCH=amd64
    command -v 7z >/dev/null
    PACKAGE_COUNT=$(find "${BUNDLE_ROOT}/nsis" -maxdepth 1 -type f -iname '*setup*.exe' 2>/dev/null | wc -l | tr -d ' ')
    if [ "${PACKAGE_COUNT}" -ne 1 ]; then
      echo "native-shell bundle must contain exactly one NSIS package; found ${PACKAGE_COUNT}" >&2
      exit 1
    fi
    PACKAGE=$(find "${BUNDLE_ROOT}/nsis" -maxdepth 1 -type f -iname '*setup*.exe' | head -1)
    EXTRACT_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-nsis.XXXXXX")
    7z x -y "-o${EXTRACT_ROOT}" "${PACKAGE}" >/dev/null
    SEARCH_ROOT=${EXTRACT_ROOT}
    DAEMON_NAME=sage-gui.exe
    DAEMON_PATTERN='*/binaries/sage-gui.exe'
    SHELL_ARTIFACT=${PACKAGE}
    SHELL_ARTIFACT_KIND=nsis
    ;;
  *)
    echo "unsupported native-shell bundle target: ${TARGET_TRIPLE}" >&2
    exit 2
    ;;
esac

if [ ! -d "${SEARCH_ROOT}" ]; then
  echo "native-shell package content is missing: ${SEARCH_ROOT}" >&2
  exit 1
fi

DAEMON_COUNT=$(find "${SEARCH_ROOT}" -type f -path "${DAEMON_PATTERN}" | wc -l | tr -d ' ')
if [ "${DAEMON_COUNT}" -ne 1 ]; then
  echo "native-shell package must contain exactly one ${DAEMON_NAME}; found ${DAEMON_COUNT}" >&2
  exit 1
fi
DAEMON_PATH=$(find "${SEARCH_ROOT}" -type f -path "${DAEMON_PATTERN}" | head -1)
UPDATE_HELPER_PATH=
if [ "${EXPECTED_GOOS}" = darwin ] && [ -f "${APP_PATH}/Contents/MacOS/sage-update-helper" ]; then
  UPDATE_HELPER_PATH=${APP_PATH}/Contents/MacOS/sage-update-helper
fi

BUILD_INFO=
if BUILD_INFO=$(go version -m "${DAEMON_PATH}" 2>/dev/null); then
  BUILD_GOOS=$(printf '%s\n' "${BUILD_INFO}" | awk '$1 == "build" && $2 ~ /^GOOS=/ { sub(/^GOOS=/, "", $2); print $2; exit }')
  BUILD_GOARCH=$(printf '%s\n' "${BUILD_INFO}" | awk '$1 == "build" && $2 ~ /^GOARCH=/ { sub(/^GOARCH=/, "", $2); print $2; exit }')
  # BSD sed treats \t inside a bracket expression as a literal t (beta -> be).
  BUILD_VERSION=$(printf '%s\n' "${BUILD_INFO}" | sed -n 's/.*-X main\.version=\([^[:space:]"]*\).*/\1/p' | head -1)
  if [ "${BUILD_GOOS}" != "${EXPECTED_GOOS}" ] || [ "${BUILD_GOARCH}" != "${EXPECTED_GOARCH}" ]; then
    echo "bundled daemon target mismatch: expected ${EXPECTED_GOOS}/${EXPECTED_GOARCH}, got ${BUILD_GOOS:-unknown}/${BUILD_GOARCH:-unknown}" >&2
    exit 1
  fi
  # Go suppresses linker flags under -trimpath. Only accept the stager's
  # explicit version marker for those builds. Never execute a Mac bundle.
  if [ -z "${BUILD_VERSION}" ] && printf '%s\n' "${BUILD_INFO}" | awk '$1=="build" && $2=="-trimpath=true" { found=1 } END { exit !found }'; then
    BUILD_VERSION=$(printf '%s\n' "${BUILD_INFO}" | awk '
      $1 == "build" && $2 ~ /^-tags=sage_version_[A-Za-z0-9._]+$/ {
        sub(/^-tags=sage_version_/, "", $2)
        gsub(/_dash_/, "-", $2)
        gsub(/_plus_/, "+", $2)
        print $2
      }')
  fi
  if [ "${BUILD_VERSION}" != "${EXPECTED_VERSION}" ]; then
    echo "bundled daemon metadata version mismatch: expected ${EXPECTED_VERSION}, got ${BUILD_VERSION:-unknown}" >&2
    exit 1
  fi
fi

if [ -z "${BUILD_INFO}" ]; then
  if [ "${EXPECTED_GOOS}" = darwin ]; then
    echo "missing macOS daemon build metadata" >&2
    exit 1
  fi
  VERSION_OUTPUT=$("${DAEMON_PATH}" version)
  case "${VERSION_OUTPUT}" in
    "sage-gui ${EXPECTED_VERSION} "*) ;;
    *)
      echo "bundled daemon version mismatch: expected ${EXPECTED_VERSION}, got ${VERSION_OUTPUT}" >&2
      exit 1
      ;;
  esac
fi

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

json_escape() {
  case "$1" in
    *$'\n'*|*$'\r'*)
      echo "native-shell evidence fields must not contain newlines" >&2
      return 1
      ;;
  esac
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

DAEMON_SHA256=$(sha256_file "${DAEMON_PATH}")
SHELL_ARTIFACT_SHA256=$(sha256_file "${SHELL_ARTIFACT}")
DAEMON_SIZE=$(wc -c < "${DAEMON_PATH}" | tr -d ' ')
SHELL_ARTIFACT_SIZE=$(wc -c < "${SHELL_ARTIFACT}" | tr -d ' ')
DAEMON_PACKAGE_PATH=${DAEMON_PATH#"${SEARCH_ROOT}"/}
SHELL_ARTIFACT_PATH=${SHELL_ARTIFACT#"${BUNDLE_ROOT}"/}
UPDATE_HELPER_SIZE=
UPDATE_HELPER_SHA256=
UPDATE_HELPER_PACKAGE_PATH=
if [ -n "${UPDATE_HELPER_PATH}" ]; then
  UPDATE_HELPER_SIZE=$(wc -c < "${UPDATE_HELPER_PATH}" | tr -d ' ')
  UPDATE_HELPER_SHA256=$(sha256_file "${UPDATE_HELPER_PATH}")
  UPDATE_HELPER_PACKAGE_PATH=${UPDATE_HELPER_PATH#"${SEARCH_ROOT}"/}
fi

if [ -n "${EVIDENCE_JSON}" ]; then
  EVIDENCE_PARENT=$(dirname "${EVIDENCE_JSON}")
  if [ ! -d "${EVIDENCE_PARENT}" ]; then
    echo "native-shell evidence parent does not exist: ${EVIDENCE_PARENT}" >&2
    exit 1
  fi
  EVIDENCE_TMP=$(mktemp "${EVIDENCE_PARENT}/.$(basename "${EVIDENCE_JSON}").tmp.XXXXXX")
  trap 'rm -f -- "${EVIDENCE_TMP:-}"; cleanup' EXIT INT TERM
  {
    printf '{\n'
    printf '  "schema": "dev.sage.native-shell.release-pair/v1",\n'
    printf '  "target": "%s",\n' "$(json_escape "${TARGET_TRIPLE}")"
    printf '  "build_version": "%s",\n' "$(json_escape "${EXPECTED_VERSION}")"
    printf '  "shell_artifact": {\n'
    printf '    "kind": "%s",\n' "$(json_escape "${SHELL_ARTIFACT_KIND}")"
    printf '    "path": "%s",\n' "$(json_escape "${SHELL_ARTIFACT_PATH}")"
    printf '    "size_bytes": %s,\n' "${SHELL_ARTIFACT_SIZE}"
    printf '    "sha256": "%s"\n' "${SHELL_ARTIFACT_SHA256}"
    printf '  },\n'
    printf '  "bundled_daemon": {\n'
    printf '    "name": "%s",\n' "$(json_escape "${DAEMON_NAME}")"
    printf '    "package_path": "%s",\n' "$(json_escape "${DAEMON_PACKAGE_PATH}")"
    printf '    "size_bytes": %s,\n' "${DAEMON_SIZE}"
    printf '    "sha256": "%s"\n' "${DAEMON_SHA256}"
    printf '  }'
    if [ -n "${UPDATE_HELPER_PATH}" ]; then
      printf ',\n'
      printf '  "update_helper": {\n'
      printf '    "name": "sage-update-helper",\n'
      printf '    "package_path": "%s",\n' "$(json_escape "${UPDATE_HELPER_PACKAGE_PATH}")"
      printf '    "size_bytes": %s,\n' "${UPDATE_HELPER_SIZE}"
      printf '    "sha256": "%s"\n' "$(json_escape "${UPDATE_HELPER_SHA256}")"
      printf '  }\n'
    else
      printf '\n'
    fi
    printf '}\n'
  } > "${EVIDENCE_TMP}"
  mv -- "${EVIDENCE_TMP}" "${EVIDENCE_JSON}"
fi
echo "verified bundled ${DAEMON_NAME} version=${EXPECTED_VERSION} sha256=${DAEMON_SHA256}"
