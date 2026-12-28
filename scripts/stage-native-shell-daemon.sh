#!/usr/bin/env bash
# Build the same-platform sage-gui daemon into the Tauri resource tree. Tauri
# packages that file with the shell; it is never fetched or resolved from PATH
# at runtime.

set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <rust-target-triple>" >&2
  exit 2
fi

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
TARGET_TRIPLE=$1
case "${TARGET_TRIPLE}" in
  aarch64-apple-darwin)
    GO_OS=darwin
    GO_ARCH=arm64
    DAEMON_NAME=sage-gui
    ;;
  x86_64-apple-darwin)
    GO_OS=darwin
    GO_ARCH=amd64
    DAEMON_NAME=sage-gui
    ;;
  x86_64-pc-windows-msvc)
    GO_OS=windows
    GO_ARCH=amd64
    DAEMON_NAME=sage-gui.exe
    ;;
  x86_64-unknown-linux-gnu)
    GO_OS=linux
    GO_ARCH=amd64
    DAEMON_NAME=sage-gui
    ;;
  *)
    echo "unsupported native-shell target triple: ${TARGET_TRIPLE}" >&2
    exit 2
    ;;
esac

# A branch can still describe itself as v11 after the shell moves to v12.
# Use the crate version unless the caller is explicitly staging a bridge.
SHELL_VERSION=$(sed -nE 's/^version = "([^"]+)"$/\1/p' "${REPO_ROOT}/desktop/sage-shell/Cargo.toml" | head -1)
VERSION=${SAGE_DAEMON_VERSION:-${SHELL_VERSION}}
COMMIT=$(git -C "${REPO_ROOT}" rev-parse --short HEAD)
BUILD_DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
OUTPUT_DIR=${REPO_ROOT}/desktop/sage-shell/binaries

VERSION_CORE=${VERSION#v}
SEMVER_PATTERN='^(11\.(10|11|12|13|14|15|16|17|18|19|20|21|22|23|24|25|26)|12\.0)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'
if [[ ! "${VERSION_CORE}" =~ ${SEMVER_PATTERN} ]]; then
  echo "SAGE_DAEMON_VERSION must be an SSCP-compatible v11.10.x through v11.26.x semver or an exact v12.0.x shell match, got: ${VERSION}" >&2
  exit 2
fi
if [[ "${VERSION_CORE}" == 12.* ]]; then
  # The Apple Silicon restriction applies to Mac bundles. Linux and Windows
  # still stage version-matched daemons for their private CI smoke tests.
  if [ "${GO_OS}" = darwin ] && [ "${GO_ARCH}" != arm64 ]; then
    echo "v12 macOS native shell supports Apple Silicon (aarch64-apple-darwin) only" >&2
    exit 2
  fi
  if [ "${VERSION_CORE}" != "${SHELL_VERSION}" ]; then
    echo "v12.0.x daemon must match the shell version: ${SHELL_VERSION}" >&2
    exit 2
  fi
fi
if [ "${OUTPUT_DIR}" != "${REPO_ROOT}/desktop/sage-shell/binaries" ]; then
  echo "refusing to stage daemon outside the native-shell resource directory" >&2
  exit 2
fi

# -trimpath omits -ldflags from Go build info. Keep a non-executable
# version marker for package inspection, derived from the same validated
# value as main.version. SemVer cannot contain underscores.
VERSION_TAG=sage_version_${VERSION//-/_dash_}
VERSION_TAG=${VERSION_TAG//+/_plus_}

TEMP_GOCACHE=
if [ -z "${GOCACHE:-}" ]; then
  TEMP_GOCACHE=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-shell-gocache.XXXXXX")
  trap 'rm -rf -- "${TEMP_GOCACHE}"' EXIT INT TERM
  GOCACHE=${TEMP_GOCACHE}
fi

rm -rf -- "${OUTPUT_DIR}"
mkdir -p "${OUTPUT_DIR}"
if [[ "${VERSION_CORE}" == 12.* && "${GO_OS}" == darwin ]]; then
  env CGO_ENABLED=1 GOOS="${GO_OS}" GOARCH="${GO_ARCH}" \
    MACOSX_DEPLOYMENT_TARGET=26.0 \
    CGO_CFLAGS=-mmacosx-version-min=26.0 \
    CGO_LDFLAGS=-mmacosx-version-min=26.0 \
    GOCACHE="${GOCACHE}" go build -trimpath -tags "${VERSION_TAG}" \
    -ldflags "-s -w -linkmode=external -extldflags=-mmacosx-version-min=26.0 -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${BUILD_DATE}" \
    -o "${OUTPUT_DIR}/${DAEMON_NAME}" \
    ./cmd/sage-gui
else
  env CGO_ENABLED=0 GOOS="${GO_OS}" GOARCH="${GO_ARCH}" \
    GOCACHE="${GOCACHE}" go build -trimpath -tags "${VERSION_TAG}" \
    -ldflags "-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${BUILD_DATE}" \
    -o "${OUTPUT_DIR}/${DAEMON_NAME}" \
    ./cmd/sage-gui
fi
test -f "${OUTPUT_DIR}/${DAEMON_NAME}"
test "$(find "${OUTPUT_DIR}" -mindepth 1 -maxdepth 1 -type f | wc -l | tr -d ' ')" = 1
