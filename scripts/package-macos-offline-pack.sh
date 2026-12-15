#!/usr/bin/env bash
# Validate and package a complete pinned macOS offline model pack.
#
# The source directory must contain exactly the four runtime/model artifacts
# expected for this host architecture. Before archiving, the built SAGE daemon
# runs the same offline provisioning path the native app uses. The resulting
# archive contains a manifest and inner SHA256SUMS; an outer .sha256 file pins
# the archive itself for transfer.
#
# Usage:
#   scripts/package-macos-offline-pack.sh [v]12.0.x <source-dir> <output-dir>
#
# Optional environment:
#   SAGE_GUI_BIN  Prebuilt sage-gui verifier binary. When omitted, the script
#                 builds the current checkout for this host.
#   GOCACHE       Go build cache used when building sage-gui.

set -euo pipefail

usage() {
  echo "usage: $0 [v]12.0.x <source-dir> <output-dir>" >&2
}

die() {
  echo "macOS offline pack packaging failed: $*" >&2
  exit 1
}

if [ "$#" -eq 1 ] && { [ "$1" = "-h" ] || [ "$1" = "--help" ]; }; then
  usage
  exit 0
fi
if [ "$#" -ne 3 ]; then
  usage
  exit 2
fi
if [ "$(uname -s)" != "Darwin" ]; then
  die "requires macOS"
fi

RAW_VERSION=$1
VERSION=${RAW_VERSION#v}
if [[ ! "${VERSION}" =~ ^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$ ]]; then
  usage
  exit 2
fi

case "$(uname -m)" in
  arm64)
    ARCH=arm64
    LLAMA_RUNTIME=llama-b9870-bin-macos-arm64.tar.gz
    ;;
  x86_64)
    ARCH=x86_64
    LLAMA_RUNTIME=llama-b9870-bin-macos-x64.tar.gz
    ;;
  *)
    die "unsupported macOS architecture: $(uname -m)"
    ;;
esac

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
SOURCE_DIR=$2
OUTPUT_DIR=$3
[ -d "${SOURCE_DIR}" ] || die "source pack directory does not exist: ${SOURCE_DIR}"
SOURCE_DIR=$(cd "${SOURCE_DIR}" && pwd -P)
OUTPUT_DIR=$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "${OUTPUT_DIR}")
case "${OUTPUT_DIR}/" in
  "${SOURCE_DIR}/"*) die "output directory must be outside the source pack" ;;
esac

ARTIFACTS="ollama-darwin.tgz ${LLAMA_RUNTIME} nomic-embed-text.gguf bge-reranker-v2-m3-Q8_0.gguf"
for name in ${ARTIFACTS}; do
  path=${SOURCE_DIR}/${name}
  [ -f "${path}" ] && [ ! -L "${path}" ] || die "missing or non-regular pack artifact: ${name}"
done
for path in "${SOURCE_DIR}"/*; do
  [ -e "${path}" ] || continue
  base=$(basename "${path}")
  case " ${ARTIFACTS} " in
    *" ${base} "*) ;;
    *) die "unexpected file in source pack: ${base}" ;;
  esac
done

WORK_ROOT=$(mktemp -d "${TMPDIR:-/tmp}/sage-offline-pack-package.XXXXXX")
cleanup() {
  rm -rf -- "${WORK_ROOT}"
}
trap cleanup EXIT INT TERM

VERIFY_HOME="${WORK_ROOT}/verify-home"
mkdir -p "${VERIFY_HOME}"
if [ -n "${SAGE_GUI_BIN:-}" ]; then
  case "${SAGE_GUI_BIN}" in
    /*) ;;
    *) die "SAGE_GUI_BIN must be an absolute path" ;;
  esac
  [ -x "${SAGE_GUI_BIN}" ] || die "SAGE_GUI_BIN is not executable: ${SAGE_GUI_BIN}"
  SAGE_GUI=${SAGE_GUI_BIN}
else
  command -v go >/dev/null 2>&1 || die "Go is required to build the pack verifier"
  SAGE_GUI="${WORK_ROOT}/sage-gui"
  echo "==> Building sage-gui pack verifier"
  (
    cd "${REPO_ROOT}"
    env CGO_ENABLED=0 GOCACHE="${GOCACHE:-${TMPDIR:-/tmp}/sage-offline-pack-gocache}" \
      go build -o "${SAGE_GUI}" ./cmd/sage-gui
  ) || die "build sage-gui pack verifier"
fi

echo "==> Verifying ${ARCH} pack with the production offline provisioning path"
if ! env \
  SAGE_HOME="${VERIFY_HOME}" \
  HTTP_PROXY="http://127.0.0.1:1" HTTPS_PROXY="http://127.0.0.1:1" \
  ALL_PROXY="socks5://127.0.0.1:1" NO_PROXY="" \
  "${SAGE_GUI}" models provision-offline --dir "${SOURCE_DIR}" \
  >"${WORK_ROOT}/verify.log" 2>&1; then
  tail -80 "${WORK_ROOT}/verify.log" >&2 || true
  die "sage-gui rejected the source pack"
fi

mkdir -p "${OUTPUT_DIR}" || die "create output directory: ${OUTPUT_DIR}"
OUTPUT_DIR=$(cd "${OUTPUT_DIR}" && pwd -P)
case "${OUTPUT_DIR}/" in
  "${SOURCE_DIR}/"*) die "output directory must be outside the source pack" ;;
esac

PACK_NAME="SAGE-Offline-Model-Pack-v${VERSION}-macOS-${ARCH}"
ARCHIVE_NAME="${PACK_NAME}.tar.gz"
STAGE_PARENT="${WORK_ROOT}/stage"
PACK_DIR="${STAGE_PARENT}/${PACK_NAME}"
mkdir -p "${PACK_DIR}"
for name in ${ARTIFACTS}; do
  if ! cp -c "${SOURCE_DIR}/${name}" "${PACK_DIR}/${name}" 2>/dev/null; then
    cp -p "${SOURCE_DIR}/${name}" "${PACK_DIR}/${name}"
  fi
done

python3 - "${PACK_DIR}" "${VERSION}" "${ARCH}" <<'PY'
import hashlib
import json
import os
import sys
import time

pack_dir, version, arch = sys.argv[1:4]
llama_name = "llama-b9870-bin-macos-arm64.tar.gz" if arch == "arm64" else "llama-b9870-bin-macos-x64.tar.gz"
artifact_names = [
    "ollama-darwin.tgz",
    llama_name,
    "nomic-embed-text.gguf",
    "bge-reranker-v2-m3-Q8_0.gguf",
]


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


files = []
for name in artifact_names:
    path = os.path.join(pack_dir, name)
    files.append({
        "name": name,
        "size_bytes": os.path.getsize(path),
        "sha256": sha256(path),
    })

manifest = {
    "schema": "dev.sage.native-shell.macos-offline-pack/v1",
    "version": version,
    "arch": arch,
    "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "files": files,
    "use": {
        "extract": "Extract this archive and select its top-level SAGE-Offline-Model-Pack folder from SAGE.app > Install Offline Model Pack…",
        "provision": "sage-gui models provision-offline --dir <extracted-pack-folder>",
    },
}
manifest_path = os.path.join(pack_dir, "MANIFEST.json")
with open(manifest_path, "w") as handle:
    json.dump(manifest, handle, indent=2, sort_keys=True)
    handle.write("\n")

checksum_lines = [f"{item['sha256']}  {item['name']}" for item in files]
checksum_lines.append(f"{sha256(manifest_path)}  MANIFEST.json")
with open(os.path.join(pack_dir, "SHA256SUMS"), "w") as handle:
    handle.write("\n".join(checksum_lines) + "\n")
PY

(
  cd "${PACK_DIR}"
  shasum -a 256 -c SHA256SUMS >/dev/null
) || die "inner package checksums did not verify"

ARCHIVE_TMP="${WORK_ROOT}/${ARCHIVE_NAME}"
echo "==> Creating ${ARCHIVE_NAME}"
COPYFILE_DISABLE=1 /usr/bin/tar -czf "${ARCHIVE_TMP}" -C "${STAGE_PARENT}" "${PACK_NAME}"
if /usr/bin/tar -tzf "${ARCHIVE_TMP}" | grep -Eq '(^|/)\._'; then
  die "archive contains unexpected AppleDouble metadata"
fi

mv -f "${ARCHIVE_TMP}" "${OUTPUT_DIR}/${ARCHIVE_NAME}"
(
  cd "${OUTPUT_DIR}"
  shasum -a 256 "${ARCHIVE_NAME}" > "${ARCHIVE_NAME}.sha256"
  shasum -a 256 -c "${ARCHIVE_NAME}.sha256" >/dev/null
) || die "outer archive checksum did not verify"

echo "Packaged ${ARCHIVE_NAME}"
echo "Archive: ${OUTPUT_DIR}/${ARCHIVE_NAME}"
echo "Checksum: ${OUTPUT_DIR}/${ARCHIVE_NAME}.sha256"
