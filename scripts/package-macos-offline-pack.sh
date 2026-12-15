#!/usr/bin/env bash
# Validate and package a complete pinned macOS offline model pack.
#
# The source directory must contain exactly the four runtime/model artifacts
# expected for the target architecture. For a native package, the built SAGE
# daemon also runs the same offline provisioning path the native app uses.
# Cross-packaging x86_64 from an arm64 host verifies every pinned byte and
# records that native execution remains an Intel hardware gate. The resulting
# archive contains a manifest and inner SHA256SUMS; an outer .sha256 file pins
# the archive itself for transfer.
#
# Usage:
#   scripts/package-macos-offline-pack.sh [v]12.0.x <source-dir> <output-dir>
#
# Optional environment:
#   SAGE_OFFLINE_PACK_ARCH  arm64 or x86_64 (default: this host)
#   SAGE_OFFLINE_PACK_PINS_FILE  Override the pinned artifact manifest (tests)
#   SAGE_GUI_BIN            Prebuilt native sage-gui verifier binary. When
#                           omitted, native packaging builds this checkout.
#   GOCACHE                 Go build cache used when building sage-gui.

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

HOST_ARCH=$(uname -m)
case "${HOST_ARCH}" in
  arm64|x86_64) ;;
  *)
    die "unsupported macOS architecture: ${HOST_ARCH}"
    ;;
esac
ARCH=${SAGE_OFFLINE_PACK_ARCH:-${HOST_ARCH}}
case "${ARCH}" in
  arm64)
    LLAMA_RUNTIME=llama-b9870-bin-macos-arm64.tar.gz
    ;;
  x86_64)
    LLAMA_RUNTIME=llama-b9870-bin-macos-x64.tar.gz
    ;;
  *)
    die "unsupported offline pack architecture: ${ARCH}"
    ;;
esac
if [ "${ARCH}" = arm64 ] && [ "${HOST_ARCH}" = x86_64 ]; then
  die "cannot package arm64 from an x86_64 host"
fi

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
PINS_FILE=${SAGE_OFFLINE_PACK_PINS_FILE:-${REPO_ROOT}/scripts/macos-offline-pack-pins.json}
[ -f "${PINS_FILE}" ] && [ ! -L "${PINS_FILE}" ] ||
  die "offline pack pins file is missing or not a regular file: ${PINS_FILE}"
PINS_DIR=$(cd "$(dirname "${PINS_FILE}")" && pwd -P)
PINS_FILE="${PINS_DIR}/$(basename "${PINS_FILE}")"

echo "==> Validating offline pack pins"
if ! python3 - "${PINS_FILE}" <<'PY'
import json
import re
import sys

expected = {
    "arm64": [
        "ollama-darwin.tgz",
        "llama-b9870-bin-macos-arm64.tar.gz",
        "nomic-embed-text.gguf",
        "bge-reranker-v2-m3-Q8_0.gguf",
    ],
    "x86_64": [
        "ollama-darwin.tgz",
        "llama-b9870-bin-macos-x64.tar.gz",
        "nomic-embed-text.gguf",
        "bge-reranker-v2-m3-Q8_0.gguf",
    ],
}

with open(sys.argv[1]) as handle:
    document = json.load(handle)
if document.get("schema") != "dev.sage.native-shell.macos-offline-pack-pins/v1":
    raise SystemExit("unsupported schema")
architectures = document.get("architectures")
if not isinstance(architectures, dict) or set(architectures) != set(expected):
    raise SystemExit("pins must define exactly arm64 and x86_64")
for arch, expected_names in expected.items():
    pins = architectures[arch]
    if not isinstance(pins, list) or [pin.get("name") for pin in pins] != expected_names:
        raise SystemExit(f"{arch}: pins must name the exact four artifacts in order")
    for pin in pins:
        if (
            not isinstance(pin.get("size_bytes"), int)
            or pin["size_bytes"] <= 0
            or re.fullmatch(r"[0-9a-f]{64}", str(pin.get("sha256", ""))) is None
        ):
            raise SystemExit(f"{arch}/{pin.get('name')}: invalid size or SHA-256")
PY
then
  die "offline pack pins file is invalid: ${PINS_FILE}"
fi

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

if [ "${ARCH}" = "${HOST_ARCH}" ]; then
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
else
  echo "==> Verifying cross-arch ${ARCH} artifact sizes and pinned SHA-256"
  if ! python3 - "${SOURCE_DIR}" "${ARCH}" "${PINS_FILE}" <<'PY'
import hashlib
import json
import os
import sys

source_dir, arch, pins_file = sys.argv[1:4]
with open(pins_file) as handle:
    document = json.load(handle)
if document.get("schema") != "dev.sage.native-shell.macos-offline-pack-pins/v1":
    raise SystemExit("unsupported offline pack pins schema")
pins = document.get("architectures", {}).get(arch)
if not isinstance(pins, list) or not pins:
    raise SystemExit(f"no pinned artifacts for {arch}")
for pin in pins:
    name = pin["name"]
    want_size = pin["size_bytes"]
    want_sha = pin["sha256"]
    path = os.path.join(source_dir, name)
    actual_size = os.path.getsize(path)
    if actual_size != want_size:
        raise SystemExit(f"{name}: size mismatch (got {actual_size}, expected {want_size})")
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    actual_sha = digest.hexdigest()
    if actual_sha != want_sha:
        raise SystemExit(f"{name}: checksum mismatch (got {actual_sha}, expected {want_sha})")
PY
  then
    die "pinned artifact verification failed"
  fi
  echo "==> Cross-arch ${ARCH} pack: pinned bytes verified; native execution remains an Intel hardware gate"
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

python3 - "${PACK_DIR}" "${VERSION}" "${ARCH}" "${PINS_FILE}" <<'PY'
import hashlib
import json
import os
import sys
import time

pack_dir, version, arch, pins_file = sys.argv[1:5]
with open(pins_file) as handle:
    pins_document = json.load(handle)
if pins_document.get("schema") != "dev.sage.native-shell.macos-offline-pack-pins/v1":
    raise SystemExit("unsupported offline pack pins schema")
pins = pins_document.get("architectures", {}).get(arch)
if not isinstance(pins, list) or not pins:
    raise SystemExit(f"no pinned artifacts for {arch}")


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


files = []
for pin in pins:
    name = pin["name"]
    path = os.path.join(pack_dir, name)
    actual_size = os.path.getsize(path)
    actual_sha = sha256(path)
    if actual_size != pin["size_bytes"]:
        raise SystemExit(f"{name}: size mismatch while writing manifest")
    if actual_sha != pin["sha256"]:
        raise SystemExit(f"{name}: checksum mismatch while writing manifest")
    files.append({
        "name": name,
        "size_bytes": actual_size,
        "sha256": actual_sha,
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
