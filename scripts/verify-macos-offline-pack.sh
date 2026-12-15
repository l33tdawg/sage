#!/usr/bin/env bash
# Verify a packaged macOS offline model archive against pinned artifact bytes.
#
# Usage:
#   scripts/verify-macos-offline-pack.sh [v]12.0.x <arm64|x86_64> <archive.tar.gz>
#
# The archive's adjacent .sha256 sidecar is verified first, then the archive is
# read as a tar stream without extracting to disk. The script requires the exact
# top-level folder, six files, inner SHA256SUMS, manifest version/arch/files, and
# the four pinned sizes/SHA-256 values from scripts/macos-offline-pack-pins.json.

set -euo pipefail

usage() {
  echo "usage: $0 [v]12.0.x <arm64|x86_64> <archive.tar.gz>" >&2
}

die() {
  echo "macOS offline pack verification failed: $*" >&2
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

RAW_VERSION=$1
VERSION=${RAW_VERSION#v}
if [[ ! "${VERSION}" =~ ^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$ ]]; then
  usage
  exit 2
fi

ARCH=$2
case "${ARCH}" in
  arm64|x86_64) ;;
  *)
    die "unsupported offline pack architecture: ${ARCH}"
    ;;
esac

ARCHIVE=$3
[ -f "${ARCHIVE}" ] && [ ! -L "${ARCHIVE}" ] ||
  die "archive must be a regular file: ${ARCHIVE}"
ARCHIVE_DIR=$(cd "$(dirname "${ARCHIVE}")" && pwd -P)
ARCHIVE_NAME=$(basename "${ARCHIVE}")
ARCHIVE_PATH="${ARCHIVE_DIR}/${ARCHIVE_NAME}"
SIDECAR_PATH="${ARCHIVE_PATH}.sha256"
[ -f "${SIDECAR_PATH}" ] && [ ! -L "${SIDECAR_PATH}" ] ||
  die "outer checksum sidecar is missing or not a regular file: ${SIDECAR_PATH}"

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
PINS_FILE=${SAGE_OFFLINE_PACK_PINS_FILE:-${REPO_ROOT}/scripts/macos-offline-pack-pins.json}
[ -f "${PINS_FILE}" ] && [ ! -L "${PINS_FILE}" ] ||
  die "pins file is missing or not a regular file: ${PINS_FILE}"

python3 - "${ARCHIVE_PATH}" "${SIDECAR_PATH}" "${VERSION}" "${ARCH}" "${PINS_FILE}" <<'PY'
import hashlib
import json
import pathlib
import re
import sys
import tarfile

archive = pathlib.Path(sys.argv[1])
sidecar = pathlib.Path(sys.argv[2])
version, arch = sys.argv[3:5]
pins_path = pathlib.Path(sys.argv[5])
top = f"SAGE-Offline-Model-Pack-v{version}-macOS-{arch}"
expected_names = [
    "ollama-darwin.tgz",
    "llama-b9870-bin-macos-arm64.tar.gz"
    if arch == "arm64"
    else "llama-b9870-bin-macos-x64.tar.gz",
    "nomic-embed-text.gguf",
    "bge-reranker-v2-m3-Q8_0.gguf",
]


def fail(message):
    raise SystemExit(f"macOS offline pack verification failed: {message}")


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def parse_digest_line(line):
    match = re.fullmatch(r"([0-9a-f]{64}) [ *](.+)", line)
    if not match:
        fail(f"malformed checksum line: {line!r}")
    return match.group(1), match.group(2)


pins_document = json.loads(pins_path.read_text())
if pins_document.get("schema") != "dev.sage.native-shell.macos-offline-pack-pins/v1":
    fail("unsupported pins schema")
pins = pins_document.get("architectures", {}).get(arch)
if not isinstance(pins, list) or [pin.get("name") for pin in pins] != expected_names:
    fail(f"pins do not name the exact {arch} artifact set")
for pin in pins:
    if (
        not isinstance(pin.get("size_bytes"), int)
        or pin["size_bytes"] <= 0
        or re.fullmatch(r"[0-9a-f]{64}", str(pin.get("sha256", ""))) is None
    ):
        fail(f"invalid pin for {pin.get('name')}")
pins_by_name = {pin["name"]: pin for pin in pins}

sidecar_lines = sidecar.read_text().splitlines()
if len(sidecar_lines) != 1:
    fail("outer checksum sidecar must contain exactly one line")
outer_digest, outer_name = parse_digest_line(sidecar_lines[0])
if outer_name != archive.name:
    fail(f"outer checksum names {outer_name!r}, expected {archive.name!r}")
outer_actual = sha256_file(archive)
if outer_actual != outer_digest:
    fail(f"outer archive checksum mismatch: got {outer_actual}")

files = {}
metadata = {}
directory_seen = False
try:
    with tarfile.open(archive, "r:gz") as bundle:
        member_count = 0
        for member in bundle:
            member_count += 1
            if member_count > 32:
                fail("archive contains too many entries")
            name = member.name
            stripped = name.rstrip("/")
            if (
                not stripped
                or stripped.startswith("/")
                or stripped.startswith("./")
                or any(part in ("", ".", "..") for part in stripped.split("/"))
            ):
                fail(f"unsafe archive path: {name!r}")
            if "/._" in f"/{stripped}" or stripped.endswith("/._"):
                fail(f"AppleDouble metadata is not allowed: {name!r}")
            if member.isdir():
                if stripped != top or directory_seen:
                    fail(f"unexpected archive directory: {name!r}")
                directory_seen = True
                continue
            if not member.isfile():
                fail(f"archive member is not a regular file: {name!r}")
            if not stripped.startswith(top + "/"):
                fail(f"archive member is outside {top}: {name!r}")
            relative = stripped[len(top) + 1 :]
            if "/" in relative or relative in files:
                fail(f"nested or duplicate archive member: {name!r}")
            if relative in pins_by_name:
                if member.size != pins_by_name[relative]["size_bytes"]:
                    fail(f"{relative}: archive member size does not match pin")
            elif relative in ("MANIFEST.json", "SHA256SUMS"):
                if member.size <= 0 or member.size > 1024 * 1024:
                    fail(f"{relative}: invalid metadata size")
            else:
                fail(f"unexpected archive member: {relative}")
            extracted = bundle.extractfile(member)
            if extracted is None:
                fail(f"could not read archive member: {relative}")
            digest = hashlib.sha256()
            size = 0
            metadata_bytes = bytearray()
            while True:
                chunk = extracted.read(1024 * 1024)
                if not chunk:
                    break
                size += len(chunk)
                digest.update(chunk)
                if relative in ("MANIFEST.json", "SHA256SUMS"):
                    metadata_bytes.extend(chunk)
            if size != member.size:
                fail(f"{relative}: truncated archive member")
            files[relative] = (size, digest.hexdigest())
            if relative in ("MANIFEST.json", "SHA256SUMS"):
                metadata[relative] = bytes(metadata_bytes)
except (tarfile.TarError, OSError, EOFError) as error:
    fail(f"cannot read archive: {error}")

expected_members = set(expected_names + ["MANIFEST.json", "SHA256SUMS"])
if set(files) != expected_members:
    missing = sorted(expected_members - set(files))
    extra = sorted(set(files) - expected_members)
    fail(f"archive member set mismatch (missing={missing}, extra={extra})")

for name in expected_names:
    pin = pins_by_name[name]
    size, digest = files[name]
    if size != pin["size_bytes"]:
        fail(f"{name}: pinned size mismatch")
    if digest != pin["sha256"]:
        fail(f"{name}: pinned SHA-256 mismatch")

try:
    checksum_lines = metadata["SHA256SUMS"].decode("utf-8").splitlines()
except UnicodeDecodeError:
    fail("inner SHA256SUMS is not valid UTF-8")
expected_inner = expected_names + ["MANIFEST.json"]
if len(checksum_lines) != len(expected_inner):
    fail("inner SHA256SUMS has an unexpected number of lines")
listed = {}
for line in checksum_lines:
    digest, name = parse_digest_line(line)
    if name not in expected_inner or name in listed:
        fail(f"unexpected or duplicate inner checksum entry: {name!r}")
    if files[name][1] != digest:
        fail(f"inner checksum mismatch: {name}")
    listed[name] = digest
if set(listed) != set(expected_inner):
    fail("inner SHA256SUMS does not cover the exact package files")

try:
    manifest = json.loads(metadata["MANIFEST.json"].decode("utf-8"))
except (UnicodeDecodeError, json.JSONDecodeError):
    fail("MANIFEST.json is not valid UTF-8 JSON")
if manifest.get("schema") != "dev.sage.native-shell.macos-offline-pack/v1":
    fail("manifest schema mismatch")
if manifest.get("version") != version:
    fail(f"manifest version mismatch: {manifest.get('version')!r}")
if manifest.get("arch") != arch:
    fail(f"manifest architecture mismatch: {manifest.get('arch')!r}")
expected_files = [
    {"name": name, "size_bytes": files[name][0], "sha256": files[name][1]}
    for name in expected_names
]
if manifest.get("files") != expected_files:
    fail("manifest file list does not match the exact pinned archive contents")
use = manifest.get("use")
if (
    not isinstance(use, dict)
    or not isinstance(use.get("extract"), str)
    or not use["extract"]
    or not isinstance(use.get("provision"), str)
    or not use["provision"]
):
    fail("manifest use instructions are missing")

print(
    f"macOS offline model pack verified: {archive.name} version={version} "
    f"arch={arch} sha256={outer_actual} members={len(files)}"
)
PY
