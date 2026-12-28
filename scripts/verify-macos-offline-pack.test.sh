#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
VERIFY="${ROOT}/scripts/verify-macos-offline-pack.sh"
bash -n "${VERIFY}"

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-offline-pack-verify-test.XXXXXX")
trap 'rm -rf -- "${fixture}"' EXIT INT TERM

pins="${fixture}/pins.json"
python3 - "${pins}" <<'PY'
import hashlib
import json
import pathlib
import sys


def artifact(name):
    payload = f"fixture bytes for {name}\n".encode()
    return {
        "name": name,
        "size_bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    }


document = {
    "schema": "dev.sage.native-shell.macos-offline-pack-pins/v1",
    "architectures": {
        "arm64": [
            artifact("ollama-darwin.tgz"),
            artifact("llama-b9870-bin-macos-arm64.tar.gz"),
            artifact("nomic-embed-text.gguf"),
            artifact("bge-reranker-v2-m3-Q8_0.gguf"),
        ],
        "x86_64": [
            artifact("ollama-darwin.tgz"),
            artifact("llama-b9870-bin-macos-x64.tar.gz"),
            artifact("nomic-embed-text.gguf"),
            artifact("bge-reranker-v2-m3-Q8_0.gguf"),
        ],
    },
}
pathlib.Path(sys.argv[1]).write_text(json.dumps(document, indent=2) + "\n")
PY
export SAGE_OFFLINE_PACK_PINS_FILE="${pins}"

build_archive() {
  local output=$1 arch=$2 version=$3 mode=${4:-valid}
  python3 - "${output}" "${arch}" "${version}" "${mode}" "${pins}" <<'PY'
import hashlib
import io
import json
import pathlib
import sys
import tarfile

output, arch, version, mode, pins_file = sys.argv[1:6]
output = pathlib.Path(output)
top = f"SAGE-Offline-Model-Pack-v{version}-macOS-{arch}"
document = json.loads(pathlib.Path(pins_file).read_text())
pins = document["architectures"][arch]
files = {}
for pin in pins:
    payload = f"fixture bytes for {pin['name']}\n".encode()
    if mode == "tampered_pin" and pin["name"] == "ollama-darwin.tgz":
        payload = b"X" + payload[1:]
    files[pin["name"]] = payload

manifest_files = [
    {
        "name": pin["name"],
        "size_bytes": len(files[pin["name"]]),
        "sha256": hashlib.sha256(files[pin["name"]]).hexdigest(),
    }
    for pin in pins
]
manifest = {
    "schema": "dev.sage.native-shell.macos-offline-pack/v1",
    "version": "12.0.0" if mode == "wrong_manifest" else version,
    "arch": arch,
    "created_at": "2026-12-16T00:00:00Z",
    "files": manifest_files,
    "use": {
        "extract": "Extract this archive and select its top-level folder.",
        "provision": "sage-gui models provision-offline --dir <pack>",
    },
}
manifest_bytes = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
checksum_lines = [
    f"{entry['sha256']}  {entry['name']}" for entry in manifest_files
] + [f"{hashlib.sha256(manifest_bytes).hexdigest()}  MANIFEST.json"]
if mode == "bad_inner":
    checksum_lines[0] = f"{'0' * 64}  {manifest_files[0]['name']}"
checksum_bytes = ("\n".join(checksum_lines) + "\n").encode()


def add_file(archive, name, payload):
    info = tarfile.TarInfo(name)
    info.size = len(payload)
    info.mode = 0o644
    archive.addfile(info, io.BytesIO(payload))


with tarfile.open(output, "w:gz") as archive:
    directory = tarfile.TarInfo(top)
    directory.type = tarfile.DIRTYPE
    directory.mode = 0o755
    archive.addfile(directory)
    for pin in pins:
        add_file(archive, f"{top}/{pin['name']}", files[pin["name"]])
    add_file(archive, f"{top}/MANIFEST.json", manifest_bytes)
    if mode != "missing_checksums":
        add_file(archive, f"{top}/SHA256SUMS", checksum_bytes)
    if mode == "extra":
        add_file(archive, f"{top}/unexpected.txt", b"unexpected\n")
    if mode == "traversal":
        add_file(archive, "../escape.txt", b"unsafe\n")
    if mode == "symlink":
        link = tarfile.TarInfo(f"{top}/link")
        link.type = tarfile.SYMTYPE
        link.linkname = pins[0]["name"]
        archive.addfile(link)
    if mode == "hardlink":
        link = tarfile.TarInfo(f"{top}/hardlink")
        link.type = tarfile.LNKTYPE
        link.linkname = pins[0]["name"]
        archive.addfile(link)
    if mode == "apple_double":
        add_file(archive, f"{top}/._ollama-darwin.tgz", b"AppleDouble\n")
    if mode == "duplicate":
        add_file(archive, f"{top}/ollama-darwin.tgz", files["ollama-darwin.tgz"])

digest = hashlib.sha256(output.read_bytes()).hexdigest()
pathlib.Path(str(output) + ".sha256").write_text(f"{digest}  {output.name}\n")
PY
}

valid="${fixture}/valid.tar.gz"
build_archive "${valid}" arm64 12.0.0-rc.1
"${VERIFY}" v12.0.0-rc.1 arm64 "${valid}" \
  >"${fixture}/valid.stdout" 2>"${fixture}/valid.stderr"
grep -Fq 'macOS offline model pack verified:' "${fixture}/valid.stdout"

expect_reject() {
  local label=$1 archive=$2 version=$3 arch=$4 expected=$5
  if "${VERIFY}" "${version}" "${arch}" "${archive}" \
    >"${fixture}/${label}.stdout" 2>"${fixture}/${label}.stderr"; then
    echo "offline pack verifier accepted ${label}" >&2
    exit 1
  fi
  grep -Fq -- "${expected}" "${fixture}/${label}.stderr"
}

tampered="${fixture}/tampered.tar.gz"
build_archive "${tampered}" arm64 12.0.0-rc.1 tampered_pin
expect_reject tampered "${tampered}" 12.0.0-rc.1 arm64 'pinned SHA-256 mismatch'

extra="${fixture}/extra.tar.gz"
build_archive "${extra}" arm64 12.0.0-rc.1 extra
expect_reject extra "${extra}" 12.0.0-rc.1 arm64 'unexpected archive member'

missing_checksums="${fixture}/missing-checksums.tar.gz"
build_archive "${missing_checksums}" arm64 12.0.0-rc.1 missing_checksums
expect_reject missing-checksums "${missing_checksums}" 12.0.0-rc.1 arm64 'archive member set mismatch'

unsafe="${fixture}/traversal.tar.gz"
build_archive "${unsafe}" arm64 12.0.0-rc.1 traversal
expect_reject traversal "${unsafe}" 12.0.0-rc.1 arm64 'unsafe archive path'

symlink="${fixture}/symlink.tar.gz"
build_archive "${symlink}" arm64 12.0.0-rc.1 symlink
expect_reject symlink "${symlink}" 12.0.0-rc.1 arm64 'archive member is not a regular file'

hardlink="${fixture}/hardlink.tar.gz"
build_archive "${hardlink}" arm64 12.0.0-rc.1 hardlink
expect_reject hardlink "${hardlink}" 12.0.0-rc.1 arm64 'archive member is not a regular file'

apple_double="${fixture}/apple-double.tar.gz"
build_archive "${apple_double}" arm64 12.0.0-rc.1 apple_double
expect_reject apple-double "${apple_double}" 12.0.0-rc.1 arm64 \
  'AppleDouble metadata is not allowed'

duplicate="${fixture}/duplicate.tar.gz"
build_archive "${duplicate}" arm64 12.0.0-rc.1 duplicate
expect_reject duplicate "${duplicate}" 12.0.0-rc.1 arm64 'nested or duplicate archive member'

bad_inner="${fixture}/bad-inner.tar.gz"
build_archive "${bad_inner}" arm64 12.0.0-rc.1 bad_inner
expect_reject bad-inner "${bad_inner}" 12.0.0-rc.1 arm64 'inner checksum mismatch'

wrong_manifest="${fixture}/wrong-manifest.tar.gz"
build_archive "${wrong_manifest}" arm64 12.0.0-rc.1 wrong_manifest
expect_reject wrong-manifest "${wrong_manifest}" 12.0.0-rc.1 arm64 'manifest version mismatch'

expect_reject wrong-arch "${valid}" 12.0.0-rc.1 x86_64 'Apple Silicon arm64 only, got: x86_64'
expect_reject wrong-version "${valid}" 12.0.0 arm64 'unexpected archive directory'

no_sidecar_dir="${fixture}/no-sidecar"
mkdir -p "${no_sidecar_dir}"
cp -p "${valid}" "${no_sidecar_dir}/valid.tar.gz"
expect_reject no-sidecar "${no_sidecar_dir}/valid.tar.gz" 12.0.0-rc.1 arm64 \
  'outer checksum sidecar is missing'

bad_sidecar="${fixture}/bad-sidecar.tar.gz"
cp -p "${valid}" "${bad_sidecar}"
printf '%064d  bad-sidecar.tar.gz\n' 0 > "${bad_sidecar}.sha256"
expect_reject bad-sidecar "${bad_sidecar}" 12.0.0-rc.1 arm64 \
  'outer archive checksum mismatch'

bad_pins="${fixture}/bad-pins.json"
python3 - "${pins}" "${bad_pins}" <<'PY'
import json
import pathlib
import sys

source, destination = sys.argv[1:3]
document = json.loads(pathlib.Path(source).read_text())
document["architectures"]["arm64"].pop()
pathlib.Path(destination).write_text(json.dumps(document, indent=2) + "\n")
PY
if SAGE_OFFLINE_PACK_PINS_FILE="${bad_pins}" "${VERIFY}" \
  12.0.0-rc.1 arm64 "${valid}" \
  >"${fixture}/bad-pins.stdout" 2>"${fixture}/bad-pins.stderr"; then
  echo "offline pack verifier accepted an incomplete pins file" >&2
  exit 1
fi
grep -Fq 'pins do not name the exact arm64 artifact set' "${fixture}/bad-pins.stderr"

echo "macOS offline pack verification contract tests passed"
