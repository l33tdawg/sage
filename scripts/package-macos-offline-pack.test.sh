#!/usr/bin/env bash
set -euo pipefail

if [ "$(uname -s)" != "Darwin" ]; then
  echo "macOS offline pack packaging tests require macOS"
  exit 0
fi

ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
SCRIPT="${ROOT}/scripts/package-macos-offline-pack.sh"
VERIFY="${ROOT}/scripts/verify-macos-offline-pack.sh"
bash -n "${SCRIPT}" "${VERIFY}"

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
    echo "unsupported macOS test architecture: $(uname -m)" >&2
    exit 1
    ;;
esac

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-offline-pack-package-test.XXXXXX")
trap 'rm -rf -- "${fixture}"' EXIT INT TERM
pins_file="${fixture}/pins.json"
python3 - "${pins_file}" <<'PY'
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


pins = {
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
pathlib.Path(sys.argv[1]).write_text(json.dumps(pins, indent=2) + "\n")
PY
export SAGE_OFFLINE_PACK_PINS_FILE="${pins_file}"

write_pack() {
  local dir=$1
  mkdir -p "${dir}"
  for name in ollama-darwin.tgz "${LLAMA_RUNTIME}" nomic-embed-text.gguf bge-reranker-v2-m3-Q8_0.gguf; do
    printf 'fixture bytes for %s\n' "${name}" > "${dir}/${name}"
  done
}

fake_gui="${fixture}/fake-sage-gui"
{
  printf '%s\n' '#!/bin/sh'
  printf '%s\n' 'set -eu'
  printf '%s\n' '[ "$1" = models ] || exit 2'
  printf '%s\n' '[ "$2" = provision-offline ] || exit 3'
  printf '%s\n' '[ "$3" = --dir ] || exit 4'
  printf '%s\n' '[ -n "${SAGE_HOME:-}" ] && [ -d "$SAGE_HOME" ] || exit 5'
  printf '%s\n' '[ -n "${PACK_TEST_MARKER:-}" ] || exit 6'
  printf '%s\n' 'printf "%s\n" "$4" > "$PACK_TEST_MARKER"'
  printf 'for name in ollama-darwin.tgz %s nomic-embed-text.gguf bge-reranker-v2-m3-Q8_0.gguf; do\n' "${LLAMA_RUNTIME}"
  printf '%s\n' '  test -f "$4/$name" || exit 7'
  printf '%s\n' 'done'
} > "${fake_gui}"
chmod 755 "${fake_gui}"

source_dir="${fixture}/source"
write_pack "${source_dir}"
canonical_source=$(cd "${source_dir}" && pwd -P)
output_dir="${fixture}/output"
marker="${fixture}/verified-source"
SAGE_GUI_BIN="${fake_gui}" PACK_TEST_MARKER="${marker}" \
  "${SCRIPT}" v12.0.0-rc.1 "${source_dir}" "${output_dir}" \
  >"${fixture}/package.stdout" 2>"${fixture}/package.stderr"
test "$(cat "${marker}")" = "${canonical_source}"

pack_name="SAGE-Offline-Model-Pack-v12.0.0-rc.1-macOS-${ARCH}"
archive="${output_dir}/${pack_name}.tar.gz"
test -s "${archive}"
test -s "${archive}.sha256"
(
  cd "${output_dir}"
  shasum -a 256 -c "${pack_name}.tar.gz.sha256" >/dev/null
)
"${VERIFY}" v12.0.0-rc.1 "${ARCH}" "${archive}"

extract="${fixture}/extract"
mkdir -p "${extract}"
/usr/bin/tar -xzf "${archive}" -C "${extract}"
pack="${extract}/${pack_name}"
test -d "${pack}"
for name in ollama-darwin.tgz "${LLAMA_RUNTIME}" nomic-embed-text.gguf bge-reranker-v2-m3-Q8_0.gguf; do
  cmp -s "${source_dir}/${name}" "${pack}/${name}"
done
for name in MANIFEST.json SHA256SUMS; do
  test -s "${pack}/${name}"
done
(
  cd "${pack}"
  shasum -a 256 -c SHA256SUMS >/dev/null
)
python3 - "${pack}" "${ARCH}" "${LLAMA_RUNTIME}" <<'PY'
import json
import os
import sys

pack, arch, llama = sys.argv[1:4]
manifest = json.load(open(os.path.join(pack, "MANIFEST.json")))
if manifest.get("schema") != "dev.sage.native-shell.macos-offline-pack/v1":
    raise SystemExit("unexpected manifest schema")
if manifest.get("version") != "12.0.0-rc.1" or manifest.get("arch") != arch:
    raise SystemExit("manifest version or architecture mismatch")
files = manifest.get("files")
expected = [
    "ollama-darwin.tgz",
    llama,
    "nomic-embed-text.gguf",
    "bge-reranker-v2-m3-Q8_0.gguf",
]
if [item.get("name") for item in files] != expected:
    raise SystemExit("manifest artifact order or names changed")
for item in files:
    if item.get("size_bytes") != os.path.getsize(os.path.join(pack, item["name"])):
        raise SystemExit("manifest size mismatch")
    if len(item.get("sha256", "")) != 64:
        raise SystemExit("manifest checksum is malformed")
PY
echo "offline pack packaging created a verified archive, manifest, and checksums"

if SAGE_OFFLINE_PACK_ARCH=ppc SAGE_GUI_BIN="${fake_gui}" PACK_TEST_MARKER="${fixture}/unused" \
  "${SCRIPT}" 12.0.0 "${source_dir}" "${fixture}/bad-arch" \
  >"${fixture}/bad-arch.stdout" 2>"${fixture}/bad-arch.stderr"; then
  echo "packaging unexpectedly accepted an unsupported architecture" >&2
  exit 1
fi
grep -Fq 'unsupported offline pack architecture: ppc' "${fixture}/bad-arch.stderr"

if [ "${ARCH}" = arm64 ]; then
  cross_dir="${fixture}/cross-source"
  mkdir -p "${cross_dir}"
  for name in ollama-darwin.tgz llama-b9870-bin-macos-x64.tar.gz nomic-embed-text.gguf bge-reranker-v2-m3-Q8_0.gguf; do
    printf 'fixture bytes for %s\n' "${name}" > "${cross_dir}/${name}"
  done
  cross_marker="${fixture}/cross-verifier-ran"
  cross_output="${fixture}/cross-out"
  SAGE_OFFLINE_PACK_ARCH=x86_64 SAGE_GUI_BIN="${fake_gui}" PACK_TEST_MARKER="${cross_marker}" \
    "${SCRIPT}" v12.0.0-rc.1 "${cross_dir}" "${cross_output}" \
    >"${fixture}/cross.stdout" 2>"${fixture}/cross.stderr"
  test ! -e "${cross_marker}"
  cross_archive="${cross_output}/SAGE-Offline-Model-Pack-v12.0.0-rc.1-macOS-x86_64.tar.gz"
  test -s "${cross_archive}"
  "${VERIFY}" v12.0.0-rc.1 x86_64 "${cross_archive}"

  corrupt_cross_dir="${fixture}/cross-corrupt"
  mkdir -p "${corrupt_cross_dir}"
  for name in ollama-darwin.tgz llama-b9870-bin-macos-x64.tar.gz nomic-embed-text.gguf bge-reranker-v2-m3-Q8_0.gguf; do
    cp -p "${cross_dir}/${name}" "${corrupt_cross_dir}/${name}"
  done
  printf 'x' >> "${corrupt_cross_dir}/llama-b9870-bin-macos-x64.tar.gz"
  if SAGE_OFFLINE_PACK_ARCH=x86_64 SAGE_GUI_BIN="${fake_gui}" PACK_TEST_MARKER="${fixture}/unused" \
    "${SCRIPT}" 12.0.0 "${corrupt_cross_dir}" "${fixture}/cross-corrupt-out" \
    >"${fixture}/cross.stdout" 2>"${fixture}/cross.stderr"; then
    echo "cross-architecture packaging unexpectedly accepted changed bytes" >&2
    exit 1
  fi
  grep -Fq 'size mismatch' "${fixture}/cross.stderr"
else
  if SAGE_OFFLINE_PACK_ARCH=arm64 SAGE_GUI_BIN="${fake_gui}" PACK_TEST_MARKER="${fixture}/unused" \
    "${SCRIPT}" 12.0.0 "${source_dir}" "${fixture}/cross-out" \
    >"${fixture}/cross.stdout" 2>"${fixture}/cross.stderr"; then
    echo "packaging unexpectedly accepted arm64 from an x86_64 host" >&2
    exit 1
  fi
  grep -Fq 'cannot package arm64 from an x86_64 host' "${fixture}/cross.stderr"
fi

if "${SCRIPT}" 12.1.0 "${source_dir}" "${fixture}/bad-version" \
  >"${fixture}/bad-version.stdout" 2>"${fixture}/bad-version.stderr"; then
  echo "packaging unexpectedly accepted a non-v12 version" >&2
  exit 1
fi
grep -Fq 'usage:' "${fixture}/bad-version.stderr"

missing_dir="${fixture}/missing"
write_pack "${missing_dir}"
rm "${missing_dir}/${LLAMA_RUNTIME}"
if SAGE_GUI_BIN="${fake_gui}" PACK_TEST_MARKER="${fixture}/unused" \
  "${SCRIPT}" 12.0.0 "${missing_dir}" "${fixture}/missing-out" \
  >"${fixture}/missing.stdout" 2>"${fixture}/missing.stderr"; then
  echo "packaging unexpectedly accepted a missing artifact" >&2
  exit 1
fi
grep -Fq 'missing or non-regular pack artifact' "${fixture}/missing.stderr"

extra_dir="${fixture}/extra"
write_pack "${extra_dir}"
printf 'unexpected\n' > "${extra_dir}/unexpected.bin"
if SAGE_GUI_BIN="${fake_gui}" PACK_TEST_MARKER="${fixture}/unused" \
  "${SCRIPT}" 12.0.0 "${extra_dir}" "${fixture}/extra-out" \
  >"${fixture}/extra.stdout" 2>"${fixture}/extra.stderr"; then
  echo "packaging unexpectedly accepted an extra source file" >&2
  exit 1
fi
grep -Fq 'unexpected file in source pack' "${fixture}/extra.stderr"

inside_dir="${fixture}/inside"
write_pack "${inside_dir}"
if SAGE_GUI_BIN="${fake_gui}" PACK_TEST_MARKER="${fixture}/unused" \
  "${SCRIPT}" 12.0.0 "${inside_dir}" "${inside_dir}/output" \
  >"${fixture}/inside.stdout" 2>"${fixture}/inside.stderr"; then
  echo "packaging unexpectedly accepted an output directory inside the source pack" >&2
  exit 1
fi
grep -Fq 'output directory must be outside the source pack' "${fixture}/inside.stderr"
test ! -e "${inside_dir}/output"

bad_pins="${fixture}/bad-pins.json"
python3 - "${pins_file}" "${bad_pins}" "${ARCH}" <<'PY'
import json
import pathlib
import sys

source, destination, arch = sys.argv[1:4]
document = json.loads(pathlib.Path(source).read_text())
document["architectures"][arch].pop()
pathlib.Path(destination).write_text(json.dumps(document, indent=2) + "\n")
PY
bad_pins_marker="${fixture}/bad-pins-verifier-ran"
if SAGE_OFFLINE_PACK_PINS_FILE="${bad_pins}" SAGE_GUI_BIN="${fake_gui}" \
  PACK_TEST_MARKER="${bad_pins_marker}" \
  "${SCRIPT}" 12.0.0 "${source_dir}" "${fixture}/bad-pins-out" \
  >"${fixture}/bad-pins.stdout" 2>"${fixture}/bad-pins.stderr"; then
  echo "packaging unexpectedly accepted an incomplete pins file" >&2
  exit 1
fi
grep -Fq 'offline pack pins file is invalid' "${fixture}/bad-pins.stderr"
test ! -e "${bad_pins_marker}"
test ! -e "${fixture}/bad-pins-out"

echo "macOS offline pack packaging contract tests passed"
