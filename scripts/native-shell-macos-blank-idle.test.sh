#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
HARNESS="${ROOT}/scripts/native-shell-macos-blank-idle.sh"
bash -n "${HARNESS}"

for required in \
  'Contents/Resources/binaries/sage-gui' \
  'Contents/MacOS/sage-shell' \
  'native-shell-perf-evaluate.py' \
  'SAGE_SMOKE_HOME' \
  'blank-idle.json' \
  'blank-shell'; do
  grep -Fq "${required}" "${HARNESS}"
done

if grep -Eq 'pkill|killall|/proc/' "${HARNESS}"; then
  echo 'blank-shell diagnostic contains broad process cleanup' >&2
  exit 1
fi
if grep -Eq '(^|[^[:alnum:]_])(mapfile|readarray)([^[:alnum:]_]|$)' "${HARNESS}"; then
  echo 'blank-shell diagnostic uses Bash 4 builtins unavailable on macOS' >&2
  exit 1
fi

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-blank-idle-fixture.XXXXXX")
trap 'rm -rf "${fixture}"' EXIT INT TERM
if "${HARNESS}" "${fixture}" >"${fixture}/stdout" 2>"${fixture}/stderr"; then
  echo "blank-shell diagnostic unexpectedly accepted an empty bundle" >&2
  exit 1
fi
if [ "$(uname -s)" = "Darwin" ]; then
  grep -Fq 'expected exactly one staged macOS app' "${fixture}/stderr"
else
  grep -Fq 'requires macOS' "${fixture}/stderr"
fi

echo "native-shell blank idle diagnostic contract tests passed"
