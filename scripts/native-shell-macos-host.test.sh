#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
HELPER="${ROOT}/scripts/native-shell-macos-host.sh"
bash -n "${HELPER}"
# shellcheck source=native-shell-macos-host.sh
. "${HELPER}"

for case in \
  '11.26.5 15.8.3' \
  'v11.26.5 15.8.3' \
  '12.0.0-rc.1 26.0' \
  'v12.0.0 26.7.3' \
  '12.0.0 27.2.1'; do
  expected_version=${case%% *}
  host_version=${case##* }
  native_shell_require_supported_host_macos "${expected_version}" "${host_version}"
done

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-macos-host-floor.XXXXXX")
trap 'rm -rf "${fixture}"' EXIT INT TERM
if native_shell_require_supported_host_macos 12.0.0-rc.1 15.8.3 \
  >"${fixture}/stdout" 2>"${fixture}/stderr"; then
  echo "host floor accepted macOS 15 for v12" >&2
  exit 1
fi
grep -F 'require macOS 26 or later' "${fixture}/stderr" >/dev/null

if native_shell_require_supported_host_macos v12.0.0 unknown \
  >"${fixture}/stdout" 2>"${fixture}/stderr"; then
  echo "host floor accepted a malformed host version for v12" >&2
  exit 1
fi
grep -F 'require macOS 26 or later' "${fixture}/stderr" >/dev/null

echo "native-shell macOS 26 host floor tests passed"
