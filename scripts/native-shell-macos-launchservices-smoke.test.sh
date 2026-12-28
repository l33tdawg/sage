#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
HARNESS="${ROOT}/scripts/native-shell-macos-launchservices-smoke.sh"
HELPER="${ROOT}/scripts/native-shell-macos-launchservices.swift"
bash -n "${HARNESS}"

for required in \
  'native-shell-macos-host.sh' \
  'native_shell_require_supported_host_macos' \
  'requires a disposable bundle identifier, not com.sage.brain' \
  'native-shell macOS LaunchServices smoke requires macOS' \
  'LaunchServices smoke refuses to use an app installed in /Applications' \
  'disposable app does not declare the sage URL scheme' \
  'SAGE_HOME=' \
  'REST_ADDR=127.0.0.1:' \
  'SAGE_CMT_RPC_ADDR=' \
  'SAGE_CMT_P2P_ADDR=' \
  'SSCP status schema is not exact' \
  'SSCP peer pid is not derivable' \
  'lsregister' \
  '-u "${APP}"' \
  '/usr/bin/open -a "${APP}"' \
  '-u "sage://search/agent-cold"' \
  'CEREBRUM - Search' \
  'CEREBRUM - Tasks' \
  'CEREBRUM - Memory explorer' \
  'sage://admin/root' \
  'sage://explore' \
  'agent-warm-2' \
  'warm-search-replace.json' \
  'route-restart.json' \
  'daemon restart did not produce a new process generation' \
  'dev.sage.native-shell.macos-launchservices-result/v1' \
  'launchservices-ax' \
  'refusing to signal pid'; do
  grep -Fq -- "${required}" "${HARNESS}" || {
    echo "LaunchServices harness is missing: ${required}" >&2
    exit 1
  }
done

# Containment: only exact executable paths may be signalled, and never by name.
if grep -Eq 'pkill|killall|/proc/' "${HARNESS}"; then
  echo 'LaunchServices harness contains broad process-name cleanup' >&2
  exit 1
fi
if grep -Fq 'com.sage.brain"' "${HARNESS}" && ! grep -Fq 'not com.sage.brain' "${HARNESS}"; then
  echo 'LaunchServices harness does not reject the production bundle identity' >&2
  exit 1
fi

# bash 3.2 is the system bash on an Apple runner; these builtins are not there.
if grep -Eq '(^|[^[:alnum:]_])(mapfile|readarray)([^[:alnum:]_]|$)' "${HARNESS}"; then
  echo 'LaunchServices harness uses bash 4 builtins unavailable on the system bash' >&2
  exit 1
fi

for required in \
  'AXEnhancedUserInterface' \
  'CEREBRUM - ' \
  'Filter memories by agent' \
  'Close setup' \
  '/usr/bin/open' \
  'focused_ms' \
  'matched_ms'; do
  grep -Fq -- "${required}" "${HELPER}" || {
    echo "LaunchServices accessibility helper is missing: ${required}" >&2
    exit 1
  }
done

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-launchservices-fixture.XXXXXX")
trap 'rm -rf "${fixture}"' EXIT INT TERM
mkdir -p "${fixture}/SAGE.app/Contents/MacOS" "${fixture}/SAGE.app/Contents/Resources/binaries"
printf '#!/bin/sh\nexit 0\n' > "${fixture}/SAGE.app/Contents/MacOS/sage-shell"
printf '#!/bin/sh\nexit 0\n' > "${fixture}/SAGE.app/Contents/Resources/binaries/sage-gui"
chmod +x "${fixture}/SAGE.app/Contents/MacOS/sage-shell" \
  "${fixture}/SAGE.app/Contents/Resources/binaries/sage-gui"
cat > "${fixture}/SAGE.app/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleIdentifier</key><string>com.sage.brain</string>
  <key>CFBundleShortVersionString</key><string>12.0.0-rc.1</string>
  <key>CFBundleExecutable</key><string>sage-shell</string>
  <key>CFBundleURLTypes</key>
  <array><dict><key>CFBundleURLSchemes</key><array><string>sage</string></array></dict></array>
</dict>
</plist>
PLIST

if "${HARNESS}" "${fixture}/SAGE.app" 12.0.0-rc.1 >"${fixture}/stdout" 2>"${fixture}/stderr"; then
  echo "LaunchServices harness unexpectedly accepted the production identifier" >&2
  exit 1
fi
if [ "$(uname -s)" = "Darwin" ]; then
  grep -Fq 'requires a disposable bundle identifier, not com.sage.brain' "${fixture}/stderr"
else
  grep -Fq 'requires macOS' "${fixture}/stderr"
fi

if [ "$(uname -s)" = "Darwin" ] && command -v swiftc >/dev/null 2>&1; then
  mkdir -p "${fixture}/swift-module-cache"
  swiftc -module-cache-path "${fixture}/swift-module-cache" \
    "${HELPER}" -o "${fixture}/launchservices-ax"
fi

echo "native-shell macOS LaunchServices harness contract tests passed"
