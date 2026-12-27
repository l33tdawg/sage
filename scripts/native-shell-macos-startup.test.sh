#!/usr/bin/env bash
# Foreground test. Run manually on an unlocked macOS 26+ test desktop.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd -P)
work=$(mktemp -d "${TMPDIR:-/tmp}/sage-startup-test.XXXXXX")
trap 'rm -rf -- "${work}"' EXIT
mkdir -p "$work/tmp" "$work/cocoa"
xcrun clang -fobjc-arc -mmacosx-version-min=26.0 -framework AppKit -framework WebKit \
  -Wall -Wextra -Werror "$root/desktop/sage-shell/src/startup.m" \
  "$root/scripts/native-shell-macos-startup.test.m" -o "$work/TestStartup"
CFFIXED_USER_HOME="$work/cocoa" TMPDIR="$work/tmp" "$work/TestStartup"
