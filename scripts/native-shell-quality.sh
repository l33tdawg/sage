#!/usr/bin/env bash
# Reproducible local/CI compile-time gate for the additive native shell. Signing,
# install, accessibility, and performance evidence remain platform release gates.

set -euo pipefail

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
MANIFEST=${REPO_ROOT}/desktop/sage-shell/Cargo.toml
TEMP_GOCACHE=
if [ -z "${GOCACHE:-}" ]; then
  TEMP_GOCACHE=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-shell-gocache.XXXXXX")
  SHELL_GOCACHE=${TEMP_GOCACHE}
else
  SHELL_GOCACHE=${GOCACHE}
fi
SHELL_TEST_DIR=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-shell-test.XXXXXX")
SAGE_GUI_TEST_BIN=${SHELL_TEST_DIR}/sage-gui.test
if [ "${OS:-}" = "Windows_NT" ]; then
  SAGE_GUI_TEST_BIN=${SAGE_GUI_TEST_BIN}.exe
fi
cleanup_test_binary() {
  rm -f -- "${SAGE_GUI_TEST_BIN}"
  rmdir -- "${SHELL_TEST_DIR}" 2>/dev/null || true
  if [ -n "${TEMP_GOCACHE}" ]; then
    rm -rf -- "${TEMP_GOCACHE}"
  fi
}
trap cleanup_test_binary EXIT INT TERM

cd "${REPO_ROOT}"

node --test scripts/offline-pack-pins.test.mjs
node --test scripts/native-shell-production.test.mjs
scripts/native-shell-macos-host.test.sh
scripts/macos-hdiutil.test.sh
python3 scripts/verify-native-shell-macos-promotion.test.py
python3 scripts/record-native-shell-macos-production-rollout-stage.test.py
python3 scripts/verify-native-shell-macos-release-handoff.test.py
python3 scripts/evaluate-native-shell-macos-performance.test.py
python3 scripts/record-native-shell-macos-performance-qualification.test.py
python3 scripts/verify-native-shell-macos-offline.test.py
python3 scripts/record-native-shell-macos-offline-qualification.test.py
python3 scripts/verify-native-shell-macos-accessibility.test.py
python3 scripts/record-native-shell-macos-accessibility-qualification.test.py
env GOCACHE="${SHELL_GOCACHE}" go test ./internal/shellcontrol -count=1
env GOCACHE="${SHELL_GOCACHE}" go test ./cmd/sage-gui \
  -run 'Test(LocalAgentKeyResolver|ShellStartupProof)' -count=1
if [ "$(uname -s)" = "Darwin" ]; then
  env GOCACHE="${SHELL_GOCACHE}" go test ./internal/appupdate ./internal/updateprocess ./cmd/sage-update-helper -count=1
  env GOCACHE="${SHELL_GOCACHE}" go test ./web -count=1 -run '^(TestPendingUpdateConflict|TestHandleRestart|TestHandleApplyUpdate)'
fi
env GOCACHE="${SHELL_GOCACHE}" go test -c ./cmd/sage-gui -o "${SAGE_GUI_TEST_BIN}"
scripts/acceptance-endpoint-guard.sh "${SAGE_GUI_TEST_BIN}" \
  -test.run '^TestSelfHealKnownMCPConfigs_' -test.count=1

cargo fmt --manifest-path "${MANIFEST}" -- --check
cargo clippy --locked --manifest-path "${MANIFEST}" --all-targets -- -D warnings
cargo test --locked --manifest-path "${MANIFEST}"
cargo build --locked --release --manifest-path "${MANIFEST}"

# Package builds embed only a staged same-platform daemon. Keeping this outside
# the compile gate lets contributors run Rust checks without leaving a binary
# in the working tree, while CI's package job exercises the real bundle path.
scripts/stage-native-shell-daemon.sh "$(rustc -vV | sed -n 's/^host: //p')"
scripts/verify-native-shell-bundle.test.sh
scripts/native-shell-macos-blank-idle.test.sh
scripts/native-shell-macos-launchservices-smoke.test.sh
if [ "$(uname -s)" = "Darwin" ]; then
  scripts/package-native-shell-macos-production.test.sh
  scripts/package-macos-offline-pack.test.sh
  scripts/verify-macos-offline-pack.test.sh
fi
scripts/prepare-tauri-appimage-tools.test.sh

bash -n scripts/acceptance-endpoint-guard.sh
