#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
HELPER="${REPO_ROOT}/scripts/macos-hdiutil.sh"
WRAPPER="${REPO_ROOT}/scripts/macos-hdiutil-wrapper.sh"
FIXTURE=$(mktemp -d "${TMPDIR:-/tmp}/sage-macos-hdiutil-test.XXXXXX")
trap 'rm -rf -- "${FIXTURE}"' EXIT INT TERM

MOCK_BIN="${FIXTURE}/mock-bin"
COUNTER="${FIXTURE}/attach.count"
LOG="${FIXTURE}/commands.log"
mkdir -p "${MOCK_BIN}"

bash -n "${HELPER}"
bash -n "${WRAPPER}"

cat > "${MOCK_BIN}/hdiutil" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
count=0
if [ -f "${SAGE_TEST_HDIUTIL_COUNTER}" ]; then
  read -r count < "${SAGE_TEST_HDIUTIL_COUNTER}"
fi
count=$((count + 1))
printf '%s\n' "${count}" > "${SAGE_TEST_HDIUTIL_COUNTER}"
printf 'hdiutil %s\n' "$*" >> "${SAGE_TEST_HDIUTIL_LOG}"
if [ "${count}" -le "${SAGE_TEST_HDIUTIL_FAILURES:-0}" ]; then
  printf 'stdout from failed attempt %s\n' "${count}"
  printf 'hdiutil: attach failed - %s\n' \
    "${SAGE_TEST_HDIUTIL_ERROR:-Resource temporarily unavailable}" >&2
  exit "${SAGE_TEST_HDIUTIL_STATUS:-1}"
fi
printf 'attached attempt %s args=%s\n' "${count}" "$*"
SH

cat > "${MOCK_BIN}/sleep" <<'SH'
#!/usr/bin/env bash
printf 'sleep %s\n' "$*" >> "${SAGE_TEST_HDIUTIL_LOG}"
SH
chmod +x "${MOCK_BIN}/hdiutil" "${MOCK_BIN}/sleep"

export SAGE_TEST_HDIUTIL_COUNTER="${COUNTER}"
export SAGE_TEST_HDIUTIL_LOG="${LOG}"

invoke_attach() {
  env PATH="${MOCK_BIN}:${PATH}" \
    bash -c '. "$1"; shift; sage_hdiutil_attach "$@"' _ "${HELPER}" "$@"
}

invoke_wrapper() {
  env PATH="${MOCK_BIN}:${PATH}" \
    SAGE_HDIUTIL_REAL_BIN="${MOCK_BIN}/hdiutil" \
    SAGE_HDIUTIL_HELPER="${HELPER}" \
    "${WRAPPER}" "$@"
}

reset_case() {
  rm -f -- "${COUNTER}" "${LOG}"
  export SAGE_TEST_HDIUTIL_FAILURES=0
  export SAGE_TEST_HDIUTIL_ERROR="Resource temporarily unavailable"
  export SAGE_TEST_HDIUTIL_STATUS=1
  export SAGE_HDIUTIL_ATTACH_ATTEMPTS=5
  export SAGE_HDIUTIL_ATTACH_RETRY_SECONDS=1
}

reset_case
invoke_attach -readonly -mountpoint "${FIXTURE}/mnt" "${FIXTURE}/SAGE.dmg" \
  >"${FIXTURE}/stdout" 2>"${FIXTURE}/stderr"
test "$(cat "${COUNTER}")" = 1
grep -Fq "attached attempt 1 args=attach -readonly -mountpoint ${FIXTURE}/mnt ${FIXTURE}/SAGE.dmg" \
  "${FIXTURE}/stdout"
test ! -s "${FIXTURE}/stderr"
! grep -Eq '^sleep ' "${LOG}"
grep -Eq '^hdiutil attach -readonly -mountpoint ' "${LOG}"

reset_case
export SAGE_TEST_HDIUTIL_FAILURES=2
invoke_attach -readonly -nobrowse "${FIXTURE}/SAGE.dmg" \
  >"${FIXTURE}/stdout" 2>"${FIXTURE}/stderr"
test "$(cat "${COUNTER}")" = 3
grep -Fq 'attached attempt 3 args=attach -readonly -nobrowse ' "${FIXTURE}/stdout"
test "$(grep -Fc 'hit transient macOS resource contention' "${FIXTURE}/stderr")" = 2
test "$(grep -Ec '^sleep 1$' "${LOG}")" = 2

reset_case
export SAGE_TEST_HDIUTIL_FAILURES=1
export SAGE_TEST_HDIUTIL_ERROR="Resource busy"
invoke_attach "${FIXTURE}/SAGE.dmg" >"${FIXTURE}/stdout" 2>"${FIXTURE}/stderr"
test "$(cat "${COUNTER}")" = 2
grep -Fq 'attached attempt 2 args=' "${FIXTURE}/stdout"
test "$(grep -Fc 'hit transient macOS resource contention' "${FIXTURE}/stderr")" = 1

reset_case
export SAGE_TEST_HDIUTIL_FAILURES=1
export SAGE_TEST_HDIUTIL_ERROR="No such file or directory"
export SAGE_TEST_HDIUTIL_STATUS=16
set +e
invoke_attach "${FIXTURE}/missing.dmg" >"${FIXTURE}/stdout" 2>"${FIXTURE}/stderr"
status=$?
set -e
test "${status}" -eq 16
test "$(cat "${COUNTER}")" = 1
grep -Fq 'stdout from failed attempt 1' "${FIXTURE}/stdout"
grep -Fq 'hdiutil: attach failed - No such file or directory' "${FIXTURE}/stderr"
! grep -Fq 'hit transient' "${FIXTURE}/stderr"
! grep -Eq '^sleep ' "${LOG}"

reset_case
export SAGE_TEST_HDIUTIL_FAILURES=3
export SAGE_HDIUTIL_ATTACH_ATTEMPTS=3
set +e
invoke_attach "${FIXTURE}/contended.dmg" >"${FIXTURE}/stdout" 2>"${FIXTURE}/stderr"
status=$?
set -e
test "${status}" -eq 1
test "$(cat "${COUNTER}")" = 3
test "$(grep -Fc 'hit transient macOS resource contention' "${FIXTURE}/stderr")" = 2
grep -Fq 'hdiutil: attach failed - Resource temporarily unavailable' "${FIXTURE}/stderr"
grep -Fq 'stdout from failed attempt 3' "${FIXTURE}/stdout"
test "$(grep -Ec '^sleep 1$' "${LOG}")" = 2

reset_case
export SAGE_TEST_HDIUTIL_FAILURES=1
invoke_wrapper attach -readonly -nobrowse "${FIXTURE}/wrapper.dmg" \
  >"${FIXTURE}/stdout" 2>"${FIXTURE}/stderr"
test "$(cat "${COUNTER}")" = 2
grep -Fq 'attached attempt 2 args=attach -readonly -nobrowse ' "${FIXTURE}/stdout"
test "$(grep -Fc 'hit transient macOS resource contention' "${FIXTURE}/stderr")" = 1

reset_case
invoke_wrapper info >"${FIXTURE}/stdout" 2>"${FIXTURE}/stderr"
test "$(cat "${COUNTER}")" = 1
grep -Fq 'attached attempt 1 args=info' "${FIXTURE}/stdout"
grep -Fxq 'hdiutil info' "${LOG}"
test ! -s "${FIXTURE}/stderr"

echo "macOS hdiutil retry helper tests passed"
