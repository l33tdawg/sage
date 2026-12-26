#!/usr/bin/env bash
# Shared macOS hdiutil helpers. Safe to source from scripts using bash 3.2.

# hdiutil attach can fail transiently on busy or tightly provisioned hosted
# runners with EAGAIN ("Resource temporarily unavailable") or EBUSY
# ("Resource busy"). Retry only those exact failures so deterministic errors
# still surface immediately and retain their stdout/stderr streams.
sage_hdiutil_attach() {
  local max_attempts=${SAGE_HDIUTIL_ATTACH_ATTEMPTS:-5}
  local retry_delay=${SAGE_HDIUTIL_ATTACH_RETRY_SECONDS:-1}
  local hdiutil_bin=${SAGE_HDIUTIL_BIN:-hdiutil}
  local attempt=1
  local stdout_file stderr_file status diagnostics

  case "${max_attempts}" in
    ''|*[!0-9]*|0) max_attempts=5 ;;
  esac
  case "${retry_delay}" in
    ''|*[!0-9]*) retry_delay=1 ;;
  esac

  while :; do
    stdout_file=$(mktemp "${TMPDIR:-/tmp}/sage-hdiutil-attach.stdout.XXXXXX") || return 1
    stderr_file=$(mktemp "${TMPDIR:-/tmp}/sage-hdiutil-attach.stderr.XXXXXX") || {
      rm -f -- "${stdout_file}"
      return 1
    }

    if "${hdiutil_bin}" attach "$@" >"${stdout_file}" 2>"${stderr_file}"; then
      cat "${stdout_file}"
      cat "${stderr_file}" >&2
      rm -f -- "${stdout_file}" "${stderr_file}"
      return 0
    else
      status=$?
    fi

    diagnostics=$(cat "${stdout_file}" "${stderr_file}" 2>/dev/null || true)
    case "${diagnostics}" in
      *"Resource temporarily unavailable"*|*"Resource busy"*)
        if [ "${attempt}" -lt "${max_attempts}" ]; then
          rm -f -- "${stdout_file}" "${stderr_file}"
          printf 'hdiutil attach attempt %s/%s hit transient macOS resource contention; retrying in %ss\n' \
            "${attempt}" "${max_attempts}" "${retry_delay}" >&2
          if [ "${retry_delay}" -gt 0 ]; then
            sleep "${retry_delay}"
          fi
          attempt=$((attempt + 1))
          continue
        fi
        ;;
    esac

    cat "${stdout_file}"
    cat "${stderr_file}" >&2
    rm -f -- "${stdout_file}" "${stderr_file}"
    return "${status}"
  done
}
