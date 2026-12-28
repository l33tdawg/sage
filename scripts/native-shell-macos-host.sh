#!/usr/bin/env bash
# Reject v12 native-shell runs on hosts below the macOS 26 deployment floor.
# Written for bash 3.2 because Apple-hosted runners use the system bash.

native_shell_require_supported_host_macos() {
  local expected_version=$1 host_version=$2 expected_major host_major
  expected_major=${expected_version#v}
  expected_major=${expected_major%%.*}
  case "${expected_major}" in
    ''|*[!0-9]*) return 0 ;;
  esac
  if [ "${expected_major}" -lt 12 ]; then
    return 0
  fi
  host_major=${host_version%%.*}
  case "${host_major}" in
    ''|*[!0-9]*) host_major=0 ;;
  esac
  if [ "${host_major}" -lt 26 ]; then
    echo "SAGE v12 native-shell checks require macOS 26 or later (host ${host_version})" >&2
    return 1
  fi
  return 0
}
