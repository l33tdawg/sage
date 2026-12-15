#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
HARNESS="${ROOT}/scripts/native-shell-linux-runtime-smoke.sh"
bash -n "${HARNESS}"

for required in \
  'sudo dpkg -i' \
  'sudo dpkg --remove' \
  'APPIMAGE_EXTRACT_AND_RUN=1' \
  'SAGE_CMT_RPC_ADDR=' \
  'SAGE_CMT_P2P_ADDR=' \
  'SSCP status schema is not exact' \
  'SSCP daemon is not renderable' \
  'SSCP startup proof is missing or malformed' \
  'shell-control.sock' \
  "stat -c '%a'" \
  'instance_generation' \
  'require_relaunch_exit' \
  'preserve.sentinel' \
  'matching_smoke_pids' \
  'APPIMAGE_GENERATION' \
  'REINSTALLED_GENERATION'; do
  grep -Fq "${required}" "${HARNESS}"
done

# Exercise the harness's actual status validator without installing packages.
python3 - "${HARNESS}" <<'PYTEST'
from pathlib import Path
import sys

source = Path(sys.argv[1]).read_text().split("query_status() {", 1)[1].split("<<'PY'\n", 1)[1].split("def read_exact(", 1)[0]
for candidate in ("11.26.1", "11.26.2", "12.0.0-rc.1", "12.0.0"):
    sys.argv = ["-", "unused", "http://127.0.0.1:9000", candidate]
    context = {}
    exec(source, context)
    status = dict(control_protocol=1, api_schema=1, min_shell_protocol=1,
                  max_shell_protocol=1, daemon_version=candidate, state="ready",
                  instance_generation="A"*43, ui_origin=sys.argv[2], startup_proof="a"*64)
    context["validate"](status)
    for wrong in ("11.11.0-ci.1", "12.0.0-rc.2", candidate + "+other", None):
        try:
            context["validate"](dict(status, daemon_version=wrong))
        except ValueError as err:
            if "daemon version mismatch" not in str(err):
                raise
        else:
            raise AssertionError(f"{candidate} accepted {wrong}")
PYTEST

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-native-runtime-fixture.XXXXXX")
trap 'rm -rf "${fixture}"' EXIT INT TERM
if "${HARNESS}" "${fixture}" 12.0.0 >"${fixture}/stdout" 2>"${fixture}/stderr"; then
  echo "runtime harness unexpectedly accepted an empty bundle" >&2
  exit 1
fi
if [ "$(uname -s)" = "Linux" ]; then
  grep -Fq 'expected exactly one Debian package' "${fixture}/stderr"
else
  grep -Fq 'requires Linux' "${fixture}/stderr"
fi

echo "native-shell Linux runtime harness contract tests passed"
