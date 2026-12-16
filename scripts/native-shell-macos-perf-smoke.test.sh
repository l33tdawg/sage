#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
HARNESS="${ROOT}/scripts/native-shell-macos-perf-smoke.sh"
bash -n "${HARNESS}"

for required in \
  'RSS_CEILING_KIB=204800' \
  'native-shell-perf-evaluate.py' \
  'sample_processes' \
  'exec python3 -u - "${SHELL_EXECUTABLE}" "${BUNDLED_DAEMON}"' \
  'while True:' \
  'next_sample += 0.1' \
  'time.sleep(delay)' \
  'min_samples=60' \
  "awk 'NF && !seen[\$1]++ { n++ } END { print n+0 }'" \
  'stop_exact_pid' \
  'discover_daemon_pid' \
  'SAGE_CMT_RPC_ADDR=' \
  'SAGE_PERF_ROUTE' \
  'Contents/MacOS/sage-shell' \
  'Wait for the first in-process sample before starting the timed observation' \
  'ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)' \
  'libproc.proc_listallpids' \
  'libproc.proc_pidpath' \
  'libproc.proc_pidinfo' \
  'PROC_PIDTBSDINFO = 3' \
  'PROC_PIDTASKINFO = 4' \
  'libsystem.mach_timebase_info' \
  'full_path == shell_path' \
  'shell_comm = os.path.basename(shell_path).encode("utf-8", "surrogateescape")[:16]' \
  'if bsd.comm != shell_comm and bsd.comm != daemon_comm:' \
  'key = (pid, full_path, bsd.start_sec, bsd.start_usec)' \
  'if next_sample <= now:' \
  'missed = int((now - next_sample) / 0.1) + 1' \
  'process-samples.txt'; do
  if ! grep -Fq "${required}" "${HARNESS}"; then
    # A bare `grep -Fq` under `set -e` aborts with no output, which makes a
    # contract failure look like a crash. Say which invariant broke.
    echo "performance harness is missing a required invariant: ${required}" >&2
    exit 1
  fi
done

if grep -Fq 'list_matches "${STAGED_APP}/Contents/MacOS" -maxdepth 1 -type f' "${HARNESS}"; then
  echo 'macOS performance harness treats every MacOS file as the shell executable' >&2
  exit 1
fi

# 200 MiB exactly. This is the ceiling the framework decision rests on: the ADR
# rejected Electron at 358,720 KiB against it and selected Tauri at 142,544 KiB.
# A silently loosened ceiling would void that decision without anyone noticing.
python3 - "${HARNESS}" <<'PY'
import re, sys
src = open(sys.argv[1]).read()
m = re.search(r'^RSS_CEILING_KIB=(\d+)', src, re.M)
assert m, "the RSS ceiling is not declared as a literal"
assert int(m.group(1)) == 200 * 1024, f"ceiling is {m.group(1)} KiB, expected 204800 (200 MiB)"
start = src.index("sample_processes() {")
end = src.index("\n}\n", start)
sampler = src[start:end]
assert "subprocess" not in sampler and "pgrep" not in sampler, (
    "in-process sampler must not spawn per-sample lookup subprocesses"
)
assert "|| true" not in sampler, (
    "sampler must be exec'd so the saved PID terminates the Python process directly"
)
loop = sampler[sampler.index("while True:"):]
bsd_probe = loop.index("PROC_PIDTBSDINFO")
comm_filter = loop.index("bsd.comm != shell_comm")
path_probe = loop.index("libproc.proc_pidpath(pid")
assert bsd_probe < path_probe and comm_filter < path_probe, (
    "proc_pidpath must run only after the cheap kernel comm prefilter"
)
assert "else:\n        next_sample = time.monotonic()" not in sampler, (
    "an overslept absolute deadline must skip to the next slot instead of sampling twice"
)
python_code = sampler.split("<<'PY'\n", 1)[1].rsplit("\nPY", 1)[0]
compile(python_code, "native-shell-macos-perf-sampler", "exec")
PY

# Same containment rule as the other harnesses: exact executable paths only.
if grep -Eq 'pkill|killall|/proc/' "${HARNESS}"; then
  echo 'performance harness contains broad process-name cleanup' >&2
  exit 1
fi

if grep -Eq '(^|[^[:alnum:]_])(mapfile|readarray)([^[:alnum:]_]|$)' "${HARNESS}"; then
  echo 'performance harness uses bash 4 builtins unavailable on the system bash' >&2
  exit 1
fi

if ! grep -Eq 'SMOKE_ROOT=\$\(cd "\$\(mktemp -d.*\)" && pwd -P\)' "${HARNESS}"; then
  echo 'performance harness does not canonicalize its smoke root' >&2
  exit 1
fi

if grep -Fq 'time.sleep(0.35)' "${HARNESS}"; then
  echo 'performance harness still uses the slow sample cadence that starved Intel runners' >&2
  exit 1
fi

# Sampling must start only AFTER the app is renderable: this is a settled-state
# budget, not a startup transient, and sampling through boot would measure peak
# allocation instead.
python3 - "${HARNESS}" <<'PY'
import sys
src = open(sys.argv[1]).read()
ready = src.index('STATUS=$(query_status)')
sampler = src.index('measure_window 12 ')
assert ready < sampler, "sampling must start after the daemon reports a renderable state"
PY

fixture=$(mktemp -d "${TMPDIR:-/tmp}/sage-perf-fixture.XXXXXX")
trap 'rm -rf "${fixture}"' EXIT INT TERM
if "${HARNESS}" "${fixture}" 11.11.0-contract >"${fixture}/stdout" 2>"${fixture}/stderr"; then
  echo "performance harness unexpectedly accepted an empty bundle" >&2
  exit 1
fi
if [ "$(uname -s)" = "Darwin" ]; then
  grep -Fq 'expected exactly one staged macOS app' "${fixture}/stderr"
else
  grep -Fq 'requires macOS' "${fixture}/stderr"
fi

echo "native-shell macOS performance harness contract tests passed"
