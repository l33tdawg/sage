#!/usr/bin/env bash
# Drive the performance evaluator directly with synthetic samples, so the
# BLOCKING path is exercised. The harness that produces these samples needs a
# real macOS runner; the evaluator does not, so its threshold logic is tested
# here on every platform.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
EVAL="${ROOT}/scripts/native-shell-perf-evaluate.py"
test -x "${EVAL}"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/sage-perf-eval.XXXXXX")
trap 'rm -rf "${WORK}"' EXIT INT TERM

# stamp \t role \t pid \t ppid \t rss \t cpu
samples() {
  local out=$1 shell_rss=$2
  {
    printf '1.000\tshell\t100\t1\t%s\t0.4\n' "${shell_rss}"
    printf '1.000\tdaemon\t200\t100\t70000\t1.1\n'
    printf '1.250\tshell\t100\t1\t%s\t0.5\n' "${shell_rss}"
    printf '1.250\tdaemon\t200\t100\t70100\t1.2\n'
  } > "${out}"
}

# --- under the ceiling: passes, and the daemon is excluded from the budget ---
samples "${WORK}/under.txt" 142544
python3 "${EVAL}" "${WORK}/under.txt" 204800 "${WORK}/under.json" 14.8 23J arm64 11.11.0 \
  > "${WORK}/under.out" 2>&1
grep -Fq "is within the 204800 KiB ceiling" "${WORK}/under.out"
python3 - "${WORK}/under.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
assert r["shell_rss_kib"]["p95"] == 142544, r["shell_rss_kib"]
assert r["daemon_rss_kib_excluded_from_budget"]["p95"] >= 70000, r
assert r["budgets"]["shell_rss_blocking_from"] == "v11.11", r["budgets"]
assert r["budgets"]["idle_cpu_blocking_from"] == "first-native-distribution-v12", r["budgets"]
assert r["shell_process_count_max"] == 1, r
PY

# --- over the ceiling: MUST fail. This is the path that makes the gate real. ---
samples "${WORK}/over.txt" 262144
if python3 "${EVAL}" "${WORK}/over.txt" 204800 "${WORK}/over.json" 14.8 23J arm64 11.11.0 \
  > "${WORK}/over.out" 2>&1; then
  echo "evaluator accepted an RSS p95 above the ceiling" >&2
  exit 1
fi
grep -Fq "exceeds the 204800 KiB ceiling" "${WORK}/over.out"

# The evidence record must still be written on failure, or a breach leaves no trace.
test -s "${WORK}/over.json"
python3 - "${WORK}/over.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
assert r["shell_rss_kib"]["p95"] == 262144, r["shell_rss_kib"]
PY

# --- exactly at the ceiling passes: the budget is "<=", not "<" ---
samples "${WORK}/edge.txt" 204800
python3 "${EVAL}" "${WORK}/edge.txt" 204800 "${WORK}/edge.json" 14.8 23J arm64 11.11.0 >/dev/null 2>&1

# --- no samples is a failure, not a silent pass ---
: > "${WORK}/empty.txt"
if python3 "${EVAL}" "${WORK}/empty.txt" 204800 "${WORK}/empty.json" 14.8 23J arm64 11.11.0 \
  > "${WORK}/empty.out" 2>&1; then
  echo "evaluator passed with zero samples; an unobserved shell is not a pass" >&2
  exit 1
fi
grep -Fq "no process samples" "${WORK}/empty.out"

# --- multiple shell processes are summed, not silently taking the first ---
{
  printf '1.000\tshell\t100\t1\t120000\t0.4\n'
  printf '1.000\tshell\t101\t100\t100000\t0.3\n'
} > "${WORK}/multi.txt"
if python3 "${EVAL}" "${WORK}/multi.txt" 204800 "${WORK}/multi.json" 14.8 23J arm64 11.11.0 \
  >/dev/null 2>&1; then
  echo "220000 KiB across two shell processes must breach a 204800 KiB ceiling" >&2
  exit 1
fi

# Keep startup in the full-run metric and distinguish later idle samples.
{
  printf '7.200\tshell\t100\t1\t120000\t19.0\n'
  printf '10.300\tshell\t100\t1\t120000\t0.2\n'
  printf '10.300\tshell\t101\t100\t10000\t0.1\n'
} > "${WORK}/startup.txt"
python3 "${EVAL}" "${WORK}/startup.txt" 204800 "${WORK}/startup.json" 14.8 23J arm64 11.11.0 >/dev/null
python3 - "${WORK}/startup.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
assert r["shell_idle_cpu_percent"]["p95"] == 19
assert r["shell_cpu_windows"] == [
    {"start_seconds": 0, "samples": 1, "p95_percent": 19},
    {"start_seconds": 3, "samples": 1, "p95_percent": 0.3},
]
PY
printf '11.500\tdaemon\t200\t100\t70000\t1.1\n' >> "${WORK}/startup.txt"
if python3 "${EVAL}" "${WORK}/startup.txt" 204800 "${WORK}/lost.json" 14.8 23J arm64 11.11.0 >/dev/null 2>&1; then
  echo "lost shell was counted as idle" >&2
  exit 1
fi

# Long gaps and late starts must not turn a partial observation into an
# apparent sustained idle result, even when the remaining samples are quiet.
python3 - "${WORK}" <<'PY'
import pathlib, sys
for mode in ("full", "gap", "short"):
    with (pathlib.Path(sys.argv[1]) / (mode + ".txt")).open("w") as samples:
        for i in range(120):
            if (mode == "gap" and 40 <= i < 46) or (mode == "short" and i < 8):
                continue
            print(i / 4, "shell", 100, 1, 120000, 1.3 if i >= 110 else 0.2,
                  sep="\t", file=samples)
PY
for partial in gap short; do
  if python3 "${EVAL}" "${WORK}/${partial}.txt" 204800 "${WORK}/${partial}.json" 14.8 23J arm64 11.11.0 --sustained >"${WORK}/${partial}.out" 2>&1; then
    echo "incomplete sustained sample passed: ${partial}" >&2
    exit 1
  fi
  grep -Fq "incomplete sustained observation" "${WORK}/${partial}.out"
done
python3 "${EVAL}" "${WORK}/full.txt" 204800 "${WORK}/full.json" 14.8 23J arm64 11.11.0 --sustained >/dev/null
python3 - "${WORK}/full.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
assert r["window"] == "sustained" and r["span_seconds"] == 29.75
assert r["max_gap_seconds"] == 0.25 and r["shell_idle_cpu_percent"]["p95"] == 1.3
PY

# The same sustained workload must fail on a named baseline, with its
# diagnostic report preserved. Startup must never qualify as idle.
baseline() {
  python3 "${EVAL}" "${WORK}/$1.txt" 204800 "${WORK}/$1-baseline.json" 14.8 23J arm64 12.0.0 "${@:2}"
}
if baseline full --sustained --baseline lab-mac >"${WORK}/cpu.out" 2>&1; then
  echo "sustained p95 above 1% passed" >&2
  exit 1
fi
grep -Fq "exceeds the 1% ceiling" "${WORK}/cpu.out"
if baseline under --baseline lab-mac >/dev/null 2>&1 || baseline full --sustained --baseline "  " >/dev/null 2>&1; then
  echo "invalid baseline accepted" >&2
  exit 1
fi
python3 - "${WORK}" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
assert not json.loads((root / "full.json").read_text())["budgets"]["idle_cpu_enforced"]
failed = json.loads((root / "full-baseline.json").read_text())
assert failed["baseline_machine"] == "lab-mac" and failed["budgets"]["idle_cpu_enforced"]
for mode, cpu in (("limit", 0.6), ("sum", 0.7), ("invalid", "NaN")):
    with (root / (mode + ".txt")).open("w") as out:
        for i in range(120):
            for role, pid, value in (("shell", 100, 0.4), ("shell", 101, cpu), ("daemon", 200, 35)):
                print(i / 4, role, pid, 1, 70000, value, sep="\t", file=out)
PY
baseline limit --sustained --baseline lab-mac >/dev/null
for mode in sum invalid; do
  if baseline "$mode" --sustained --baseline lab-mac >/dev/null 2>&1; then
    echo "incorrect CPU pass: $mode" >&2
    exit 1
  fi
done

echo "native-shell performance evaluator tests passed"
