#!/usr/bin/env python3
"""Evaluate native-shell process samples against the v11.11 performance budgets.

Extracted from native-shell-macos-perf-smoke.sh so the threshold logic can be
tested directly, including the OVER-ceiling case. A harness whose failure path
has never executed is not evidence.

Blocking: incremental shell RSS <= 200 MiB. That ceiling is the premise of the
framework decision -- desktop-shell-decision.md rejected Electron at 358,720 KiB
against it and selected Tauri at 142,544 KiB -- so it is the one performance
number with a live decision riding on it.

Enforce settled idle CPU only for sustained samples on a named baseline.
Hosted-runner variance is wider than the 1% budget.

usage: native-shell-perf-evaluate.py <samples> <ceiling-kib> <out-json>
                                     <os-version> <os-build> <arch> <version>
                                     [--sustained [--baseline NAME]]
"""
import json
import math
import sys
from collections import defaultdict

samples_path, ceiling_kib, out_path = sys.argv[1], int(sys.argv[2]), sys.argv[3]
os_version, os_build, arch, expected_version = sys.argv[4], sys.argv[5], sys.argv[6], sys.argv[7]

mode = sys.argv[8:]
baseline = None
if len(mode) == 3 and mode[:2] == ["--sustained", "--baseline"]:
    baseline = mode[2].strip()
    if not baseline:
        raise SystemExit("baseline machine name required")
elif mode not in ([], ["--sustained"]):
    raise SystemExit("unexpected sampling mode")
sustained = bool(mode)
cpu_ceiling = 1.0

by_stamp = defaultdict(lambda: {"shell_rss": 0, "shell_cpu": 0.0, "daemon_rss": 0, "shell_pids": set()})
with open(samples_path) as handle:
    for line in handle:
        parts = line.rstrip("\n").split("\t")
        if len(parts) != 6:
            raise SystemExit("incomplete process sample")
        stamp, role, pid, _ppid, rss, cpu = parts
        if (role not in ("shell", "daemon") or not math.isfinite(float(stamp))
                or not math.isfinite(float(cpu)) or float(cpu) < 0 or int(rss) < 0):
            raise SystemExit("invalid process sample")
        bucket = by_stamp[stamp]
        if role == "shell":
            bucket["shell_rss"] += int(rss)
            bucket["shell_cpu"] += float(cpu)
            bucket["shell_pids"].add(pid)
        else:
            bucket["daemon_rss"] += int(rss)

if not by_stamp:
    print("no process samples were collected; the shell was never observed", file=sys.stderr)
    raise SystemExit(1)
if any(not b["shell_pids"] for b in by_stamp.values()):
    print("missing shell in process sample; daemon alone is not idle", file=sys.stderr)
    raise SystemExit(1)


# A partial or discontinuous recording cannot establish sustained idle use.
times = sorted(map(float, by_stamp))
span = times[-1] - times[0]
gap = max((b - a for a, b in zip(times, times[1:])), default=0)
if sustained and (span < 29 or gap > 1 or len(times) < 60):
    raise SystemExit("incomplete sustained observation: require 29 s coverage, 60 samples and <=1 s gaps")


def pct(values, p):
    ordered = sorted(values)
    if not ordered:
        return 0
    index = min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1))))
    return ordered[index]


shell_rss = [b["shell_rss"] for b in by_stamp.values()]
shell_cpu = [b["shell_cpu"] for b in by_stamp.values()]
daemon_rss = [b["daemon_rss"] for b in by_stamp.values()]
process_counts = [len(b["shell_pids"]) for b in by_stamp.values()]

rss_p50, rss_p95 = pct(shell_rss, 50), pct(shell_rss, 95)
cpu_p50, cpu_p95 = pct(shell_cpu, 50), pct(shell_cpu, 95)

# Renderable daemon status can precede WebKit startup. Preserve every sample
# in the existing metrics and show where bursts occur within each observation.
first = min(map(float, by_stamp))
windows = defaultdict(list)
for stamp, bucket in by_stamp.items():
    start = int((float(stamp) - first) // 3) * 3
    windows[start].append(bucket["shell_cpu"])

record = {
    "schema": "dev.sage.native-shell.macos-performance/v1",
    "os_version": os_version,
    "os_build": os_build,
    "arch": arch,
    "build_version": expected_version,
    "baseline_machine": baseline,
    "window": "sustained" if sustained else "after_ready",
    "span_seconds": round(span, 3),
    "max_gap_seconds": round(gap, 3),
    "samples": len(by_stamp),
    "shell_process_count_max": max(process_counts),
    "shell_rss_kib": {"p50": rss_p50, "p95": rss_p95, "max": max(shell_rss)},
    "shell_idle_cpu_percent": {"p50": round(cpu_p50, 2), "p95": round(cpu_p95, 2)},
    "shell_cpu_windows": [
        {"start_seconds": start, "samples": len(values),
         "p95_percent": round(pct(values, 95), 2)}
        for start, values in sorted(windows.items())
    ],
    "daemon_rss_kib_excluded_from_budget": {"p50": pct(daemon_rss, 50), "p95": pct(daemon_rss, 95)},
    "budgets": {
        "shell_rss_kib_ceiling": ceiling_kib,
        "shell_rss_blocking_from": "v11.11",
        "idle_cpu_percent_ceiling": cpu_ceiling,
        "idle_cpu_enforced": bool(baseline),
        "idle_cpu_blocking_from": "first-native-distribution-v12",
    },
    "measurement_limits": [
        "RSS covers processes running the exact shell executable path. macOS WebKit "
        "content/GPU/network processes are XPC services rather than children and are "
        "not attributed here; the ADR baseline of 142,544 KiB was likewise a single "
        "process, so this is comparable to it but is not whole-system cost.",
        "CPU covers the shell only. The fixed observation window does not verify "
        "WebKit interactivity or that a particular screen is open.",
    ],
}
with open(out_path, "w") as handle:
    json.dump(record, handle, indent=2, sort_keys=True)
    handle.write("\n")

print(json.dumps(record["shell_rss_kib"], sort_keys=True))
print(f"window={record['window']} samples={len(by_stamp)} shell_processes_max={max(process_counts)} "
      f"idle_cpu_p95={cpu_p95:.2f}% daemon_rss_p95={pct(daemon_rss, 95)} KiB")

if baseline and cpu_p95 > cpu_ceiling:
    print(f"shell idle CPU p95 {cpu_p95:g}% exceeds the {cpu_ceiling:g}% ceiling "
          f"on {baseline}", file=sys.stderr)
    raise SystemExit(1)
if rss_p95 > ceiling_kib:
    print(f"shell RSS p95 {rss_p95} KiB exceeds the {ceiling_kib} KiB ceiling that the "
          f"framework decision rests on", file=sys.stderr)
    raise SystemExit(1)
print(f"shell RSS p95 {rss_p95} KiB is within the {ceiling_kib} KiB ceiling "
      f"(ADR reference: Tauri 142,544 KiB, Electron rejected at 358,720 KiB)")
