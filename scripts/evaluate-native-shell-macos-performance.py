#!/usr/bin/env python3
"""Evaluate all nine v12 macOS native-shell performance budgets from raw evidence.

usage:
  evaluate-native-shell-macos-performance.py <qualification-dir> <output-json> [expected-version]

The qualification directory contains qualification.json plus at least three
complete runs. Each run references raw outputs from the existing harnesses:

  process-samples.txt  native-shell-macos-perf-smoke.sh raw ps samples
  sustained.json       native-shell-perf-evaluate.py sustained report
  warm-focus.json      native-shell-macos-runtime-smoke.sh bound focus report
  recovery.json        first launch and post-reinstall AX observations, bound to warm focus
  startup.json         atlas-native.mjs populated result (250 committed tasks)
  navigation.jsonl     six matched atlas-native.mjs navigation runs
  presented.json       atlas-native.mjs 500 --presented result with
                       interactions[phase].frameOffsetsMs raw offsets

The evaluator recomputes percentiles, paired native overhead and presented FPS
from raw samples. It writes the verification receipt even when a measured
budget fails, then exits non-zero. Missing, malformed or unbound evidence is
rejected without a passing receipt.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import pathlib
import re
import sys
from collections import defaultdict

QUALIFICATION_SCHEMA = "dev.sage.native-shell.macos-performance-qualification/v1"
VERIFICATION_SCHEMA = "dev.sage.native-shell.macos-performance-verification/v1"
WARM_FOCUS_SCHEMA = "dev.sage.native-shell.macos-warm-focus/v1"
RECOVERY_SCHEMA = "dev.sage.native-shell.macos-installed-recovery/v2"
STARTUP_SCHEMA = "dev.sage.native-shell.macos-map-startup/v1"
GENERATION_RE = re.compile(r"[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]")
PRESENTED_SCHEMA = "dev.sage.native-shell.presented-frames/v1"
ARCHES = {"arm64"}
MIN_RUNS = 3
VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
MACOS_MAJOR_RE = re.compile(r"^(\d+)(?:\.|$)")

PRESENTED_PHASES = ("flow", "focus", "spin", "drag", "zoom", "playback")
BUDGETS = {
    "shell_rss_kib_p95": 204800,
    "shell_idle_cpu_p95_percent": 1.0,
    "warm_focus_p95_ms": 500.0,
    "cold_recovery_paint_p95_ms": 1000.0,
    "ready_to_interactive_p95_ms": 2000.0,
    "daemon_loss_to_recovery_ms": 2000.0,
    "input_response_p95_ms": 100.0,
    "native_overhead_p95_ms": 25.0,
    "frame_pacing_median_fps_min": 55.0,
}


def fail(message: str) -> None:
    raise SystemExit(f"macOS performance qualification rejected: {message}")


def require(condition: bool, message: str) -> None:
    if not condition:
        fail(message)


def read_json_file(path: pathlib.Path, *, strict_keys: bool = False) -> dict:
    def unique_keys(pairs: list[tuple[str, object]]) -> dict:
        result = dict(pairs)
        require(len(result) == len(pairs), f"{path}: duplicate JSON field")
        return result

    require(not path.is_symlink(), f"evidence must not be a symlink: {path}")
    require(path.is_file(), f"evidence file is missing: {path}")
    try:
        value = json.loads(path.read_text(), object_pairs_hook=unique_keys if strict_keys else None)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        fail(f"cannot read JSON evidence {path}: {error}")
    require(isinstance(value, dict), f"evidence is not a JSON object: {path}")
    return value


def resolve_reference(root: pathlib.Path, value: object, label: str) -> pathlib.Path:
    require(isinstance(value, str) and value, f"{label} must be a relative path")
    relative = pathlib.PurePosixPath(value)
    require(
        not relative.is_absolute()
        and all(part not in ("", ".", "..") for part in relative.parts),
        f"{label} must stay inside the qualification directory: {value!r}",
    )
    path = root.joinpath(*relative.parts)
    require(not path.is_symlink(), f"{label} must not be a symlink: {path}")
    require(path.is_file(), f"{label} is missing: {path}")
    resolved_root = root.resolve()
    resolved_path = path.resolve()
    require(
        resolved_path.is_relative_to(resolved_root),
        f"{label} escapes the qualification directory: {value!r}",
    )
    return path


def nonempty_text(value: object, label: str) -> str:
    require(isinstance(value, str) and value.strip(), f"{label} must be non-empty text")
    return value.strip()


def require_macos_26(value: object, label: str) -> str:
    text = nonempty_text(value, label)
    match = MACOS_MAJOR_RE.match(text)
    require(
        match is not None and int(match.group(1)) >= 26,
        f"{label} must be macOS 26 or later",
    )
    return text


def finite_number(value: object, label: str, minimum: float = 0.0) -> float:
    require(
        isinstance(value, (int, float)) and not isinstance(value, bool),
        f"{label} must be a finite number",
    )
    number = float(value)
    require(math.isfinite(number) and number >= minimum, f"{label} is out of range")
    return number


def sha256_text(value: object, label: str) -> str:
    require(
        isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None,
        f"{label} must be a lowercase SHA-256 digest",
    )
    return value


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def percentile_rounded(values: list[float], percent: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round((percent / 100.0) * (len(ordered) - 1))))
    return ordered[index]


def percentile_nearest_rank(values: list[float], percent: float) -> float:
    ordered = sorted(values)
    index = max(0, math.ceil((percent / 100.0) * len(ordered)) - 1)
    return ordered[min(index, len(ordered) - 1)]


def median(values: list[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def evaluate_process_samples(
    samples_path: pathlib.Path,
    sustained_path: pathlib.Path,
    version: str,
    host: dict,
    baseline_name: str,
) -> dict:
    report = read_json_file(sustained_path)
    require(
        report.get("schema") == "dev.sage.native-shell.macos-performance/v1",
        f"{sustained_path}: unsupported performance report schema",
    )
    require(report.get("window") == "sustained", f"{sustained_path}: expected sustained window")
    require(
        report.get("baseline_machine") == baseline_name,
        f"{sustained_path}: baseline machine does not match qualification",
    )
    require(report.get("build_version") == version, f"{sustained_path}: build version mismatch")
    require(report.get("arch") == host["arch"], f"{sustained_path}: architecture mismatch")
    for key in ("os_version", "os_build"):
        require(report.get(key) == host[key], f"{sustained_path}: {key} mismatch")
    require(
        isinstance(report.get("budgets"), dict)
        and report["budgets"].get("idle_cpu_enforced") is True,
        f"{sustained_path}: settled idle CPU is not marked enforced",
    )

    by_stamp: dict[str, dict] = defaultdict(
        lambda: {"shell_rss": 0, "shell_cpu": 0.0, "shell_pids": set()}
    )
    try:
        lines = samples_path.read_text().splitlines()
    except (OSError, UnicodeDecodeError) as error:
        fail(f"cannot read process samples {samples_path}: {error}")
    for line in lines:
        parts = line.split("\t")
        require(len(parts) == 6, f"{samples_path}: incomplete process sample")
        stamp, role, pid, _ppid, rss, cpu = parts
        try:
            stamp_value = float(stamp)
            cpu_value = float(cpu)
            rss_value = int(rss)
        except ValueError:
            fail(f"{samples_path}: non-numeric process sample")
        require(role in {"shell", "daemon"}, f"{samples_path}: invalid process role")
        require(
            math.isfinite(stamp_value)
            and math.isfinite(cpu_value)
            and cpu_value >= 0
            and rss_value >= 0,
            f"{samples_path}: invalid process measurement",
        )
        bucket = by_stamp[stamp]
        if role == "shell":
            bucket["shell_rss"] += rss_value
            bucket["shell_cpu"] += cpu_value
            bucket["shell_pids"].add(pid)

    require(by_stamp, f"{samples_path}: no process samples were collected")
    require(
        all(bucket["shell_pids"] for bucket in by_stamp.values()),
        f"{samples_path}: daemon-only sample is not a shell observation",
    )
    times = sorted(float(stamp) for stamp in by_stamp)
    span = times[-1] - times[0]
    gap = max((later - earlier for earlier, later in zip(times, times[1:])), default=0.0)
    require(
        span >= 29 and gap <= 1 and len(times) >= 60,
        f"{samples_path}: incomplete sustained observation",
    )

    shell_count = max(len(bucket["shell_pids"]) for bucket in by_stamp.values())
    require(
        report.get("shell_process_count_max") == shell_count,
        f"{sustained_path}: reported process count does not match raw samples",
    )
    rss_values = [bucket["shell_rss"] for bucket in by_stamp.values()]
    cpu_values = [bucket["shell_cpu"] for bucket in by_stamp.values()]
    rss_p95 = percentile_rounded(rss_values, 95)
    cpu_p95 = percentile_rounded(cpu_values, 95)
    reported_rss_section = report.get("shell_rss_kib")
    reported_cpu_section = report.get("shell_idle_cpu_percent")
    require(
        isinstance(reported_rss_section, dict)
        and isinstance(reported_cpu_section, dict),
        f"{sustained_path}: reported RSS/CPU summaries are missing",
    )
    reported_rss = reported_rss_section.get("p95")
    reported_cpu = reported_cpu_section.get("p95")
    require(
        reported_rss == rss_p95,
        f"{sustained_path}: reported RSS p95 does not match raw samples",
    )
    require(
        isinstance(reported_cpu, (int, float))
        and abs(float(reported_cpu) - cpu_p95) <= 0.011,
        f"{sustained_path}: reported CPU p95 does not match raw samples",
    )
    return {
        "rss_p95_kib": rss_p95,
        "cpu_p95_percent": cpu_p95,
        "samples": len(times),
        "span_seconds": round(span, 3),
        "max_gap_seconds": round(gap, 3),
        "shell_process_count_max": shell_count,
    }


def evaluate_warm_focus(path: pathlib.Path, version: str, candidate: dict) -> tuple[dict, tuple]:
    report = read_json_file(path)
    require(report.get("schema") == WARM_FOCUS_SCHEMA, f"{path}: unsupported warm-focus schema")
    require(report.get("version") == version, f"{path}: warm-focus version mismatch")
    for key in ("shell_sha256", "daemon_sha256", "dmg_sha256"):
        require(report.get(key) == candidate[key], f"{path}: warm-focus {key} mismatch")
    run_id = report.get("run_id")
    require(
        isinstance(run_id, str) and GENERATION_RE.fullmatch(run_id) is not None,
        f"{path}: warm-focus run_id must be the first-install SSCP generation",
    )

    def timings(values: object, label: str, count: int | None = None) -> list[float]:
        require(
            isinstance(values, list) and len(values) >= 20,
            f"{path}: {label} requires at least 20 raw observations",
        )
        if count is not None:
            require(len(values) == count, f"{path}: {label} count mismatch")
        numbers = [finite_number(value, f"{path}: {label}") for value in values]
        require(all(value > 0 for value in numbers), f"{path}: {label} must be positive")
        return numbers

    # The direct AX control is diagnostic only. Never credit it against the
    # budget. A secondary process may exit before or after its window focuses.
    direct = timings(report.get("direct_restore_ms"), "direct_restore_ms")
    cases = {}
    observations = []
    for name in ("background", "minimized"):
        case = report.get(name)
        require(isinstance(case, dict), f"{path}: missing {name} focus case")
        numeric = timings(case.get("samples_ms"), f"{name} samples_ms")
        timings(case.get("exit_ms"), f"{name} exit_ms", len(numeric))
        if name == "minimized":
            require(
                len(numeric) == len(observations[0]),
                f"{path}: unpaired background and minimized trials",
            )
            restored = timings(case.get("unminimized_ms"), "unminimized_ms", len(numeric))
            require(
                all(shown <= focused for shown, focused in zip(restored, numeric)),
                f"{path}: minimized focus reported before the window was restored",
            )
        observations.append(tuple(numeric))
        # Match the Swift warm-focus probe: the 10th and 19th fastest of
        # 20, or the same nearest-rank rule for larger sample sets.
        cases[name] = {
            "samples": len(numeric),
            "p50_ms": percentile_nearest_rank(numeric, 50),
            "p95_ms": percentile_nearest_rank(numeric, 95),
        }
    return {
        "run_id": run_id,
        "direct_restore_p95_ms": percentile_nearest_rank(direct, 95),
        "background": cases["background"],
        "minimized": cases["minimized"],
        "worst_p95_ms": max(cases["background"]["p95_ms"], cases["minimized"]["p95_ms"]),
    }, tuple(observations)


def evaluate_recovery(
    path: pathlib.Path,
    expected: dict,
    generations: set[str],
    observations: set[tuple[int, int]],
) -> tuple[float, list[float], list[float]]:
    report = read_json_file(path, strict_keys=True)
    require(set(report) == {*expected, "first_launch", "runs"}, f"{path}: missing or extra installed recovery fields")
    for key, value in expected.items():
        require(report[key] == value, f"{path}: installed recovery {key} mismatch")

    first = report["first_launch"]
    require(isinstance(first, dict) and set(first) == {"generation", "launch_ns", "starting_ns"}
            and first["generation"] == expected["run_id"], f"{path}: invalid first-launch SSCP binding")
    begin, end = first["launch_ns"], first["starting_ns"]
    require(type(begin) is int and type(end) is int and 0 < begin < end < 2**64,
            f"{path}: invalid first-launch monotonic integer nanoseconds")
    require((begin, end) not in observations, f"{path}: repeats first-launch timestamps")
    observations.add((begin, end))
    rows = report["runs"]
    require(isinstance(rows, list) and rows, f"{path}: missing installed recovery observations")
    clocks = ("launch_ns", "starting_ns", "loss_ns", "retrying_ns")
    fields = {"generation", "replacement_generation", *clocks}
    paints, losses = [], []
    for index, row in enumerate(rows, start=1):
        label = f"{path}: recovery sample {index}"
        require(isinstance(row, dict) and set(row) == fields, f"{label}: missing or extra fields")
        for key in ("generation", "replacement_generation"):
            generation = row[key]
            require(
                isinstance(generation, str) and GENERATION_RE.fullmatch(generation) is not None,
                f"{label}: malformed SSCP {key}",
            )
            require(generation not in generations, f"{label}: repeats SSCP {key}")
            generations.add(generation)

        times = tuple(row[key] for key in clocks)
        launch, starting, loss, retrying = times
        require(
            all(type(t) is int for t in times) and 0 < launch < starting < loss < retrying < 2**64,
            f"{label}: expected strictly increasing positive monotonic integer nanoseconds",
        )
        require((launch, starting) not in observations, f"{label}: repeats recovery timestamps")
        observations.add((launch, starting))
        require(end < launch, f"{label}: first launch must precede reinstall")
        # Subtract integer clock readings before converting: uptime can exceed
        # the range in which floating point distinguishes adjacent nanoseconds.
        paints.append((starting - launch) / 1_000_000)
        losses.append((retrying - loss) / 1_000_000)
    return (end - begin) / 1_000_000, paints, losses


def recovery_budgets(first_ms: float, paints: list[float], losses: list[float]) -> dict[str, float]:
    # Never let a fast reinstall hide a slow first launch, or count the first
    # launch in the denominator of the reinstall percentile.
    return {
        "cold_recovery_paint_p95_ms": max(first_ms, percentile_nearest_rank(paints, 95)),
        "daemon_loss_to_recovery_ms": max(losses),
    }


def evaluate_startup(path: pathlib.Path, version: str, daemon_sha: str, generations: set[str]) -> dict:
    report = read_json_file(path, strict_keys=True)
    require(report.get("schema") == STARTUP_SCHEMA, f"{path}: missing map startup evidence")
    require(report.get("version") == version, f"{path}: map startup daemon version mismatch")
    require(report.get("daemon_sha256") == daemon_sha, f"{path}: map startup daemon hash mismatch")
    generation = report.get("run_id")
    require(isinstance(generation, str) and GENERATION_RE.fullmatch(generation) is not None,
            f"{path}: invalid map startup SSCP generation")
    require(generation not in generations, f"{path}: repeated startup generation")
    generations.add(generation)
    # The returning demo checks two tasks. The populated probe commits and
    # reopens the entire 250-row Explorer page before reporting a map time.
    require(type(report.get("store_records")) is int and report["store_records"] == 250,
            f"{path}: expected the populated 250-task startup workload")
    launch = finite_number(report.get("launchToReadyMs"), f"{path}: launchToReadyMs")
    width = finite_number(report.get("readyObservationWidthMs"), f"{path}: readyObservationWidthMs")
    ready_ms = finite_number(
        report.get("readyToMapUpperMs"),
        f"{path}: readyToMapUpperMs",
    )
    require(0 < width <= min(launch, ready_ms), f"{path}: inconsistent ready observation window")
    stages = report.get("interactionsMs")
    require(isinstance(stages, dict) and set(stages) == {"map", "ownership", "back"},
            f"{path}: incomplete map startup interactions")
    for stage, value in stages.items():
        finite_number(value, f"{path}: interactionsMs.{stage}")
    return {"ready_to_map_upper_ms": ready_ms, "run_id": generation, "store_records": report["store_records"]}


def evaluate_navigation(path: pathlib.Path) -> dict:
    require(not path.is_symlink() and path.is_file(), f"navigation evidence missing: {path}")
    try:
        lines = [line for line in path.read_text().splitlines() if line.strip()]
    except (OSError, UnicodeDecodeError) as error:
        fail(f"cannot read navigation evidence {path}: {error}")
    require(len(lines) == 6, f"{path}: expected six matched navigation runs")
    rows = []
    for line in lines:
        try:
            row = json.loads(line)
        except json.JSONDecodeError as error:
            fail(f"{path}: invalid navigation JSON: {error}")
        require(isinstance(row, dict), f"{path}: navigation row is not an object")
        rows.append(row)

    browser = None
    worst_native = 0.0
    worst_overhead = 0.0
    batches = []
    for index in range(0, len(rows), 2):
        pair = rows[index:index + 2]
        mac, web = (pair[1], pair[0]) if index == 2 else (pair[0], pair[1])
        require(mac.get("engine") == "WKWebView", f"{path}: expected WKWebView run")
        browser_name = web.get("engine")
        require(
            isinstance(browser_name, str)
            and re.fullmatch(r"Chromium [0-9.]+", browser_name) is not None,
            f"{path}: expected visible Chromium comparison",
        )
        if browser is None:
            browser = browser_name
        require(browser_name == browser, f"{path}: browser version changed between pairs")
        for action in ("domains", "back"):
            native = mac.get(action)
            reference = web.get(action)
            for label, times in (("native", native), ("browser", reference)):
                require(
                    isinstance(times, list)
                    and len(times) == 25
                    and all(
                        isinstance(value, (int, float))
                        and not isinstance(value, bool)
                        and math.isfinite(value)
                        and value > 0
                        for value in times
                    ),
                    f"{path}: incomplete {label} timing series for {action}",
                )
            overhead = [native_value - reference_value for native_value, reference_value in zip(native, reference)]
            native_p95 = percentile_nearest_rank(native, 95)
            overhead_p95 = percentile_nearest_rank(overhead, 95)
            worst_native = max(worst_native, native_p95)
            worst_overhead = max(worst_overhead, overhead_p95)
            batches.append(
                {
                    "batch": index // 2 + 1,
                    "action": action,
                    "native_p95_ms": round(native_p95, 3),
                    "browser_p95_ms": round(percentile_nearest_rank(reference, 95), 3),
                    "overhead_p95_ms": round(overhead_p95, 3),
                    "pass": native_p95 <= BUDGETS["input_response_p95_ms"]
                    and overhead_p95 <= BUDGETS["native_overhead_p95_ms"],
                }
            )
    return {
        "browser_engine": browser,
        "worst_native_p95_ms": worst_native,
        "worst_overhead_p95_ms": worst_overhead,
        "batches": batches,
    }


def evaluate_presented(path: pathlib.Path, arch: str) -> dict:
    report = read_json_file(path)
    require(report.get("schema") == PRESENTED_SCHEMA, f"{path}: presented-frame schema mismatch")
    host = report.get("host")
    require(isinstance(host, dict) and host.get("arch") == arch, f"{path}: frame host architecture mismatch")
    interactions = report.get("interactions")
    require(isinstance(interactions, dict), f"{path}: presented interactions are missing")
    phase_fps = []
    total_gaps_over_100 = 0
    phase_summaries = {}
    for name in PRESENTED_PHASES:
        phase = interactions.get(name)
        require(isinstance(phase, dict), f"{path}: missing presented phase {name}")
        offsets = phase.get("frameOffsetsMs")
        require(
            isinstance(offsets, list) and len(offsets) >= 4,
            f"{path}: {name} requires raw frameOffsetsMs",
        )
        numeric = [
            finite_number(value, f"{path}: {name} frame offset")
            for value in offsets
        ]
        require(
            all(later >= earlier for earlier, later in zip(numeric, numeric[1:])),
            f"{path}: {name} frame offsets are not ordered",
        )
        span = numeric[-1] - numeric[0]
        require(span > 0, f"{path}: {name} has no frame span")
        gaps = [later - earlier for earlier, later in zip(numeric, numeric[1:])]
        fps = ((len(numeric) - 1) * 1000.0) / span
        gaps_over_100 = sum(gap > 100 for gap in gaps)
        phase_fps.append(fps)
        total_gaps_over_100 += gaps_over_100
        phase_summaries[name] = {
            "frames": len(numeric),
            "fps": round(fps, 2),
            "max_gap_ms": round(max(gaps), 2),
            "gaps_over_100": gaps_over_100,
        }
        reported_frames = phase.get("frames")
        if isinstance(reported_frames, int):
            require(
                reported_frames == len(numeric),
                f"{path}: {name} frame count does not match raw offsets",
            )
    median_fps = median(phase_fps)
    aggregate = report.get("aggregate")
    require(isinstance(aggregate, dict), f"{path}: missing presented aggregate")
    reported_fps = finite_number(aggregate.get("medianFps"), f"{path}: medianFps")
    require(
        abs(reported_fps - median_fps) <= 0.01,
        f"{path}: reported median FPS does not match raw frames",
    )
    require(
        aggregate.get("gapsOver100") == total_gaps_over_100,
        f"{path}: reported gaps do not match raw frames",
    )
    # A failing producer cannot be promoted by recalculating its summary.
    # A passing producer still has to pass the raw frame budget below.
    if median_fps >= BUDGETS["frame_pacing_median_fps_min"] and not total_gaps_over_100:
        require(aggregate.get("pass") is True, f"{path}: presented capture did not pass")
    store_records = None
    draws = report.get("draws")
    if isinstance(draws, dict) and "size" in draws:
        size = draws.get("size")
        require(
            isinstance(size, int) and not isinstance(size, bool) and size > 0,
            f"{path}: presented store size is invalid",
        )
        store_records = size
    return {
        "median_fps": median_fps,
        "gaps_over_100": total_gaps_over_100,
        "store_records": store_records,
        "phases": phase_summaries,
    }


def baseline_measurements(
    baseline: dict,
    observed: dict[str, float],
    dispositions: object,
) -> tuple[str, list[dict]]:
    name = nonempty_text(baseline.get("name"), "baseline.name")
    previous = baseline.get("previous_release")
    if previous in (None, ""):
        nonempty_text(baseline.get("missing_reason"), "baseline.missing_reason")
        return "missing-recorded", []
    nonempty_text(previous, "baseline.previous_release")
    measurements = baseline.get("measurements")
    require(isinstance(measurements, dict), "baseline.measurements must be an object")
    require(
        set(measurements) == set(observed),
        "baseline.measurements must cover exactly the nine performance measures",
    )
    if not isinstance(dispositions, dict):
        dispositions = {}
    regressions = []
    for metric, observed_value in observed.items():
        baseline_value = finite_number(
            measurements.get(metric),
            f"baseline.measurements.{metric}",
            minimum=0.000001 if metric == "frame_pacing_median_fps_min" else 0.0,
        )
        if metric == "frame_pacing_median_fps_min":
            regressed = observed_value < baseline_value * 0.90
        else:
            regressed = observed_value > baseline_value * 1.10
        if not regressed:
            continue
        disposition = dispositions.get(metric)
        if isinstance(disposition, dict):
            disposition = disposition.get("disposition")
        disposition = disposition.strip() if isinstance(disposition, str) else ""
        if metric == "frame_pacing_median_fps_min":
            percent = (
                None
                if baseline_value == 0
                else round((baseline_value - observed_value) / baseline_value * 100.0, 2)
            )
        else:
            percent = (
                None
                if baseline_value == 0
                else round((observed_value - baseline_value) / baseline_value * 100.0, 2)
            )
        regressions.append(
            {
                "metric": metric,
                "baseline": baseline_value,
                "observed": observed_value,
                "regression_percent": percent,
                "baseline_zero": baseline_value == 0,
                "disposition": disposition,
            }
        )
    return str(previous), regressions


def evaluate(root: pathlib.Path, expected_version: str | None) -> dict:
    require(root.is_dir() and not root.is_symlink(), f"qualification root is unavailable: {root}")
    root = root.resolve()
    qualification_path = root / "qualification.json"
    qualification = read_json_file(qualification_path)
    require(
        qualification.get("schema") == QUALIFICATION_SCHEMA,
        "unsupported qualification schema",
    )
    version = nonempty_text(qualification.get("version"), "version")
    require(
        VERSION_RE.fullmatch(version) is not None,
        f"version is not a qualified 12.0.x release: {version}",
    )
    if expected_version is not None:
        require(
            version == expected_version.removeprefix("v"),
            f"qualification version {version} does not match requested {expected_version}",
        )
    arch = nonempty_text(qualification.get("arch"), "arch")
    require(arch in ARCHES, f"unsupported architecture: {arch}")

    host = qualification.get("host")
    require(isinstance(host, dict), "host must be an object")
    host_name = nonempty_text(host.get("name"), "host.name")
    require(host.get("arch") == arch, "host.arch must match qualification arch")
    require_macos_26(host.get("os_version"), "host.os_version")
    for field in ("os_build", "chip", "gpu"):
        nonempty_text(host.get(field), f"host.{field}")
    finite_number(host.get("display_hz"), "host.display_hz", minimum=1.0)

    candidate = qualification.get("candidate")
    require(isinstance(candidate, dict), "candidate binding is missing")
    dmg_sha = sha256_text(candidate.get("dmg_sha256"), "candidate.dmg_sha256")
    shell_sha = sha256_text(candidate.get("shell_sha256"), "candidate.shell_sha256")
    daemon_sha = sha256_text(candidate.get("daemon_sha256"), "candidate.daemon_sha256")

    workload = qualification.get("workload")
    require(isinstance(workload, dict), "workload declaration is missing")
    nonempty_text(workload.get("description"), "workload.description")
    store_records = workload.get("store_records")
    require(
        isinstance(store_records, int)
        and not isinstance(store_records, bool)
        and store_records > 0,
        "workload.store_records must be a positive integer",
    )

    baseline = qualification.get("baseline")
    require(isinstance(baseline, dict), "baseline must be an object")
    baseline_name = nonempty_text(baseline.get("name"), "baseline.name")

    runs = qualification.get("runs")
    require(
        isinstance(runs, list) and len(runs) >= MIN_RUNS,
        f"at least {MIN_RUNS} complete benchmark runs are required",
    )

    process_results = []
    focus_results = []
    first_paints = []
    recovery_paints = []
    per_run_recovery = []
    recovery_losses = []
    startup_results = []
    navigation_results = []
    presented_results = []
    evidence_files = {
        "qualification.json": sha256_file(qualification_path),
    }
    seen_files = set()
    # Warm focus and every pre-loss/replacement pair must describe distinct
    # SSCP instances. The first-launch AX sample shares the warm-focus run_id.
    generations = set()
    focus_observations = set()
    recovery_observations = set()
    recovery_binding = {
        "schema": RECOVERY_SCHEMA,
        "version": version,
        "shell_sha256": shell_sha,
        "daemon_sha256": daemon_sha,
        "dmg_sha256": dmg_sha,
        "arch": arch,
        "os_version": host["os_version"],
        "os_build": host["os_build"],
        "baseline_machine": baseline_name,
    }
    for index, run in enumerate(runs, start=1):
        require(isinstance(run, dict), f"run {index}: must be an object")
        process = resolve_reference(root, run.get("process"), f"run {index} process")
        sustained = resolve_reference(root, run.get("sustained"), f"run {index} sustained")
        focus = resolve_reference(root, run.get("warm_focus"), f"run {index} warm_focus")
        recovery = resolve_reference(root, run.get("recovery"), f"run {index} recovery")
        startup = resolve_reference(root, run.get("startup"), f"run {index} startup")
        navigation = resolve_reference(root, run.get("navigation"), f"run {index} navigation")
        presented = resolve_reference(root, run.get("presented"), f"run {index} presented")
        for path in (
            process,
            sustained,
            focus,
            recovery,
            startup,
            navigation,
            presented,
        ):
            info = path.stat()
            identity = (info.st_dev, info.st_ino)
            require(identity not in seen_files, f"run {index} repeats an earlier run's evidence: {path}")
            seen_files.add(identity)
            evidence_files[path.relative_to(root).as_posix()] = sha256_file(path)

        process_results.append(
            evaluate_process_samples(process, sustained, version, host, baseline_name)
        )
        # A second path or a new label on the same timings is not another run.
        focus_result, observations = evaluate_warm_focus(focus, version, candidate)
        run_id = focus_result["run_id"]
        require(run_id not in generations, f"run {index} repeats warm-focus or recovery generation")
        generations.add(run_id)
        for batch in observations:
            require(batch not in focus_observations, f"run {index} repeats warm-focus samples")
            focus_observations.add(batch)
        focus_results.append(focus_result)
        first_paint, paints, losses = evaluate_recovery(
            recovery, {**recovery_binding, "run_id": run_id}, generations, recovery_observations
        )
        first_paints.append(first_paint)
        recovery_paints.extend(paints)
        recovery_losses.extend(losses)
        per_run_recovery.append(recovery_budgets(first_paint, paints, losses))
        startup_results.append(evaluate_startup(startup, version, daemon_sha, generations))
        navigation_results.append(evaluate_navigation(navigation))
        presented_result = evaluate_presented(presented, arch)
        require(
            presented_result["store_records"] == store_records,
            f"{presented}: presented store size does not match workload.store_records",
        )
        presented_results.append(presented_result)

    per_run_rss = [item["rss_p95_kib"] for item in process_results]
    per_run_cpu = [item["cpu_p95_percent"] for item in process_results]
    per_run_focus = [item["worst_p95_ms"] for item in focus_results]
    per_run_paint = [item["cold_recovery_paint_p95_ms"] for item in per_run_recovery]
    per_run_ready = [item["ready_to_map_upper_ms"] for item in startup_results]
    per_run_input = [item["worst_native_p95_ms"] for item in navigation_results]
    per_run_overhead = [item["worst_overhead_p95_ms"] for item in navigation_results]
    per_run_fps = [item["median_fps"] for item in presented_results]
    per_run_gaps = [item["gaps_over_100"] for item in presented_results]

    # Each run must pass independently. Startup has just one observation per run.
    observed = {
        "shell_rss_kib_p95": max(per_run_rss),
        "shell_idle_cpu_p95_percent": max(per_run_cpu),
        "warm_focus_p95_ms": max(per_run_focus),
        "cold_recovery_paint_p95_ms": max(per_run_paint),
        "ready_to_interactive_p95_ms": max(per_run_ready),
        "daemon_loss_to_recovery_ms": max(item["daemon_loss_to_recovery_ms"] for item in per_run_recovery),
        "input_response_p95_ms": max(per_run_input),
        "native_overhead_p95_ms": max(per_run_overhead),
        "frame_pacing_median_fps_min": min(per_run_fps),
    }

    baseline_mode, regressions = baseline_measurements(
        baseline,
        observed,
        qualification.get("regression_dispositions", {}),
    )
    undisposed = [item for item in regressions if not item["disposition"]]

    budgets = {
        "shell_rss_kib_p95": {
            "observed": observed["shell_rss_kib_p95"],
            "limit": BUDGETS["shell_rss_kib_p95"],
            "direction": "max",
            "per_run": per_run_rss,
            "pass": observed["shell_rss_kib_p95"] <= BUDGETS["shell_rss_kib_p95"],
        },
        "shell_idle_cpu_p95_percent": {
            "observed": observed["shell_idle_cpu_p95_percent"],
            "limit": BUDGETS["shell_idle_cpu_p95_percent"],
            "direction": "max",
            "per_run": per_run_cpu,
            "pass": observed["shell_idle_cpu_p95_percent"]
            <= BUDGETS["shell_idle_cpu_p95_percent"],
        },
        "warm_focus_p95_ms": {
            "observed": observed["warm_focus_p95_ms"],
            "limit": BUDGETS["warm_focus_p95_ms"],
            "direction": "max",
            "per_run": per_run_focus,
            "pass": observed["warm_focus_p95_ms"] <= BUDGETS["warm_focus_p95_ms"],
        },
        "cold_recovery_paint_p95_ms": {
            "observed": observed["cold_recovery_paint_p95_ms"],
            "limit": BUDGETS["cold_recovery_paint_p95_ms"],
            "direction": "max",
            "samples": len(first_paints) + len(recovery_paints),
            "per_run": per_run_paint,
            "pass": observed["cold_recovery_paint_p95_ms"]
            <= BUDGETS["cold_recovery_paint_p95_ms"],
        },
        "ready_to_interactive_p95_ms": {
            "observed": observed["ready_to_interactive_p95_ms"],
            "limit": BUDGETS["ready_to_interactive_p95_ms"],
            "direction": "max",
            "per_run": per_run_ready,
            "pass": observed["ready_to_interactive_p95_ms"]
            <= BUDGETS["ready_to_interactive_p95_ms"],
        },
        "daemon_loss_to_recovery_ms": {
            "observed": observed["daemon_loss_to_recovery_ms"],
            "limit": BUDGETS["daemon_loss_to_recovery_ms"],
            "direction": "max",
            "samples": len(recovery_losses),
            "pass": observed["daemon_loss_to_recovery_ms"]
            <= BUDGETS["daemon_loss_to_recovery_ms"],
        },
        "input_response_p95_ms": {
            "observed": observed["input_response_p95_ms"],
            "limit": BUDGETS["input_response_p95_ms"],
            "direction": "max",
            "per_run": per_run_input,
            "pass": observed["input_response_p95_ms"]
            <= BUDGETS["input_response_p95_ms"],
        },
        "native_overhead_p95_ms": {
            "observed": observed["native_overhead_p95_ms"],
            "limit": BUDGETS["native_overhead_p95_ms"],
            "direction": "max",
            "per_run": per_run_overhead,
            "pass": observed["native_overhead_p95_ms"]
            <= BUDGETS["native_overhead_p95_ms"],
        },
        "frame_pacing_median_fps_min": {
            "observed": observed["frame_pacing_median_fps_min"],
            "limit": BUDGETS["frame_pacing_median_fps_min"],
            "direction": "min",
            "per_run": per_run_fps,
            "pass": observed["frame_pacing_median_fps_min"]
            >= BUDGETS["frame_pacing_median_fps_min"]
            and max(per_run_gaps) == 0,
        },
    }

    failed = [name for name, row in budgets.items() if not row["pass"]]
    receipt = {
        "schema": VERIFICATION_SCHEMA,
        "version": version,
        "arch": arch,
        "host": {
            "name": host_name,
            "arch": host.get("arch"),
            "os_version": host.get("os_version"),
            "os_build": host.get("os_build"),
            "chip": host.get("chip"),
            "gpu": host.get("gpu"),
            "display_hz": host.get("display_hz"),
        },
        "candidate": {
            "dmg_sha256": dmg_sha,
            "shell_sha256": shell_sha,
            "daemon_sha256": daemon_sha,
        },
        "runs": len(runs),
        "workload": {
            "description": workload.get("description"),
            "store_records": store_records,
        },
        "evidence_files": evidence_files,
        "baseline": {
            "name": baseline_name,
            "mode": baseline_mode,
        },
        "budgets": budgets,
        "failed_budgets": failed,
        "regressions_over_10_percent": regressions,
        "undisposed_regressions": [item["metric"] for item in undisposed],
        "frame_pacing_gaps_over_100": max(per_run_gaps),
        "measurement_limits": [
            "The evaluator verifies the supplied navigation probe but does not itself "
            "establish whether that probe used physical native input; the release "
            "dossier must record that distinction.",
            "Installed recovery timing measures visible, focused help through macOS "
            "Accessibility (AX). It does not establish the first compositor frame "
            "or human accessibility acceptance.",
        ],
        "details": {
            "process": process_results,
            "warm_focus": focus_results,
            "first_launch_ms": first_paints,
            "recovery_starting_samples": len(recovery_paints),
            "recovery_loss_samples": len(recovery_losses),
            "recovery_starting_ms": recovery_paints,
            "recovery_loss_ms": recovery_losses,
            "startup": startup_results,
            "navigation": navigation_results,
            "presented": presented_results,
        },
        "status": "passed" if not failed and not undisposed else "failed",
    }
    return receipt


def write_receipt(path: pathlib.Path, receipt: dict) -> None:
    import tempfile
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def main() -> int:
    if len(sys.argv) not in (3, 4):
        raise SystemExit(
            "usage: evaluate-native-shell-macos-performance.py "
            "<qualification-dir> <output-json> [expected-version]"
        )
    root = pathlib.Path(sys.argv[1])
    output = pathlib.Path(sys.argv[2])
    expected_version = sys.argv[3] if len(sys.argv) == 4 else None
    receipt = evaluate(root, expected_version)
    write_receipt(output, receipt)
    for name, row in receipt["budgets"].items():
        state = "PASS" if row["pass"] else "FAIL"
        print(
            f"{state} {name}: observed={row['observed']} "
            f"limit={row['limit']} ({row['direction']})"
        )
    for item in receipt["regressions_over_10_percent"]:
        percent = (
            "undefined (zero baseline)"
            if item["regression_percent"] is None
            else f"{item['regression_percent']}%"
        )
        print(
            f"REGRESSION {item['metric']}: {percent} over baseline; "
            f"disposition={item['disposition'] or 'missing'}"
        )
    if receipt["status"] != "passed":
        print(
            "macOS performance qualification failed: "
            + ", ".join(receipt["failed_budgets"] or receipt["undisposed_regressions"]),
            file=sys.stderr,
        )
        return 1
    print(
        f"macOS performance qualification passed for SAGE {receipt['version']} "
        f"{receipt['arch']} ({receipt['runs']} runs)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
