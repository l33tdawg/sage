#!/usr/bin/env python3

from __future__ import annotations

import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("evaluate-native-shell-macos-performance.py")
VERSION = "12.0.0-rc.1"
ARCH = "arm64"
SHELL_SHA = "a" * 64
DAEMON_SHA = "b" * 64
DMG_SHA = "c" * 64
PHASES = ("flow", "focus", "spin", "drag", "zoom", "playback")


def write_json(path: pathlib.Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n")


def read_json(path: pathlib.Path) -> dict:
    return json.loads(path.read_text())


def startup_sample(index: int, ready_ms: float = 800) -> dict:
    return {
        "schema": "dev.sage.native-shell.macos-map-startup/v1",
        "version": VERSION,
        "daemon_sha256": DAEMON_SHA,
        "run_id": f"{index:042d}M",
        "store_records": 250,
        "launchToReadyMs": 910,
        "readyObservationWidthMs": 15,
        "readyToMapUpperMs": ready_ms,
        "interactionsMs": {"map": 310, "ownership": 54, "back": 10},
    }


def recovery_sample(batch: int, sample: int, paint_ms: int, loss_ms: int) -> dict:
    # Above 2**53, even a one-nanosecond breach must survive subtraction.
    launch = 2**54 + batch * 1_000_000_000_000 + sample * 10_000_000_000
    loss = launch + 3_000_000_000
    return {
        "generation": f"{batch:020d}{sample:022d}E",
        "replacement_generation": f"{batch:020d}{sample:022d}I",
        "launch_ns": launch,
        "starting_ns": launch + paint_ms * 1_000_000,
        "loss_ns": loss,
        "retrying_ns": loss + loss_ms * 1_000_000,
    }


def write_process_samples(
    path: pathlib.Path,
    *,
    rss: int = 120000,
    cpu: float = 0.4,
    count: int = 120,
) -> None:
    lines = []
    for index in range(count):
        stamp = f"{index / 4:.3f}"
        lines.append(f"{stamp}\tshell\t100\t1\t{rss}\t{cpu}")
        lines.append(f"{stamp}\tdaemon\t200\t100\t70000\t1.1")
    path.write_text("\n".join(lines) + "\n")


def navigation_lines(native: float = 20.0, browser: float = 10.0) -> list[str]:
    rows = []
    order = (
        ("WKWebView", native),
        ("Chromium 145.0.1", browser),
        ("Chromium 145.0.1", browser),
        ("WKWebView", native),
        ("WKWebView", native),
        ("Chromium 145.0.1", browser),
    )
    for engine, value in order:
        rows.append(
            {
                "engine": engine,
                "domains": [value] * 25,
                "back": [value] * 25,
            }
        )
    return [json.dumps(row) for row in rows]


def presented_document(step_ms: float = 16.666667, gap_index: int | None = None) -> dict:
    offsets = [index * step_ms for index in range(60)]
    if gap_index is not None:
        for index in range(gap_index, len(offsets)):
            offsets[index] += 120.0
    span = offsets[-1] - offsets[0]
    fps = ((len(offsets) - 1) * 1000.0) / span
    interactions = {}
    for name in PHASES:
        interactions[name] = {
            "frames": len(offsets),
            "frameOffsetsMs": [round(value, 6) for value in offsets],
        }
    return {
        "schema": "dev.sage.native-shell.presented-frames/v1",
        "host": {"arch": ARCH},
        "draws": {"size": 500},
        "interactions": interactions,
        "aggregate": {
            "medianFps": round(fps, 2),
            "gapsOver100": len(PHASES) if gap_index is not None else 0,
            "pass": fps >= 55 and gap_index is None,
        },
    }


class PerformanceQualificationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="sage-perf-qualification.")
        self.root = pathlib.Path(self.temporary.name) / "qualification"
        self.root.mkdir()
        self.qualification = self.write_default_fixture()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def write_default_fixture(self, run_count: int = 3) -> dict:
        runs = []
        for index in range(1, run_count + 1):
            run_dir = self.root / f"run-{index}"
            run_dir.mkdir(parents=True, exist_ok=True)
            write_process_samples(run_dir / "process-samples.txt")
            write_json(
                run_dir / "sustained.json",
                {
                    "schema": "dev.sage.native-shell.macos-performance/v1",
                    "window": "sustained",
                    "baseline_machine": "qualification-mac",
                    "os_version": "27.2.1",
                    "os_build": "26B131",
                    "build_version": VERSION,
                    "arch": ARCH,
                    "shell_rss_kib": {"p95": 120000},
                    "shell_idle_cpu_percent": {"p95": 0.4},
                    "shell_process_count_max": 1,
                    "budgets": {"idle_cpu_enforced": True},
                },
            )
            write_json(
                run_dir / "warm-focus.json",
                {
                    "schema": "dev.sage.native-shell.macos-warm-focus/v1",
                    "dmg_sha256": DMG_SHA,
                    "direct_restore_ms": [270.0] * 20,
                    "version": VERSION,
                    "shell_sha256": SHELL_SHA,
                    "daemon_sha256": DAEMON_SHA,
                    "run_id": f"{index:042d}A",
                    "background": {
                        "exit_ms": [60.0] * 20,
                        "samples_ms": [100.0 - index] + [100.0] * 19,
                        "p50_ms": 100.0,
                        "p95_ms": 100.0,
                    },
                    "minimized": {
                        "exit_ms": [320.0] * 20,
                        "unminimized_ms": [299.0] * 20,
                        "samples_ms": [300.0 + index] + [300.0] * 19,
                        "p50_ms": 300.0,
                        "p95_ms": 300.0,
                    },
                },
            )
            first = 2**54 + index * 1_000_000_000_000 - 5_000_000_000
            write_json(
                run_dir / "recovery.json",
                {
                    "schema": "dev.sage.native-shell.macos-installed-recovery/v2",
                    "version": VERSION,
                    "shell_sha256": SHELL_SHA,
                    "daemon_sha256": DAEMON_SHA,
                    "dmg_sha256": DMG_SHA,
                    "arch": ARCH,
                    "os_version": "27.2.1",
                    "os_build": "26B131",
                    "baseline_machine": "qualification-mac",
                    "run_id": f"{index:042d}A",
                    "first_launch": {
                        "generation": f"{index:042d}A",
                        "launch_ns": first,
                        "starting_ns": first + 410_000_000,
                    },
                    "runs": [
                        recovery_sample(index, 1, 400, 120),
                        recovery_sample(index, 2, 420, 300),
                    ]
                },
            )
            write_json(run_dir / "startup.json", startup_sample(index))
            (run_dir / "navigation.jsonl").write_text(
                "\n".join(navigation_lines()) + "\n"
            )
            write_json(run_dir / "presented.json", presented_document())
            runs.append(
                {
                    "process": f"run-{index}/process-samples.txt",
                    "sustained": f"run-{index}/sustained.json",
                    "warm_focus": f"run-{index}/warm-focus.json",
                    "recovery": f"run-{index}/recovery.json",
                    "startup": f"run-{index}/startup.json",
                    "navigation": f"run-{index}/navigation.jsonl",
                    "presented": f"run-{index}/presented.json",
                }
            )
        qualification = {
            "schema": "dev.sage.native-shell.macos-performance-qualification/v1",
            "version": VERSION,
            "arch": ARCH,
            "host": {
                "name": "qualification-mac",
                "arch": ARCH,
                "os_version": "27.2.1",
                "os_build": "26B131",
                "chip": "Apple M5 Max",
                "gpu": "Apple M5 Max",
                "display_hz": 120,
            },
            "candidate": {
                "dmg_sha256": DMG_SHA,
                "shell_sha256": SHELL_SHA,
                "daemon_sha256": DAEMON_SHA,
            },
            "workload": {
                "description": "synthetic 500-record Explorer qualification scene",
                "store_records": 500,
            },
            "baseline": {
                "name": "qualification-mac",
                "previous_release": None,
                "missing_reason": "No published v12 native baseline exists yet.",
            },
            "regression_dispositions": {},
            "runs": runs,
        }
        write_json(self.root / "qualification.json", qualification)
        return qualification

    def rewrite_qualification(self) -> None:
        write_json(self.root / "qualification.json", self.qualification)

    def invoke(self, expected_version: str | None = None) -> tuple[int, str, dict | None]:
        output = pathlib.Path(self.temporary.name) / "verification.json"
        if output.exists():
            output.unlink()
        command = [sys.executable, str(SCRIPT), str(self.root), str(output)]
        if expected_version is not None:
            command.append(expected_version)
        result = subprocess.run(command, capture_output=True, text=True)
        receipt = read_json(output) if output.exists() else None
        return result.returncode, result.stdout + result.stderr, receipt

    def test_complete_three_run_evidence_passes(self) -> None:
        code, output, receipt = self.invoke("v" + VERSION)
        self.assertEqual(code, 0, output)
        self.assertIsInstance(receipt, dict)
        self.assertEqual(
            receipt["schema"],
            "dev.sage.native-shell.macos-performance-verification/v1",
        )
        self.assertEqual(receipt["status"], "passed")
        self.assertEqual(receipt["version"], VERSION)
        self.assertEqual(receipt["arch"], ARCH)
        self.assertEqual(receipt["runs"], 3)
        self.assertEqual(receipt["workload"]["store_records"], 500)
        self.assertEqual(len(receipt["evidence_files"]), 22)
        self.assertEqual(
            receipt["details"]["recovery_starting_ms"],
            [400, 420, 400, 420, 400, 420],
        )
        self.assertEqual(receipt["details"]["recovery_loss_ms"], [120, 300] * 3)
        self.assertEqual(receipt["details"]["first_launch_ms"], [410] * 3)
        self.assertEqual(receipt["baseline"]["mode"], "missing-recorded")
        self.assertEqual(len(receipt["measurement_limits"]), 2)
        self.assertEqual(len(receipt["budgets"]), 9)
        self.assertTrue(all(row["pass"] for row in receipt["budgets"].values()))
        self.assertEqual(receipt["budgets"]["shell_rss_kib_p95"]["observed"], 120000)
        self.assertEqual(receipt["budgets"]["warm_focus_p95_ms"]["observed"], 300.0)
        self.assertAlmostEqual(
            receipt["budgets"]["frame_pacing_median_fps_min"]["observed"],
            60.0,
            places=5,
        )

    def test_warm_focus_matches_the_twenty_trial_mac_probe_at_the_limit(self) -> None:
        path = self.root / "run-1" / "warm-focus.json"
        document = read_json(path)
        # The Swift probe reports the 10th and 19th fastest of 20. One slow
        # restore is allowed when the 19th fastest is exactly at the budget.
        document["minimized"]["samples_ms"] = [800.0] + [500.0] * 9 + [480.0] * 10
        write_json(path, document)
        code, output, receipt = self.invoke()
        self.assertEqual(code, 0, output)
        case = receipt["details"]["warm_focus"][0]["minimized"]
        self.assertEqual(case, {"samples": 20, "p50_ms": 480.0, "p95_ms": 500.0})
        self.assertEqual(receipt["budgets"]["warm_focus_p95_ms"]["observed"], 500.0)

    def test_warm_focus_cannot_pass_with_two_slow_restores_in_thirty_two(self) -> None:
        path = self.root / "run-2" / "warm-focus.json"
        document = read_json(path)
        # Only 30/32 (93.75%) met the budget. The 31st observation determines
        # p95, even if the submitted summary and the other runs look healthy.
        document["minimized"]["samples_ms"] = [600.0, 610.0] + [480.0] * 30
        document["minimized"]["unminimized_ms"] = [479.0] * 32
        document["background"]["samples_ms"].extend([100.0] * 12)
        for name in ("background", "minimized"):
            document[name]["exit_ms"].extend([50.0] * 12)
        write_json(path, document)
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("warm_focus_p95_ms", receipt["failed_budgets"])
        self.assertEqual(receipt["budgets"]["warm_focus_p95_ms"]["observed"], 600.0)

    def test_warm_focus_requires_the_measured_pair_version_and_generation(self) -> None:
        path = self.root / "run-2" / "warm-focus.json"
        original = read_json(path)
        for field, value in (
            ("schema", None),
            ("version", "12.0.0-beta.4"),
            ("shell_sha256", "0" * 64),
            ("daemon_sha256", "0" * 64),
            ("dmg_sha256", "0" * 64),
            ("run_id", None),
            ("run_id", "A" * 42 + "B"),  # Noncanonical base64url last digit.
        ):
            with self.subTest(field=field, value=value):
                write_json(path, {**original, field: value})
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn(field, output)
                self.assertIsNone(receipt)

    def test_reusing_focus_evidence_under_another_path_is_rejected(self) -> None:
        source = read_json(self.root / "run-1" / "warm-focus.json")
        path = self.root / "run-3" / "warm-focus.json"
        original = read_json(path)
        for report in (
            source,
            {**original, "run_id": source["run_id"]},
            {**source, "run_id": original["run_id"]},
            {**original, "minimized": source["minimized"]},
            {**original, "background": source["background"]},
        ):
            with self.subTest(run_id=report["run_id"]):
                write_json(path, report)
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn("repeats warm-focus", output)
                self.assertIsNone(receipt)

    def test_each_budget_breach_fails_but_preserves_receipt(self) -> None:
        cases = []

        def rss_breach() -> None:
            for index in (1, 2, 3):
                run = self.root / f"run-{index}"
                write_process_samples(run / "process-samples.txt", rss=220000)
                report = read_json(run / "sustained.json")
                report["shell_rss_kib"]["p95"] = 220000
                write_json(run / "sustained.json", report)

        def cpu_breach() -> None:
            for index in (1, 2, 3):
                run = self.root / f"run-{index}"
                write_process_samples(run / "process-samples.txt", cpu=1.5)
                report = read_json(run / "sustained.json")
                report["shell_idle_cpu_percent"]["p95"] = 1.5
                write_json(run / "sustained.json", report)

        def warm_focus_breach() -> None:
            path = self.root / "run-1" / "warm-focus.json"
            document = read_json(path)
            document["minimized"]["samples_ms"] = [600.0] * 20
            write_json(path, document)

        def cold_recovery_breach() -> None:
            for index in (1, 2, 3):
                path = self.root / f"run-{index}" / "recovery.json"
                document = read_json(path)
                for run in document["runs"]:
                    run["starting_ns"] = run["launch_ns"] + 1_100_000_000
                write_json(path, document)

        def ready_interactive_breach() -> None:
            path = self.root / "run-1" / "startup.json"
            write_json(path, startup_sample(1, 2100))

        def recovery_action_breach() -> None:
            path = self.root / "run-1" / "recovery.json"
            document = read_json(path)
            row = document["runs"][0]
            row["retrying_ns"] = row["loss_ns"] + 2_101_000_000
            write_json(path, document)

        def input_response_breach() -> None:
            (self.root / "run-1" / "navigation.jsonl").write_text(
                "\n".join(navigation_lines(native=120.0, browser=115.0)) + "\n"
            )

        def overhead_breach() -> None:
            (self.root / "run-1" / "navigation.jsonl").write_text(
                "\n".join(navigation_lines(native=40.0, browser=10.0)) + "\n"
            )

        def frame_rate_breach() -> None:
            write_json(
                self.root / "run-1" / "presented.json",
                presented_document(step_ms=20.0),
            )

        def frame_stall_breach() -> None:
            write_json(
                self.root / "run-1" / "presented.json",
                presented_document(gap_index=30),
            )

        cases = [
            ("shell_rss_kib_p95", rss_breach),
            ("shell_idle_cpu_p95_percent", cpu_breach),
            ("warm_focus_p95_ms", warm_focus_breach),
            ("cold_recovery_paint_p95_ms", cold_recovery_breach),
            ("ready_to_interactive_p95_ms", ready_interactive_breach),
            ("daemon_loss_to_recovery_ms", recovery_action_breach),
            ("input_response_p95_ms", input_response_breach),
            ("native_overhead_p95_ms", overhead_breach),
            ("frame_pacing_median_fps_min", frame_rate_breach),
            ("frame_pacing_median_fps_min", frame_stall_breach),
        ]
        for metric, mutate in cases:
            with self.subTest(metric=metric, case=mutate.__name__):
                self.tearDown()
                self.setUp()
                mutate()
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIsInstance(receipt, dict)
                self.assertEqual(receipt["status"], "failed")
                self.assertIn(metric, receipt["failed_budgets"])

    def test_missing_raw_evidence_is_rejected_without_pass_receipt(self) -> None:
        (self.root / "run-2" / "presented.json").unlink()
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("run 2 presented is missing", output)
        self.assertIsNone(receipt)

    def test_symlinked_or_traversal_reference_is_rejected(self) -> None:
        external = pathlib.Path(self.temporary.name) / "outside.json"
        write_json(external, {"readyToMapUpperMs": 800})
        link = self.root / "run-1" / "linked-startup.json"
        link.symlink_to(external)
        self.qualification["runs"][0]["startup"] = "run-1/linked-startup.json"
        self.rewrite_qualification()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("must not be a symlink", output)

        self.qualification["runs"][0]["startup"] = "../outside.json"
        self.rewrite_qualification()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("must stay inside the qualification directory", output)

    def test_fewer_than_three_runs_is_rejected(self) -> None:
        self.qualification["runs"] = self.qualification["runs"][:2]
        self.rewrite_qualification()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("at least 3 complete benchmark runs are required", output)

    def test_repeated_run_or_workload_mismatch_is_rejected(self) -> None:
        self.qualification["runs"][2] = dict(self.qualification["runs"][0])
        self.rewrite_qualification()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("repeats an earlier run's evidence", output)

        self.tearDown()
        self.setUp()
        self.qualification["workload"]["store_records"] = 250
        self.rewrite_qualification()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("presented store size does not match workload.store_records", output)

    def test_version_arch_and_baseline_bindings_are_enforced(self) -> None:
        code, output, _ = self.invoke("v12.0.0")
        self.assertNotEqual(code, 0)
        self.assertIn("does not match requested", output)

        self.qualification["host"]["arch"] = "x86_64"
        self.rewrite_qualification()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("host.arch must match qualification arch", output)

        self.qualification["host"]["arch"] = ARCH
        self.qualification["host"]["os_version"] = "15.8.3"
        self.rewrite_qualification()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("host.os_version must be macOS 26 or later", output)

        self.qualification["host"]["os_version"] = "27.2.1"
        self.qualification["baseline"]["name"] = "different-mac"
        self.rewrite_qualification()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("baseline machine does not match qualification", output)

    def test_reported_summary_must_match_raw_samples(self) -> None:
        path = self.root / "run-1" / "sustained.json"
        document = read_json(path)
        document["shell_rss_kib"]["p95"] = 110000
        write_json(path, document)
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("reported RSS p95 does not match raw samples", output)

    def test_missing_raw_frame_offsets_is_rejected(self) -> None:
        path = self.root / "run-1" / "presented.json"
        document = read_json(path)
        del document["interactions"]["flow"]["frameOffsetsMs"]
        write_json(path, document)
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("requires raw frameOffsetsMs", output)

    def test_regression_over_ten_percent_requires_explicit_disposition(self) -> None:
        baseline = self.qualification["baseline"]
        baseline.pop("missing_reason")
        baseline["previous_release"] = "v12.0.0"
        baseline["measurements"] = {
            "shell_rss_kib_p95": 110000,
            "shell_idle_cpu_p95_percent": 0.4,
            "warm_focus_p95_ms": 260,
            "cold_recovery_paint_p95_ms": 420,
            "ready_to_interactive_p95_ms": 800,
            "daemon_loss_to_recovery_ms": 300,
            "input_response_p95_ms": 20,
            "native_overhead_p95_ms": 10,
            "frame_pacing_median_fps_min": 60,
        }
        self.rewrite_qualification()
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertEqual(receipt["status"], "failed")
        self.assertEqual(
            receipt["undisposed_regressions"],
            ["warm_focus_p95_ms"],
        )
        regression = receipt["regressions_over_10_percent"][0]
        self.assertEqual(regression["metric"], "warm_focus_p95_ms")
        self.assertGreater(regression["regression_percent"], 10)
        self.assertEqual(regression["disposition"], "")

        self.qualification["regression_dispositions"] = {
            "warm_focus_p95_ms": {
                "disposition": "Accepted by release owner with AppKit control evidence."
            }
        }
        self.rewrite_qualification()
        code, output, receipt = self.invoke()
        self.assertEqual(code, 0, output)
        self.assertEqual(receipt["status"], "passed")
        self.assertEqual(
            receipt["regressions_over_10_percent"][0]["disposition"],
            "Accepted by release owner with AppKit control evidence.",
        )

    def test_close_calls_are_not_rounded_into_passes(self) -> None:
        run = self.root / "run-1"
        recovery = read_json(run / "recovery.json")
        row = recovery["runs"][0]
        row["starting_ns"] = row["launch_ns"] + 1_000_000_400
        row["retrying_ns"] = row["loss_ns"] + 2_000_000_001
        write_json(run / "recovery.json", recovery)
        startup = read_json(run / "startup.json")
        startup["readyToMapUpperMs"] = 2000.0004
        write_json(run / "startup.json", startup)
        write_json(run / "presented.json", presented_document(step_ms=1000 / 54.996))
        (run / "navigation.jsonl").write_text(
            "\n".join(navigation_lines(native=100.0004, browser=75)) + "\n"
        )
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertCountEqual(receipt["failed_budgets"], [
            "cold_recovery_paint_p95_ms", "daemon_loss_to_recovery_ms", "ready_to_interactive_p95_ms",
            "input_response_p95_ms", "native_overhead_p95_ms", "frame_pacing_median_fps_min",
        ])
        self.assertEqual(receipt["details"]["recovery_starting_ms"][0], 1000.0004)
        self.assertEqual(receipt["details"]["recovery_loss_ms"][0], 2000.000001)

    def test_cold_paint_p95_is_taken_within_each_run(self) -> None:
        def record(index: int, samples: list[int]) -> None:
            path = self.root / f"run-{index}" / "recovery.json"
            report = read_json(path)
            report["runs"] = [
                recovery_sample(index, i, ms, 2000) for i, ms in enumerate(samples)
            ]
            write_json(path, report)

        # Pooling 21 observations would hide the slowest of run 2's seven paints.
        record(1, [430] * 7)
        record(2, [400] * 6 + [1400])
        record(3, [430] * 7)
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertEqual(receipt["failed_budgets"], ["cold_recovery_paint_p95_ms"])
        budget = receipt["budgets"]["cold_recovery_paint_p95_ms"]
        self.assertEqual(budget["per_run"], [430, 1400, 430])
        self.assertEqual(budget["observed"], 1400)
        self.assertEqual(receipt["details"]["recovery_starting_samples"], 21)

        # Within a single run of 20, the nineteenth fastest still decides p95.
        record(2, [1000] * 19 + [1400])
        code, output, receipt = self.invoke()
        self.assertEqual(code, 0, output)
        self.assertEqual(receipt["budgets"]["cold_recovery_paint_p95_ms"]["observed"], 1000)
        self.assertIn(1400, receipt["details"]["recovery_starting_ms"])

    def test_first_launch_cannot_be_hidden_by_fast_reinstall_measurements(self) -> None:
        path = self.root / "run-2" / "recovery.json"
        report = read_json(path)
        report["runs"] = [recovery_sample(2, i, 400, 200) for i in range(20)]
        first = report["first_launch"]
        first["starting_ns"] = first["launch_ns"] + 1_000_000_001
        write_json(path, report)
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertEqual(receipt["failed_budgets"], ["cold_recovery_paint_p95_ms"])
        self.assertEqual(receipt["budgets"]["cold_recovery_paint_p95_ms"]["per_run"], [420, 1000.000001, 420])

        first["starting_ns"] -= 1
        write_json(path, report)
        code, output, receipt = self.invoke()
        self.assertEqual(code, 0, output)
        self.assertEqual(receipt["details"]["first_launch_ms"], [410, 1000, 410])

    def test_startup_needs_distinct_populated_profiles_on_the_candidate_daemon(self) -> None:
        sample = startup_sample(2)
        for label, report in [
            ("only a summary", {"readyToMapUpperMs": 800}),
            ("two-task demo", dict(sample, store_records=2)),
            ("other version", dict(sample, version="11.26.8")),
            ("other daemon", dict(sample, daemon_sha256="e" * 64)),
            ("copied report", startup_sample(1)),
            ("warm focus generation", dict(sample, run_id=f"{2:042d}A")),
            ("missing ownership", dict(sample, interactionsMs={"map": 25, "back": 1})),
            ("window wider than upper bound", dict(sample, readyObservationWidthMs=801)),
        ]:
            with self.subTest(label=label):
                write_json(self.root / "run-2" / "startup.json", report)
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn("startup.json", output)
                self.assertIsNone(receipt)

    def test_one_failed_startup_cannot_be_dropped_across_twenty_runs(self) -> None:
        self.write_default_fixture(run_count=20)
        write_json(self.root / "run-20" / "startup.json", startup_sample(20, 2001))
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertEqual(receipt["failed_budgets"], ["ready_to_interactive_p95_ms"])
        self.assertEqual(receipt["budgets"]["ready_to_interactive_p95_ms"]["observed"], 2001)

    def reject_recovery(self, report: dict, marker: str) -> None:
        write_json(self.root / "run-2" / "recovery.json", report)
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn(marker, output)
        self.assertIsNone(receipt)

    def test_first_launch_must_be_distinct_and_precede_reinstall(self) -> None:
        report = read_json(self.root / "run-2" / "recovery.json")
        first = report["first_launch"]
        previous = read_json(self.root / "run-1" / "recovery.json")["first_launch"]
        row = report["runs"][0]
        for invalid, marker in (
            (None, "first-launch SSCP"),
            (dict(first, generation=row["generation"]), "first-launch SSCP"),
            (dict(first, extra=True), "first-launch SSCP"),
            (dict(first, launch_ns=True), "integer nanoseconds"),
            (dict(first, starting_ns=first["launch_ns"]), "integer nanoseconds"),
            (dict(previous, generation=report["run_id"]), "repeats first-launch timestamps"),
            (dict(first, starting_ns=row["launch_ns"]), "first launch must precede reinstall"),
            (dict(first, launch_ns=row["launch_ns"], starting_ns=row["starting_ns"]), "repeats recovery timestamps"),
        ):
            with self.subTest(invalid=invalid):
                self.reject_recovery(dict(report, first_launch=invalid), marker)

    def test_recovery_requires_the_same_installed_candidate_and_machine(self) -> None:
        report = read_json(self.root / "run-2" / "recovery.json")
        for field, value in (
            ("schema", "dev.sage.native-shell.macos-recovery/v1"),
            ("version", "12.0.0-beta.4"),
            ("shell_sha256", "0" * 64),
            ("daemon_sha256", "0" * 64),
            ("dmg_sha256", "0" * 64),
            ("arch", "x86_64"),
            ("os_version", "27.2"),
            ("os_build", "26B132"),
            ("baseline_machine", "another-mac"),
            ("run_id", "X" * 42 + "A"),
        ):
            with self.subTest(field=field):
                self.reject_recovery({**report, field: value}, f"installed recovery {field} mismatch")

    def test_recovery_rejects_legacy_mixed_or_incomplete_samples(self) -> None:
        report = read_json(self.root / "run-2" / "recovery.json")
        row = report["runs"][0]
        legacy = {"startingMs": 200, "interruptions": [{"lossToHelpMs": 300}]}
        for invalid in (
            {}, legacy, {"runs": [legacy]}, {**report, **legacy},
            {k: v for k, v in report.items() if k != "first_launch"},
            {**report, "runs": []}, {**report, "runs": [row, legacy]},
            {**report, "runs": [{**row, "startingMs": 110}]},
            {**report, "runs": [{k: v for k, v in row.items() if k != "starting_ns"}]},
            {**report, "runs": [{k: v for k, v in row.items() if k != "retrying_ns"}]},
        ):
            with self.subTest(fields=list(invalid)):
                self.reject_recovery(invalid, "missing")

    def test_duplicate_json_keys_cannot_hide_an_earlier_measurement(self) -> None:
        path = self.root / "run-2" / "recovery.json"
        path.write_text(path.read_text().replace('"launch_ns":', '"launch_ns": 0, "launch_ns":', 1))
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("duplicate JSON field", output)
        self.assertIsNone(receipt)

    def test_recovery_requires_two_fresh_canonical_generations_per_observation(self) -> None:
        report = read_json(self.root / "run-2" / "recovery.json")
        first, second = report["runs"]
        previous = read_json(self.root / "run-1" / "recovery.json")
        following = read_json(self.root / "run-3" / "warm-focus.json")
        for field, value, marker in (
            ("generation", "A" * 42 + "B", "malformed SSCP"),
            ("replacement_generation", None, "malformed SSCP"),
            ("generation", report["run_id"], "repeats SSCP"),
            ("replacement_generation", second["generation"], "repeats SSCP"),
            ("generation", first["replacement_generation"], "repeats SSCP"),
            ("replacement_generation", previous["runs"][0]["generation"], "repeats SSCP"),
            ("generation", previous["run_id"], "repeats SSCP"),
            ("generation", following["run_id"], "repeats warm-focus"),
        ):
            with self.subTest(field=field, value=value):
                changed = {**second, field: value}
                self.reject_recovery({**report, "runs": [first, changed]}, marker)

    def test_recovery_requires_positive_ordered_integer_nanoseconds(self) -> None:
        report = read_json(self.root / "run-2" / "recovery.json")
        row = report["runs"][0]
        for field, value in (
            ("launch_ns", 0),
            ("launch_ns", -1),
            ("launch_ns", True),
            ("starting_ns", float(row["starting_ns"])),
            ("starting_ns", row["launch_ns"]),
            ("loss_ns", row["starting_ns"] - 1),
            ("retrying_ns", row["loss_ns"]),
        ):
            with self.subTest(field=field, value=value):
                changed = {**row, field: value}
                self.reject_recovery({**report, "runs": [changed]}, "integer nanoseconds")

    def test_recovery_relabelled_duplicate_within_a_run_is_rejected(self) -> None:
        report = read_json(self.root / "run-2" / "recovery.json")
        first, second = report["runs"]
        second.update({key: value for key, value in first.items() if key.endswith("_ns")})
        self.reject_recovery(report, "repeats recovery timestamps")

    def test_raw_reports_must_agree_with_host_and_measurements(self) -> None:
        for name, section, key, value in (
            ("sustained", "", "os_version", "12.0"),
            ("sustained", "", "os_build", "another build"),
            ("sustained", "", "shell_process_count_max", 43),
            ("presented", "host", "arch", "x86_64"),
            ("presented", "aggregate", "gapsOver100", 5),
            ("presented", "aggregate", "pass", False),
        ):
            with self.subTest(name=name, key=key):
                path = self.root / "run-1" / (name + ".json")
                original = path.read_bytes()
                report = read_json(path)
                (report[section] if section else report)[key] = value
                write_json(path, report)
                code, output, receipt = self.invoke()
                path.write_bytes(original)
                self.assertNotEqual(code, 0, output)
                self.assertIn(path.name, output)
                self.assertIsNone(receipt)

    def test_one_reused_source_does_not_count_as_another_full_run(self) -> None:
        self.qualification["runs"][2]["startup"] = self.qualification["runs"][0]["startup"]
        self.rewrite_qualification()
        code, output, receipt = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("repeats an earlier run", output)
        self.assertIsNone(receipt)

    def test_warm_focus_requires_complete_ordered_observations(self) -> None:
        path = self.root / "run-1" / "warm-focus.json"
        original = read_json(path)
        for section, field, values in (
            ("", "direct_restore_ms", None),
            ("", "direct_restore_ms", [-1.0] * 20),
            ("background", "exit_ms", [30.0] * 19),
            ("minimized", "exit_ms", [30.0] * 21),
            ("minimized", "unminimized_ms", None),
            ("minimized", "samples_ms", original["background"]["samples_ms"]),
            ("background", "samples_ms", [0.0] * 20),
        ):
            with self.subTest(section=section, field=field):
                report = json.loads(json.dumps(original))
                (report[section] if section else report)[field] = values
                write_json(path, report)
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn("warm-focus.json", output)
                self.assertIsNone(receipt)

    def test_nonfinite_raw_sample_is_rejected(self) -> None:
        path = self.root / "run-1" / "warm-focus.json"
        document = read_json(path)
        document["background"]["samples_ms"][0] = "NaN"
        write_json(path, document)
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("must be a finite number", output)


if __name__ == "__main__":
    unittest.main()
