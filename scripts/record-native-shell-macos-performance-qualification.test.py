#!/usr/bin/env python3

from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name(
    "record-native-shell-macos-performance-qualification.py"
)
EVALUATOR = pathlib.Path(__file__).with_name(
    "evaluate-native-shell-macos-performance.py"
)
EVALUATOR_TEST_PATH = pathlib.Path(__file__).with_name(
    "evaluate-native-shell-macos-performance.test.py"
)
SPEC = importlib.util.spec_from_file_location(
    "performance_qualification_evaluator_fixture", EVALUATOR_TEST_PATH
)
assert SPEC is not None and SPEC.loader is not None
FIXTURE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(FIXTURE)


def write_json(path: pathlib.Path, document: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=2) + "\n")


def read_json(path: pathlib.Path) -> dict:
    return json.loads(path.read_text())


def candidate_evidence(
    *,
    version: str = FIXTURE.VERSION,
    arch: str = FIXTURE.ARCH,
    dmg_sha: str = FIXTURE.DMG_SHA,
    shell_sha: str = FIXTURE.SHELL_SHA,
    daemon_sha: str = FIXTURE.DAEMON_SHA,
    gatekeeper: bool = True,
) -> dict:
    return {
        "schema": "dev.sage.native-shell.macos-production/v1",
        "version": version,
        "architecture": arch,
        "target": "aarch64-apple-darwin" if arch == "arm64" else "x86_64-apple-darwin",
        "bundle_identifier": "com.sage.brain",
        "minimum_macos": "26.0",
        "team_id": "2N7GKZ8D8Z",
        "shell_artifact": {"sha256": dmg_sha},
        "shell_executable": {"sha256": shell_sha},
        "bundled_daemon": {"sha256": daemon_sha},
        "verified": {
            "codesign": True,
            "gatekeeper": gatekeeper,
            "notarized": True,
            "stapled": True,
            "bundle_layout": True,
            "writable_copy": True,
        },
    }


class PerformanceQualificationRecorderTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(
            prefix="sage-performance-qualification-recorder."
        )
        self.base = pathlib.Path(self.temporary.name)
        fixture = FIXTURE.PerformanceQualificationTest()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        self.fixture_root = fixture.root
        self.runs_root = self.base / "runs"
        self.runs_root.mkdir()
        for run in sorted(self.fixture_root.glob("run-*")):
            self.copy_raw_run(run)
        source = read_json(self.fixture_root / "qualification.json")
        self.metadata = {
            "host": source["host"],
            "workload": source["workload"],
            "baseline": source["baseline"],
            "regression_dispositions": source["regression_dispositions"],
        }
        self.metadata_path = self.base / "metadata.json"
        write_json(self.metadata_path, self.metadata)
        self.candidate = self.base / "production-evidence.json"
        write_json(self.candidate, candidate_evidence())
        self.output = self.base / "recorded"

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def copy_raw_run(self, run: pathlib.Path) -> None:
        raw = shutil.copytree(run, self.runs_root / run.name)
        (raw / "process-samples.txt").rename(raw / "sustained-samples.txt")

    def invoke(
        self,
        *,
        candidate: pathlib.Path | None = None,
        runs_root: pathlib.Path | None = None,
        metadata: pathlib.Path | None = None,
        output: pathlib.Path | None = None,
    ) -> tuple[int, str]:
        command = [
            sys.executable,
            str(SCRIPT),
            str(candidate or self.candidate),
            str(runs_root or self.runs_root),
            str(metadata or self.metadata_path),
            str(output or self.output),
        ]
        result = subprocess.run(command, capture_output=True, text=True)
        return result.returncode, result.stdout + result.stderr

    def test_valid_runs_are_recorded_and_reverified(self) -> None:
        code, output = self.invoke()
        self.assertEqual(code, 0, output)
        self.assertTrue(self.output.is_dir())
        manifest_path = self.output / "qualification.json"
        self.assertTrue(manifest_path.is_file())
        manifest = read_json(manifest_path)
        self.assertEqual(
            manifest["schema"],
            "dev.sage.native-shell.macos-performance-qualification/v1",
        )
        self.assertEqual(manifest["version"], FIXTURE.VERSION)
        self.assertEqual(manifest["arch"], FIXTURE.ARCH)
        self.assertEqual(manifest["candidate"], {
            "dmg_sha256": FIXTURE.DMG_SHA,
            "shell_sha256": FIXTURE.SHELL_SHA,
            "daemon_sha256": FIXTURE.DAEMON_SHA,
        })
        self.assertEqual(len(manifest["runs"]), 3)
        self.assertEqual(manifest["runs"][0]["process"], "run-1/process-samples.txt")
        self.assertEqual(
            (self.output / manifest["runs"][0]["process"]).read_bytes(),
            (self.runs_root / "run-1" / "sustained-samples.txt").read_bytes(),
        )
        for run in manifest["runs"]:
            self.assertEqual(
                (self.output / run["recovery"]).read_bytes(),
                (self.runs_root / run["recovery"]).read_bytes(),
            )
        verification = self.base / "performance-verification.json"
        verify = subprocess.run(
            [
                sys.executable,
                str(EVALUATOR),
                str(self.output),
                str(verification),
                "v" + FIXTURE.VERSION,
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(verify.returncode, 0, verify.stdout + verify.stderr)
        self.assertEqual(read_json(verification)["status"], "passed")
        self.assertEqual(
            list(self.base.glob(".performance-qualification.*")),
            [],
        )

    def test_invalid_candidate_evidence_is_rejected(self) -> None:
        cases = (
            ("shell", lambda path: write_json(
                path, candidate_evidence(shell_sha="not-a-sha")
            )),
            ("version", lambda path: write_json(
                path, candidate_evidence(version="12.0.0-rc.2")
            )),
            ("gatekeeper", lambda path: write_json(
                path, candidate_evidence(gatekeeper=False)
            )),
        )
        for label, mutate in cases:
            with self.subTest(case=label):
                candidate = self.base / f"{label}.json"
                write_json(candidate, candidate_evidence())
                mutate(candidate)
                code, output = self.invoke(candidate=candidate)
                self.assertNotEqual(code, 0, output)
                self.assertFalse(self.output.exists())

    def test_fewer_than_three_runs_and_host_arch_mismatch_are_rejected(self) -> None:
        shutil.rmtree(self.runs_root / "run-3")
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("at least three", output)
        self.assertFalse(self.output.exists())

        self.copy_raw_run(self.fixture_root / "run-3")
        metadata = read_json(self.metadata_path)
        metadata["host"]["arch"] = "x86_64"
        write_json(self.metadata_path, metadata)
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("does not match signed candidate", output)
        self.assertFalse(self.output.exists())

    def test_after_ready_sample_filename_cannot_replace_sustained_samples(self) -> None:
        run = self.runs_root / "run-2"
        (run / "sustained-samples.txt").rename(run / "process-samples.txt")
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("sustained-samples.txt", output)
        self.assertFalse(self.output.exists())

    def test_hard_linked_evidence_is_rejected_before_staging(self) -> None:
        original = self.runs_root / "run-1" / "startup.json"
        reused = self.runs_root / "run-3" / "startup.json"
        reused.unlink()
        os.link(original, reused)
        target = self.base / "new" / "recorded"
        code, output = self.invoke(output=target)
        self.assertNotEqual(code, 0, output)
        self.assertIn("reuses evidence", output)
        self.assertIn("run-1/startup.json", output)
        self.assertIn("run-3/startup.json", output)
        self.assertFalse(target.parent.exists())

    def test_missing_or_symlinked_run_evidence_is_rejected(self) -> None:
        extra = self.runs_root / "run-2" / "unexpected.txt"
        extra.write_text("not evidence\n")
        extra_code, extra_output = self.invoke()
        self.assertNotEqual(extra_code, 0, extra_output)
        self.assertIn("expected exactly", extra_output)
        self.assertFalse(self.output.exists())
        extra.unlink()

        presented = self.runs_root / "run-2" / "presented.json"
        content = presented.read_bytes()
        presented.unlink()
        missing_code, missing_output = self.invoke()
        self.assertNotEqual(missing_code, 0, missing_output)
        self.assertFalse(self.output.exists())

        external = self.base / "external-presented.json"
        external.write_bytes(content)
        presented.symlink_to(external)
        symlink_code, symlink_output = self.invoke()
        self.assertNotEqual(symlink_code, 0, symlink_output)
        self.assertIn("must not be a symlink", symlink_output)
        self.assertFalse(self.output.exists())

    def test_recorder_cannot_relabel_focus_results_for_a_rebuilt_candidate(self) -> None:
        write_json(self.candidate, candidate_evidence(shell_sha="c" * 64))
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("warm-focus shell_sha256 mismatch", output)
        self.assertFalse(self.output.exists())

    def test_recorder_rejects_relabelled_recovery_without_publishing(self) -> None:
        path = self.runs_root / "run-2" / "recovery.json"
        report = read_json(path)
        old = read_json(self.runs_root / "run-1" / "recovery.json")
        for row, source in zip(report["runs"], old["runs"]):
            row.update({key: value for key, value in source.items() if key.endswith("_ns")})
        write_json(path, report)
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("repeats recovery timestamps", output)
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.base.glob(".performance-qualification.*")), [])

    def test_matching_executables_in_a_different_dmg_are_rejected(self) -> None:
        write_json(self.candidate, candidate_evidence(dmg_sha="d" * 64))
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("warm-focus dmg_sha256 mismatch", output)
        self.assertFalse(self.output.exists())

    def test_budget_breach_does_not_publish_partial_output(self) -> None:
        path = self.runs_root / "run-2" / "warm-focus.json"
        report = read_json(path)
        report["minimized"]["samples_ms"] = [600.0] * 20
        report["minimized"]["p50_ms"] = 600.0
        report["minimized"]["p95_ms"] = 600.0
        write_json(path, report)
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("warm_focus_p95_ms", output)
        self.assertFalse(self.output.exists())
        self.assertEqual(
            list(self.base.glob(".performance-qualification.*")),
            [],
        )

    def test_existing_output_is_refused(self) -> None:
        self.output.mkdir()
        (self.output / "sentinel").write_text("keep\n")
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("already exists", output)
        self.assertEqual((self.output / "sentinel").read_text(), "keep\n")


if __name__ == "__main__":
    unittest.main()
