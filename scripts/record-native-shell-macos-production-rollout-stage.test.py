#!/usr/bin/env python3

from __future__ import annotations

import importlib.util
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("record-native-shell-macos-production-rollout-stage.py")
HANDOFF_TEST_PATH = pathlib.Path(__file__).with_name(
    "verify-native-shell-macos-release-handoff.test.py"
)
HANDOFF_SPEC = importlib.util.spec_from_file_location(
    "release_handoff_test_fixture",
    HANDOFF_TEST_PATH,
)
HANDOFF_TEST = importlib.util.module_from_spec(HANDOFF_SPEC)
assert HANDOFF_SPEC is not None and HANDOFF_SPEC.loader is not None
HANDOFF_SPEC.loader.exec_module(HANDOFF_TEST)

MODULE_PATH = pathlib.Path(__file__).with_name("native_shell_macos_production_evidence.py")
MODULE_SPEC = importlib.util.spec_from_file_location(
    "production_evidence_module",
    MODULE_PATH,
)
EVIDENCE = importlib.util.module_from_spec(MODULE_SPEC)
assert MODULE_SPEC is not None and MODULE_SPEC.loader is not None
MODULE_SPEC.loader.exec_module(EVIDENCE)

TAG = HANDOFF_TEST.TAG
STAGE_CHECKS = HANDOFF_TEST.STAGE_CHECKS


class RolloutStageRecorderTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="sage-rollout-stage.")
        self.root = pathlib.Path(self.temporary.name)
        self.fixture = HANDOFF_TEST.build_handoff_fixture(self.root)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def invoke(
        self,
        stage: str,
        output_name: str,
        *,
        previous: pathlib.Path | None = None,
        architecture: str = "arm64",
        os_version: str = "27.2.1",
        recorded_at: str = "2026-12-28T10:00:00Z",
        omit_check: str | None = None,
        promotion_root: pathlib.Path | None = None,
    ) -> tuple[int, str, pathlib.Path]:
        output = self.root / output_name
        command = [
            sys.executable,
            str(SCRIPT),
            "--promotion-root",
            str(promotion_root or self.fixture["promotion_root"]),
            "--output",
            str(output),
            "--release-tag",
            TAG,
            "--promotion-run-id",
            "67890",
            "--stage",
            stage,
            "--architecture",
            architecture,
            "--operator",
            "Owner",
            "--os-version",
            os_version,
            "--os-build",
            "26B131",
            "--hardware",
            "Apple M5 Max",
            "--summary",
            "Production validation passed on the exact signed candidate.",
            "--recorded-at",
            recorded_at,
        ]
        if previous is not None:
            command.extend(["--previous-root", str(previous)])
        for check in STAGE_CHECKS:
            if check != omit_check:
                command.append(f"--{check.replace('_', '-')}")
        result = subprocess.run(command, capture_output=True, text=True)
        return result.returncode, result.stdout + result.stderr, output

    def test_three_stages_record_in_strict_order(self) -> None:
        code, output, stage_one = self.invoke(
            "stage-1",
            "stage-one",
            architecture="arm64",
            recorded_at="2026-12-28T10:00:00Z",
        )
        self.assertEqual(code, 0, output)
        self.assertEqual([path.name for path in stage_one.iterdir()], ["stage-1.json"])

        code, output, stage_two = self.invoke(
            "stage-2",
            "stage-two",
            previous=stage_one,
            architecture="arm64",
            recorded_at="2026-12-28T11:00:00Z",
        )
        self.assertEqual(code, 0, output)
        self.assertEqual(
            sorted(path.name for path in stage_two.iterdir()),
            ["stage-1.json", "stage-2.json"],
        )

        code, output, stage_three = self.invoke(
            "stage-3",
            "stage-three",
            previous=stage_two,
            architecture="arm64",
            recorded_at="2026-12-28T12:00:00Z",
        )
        self.assertEqual(code, 0, output)
        stages = EVIDENCE.load_rollout_stages(
            stage_three,
            3,
            self.fixture["receipt"],
            self.fixture["receipt_sha"],
            67890,
        )
        self.assertEqual(
            [(stage["stage"], stage["architecture"]) for stage in stages],
            [("stage-1", "arm64"), ("stage-2", "arm64"), ("stage-3", "arm64")],
        )
        self.assertEqual(stages[2]["checks"], {check: True for check in STAGE_CHECKS})

    def test_stage_rejects_host_below_macos_26_floor(self) -> None:
        code, output, stage = self.invoke(
            "stage-1",
            "old-host",
            os_version="15.8.3",
        )
        self.assertNotEqual(code, 0, output)
        self.assertIn("os-version must be macOS 26 or later", output)
        self.assertFalse(stage.exists())

    def test_intel_architecture_is_rejected(self) -> None:
        code, output, _ = self.invoke("stage-1", "intel", architecture="x86_64")
        self.assertNotEqual(code, 0, output)
        self.assertIn("invalid choice: 'x86_64'", output)

    def test_every_check_must_be_explicitly_recorded(self) -> None:
        code, output, _ = self.invoke(
            "stage-1",
            "missing-check",
            omit_check="rollback_ready",
        )
        self.assertNotEqual(code, 0, output)
        self.assertIn("rollout check did not pass: rollback_ready", output)

    def test_previous_stage_is_required_and_must_match(self) -> None:
        code, output, _ = self.invoke("stage-2", "no-previous")
        self.assertNotEqual(code, 0, output)
        self.assertIn("stage-2 requires the previous rollout artifact", output)

        code, output, stage_one = self.invoke(
            "stage-1",
            "stage-one",
            recorded_at="2026-12-28T10:00:00Z",
        )
        self.assertEqual(code, 0, output)
        stage_one_path = stage_one / "stage-1.json"
        stage_one_doc = json.loads(stage_one_path.read_text())
        stage_one_doc["promotion_receipt_sha256"] = "0" * 64
        HANDOFF_TEST.write(stage_one_path, stage_one_doc)
        code, output, _ = self.invoke(
            "stage-2",
            "wrong-receipt",
            previous=stage_one,
            recorded_at="2026-12-28T11:00:00Z",
        )
        self.assertNotEqual(code, 0, output)
        self.assertIn("promotion receipt hash mismatch", output)

    def test_stage_times_must_increase_and_stage_one_rejects_previous(self) -> None:
        code, output, stage_one = self.invoke(
            "stage-1",
            "stage-one",
            recorded_at="2026-12-28T10:00:00Z",
        )
        self.assertEqual(code, 0, output)
        code, output, _ = self.invoke(
            "stage-2",
            "same-time",
            previous=stage_one,
            recorded_at="2026-12-28T10:00:00Z",
        )
        self.assertNotEqual(code, 0, output)
        self.assertIn("strict sequential order", output)

        code, output, _ = self.invoke(
            "stage-1",
            "stage-one-with-previous",
            previous=stage_one,
        )
        self.assertNotEqual(code, 0, output)
        self.assertIn("stage-1 must not provide a previous rollout stage", output)


if __name__ == "__main__":
    unittest.main()
