#!/usr/bin/env python3

from __future__ import annotations

import importlib.util
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name(
    "record-native-shell-macos-offline-qualification.py"
)
VERIFIER = pathlib.Path(__file__).with_name("verify-native-shell-macos-offline.py")
VERIFIER_TEST_PATH = pathlib.Path(__file__).with_name(
    "verify-native-shell-macos-offline.test.py"
)
SPEC = importlib.util.spec_from_file_location(
    "offline_qualification_verifier_fixture", VERIFIER_TEST_PATH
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
        "minimum_macos": "12.0",
        "team_id": "2N7GKZ8D8Z",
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


class OfflineQualificationRecorderTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(
            prefix="sage-offline-qualification-recorder."
        )
        self.base = pathlib.Path(self.temporary.name)
        self.fixture = FIXTURE.OfflineQualificationTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.tearDown)
        self.diagnostics = self.fixture.root
        self.candidate = self.base / "production-evidence.json"
        self.output = self.base / "recorded"
        write_json(self.candidate, candidate_evidence())

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def invoke(
        self,
        *,
        candidate: pathlib.Path | None = None,
        diagnostics: pathlib.Path | None = None,
        output: pathlib.Path | None = None,
    ) -> tuple[int, str]:
        command = [
            sys.executable,
            str(SCRIPT),
            str(candidate or self.candidate),
            str(diagnostics or self.diagnostics),
            str(output or self.output),
        ]
        result = subprocess.run(command, capture_output=True, text=True)
        return result.returncode, result.stdout + result.stderr

    def test_valid_diagnostics_are_recorded_and_reverified(self) -> None:
        code, output = self.invoke()
        self.assertEqual(code, 0, output)
        self.assertTrue(self.output.is_dir())
        manifest_path = self.output / "qualification.json"
        self.assertTrue(manifest_path.is_file())
        manifest = read_json(manifest_path)
        self.assertEqual(
            manifest["schema"],
            "dev.sage.native-shell.macos-offline-qualification/v1",
        )
        self.assertEqual(manifest["version"], FIXTURE.VERSION)
        self.assertEqual(manifest["arch"], FIXTURE.ARCH)
        self.assertEqual(
            manifest["candidate"],
            {
                "shell_sha256": FIXTURE.SHELL_SHA,
                "daemon_sha256": FIXTURE.DAEMON_SHA,
            },
        )
        self.assertEqual(manifest["evidence"], {
            "preflight": "preflight.json",
            "status": "offline-status.json",
            "status_after_restart": "offline-status-after-restart.json",
            "restart": "offline-restart.json",
            "workflow": "offline-workflow.json",
            "pack_runtime": "offline-pack-runtime.json",
            "pack_repair": "offline-pack-repair.json",
            "negative_control": "sandbox-negative-control.txt",
            "socket_samples": "socket-samples.txt",
            "webkit_processes": "webkit-processes.txt",
        })
        verification = self.base / "offline-verification.json"
        verify = subprocess.run(
            [
                sys.executable,
                str(VERIFIER),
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
            list(self.base.glob(".offline-qualification.*")),
            [],
        )

    def test_candidate_and_preflight_mismatches_are_rejected(self) -> None:
        cases = (
            ("shell", lambda path: write_json(
                path, candidate_evidence(shell_sha="0" * 64)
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

    def test_missing_or_symlinked_diagnostics_are_rejected(self) -> None:
        target = self.diagnostics / "offline-status.json"
        target.unlink()
        missing_code, missing_output = self.invoke()
        self.assertNotEqual(missing_code, 0, missing_output)
        self.assertFalse(self.output.exists())

        external = self.base / "external-status.json"
        write_json(external, {"daemon_pid": 1})
        target.symlink_to(external)
        symlink_code, symlink_output = self.invoke()
        self.assertNotEqual(symlink_code, 0, symlink_output)
        self.assertIn("must not be a symlink", symlink_output)
        self.assertFalse(self.output.exists())

    def test_invalid_raw_evidence_does_not_publish_partial_output(self) -> None:
        preflight = self.diagnostics / "preflight.json"
        document = read_json(preflight)
        document["kernel_egress_block"] = False
        write_json(preflight, document)
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("kernel egress block was not active", output)
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.base.glob(".offline-qualification.*")), [])

    def test_existing_output_is_refused(self) -> None:
        self.output.mkdir()
        (self.output / "sentinel").write_text("keep\n")
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("already exists", output)
        self.assertEqual((self.output / "sentinel").read_text(), "keep\n")


if __name__ == "__main__":
    unittest.main()
