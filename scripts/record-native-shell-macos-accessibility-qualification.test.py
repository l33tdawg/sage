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
    "record-native-shell-macos-accessibility-qualification.py"
)
VERIFIER = pathlib.Path(__file__).with_name(
    "verify-native-shell-macos-accessibility.py"
)
VERIFIER_TEST_PATH = pathlib.Path(__file__).with_name(
    "verify-native-shell-macos-accessibility.test.py"
)
SPEC = importlib.util.spec_from_file_location(
    "accessibility_qualification_verifier_fixture", VERIFIER_TEST_PATH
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
    shell_ui: dict | None = None,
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
        "shell_ui_sha256": dict(shell_ui or FIXTURE.SHELL_UI),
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


class AccessibilityQualificationRecorderTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(
            prefix="sage-accessibility-qualification-recorder."
        )
        self.base = pathlib.Path(self.temporary.name)
        self.fixture = FIXTURE.AccessibilityQualificationTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.tearDown)
        self.root = self.fixture.root
        self.candidate = self.base / "production-evidence.json"
        self.output = self.base / "recorded"
        write_json(self.candidate, candidate_evidence())

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def invoke(
        self,
        *,
        candidate: pathlib.Path | None = None,
        runtime_dir: pathlib.Path | None = None,
        axe_standard: pathlib.Path | None = None,
        axe_high_contrast: pathlib.Path | None = None,
        human: pathlib.Path | None = None,
        host_name: str = "qualification-mac",
        os_build: str = "26B131",
        output: pathlib.Path | None = None,
    ) -> tuple[int, str]:
        command = [
            sys.executable,
            str(SCRIPT),
            str(candidate or self.candidate),
            str(runtime_dir or self.root),
            str(axe_standard or self.root / "axe-standard.json"),
            str(axe_high_contrast or self.root / "axe-high-contrast.json"),
            str(human or self.root / "human-voiceover.json"),
            host_name,
            os_build,
            str(output or self.output),
        ]
        result = subprocess.run(command, capture_output=True, text=True)
        return result.returncode, result.stdout + result.stderr

    def test_valid_evidence_is_recorded_and_reverified(self) -> None:
        code, output = self.invoke()
        self.assertEqual(code, 0, output)
        self.assertTrue(self.output.is_dir())
        manifest_path = self.output / "qualification.json"
        self.assertTrue(manifest_path.is_file())
        manifest = read_json(manifest_path)
        self.assertEqual(
            manifest["schema"],
            "dev.sage.native-shell.macos-accessibility-qualification/v1",
        )
        self.assertEqual(manifest["version"], FIXTURE.VERSION)
        self.assertEqual(manifest["arch"], FIXTURE.ARCH)
        self.assertEqual(manifest["host"], {
            "name": "qualification-mac",
            "arch": FIXTURE.ARCH,
            "os_version": "27.2.1",
            "os_build": "26B131",
        })
        self.assertEqual(manifest["candidate"], {
            "dmg_sha256": FIXTURE.DMG_SHA,
            "shell_sha256": FIXTURE.SHELL_SHA,
            "daemon_sha256": FIXTURE.DAEMON_SHA,
            "shell_ui_sha256": FIXTURE.SHELL_UI,
        })
        self.assertEqual(manifest["evidence"], {
            "runtime_result": "runtime-result.json",
            "runtime_pair": "runtime-pair.json",
            "ax_install": "explorer-ax-install.log",
            "ax_reinstall": "explorer-ax-reinstall.log",
            "axe_standard": "axe-standard.json",
            "axe_high_contrast": "axe-high-contrast.json",
            "human_voiceover": "human-voiceover.json",
        })
        verification = self.base / "accessibility-verification.json"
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
            list(self.base.glob(".accessibility-qualification.*")),
            [],
        )

    def test_candidate_mismatches_and_unsigned_evidence_are_rejected(self) -> None:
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
            ("shell-ui", lambda path: write_json(
                path,
                candidate_evidence(
                    shell_ui={**FIXTURE.SHELL_UI, "recovery.js": "0" * 64}
                ),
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

    def test_missing_or_symlinked_inputs_are_rejected(self) -> None:
        reinstall = self.root / "explorer-ax-reinstall.log"
        reinstall_content = reinstall.read_text()
        reinstall.unlink()
        missing_code, missing_output = self.invoke()
        self.assertNotEqual(missing_code, 0, missing_output)
        self.assertFalse(self.output.exists())
        reinstall.write_text(reinstall_content)

        external = self.base / "external-axe.json"
        write_json(external, FIXTURE.axe_report())
        axe = self.root / "axe-standard.json"
        axe.unlink()
        axe.symlink_to(external)
        symlink_code, symlink_output = self.invoke()
        self.assertNotEqual(symlink_code, 0, symlink_output)
        self.assertIn("must not be a symlink", symlink_output)
        self.assertFalse(self.output.exists())

    def test_placeholder_human_attestation_is_rejected_without_output(self) -> None:
        path = self.root / "human-voiceover.json"
        human = read_json(path)
        human["tester"] = "pending"
        write_json(path, human)
        code, output = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("placeholder", output)
        self.assertFalse(self.output.exists())
        self.assertEqual(
            list(self.base.glob(".accessibility-qualification.*")),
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
