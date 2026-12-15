#!/usr/bin/env python3

import contextlib
import hashlib
import importlib.util
import io
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("verify-native-shell-macos-promotion.py")
RECORDER = pathlib.Path(__file__).with_name("record-native-shell-macos-promotion.py")
SPEC = importlib.util.spec_from_file_location("macos_promotion", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)

VERSION = "12.0.0-rc.1"
ARCHES = {
    "arm64": "aarch64-apple-darwin",
    "x86_64": "x86_64-apple-darwin",
}


def write(path: pathlib.Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n")


class PromotionEvidenceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="sage-promotion-test.")
        self.root = pathlib.Path(self.temporary.name)
        self.candidate = self.root / "candidate"
        self.runtime = self.root / "runtime"
        self.evidence = {}
        self.runtime_pair = {}
        self.runtime_result = {}
        self.first_install = {}
        for arch, target in ARCHES.items():
            dmg = self.candidate / arch / f"SAGE-v{VERSION}-macOS-{arch}.dmg"
            dmg.parent.mkdir(parents=True, exist_ok=True)
            dmg.write_bytes(f"signed-dmg-{arch}\n".encode())
            dmg_sha = hashlib.sha256(dmg.read_bytes()).hexdigest()
            shell_sha = hashlib.sha256(f"shell-{arch}".encode()).hexdigest()
            daemon_sha = hashlib.sha256(f"daemon-{arch}".encode()).hexdigest()
            helper_sha = hashlib.sha256(f"helper-{arch}".encode()).hexdigest()
            evidence = {
                "schema": "dev.sage.native-shell.macos-production/v1",
                "target": target,
                "architecture": arch,
                "version": VERSION,
                "bundle_identifier": "com.sage.brain",
                "minimum_macos": "12.0",
                "team_id": "2N7GKZ8D8Z",
                "shell_artifact": {
                    "package_path": dmg.name,
                    "identifier": "com.sage.brain",
                    "size_bytes": dmg.stat().st_size,
                    "sha256": dmg_sha,
                },
                "shell_executable": {
                    "package_path": "SAGE.app/Contents/MacOS/sage-shell",
                    "identifier": "com.sage.brain",
                    "size_bytes": 100,
                    "sha256": shell_sha,
                },
                "bundled_daemon": {
                    "package_path": "SAGE.app/Contents/Resources/binaries/sage-gui",
                    "identifier": "sage-gui",
                    "size_bytes": 200,
                    "sha256": daemon_sha,
                },
                "update_helper": {
                    "package_path": "SAGE.app/Contents/MacOS/sage-update-helper",
                    "identifier": "sage-update-helper",
                    "size_bytes": 50,
                    "sha256": helper_sha,
                },
                "verified": {
                    "codesign": True,
                    "gatekeeper": True,
                    "notarized": True,
                    "stapled": True,
                    "bundle_layout": True,
                    "writable_copy": True,
                },
            }
            self.evidence[arch] = evidence
            write(self.candidate / arch / "production-evidence.json", evidence)
            write(
                self.candidate / arch / f"native-shell-production-{arch}.cdx.json",
                {
                    "bomFormat": "CycloneDX",
                    "specVersion": "1.6",
                    "metadata": {
                        "component": {
                            "name": "sage-shell",
                            "version": VERSION,
                        },
                    },
                },
            )
            for kind, artifact_sha, artifact_path in (
                ("app", shell_sha, f"macos/SAGE.app/Contents/MacOS/sage-shell"),
                ("dmg", dmg_sha, f"dmg/{dmg.name}"),
            ):
                write(
                    self.candidate / arch / f"release-pair-{kind}.json",
                    {
                        "schema": "dev.sage.native-shell.release-pair/v1",
                        "target": target,
                        "build_version": VERSION,
                        "shell_artifact": {
                            "kind": "dmg" if kind == "dmg" else "app-executable",
                            "path": artifact_path,
                            "size_bytes": 100,
                            "sha256": artifact_sha,
                        },
                        "bundled_daemon": {"sha256": daemon_sha},
                        "update_helper": {"sha256": helper_sha},
                    },
                )
            pair = {
                "host_arch": arch,
                "pair_arch": arch,
                "dmg_sha256": dmg_sha,
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
            }
            self.runtime_pair[arch] = pair
            write(self.runtime / arch / "runtime-pair.json", pair)
            result = {
                "schema": "dev.sage.native-shell.macos-runtime-result/v1",
                "status": "passed",
                "version": VERSION,
                "host_arch": arch,
                "pair_arch": arch,
                "dmg_sha256": dmg_sha,
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
            }
            self.runtime_result[arch] = result
            write(self.runtime / arch / "runtime-result.json", result)
            first = {
                "status": {
                    "daemon_version": VERSION,
                    "state": "ready",
                    "instance_generation": "A" * 43,
                    "ui_origin": "http://127.0.0.1:8080",
                },
                "daemon_pid": 1234,
            }
            self.first_install[arch] = first
            write(self.runtime / arch / "first-install.json", first)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def invoke(self, expected_version: str | None = None) -> tuple[int, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        previous = sys.argv
        try:
            sys.argv = [str(SCRIPT), str(self.candidate), str(self.runtime)]
            if expected_version is not None:
                sys.argv.append(expected_version)
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                try:
                    code = MODULE.main()
                except SystemExit as error:
                    code = error.code if isinstance(error.code, int) else 1
                    stderr.write(str(error))
        finally:
            sys.argv = previous
        return code, stdout.getvalue() + stderr.getvalue()

    def reject(self, marker: str, expected_version: str | None = None) -> None:
        code, output = self.invoke(expected_version)
        self.assertNotEqual(code, 0, output)
        self.assertIn(marker, output)

    def test_complete_matching_evidence_passes(self) -> None:
        code, output = self.invoke("v" + VERSION)
        self.assertEqual(code, 0, output)
        self.assertIn("arm64 and native x86_64", output)

    def test_requested_release_version_must_match_candidates(self) -> None:
        self.reject("requested version is not a qualified 12.0.x release", "12.0")
        code, output = self.invoke("v12.0.0")
        self.assertNotEqual(code, 0, output)
        self.assertIn(
            f"candidate version {VERSION} does not match requested 12.0.0",
            output,
        )

    def test_missing_runtime_receipt_is_rejected(self) -> None:
        (self.runtime / "x86_64" / "runtime-result.json").unlink()
        self.reject("missing required evidence")

    def test_translated_or_wrong_arch_runtime_is_rejected(self) -> None:
        self.runtime_result["x86_64"]["host_arch"] = "arm64"
        write(self.runtime / "x86_64" / "runtime-result.json", self.runtime_result["x86_64"])
        self.reject("runtime host was not native x86_64")

    def test_changed_signed_dmg_is_rejected(self) -> None:
        dmg = self.candidate / "arm64" / f"SAGE-v{VERSION}-macOS-arm64.dmg"
        dmg.write_bytes(b"X" * len(dmg.read_bytes()))
        self.reject("signed DMG hash does not match evidence")

    def test_runtime_must_match_exact_candidate_hashes(self) -> None:
        self.runtime_pair["arm64"]["shell_sha256"] = "0" * 64
        write(self.runtime / "arm64" / "runtime-pair.json", self.runtime_pair["arm64"])
        self.reject("runtime shell hash does not match the signed candidate")

    def test_runtime_version_must_match_candidate(self) -> None:
        self.runtime_result["x86_64"]["version"] = "12.0.0"
        write(self.runtime / "x86_64" / "runtime-result.json", self.runtime_result["x86_64"])
        self.reject("installed runtime version mismatch")

    def test_wrong_team_and_incomplete_verification_are_rejected(self) -> None:
        self.evidence["arm64"]["team_id"] = "WRONG"
        write(self.candidate / "arm64" / "production-evidence.json", self.evidence["arm64"])
        self.reject("signing team must be 2N7GKZ8D8Z")

        self.evidence["arm64"]["team_id"] = "2N7GKZ8D8Z"
        self.evidence["arm64"]["verified"]["gatekeeper"] = False
        write(self.candidate / "arm64" / "production-evidence.json", self.evidence["arm64"])
        self.reject("production verification receipt is incomplete")

        self.evidence["arm64"]["verified"]["gatekeeper"] = True
        self.evidence["arm64"]["verified"]["writable_copy"] = False
        write(self.candidate / "arm64" / "production-evidence.json", self.evidence["arm64"])
        self.reject("production verification receipt is incomplete")

    def test_missing_or_mismatched_sbom_is_rejected(self) -> None:
        sbom = self.candidate / "arm64" / "native-shell-production-arm64.cdx.json"
        sbom.unlink()
        self.reject("missing required evidence")

        write(
            sbom,
            {
                "bomFormat": "CycloneDX",
                "metadata": {"component": {"name": "sage-shell", "version": "11.26.1"}},
            },
        )
        self.reject("production SBOM version mismatch")

    def materialize_incoming(self) -> pathlib.Path:
        incoming = self.root / "incoming"
        for arch in ARCHES:
            candidate_target = (
                incoming / "candidate" / arch / f"v{VERSION}" / arch
            )
            shutil.copytree(self.candidate / arch, candidate_target)
            runtime_target = (
                incoming
                / "runtime"
                / arch
                / "sage-native-shell-macos-runtime.fixture"
                / "diagnostics"
            )
            shutil.copytree(self.runtime / arch, runtime_target)
        return incoming

    def test_recorder_assembles_exact_evidence_and_writes_receipt(self) -> None:
        incoming = self.materialize_incoming()
        output = self.root / "promotion-output"
        result = subprocess.run(
            [
                sys.executable,
                str(RECORDER),
                str(incoming),
                str(output),
                "v" + VERSION,
                "12345",
                "67890",
                "native-shell-runtime-arm64-v12",
                "native-shell-runtime-x86_64-v12",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        receipt = json.loads((output / "promotion-verification.json").read_text())
        self.assertEqual(
            receipt["schema"],
            "dev.sage.native-shell.macos-promotion-verification/v1",
        )
        self.assertEqual(receipt["release_tag"], "v" + VERSION)
        self.assertEqual(receipt["version"], VERSION)
        self.assertEqual(receipt["candidate_run_id"], 12345)
        self.assertEqual(receipt["runtime_run_id"], 67890)
        self.assertEqual(
            receipt["runtime_artifacts"],
            {
                "arm64": "native-shell-runtime-arm64-v12",
                "x86_64": "native-shell-runtime-x86_64-v12",
            },
        )
        for arch in ARCHES:
            self.assertEqual(
                receipt["architectures"][arch]["dmg_sha256"],
                self.evidence[arch]["shell_artifact"]["sha256"],
            )
            self.assertEqual(
                receipt["architectures"][arch]["daemon_sha256"],
                self.evidence[arch]["bundled_daemon"]["sha256"],
            )
            self.assertTrue(
                (output / "signed-candidate" / arch / "production-evidence.json").is_file()
            )
            self.assertTrue(
                (output / "runtime-evidence" / arch / "runtime-result.json").is_file()
            )
        self.assertFalse(receipt["verification"]["publishes_release"])

    def test_recorder_rejects_requested_release_mismatch(self) -> None:
        incoming = self.materialize_incoming()
        output = self.root / "mismatched-output"
        result = subprocess.run(
            [
                sys.executable,
                str(RECORDER),
                str(incoming),
                str(output),
                "v12.0.0",
                "12345",
                "67890",
                "native-shell-runtime-arm64-v12",
                "native-shell-runtime-x86_64-v12",
            ],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            f"candidate version {VERSION} does not match requested 12.0.0",
            result.stdout + result.stderr,
        )
        self.assertFalse((output / "promotion-verification.json").exists())


if __name__ == "__main__":
    unittest.main()
