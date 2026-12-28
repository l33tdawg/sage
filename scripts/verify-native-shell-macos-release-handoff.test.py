#!/usr/bin/env python3

from __future__ import annotations

import hashlib
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("verify-native-shell-macos-release-handoff.py")
VERSION = "12.0.0"
TAG = f"v{VERSION}"
ARCHES = ("arm64",)
TARGETS = {
    "arm64": "aarch64-apple-darwin",
}
SHELL_UI_ASSETS = ("index.html", "recovery.css", "recovery.js")
STAGE_CHECKS = (
    "install_verified",
    "launch_single_daemon",
    "data_preserved",
    "health_and_pairing",
    "restart_recovery",
    "core_workflow_smoke",
    "rollback_ready",
)


def sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def write(path: pathlib.Path, value: dict) -> bytes:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()
    path.write_bytes(data)
    return data


def build_handoff_fixture(root: pathlib.Path) -> dict:
    promotion_root = root / "promotion"
    candidate_root = root / "candidate"
    rollout_root = root / "rollout"
    promotion_root.mkdir(parents=True)
    candidate_root.mkdir(parents=True)
    rollout_root.mkdir(parents=True)

    architectures = {}
    candidate_paths = {}
    for arch in ARCHES:
        directory = candidate_root / arch / f"v{VERSION}" / arch
        directory.mkdir(parents=True)
        dmg_name = f"SAGE-v{VERSION}-macOS-{arch}.dmg"
        dmg_path = directory / dmg_name
        dmg_bytes = f"signed-notarized-dmg-{arch}\n".encode()
        dmg_path.write_bytes(dmg_bytes)
        dmg_sha = sha256(dmg_bytes)
        (directory / f"{dmg_name}.sha256").write_text(f"{dmg_sha}  {dmg_name}\n")

        shell_sha = sha256(f"shell-{arch}".encode())
        daemon_sha = sha256(f"daemon-{arch}".encode())
        helper_sha = sha256(f"helper-{arch}".encode())
        shell_ui = {
            name: sha256(f"{name}-{arch}".encode())
            for name in SHELL_UI_ASSETS
        }
        evidence = {
            "schema": "dev.sage.native-shell.macos-production/v1",
            "target": TARGETS[arch],
            "architecture": arch,
            "version": VERSION,
            "bundle_identifier": "com.sage.brain",
            "minimum_macos": "26.0",
            "team_id": "2N7GKZ8D8Z",
            "shell_ui_sha256": shell_ui,
            "shell_artifact": {
                "package_path": dmg_name,
                "identifier": "com.sage.brain",
                "size_bytes": len(dmg_bytes),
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
        evidence_path = directory / "production-evidence.json"
        evidence_bytes = write(evidence_path, evidence)
        evidence_sha = sha256(evidence_bytes)
        for kind, artifact_sha in (("app", shell_sha), ("dmg", dmg_sha)):
            write(
                directory / f"release-pair-{kind}.json",
                {
                    "schema": "dev.sage.native-shell.release-pair/v1",
                    "target": TARGETS[arch],
                    "build_version": VERSION,
                    "shell_artifact": {
                        "kind": "dmg" if kind == "dmg" else "app-executable",
                        "path": f"dmg/{dmg_name}" if kind == "dmg" else "SAGE.app/Contents/MacOS/sage-shell",
                        "size_bytes": len(dmg_bytes) if kind == "dmg" else 100,
                        "sha256": artifact_sha,
                    },
                    "bundled_daemon": {"sha256": daemon_sha},
                    "update_helper": {"sha256": helper_sha},
                },
            )
        sbom_bytes = write(
            directory / f"native-shell-production-{arch}.cdx.json",
            {
                "bomFormat": "CycloneDX",
                "specVersion": "1.6",
                "metadata": {
                    "component": {"name": "sage-shell", "version": VERSION},
                },
            },
        )
        architectures[arch] = {
            "dmg_sha256": dmg_sha,
            "shell_sha256": shell_sha,
            "daemon_sha256": daemon_sha,
            "helper_sha256": helper_sha,
            "shell_ui_sha256": shell_ui,
            "production_evidence_sha256": evidence_sha,
            "sbom_sha256": sha256(sbom_bytes),
            "runtime_result_sha256": sha256(f"runtime-result-{arch}".encode()),
            "runtime_pair_sha256": sha256(f"runtime-pair-{arch}".encode()),
            "first_install_sha256": sha256(f"first-install-{arch}".encode()),
            "staged_sha256": sha256(f"staged-{arch}".encode()),
            "reinstall_sha256": sha256(f"reinstall-{arch}".encode()),
        }
        candidate_paths[arch] = {
            "directory": directory,
            "dmg": dmg_path,
            "dmg_sha": dmg_sha,
            "shell_sha": shell_sha,
            "daemon_sha": daemon_sha,
            "helper_sha": helper_sha,
            "shell_ui": shell_ui,
        }

    receipt = {
        "schema": "dev.sage.native-shell.macos-promotion-verification/v1",
        "release_tag": TAG,
        "version": VERSION,
        "candidate_run_id": 12345,
        "runtime_run_id": 23456,
        "runtime_artifacts": {
            "arm64": f"native-shell-runtime-arm64-{TAG}",
        },
        "performance_run_id": 34567,
        "performance_artifact": f"native-shell-performance-{TAG}",
        "performance": {
            "arch": "arm64",
            "shell_sha256": architectures["arm64"]["shell_sha256"],
            "daemon_sha256": architectures["arm64"]["daemon_sha256"],
            "runs": 3,
            "workload": {"description": "500-record Explorer qualification scene", "store_records": 500},
            "baseline": {"name": "qualification-mac", "mode": "missing-published-v12-baseline"},
            "qualification_sha256": sha256(b"performance-qualification"),
            "verification_sha256": sha256(b"performance-verification"),
        },
        "offline_run_id": 45678,
        "offline_artifact": f"native-shell-offline-{TAG}",
        "offline": {
            "arch": "arm64",
            "shell_sha256": architectures["arm64"]["shell_sha256"],
            "daemon_sha256": architectures["arm64"]["daemon_sha256"],
            "pins_sha256": sha256(b"pins"),
            "socket_observations": 100,
            "webkit_xpc_processes": 3,
            "socket_offenders": 0,
            "qualification_sha256": sha256(b"offline-qualification"),
            "verification_sha256": sha256(b"offline-verification"),
        },
        "accessibility_run_id": 56789,
        "accessibility_artifact": f"native-shell-accessibility-{TAG}",
        "accessibility": {
            "arch": "arm64",
            "dmg_sha256": architectures["arm64"]["dmg_sha256"],
            "shell_sha256": architectures["arm64"]["shell_sha256"],
            "daemon_sha256": architectures["arm64"]["daemon_sha256"],
            "shell_ui_sha256": architectures["arm64"]["shell_ui_sha256"],
            "axe_standard_surfaces": 46,
            "axe_high_contrast_surfaces": 84,
            "tester": "Owner",
            "qualification_sha256": sha256(b"accessibility-qualification"),
            "verification_sha256": sha256(b"accessibility-verification"),
        },
        "architectures": architectures,
        "verification": {
            "exact_release_match": True,
            "native_host_architecture": True,
            "candidate_runtime_hash_match": True,
            "signed_evidence_complete": True,
            "sbom_match": True,
            "performance_qualified": True,
            "offline_qualified": True,
            "accessibility_qualified": True,
            "publishes_release": False,
        },
    }
    receipt_path = promotion_root / "promotion-verification.json"
    receipt_bytes = write(receipt_path, receipt)
    receipt_sha = sha256(receipt_bytes)

    stage_data = (
        ("stage-1", 1, "arm64", "2026-12-28T10:00:00Z"),
        ("stage-2", 2, "arm64", "2026-12-28T11:00:00Z"),
        ("stage-3", 3, "arm64", "2026-12-28T12:00:00Z"),
    )
    for stage, order, arch, recorded_at in stage_data:
        write(
            rollout_root / f"{stage}.json",
            {
                "schema": "dev.sage.native-shell.macos-production-rollout-stage/v1",
                "release_tag": TAG,
                "version": VERSION,
                "candidate_run_id": receipt["candidate_run_id"],
                "promotion_run_id": 67890,
                "promotion_receipt_sha256": receipt_sha,
                "stage": stage,
                "order": order,
                "architecture": arch,
                "operator": "Owner",
                "recorded_at": recorded_at,
                "host": {
                    "os_version": "27.2.1",
                    "os_build": "26B131",
                    "hardware": "Apple M5 Max",
                },
                "candidate": {
                    "dmg_sha256": architectures[arch]["dmg_sha256"],
                    "shell_sha256": architectures[arch]["shell_sha256"],
                    "daemon_sha256": architectures[arch]["daemon_sha256"],
                    "helper_sha256": architectures[arch]["helper_sha256"],
                    "shell_ui_sha256": architectures[arch]["shell_ui_sha256"],
                },
                "checks": {check: True for check in STAGE_CHECKS},
                "summary": "Production validation passed on the exact signed candidate.",
            },
        )

    return {
        "promotion_root": promotion_root,
        "candidate_root": candidate_root,
        "rollout_root": rollout_root,
        "receipt_path": receipt_path,
        "receipt": receipt,
        "receipt_sha": receipt_sha,
        "candidate_paths": candidate_paths,
        "architectures": architectures,
    }


class ReleaseHandoffTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="sage-release-handoff.")
        self.root = pathlib.Path(self.temporary.name)
        self.fixture = build_handoff_fixture(self.root)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def invoke(self, output_name: str = "output") -> tuple[int, str, pathlib.Path]:
        output = self.root / output_name
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--promotion-root",
                str(self.fixture["promotion_root"]),
                "--candidate-root",
                str(self.fixture["candidate_root"]),
                "--rollout-root",
                str(self.fixture["rollout_root"]),
                "--output",
                str(output),
                "--release-tag",
                TAG,
                "--promotion-run-id",
                "67890",
                "--rollout-run-id",
                "78901",
            ],
            capture_output=True,
            text=True,
        )
        return result.returncode, result.stdout + result.stderr, output

    def test_complete_handoff_prepares_release_assets(self) -> None:
        code, output, destination = self.invoke()
        self.assertEqual(code, 0, output)
        for arch in ARCHES:
            assets = destination / f"release-assets-macos-{arch}"
            for name in (
                f"SAGE-v{VERSION}-macOS-{arch}.dmg",
                f"SAGE-macOS-{arch}.dmg",
            ):
                self.assertEqual(
                    sha256((assets / name).read_bytes()),
                    self.fixture["candidate_paths"][arch]["dmg_sha"],
                )
                self.assertEqual(
                    (assets / f"{name}.sha256").read_text(),
                    f"{self.fixture['candidate_paths'][arch]['dmg_sha']}  {name}\n",
                )
        handoff = json.loads(
            (
                destination
                / "release-evidence-native-shell-production"
                / "handoff-verification.json"
            ).read_text()
        )
        self.assertEqual(handoff["schema"], "dev.sage.native-shell.macos-release-handoff/v1")
        self.assertEqual(handoff["release_tag"], TAG)
        self.assertEqual(handoff["promotion_run_id"], 67890)
        self.assertEqual(handoff["rollout_run_id"], 78901)
        self.assertEqual([stage["stage"] for stage in handoff["rollout_stages"]], [
            "stage-1",
            "stage-2",
            "stage-3",
        ])
        self.assertTrue(handoff["verified"]["ordered_production_rollout_passed"])
        self.assertFalse(handoff["publishes_release"])
        self.assertEqual(sorted(handoff["architectures"]), ["arm64"])
        self.assertFalse((destination / "release-assets-macos-x86_64").exists())

    def test_promotion_verification_failure_is_rejected(self) -> None:
        receipt = json.loads(self.fixture["receipt_path"].read_text())
        receipt["verification"]["performance_qualified"] = False
        write(self.fixture["receipt_path"], receipt)
        code, output, destination = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("performance_qualified", output)
        self.assertFalse(destination.exists())

    def test_missing_runtime_stage_cannot_reach_release_assets(self) -> None:
        path = self.fixture["receipt_path"]
        original = path.read_text()
        for field in ("first_install_sha256", "staged_sha256", "reinstall_sha256"):
            with self.subTest(field=field):
                receipt = json.loads(original)
                del receipt["architectures"]["arm64"][field]
                write(path, receipt)
                code, output, destination = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn(field, output)
                self.assertFalse(destination.exists())

    def test_candidate_dmg_mismatch_is_rejected(self) -> None:
        dmg = self.fixture["candidate_paths"]["arm64"]["dmg"]
        dmg.write_bytes(dmg.read_bytes() + b"tampered")
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("staged DMG size mismatch", output)

    def test_rollout_order_checks_and_receipt_binding_are_enforced(self) -> None:
        mutations = {
            "out-of-order timestamps": (
                "stage-2.json",
                lambda doc: doc.update(recorded_at="2026-12-28T09:00:00Z"),
                "strict sequential order",
            ),
            "failed rollout check": (
                "stage-3.json",
                lambda doc: doc["checks"].update(restart_recovery=False),
                "rollout check did not pass: restart_recovery",
            ),
            "wrong receipt hash": (
                "stage-2.json",
                lambda doc: doc.update(promotion_receipt_sha256="0" * 64),
                "promotion receipt hash mismatch",
            ),
            "wrong stage order": (
                "stage-3.json",
                lambda doc: doc.update(order=2),
                "stage order mismatch",
            ),
            "wrong candidate hash": (
                "stage-1.json",
                lambda doc: doc["candidate"].update(dmg_sha256="0" * 64),
                "candidate dmg_sha256 does not match promotion receipt",
            ),
            "Intel rollout architecture": (
                "stage-3.json",
                lambda doc: doc.update(architecture="x86_64"),
                "unsupported architecture",
            ),
        }
        for label, (filename, mutate, marker) in mutations.items():
            with self.subTest(label=label):
                self.tearDown()
                self.setUp()
                path = self.fixture["rollout_root"] / filename
                document = json.loads(path.read_text())
                mutate(document)
                write(path, document)
                code, output, _ = self.invoke(f"output-{label.replace(' ', '-')}")
                self.assertNotEqual(code, 0, output)
                self.assertIn(marker, output)

    def test_missing_stage_and_symlink_evidence_are_rejected(self) -> None:
        (self.fixture["rollout_root"] / "stage-3.json").unlink()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("rollout evidence must contain exactly", output)

        self.tearDown()
        self.setUp()
        external = self.root / "outside.json"
        external.write_text("{}\n")
        (self.fixture["rollout_root"] / "stage-3.json").unlink()
        (self.fixture["rollout_root"] / "stage-3.json").symlink_to(external)
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0, output)
        self.assertIn("unsupported symlink", output)


if __name__ == "__main__":
    unittest.main()
