#!/usr/bin/env python3

from __future__ import annotations

import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("verify-native-shell-macos-accessibility.py")
VERSION = "12.0.0-rc.1"
ARCH = "arm64"
DMG_SHA = "1" * 64
SHELL_SHA = "2" * 64
DAEMON_SHA = "3" * 64
SHELL_UI = {
    "index.html": "4" * 64,
    "recovery.css": "5" * 64,
    "recovery.js": "6" * 64,
}
INSTALL_MARKERS = (
    "Verified offline install and backup menu actions",
    "Installed app: Try v12",
    "Verified enabled: Quick tour",
    "Installed app: Live activity",
    "Verified enabled: Live activity · Display paused",
    "Verified enabled: Pause display",
    "Verified enabled: Sample cutoff",
    "Verified enabled: Search sample messages (focused)",
    "Installed app: Practice sharing safely →",
    "Verified enabled: Share the course schedule separately (pressed)",
    "Verified enabled: 2D links (pressed)",
    "Verified memory colors: By domain",
    "Verified enabled: Large text (pressed)",
    "Verified enabled: Switch to dark theme",
)
REINSTALL_MARKERS = (
    "Verified offline install and backup menu actions",
    "Verified enabled: Quick tour",
    "Verified enabled: Switch to dark theme",
    "Verified enabled: Large text (pressed)",
    "Verified enabled: 2D links (pressed)",
    "Verified memory colors: By domain",
    "Verified installed display preferences after reinstall",
    "Verified enabled: 3D brain (pressed)",
    "Verified memory colors: Single color",
    "Installed app: Task board",
    "Installed app: View ownership",
    "Installed app: Open board card",
    "Installed app: Back to ownership",
    "Verified enabled: Open board card",
)


def write_json(path: pathlib.Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n")


def read_json(path: pathlib.Path) -> dict:
    return json.loads(path.read_text())


def axe_report(
    version: str = VERSION,
    daemon_sha: str = DAEMON_SHA,
    shell_ui: dict | None = None,
    surface_count: int = 46,
    more_count: int = 0,
) -> dict:
    surfaces = []
    for index in range(surface_count):
        surface = {
            "name": f"surface-{index}",
            "kind": "shell" if index < 10 else "browser",
            "counts": {
                "critical": 0,
                "serious": 0,
                "moderate": 0,
                "minor": 0,
                "incompleteCritical": 0,
                "incompleteSerious": 0,
            },
            "violations": [],
            "seriousIncomplete": [],
        }
        if index < more_count:
            surface["contrast"] = "more"
        if index == 0:
            surface["counts"]["incompleteSerious"] = 1
            surface["seriousIncomplete"] = [
                {
                    "id": "color-contrast",
                    "impact": "serious",
                    "nodes": [{"group": "guide-modal-token-surface"}],
                }
            ]
        surfaces.append(surface)
    return {
        "schema": "dev.sage.cerebrum.axe/v1",
        "recordedAt": "2026-12-16T00:00:00.000Z",
        "axe": "4.14.1",
        "candidate": {
            "version": version,
            "daemon_sha256": daemon_sha,
            "shell_ui_sha256": dict(shell_ui or SHELL_UI),
        },
        "tags": ["wcag2a", "wcag2aa", "wc21aa"],
        "surfaces": surfaces,
        "totals": {
            "critical": 0,
            "serious": 0,
            "moderate": 0,
            "minor": 0,
            "incompleteCritical": 0,
            "incompleteSerious": 1,
            "incompleteUnresolved": 0,
        },
        "reviewedIncomplete": {
            "guide-modal-token-surface": {
                "nodes": 1,
                "method": "Solid modal token pairs verified in both themes.",
            }
        },
        "severe": [],
    }


class AccessibilityQualificationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="sage-a11y-qualification.")
        self.root = pathlib.Path(self.temporary.name) / "qualification"
        self.root.mkdir()
        self.manifest = self.write_fixture()
        self.rewrite_manifest()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def rewrite_manifest(self) -> None:
        write_json(self.root / "qualification.json", self.manifest)

    def write_fixture(self) -> dict:
        write_json(
            self.root / "runtime-result.json",
            {
                "schema": "dev.sage.native-shell.macos-runtime-result/v1",
                "status": "passed",
                "version": VERSION,
                "host_arch": ARCH,
                "pair_arch": ARCH,
                "os_version": "27.2.1",
                "os_build": "26B131",
                "dmg_sha256": DMG_SHA,
                "shell_sha256": SHELL_SHA,
                "daemon_sha256": DAEMON_SHA,
            },
        )
        write_json(
            self.root / "runtime-pair.json",
            {
                "host_arch": ARCH,
                "pair_arch": ARCH,
                "dmg_sha256": DMG_SHA,
                "shell_sha256": SHELL_SHA,
                "daemon_sha256": DAEMON_SHA,
            },
        )
        (self.root / "explorer-ax-install.log").write_text(
            "\n".join(INSTALL_MARKERS) + "\n"
        )
        (self.root / "explorer-ax-reinstall.log").write_text(
            "\n".join(REINSTALL_MARKERS) + "\n"
        )
        write_json(self.root / "axe-standard.json", axe_report())
        write_json(
            self.root / "axe-high-contrast.json",
            axe_report(surface_count=84, more_count=38),
        )
        write_json(
            self.root / "human-voiceover.json",
            {
                "schema": "dev.sage.native-shell.macos-accessibility-human-attestation/v1",
                "version": VERSION,
                "arch": ARCH,
                "dmg_sha256": DMG_SHA,
                "shell_sha256": SHELL_SHA,
                "daemon_sha256": DAEMON_SHA,
                "tester": "Named Accessibility Tester",
                "tested_on": "2026-12-16",
                "hardware": "M5 Max qualification Mac",
                "os_version": "27.2.1",
                "voiceover_passed": True,
                "keyboard_passed": True,
                "surfaces": {
                    "launch": True,
                    "daemon_state": True,
                    "browser_fallback": True,
                    "primary_navigation": True,
                    "recovery": True,
                    "camera_permission_denial": True,
                },
                "checks": {
                    "focus": True,
                    "live_status": True,
                    "contrast": True,
                    "zoom_200": True,
                    "light_theme": True,
                    "dark_theme": True,
                    "reduced_motion": True,
                },
                "results": "All required spoken VoiceOver and keyboard paths passed.",
                "retests": [
                    {
                        "finding": "Initial focus landed on body after recovery.",
                        "result": "Retest passed after focus ownership fix.",
                    }
                ],
            },
        )
        return {
            "schema": "dev.sage.native-shell.macos-accessibility-qualification/v1",
            "version": VERSION,
            "arch": ARCH,
            "host": {
                "name": "qualification-mac",
                "arch": ARCH,
                "os_version": "27.2.1",
                "os_build": "26B131",
            },
            "candidate": {
                "dmg_sha256": DMG_SHA,
                "shell_sha256": SHELL_SHA,
                "daemon_sha256": DAEMON_SHA,
                "shell_ui_sha256": dict(SHELL_UI),
            },
            "evidence": {
                "runtime_result": "runtime-result.json",
                "runtime_pair": "runtime-pair.json",
                "ax_install": "explorer-ax-install.log",
                "ax_reinstall": "explorer-ax-reinstall.log",
                "axe_standard": "axe-standard.json",
                "axe_high_contrast": "axe-high-contrast.json",
                "human_voiceover": "human-voiceover.json",
            },
        }

    def invoke(self, expected_version: str | None = None) -> tuple[int, str, dict | None]:
        output = pathlib.Path(self.temporary.name) / "accessibility-verification.json"
        if output.exists():
            output.unlink()
        command = [sys.executable, str(SCRIPT), str(self.root), str(output)]
        if expected_version is not None:
            command.append(expected_version)
        result = subprocess.run(command, capture_output=True, text=True)
        receipt = read_json(output) if output.exists() else None
        return result.returncode, result.stdout + result.stderr, receipt

    def test_complete_accessibility_evidence_passes(self) -> None:
        code, output, receipt = self.invoke("v" + VERSION)
        self.assertEqual(code, 0, output)
        self.assertIsInstance(receipt, dict)
        self.assertEqual(
            receipt["schema"],
            "dev.sage.native-shell.macos-accessibility-verification/v1",
        )
        self.assertEqual(receipt["status"], "passed")
        self.assertEqual(receipt["checks"]["axe_standard"]["surfaces"], 46)
        self.assertEqual(
            receipt["checks"]["axe_high_contrast"]["surfaces"],
            84,
        )
        self.assertEqual(
            receipt["checks"]["axe_high_contrast"]["high_contrast_surfaces"],
            38,
        )
        self.assertEqual(
            receipt["checks"]["axe_standard"]["unresolved_incomplete_serious"],
            0,
        )
        self.assertEqual(
            receipt["checks"]["human_attestation"]["tester"],
            "Named Accessibility Tester",
        )
        self.assertEqual(receipt["candidate"]["shell_ui_sha256"], SHELL_UI)
        self.assertEqual(len(receipt["evidence_files"]), 8)

    def test_each_accessibility_evidence_breach_is_rejected(self) -> None:
        def severe_violation() -> None:
            path = self.root / "axe-standard.json"
            document = read_json(path)
            document["surfaces"][0]["counts"]["serious"] = 1
            document["surfaces"][0]["violations"] = [{"id": "button-name", "impact": "serious"}]
            document["totals"]["serious"] = 1
            write_json(path, document)

        def unresolved_incomplete() -> None:
            path = self.root / "axe-high-contrast.json"
            document = read_json(path)
            document["surfaces"][0]["seriousIncomplete"][0]["nodes"].append(
                {"group": "UNRESOLVED"}
            )
            document["surfaces"][0]["counts"]["incompleteSerious"] = 2
            document["totals"]["incompleteSerious"] = 2
            document["totals"]["incompleteUnresolved"] = 1
            write_json(path, document)

        def high_contrast_too_small() -> None:
            path = self.root / "axe-high-contrast.json"
            document = read_json(path)
            document["surfaces"].pop()
            write_json(path, document)

        def no_standard_contrast() -> None:
            write_json(self.root / "axe-standard.json", axe_report(more_count=46))

        def stale_review_counts() -> None:
            path = self.root / "axe-high-contrast.json"
            document = read_json(path)
            document["reviewedIncomplete"]["guide-modal-token-surface"]["nodes"] = 0
            write_json(path, document)

        def unrelated_rule_given_contrast_review() -> None:
            path = self.root / "axe-standard.json"
            document = read_json(path)
            document["surfaces"][0]["seriousIncomplete"][0]["id"] = "button-name"
            write_json(path, document)

        def missing_reinstalled_menu() -> None:
            (self.root / "explorer-ax-reinstall.log").write_text(
                "\n".join("Verified another control" if "menu actions" in line else line
                          for line in REINSTALL_MARKERS)
            )

        def runtime_different_build() -> None:
            self.manifest["host"]["os_build"] = "26B130"
            self.rewrite_manifest()

        def human_different_version() -> None:
            path = self.root / "human-voiceover.json"
            human = read_json(path)
            human["os_version"] = "26.3"
            write_json(path, human)

        def axe_wrong_daemon() -> None:
            path = self.root / "axe-standard.json"
            document = read_json(path)
            document["candidate"]["daemon_sha256"] = "0" * 64
            write_json(path, document)

        def axe_shell_ui_missing() -> None:
            path = self.root / "axe-standard.json"
            document = read_json(path)
            del document["candidate"]["shell_ui_sha256"]["recovery.js"]
            write_json(path, document)

        def candidate_shell_ui_missing() -> None:
            del self.manifest["candidate"]["shell_ui_sha256"]
            self.rewrite_manifest()

        def candidate_wrong_shell_ui() -> None:
            self.manifest["candidate"]["shell_ui_sha256"]["recovery.js"] = "0" * 64
            self.rewrite_manifest()

        def missing_ax_control() -> None:
            path = self.root / "explorer-ax-install.log"
            path.write_text(
                "\n".join(
                    "Installed app: other" if "2D links" in line else line
                    for line in path.read_text().splitlines()
                )
                + "\n"
            )

        def runtime_wrong_shell() -> None:
            path = self.root / "runtime-result.json"
            document = read_json(path)
            document["shell_sha256"] = "0" * 64
            write_json(path, document)
            pair_path = self.root / "runtime-pair.json"
            pair = read_json(pair_path)
            pair["shell_sha256"] = "0" * 64
            write_json(pair_path, pair)

        def runtime_os_too_old() -> None:
            path = self.root / "runtime-result.json"
            document = read_json(path)
            document["os_version"] = "15.8.3"
            write_json(path, document)

        def host_os_too_old() -> None:
            self.manifest["host"]["os_version"] = "15.8.3"
            self.rewrite_manifest()

        def human_os_too_old() -> None:
            path = self.root / "human-voiceover.json"
            document = read_json(path)
            document["os_version"] = "15.8.3"
            write_json(path, document)

        def human_placeholder() -> None:
            path = self.root / "human-voiceover.json"
            document = read_json(path)
            document["tester"] = "TBD"
            write_json(path, document)

        def human_voiceover_not_passed() -> None:
            path = self.root / "human-voiceover.json"
            document = read_json(path)
            document["voiceover_passed"] = False
            write_json(path, document)

        def human_wrong_candidate() -> None:
            path = self.root / "human-voiceover.json"
            document = read_json(path)
            document["shell_sha256"] = "0" * 64
            write_json(path, document)

        cases = [
            ("has axe violations", severe_violation),
            ("unresolved serious incomplete axe results", unresolved_incomplete),
            ("expected at least 84 scanned surfaces", high_contrast_too_small),
            ("expected at least 46 standard surfaces", no_standard_contrast),
            ("reviewed node count", stale_review_counts),
            ("only color-contrast", unrelated_rule_given_contrast_review),
            ("offline install and backup menu actions", missing_reinstalled_menu),
            ("runtime OS build", runtime_different_build),
            ("human OS version", human_different_version),
            ("axe daemon hash does not match candidate", axe_wrong_daemon),
            ("shell UI hash inventory", axe_shell_ui_missing),
            (
                "candidate.shell_ui_sha256 must name the exact three recovery assets",
                candidate_shell_ui_missing,
            ),
            ("shell UI hashes do not match candidate", candidate_wrong_shell_ui),
            ("AX transcript is missing", missing_ax_control),
            ("shell_sha256 does not match candidate", runtime_wrong_shell),
            ("os_version must be macOS 26 or later", runtime_os_too_old),
            ("host.os_version must be macOS 26 or later", host_os_too_old),
            ("os_version must be macOS 26 or later", human_os_too_old),
            ("tester is a placeholder", human_placeholder),
            ("voiceover_passed must be true", human_voiceover_not_passed),
            ("human attestation shell_sha256 mismatch", human_wrong_candidate),
        ]
        for marker, mutate in cases:
            with self.subTest(case=mutate.__name__):
                self.tearDown()
                self.setUp()
                mutate()
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn(marker, output)
                self.assertIsNone(receipt)

    def test_version_and_host_bindings_are_enforced(self) -> None:
        code, output, _ = self.invoke("v12.0.0")
        self.assertNotEqual(code, 0)
        self.assertIn("does not match requested", output)

        self.manifest["host"]["arch"] = "x86_64"
        self.rewrite_manifest()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("host.arch must match qualification arch", output)

    def test_missing_symlink_and_traversal_evidence_are_rejected(self) -> None:
        (self.root / "human-voiceover.json").unlink()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("evidence.human_voiceover is missing", output)

        self.tearDown()
        self.setUp()
        external = pathlib.Path(self.temporary.name) / "outside.json"
        write_json(external, {"schema": "outside"})
        link = self.root / "linked-axe.json"
        link.symlink_to(external)
        self.manifest["evidence"]["axe_standard"] = "linked-axe.json"
        self.rewrite_manifest()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("must not be a symlink", output)

        self.manifest["evidence"]["axe_standard"] = "../outside.json"
        self.rewrite_manifest()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("must stay inside the qualification directory", output)


if __name__ == "__main__":
    unittest.main()
