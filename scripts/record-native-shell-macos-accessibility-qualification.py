#!/usr/bin/env python3
"""Assemble and verify macOS accessibility qualification evidence.

usage:
  record-native-shell-macos-accessibility-qualification.py \
    <signed-production-evidence.json> <runtime-diagnostics-dir> \
    <axe-standard.json> <axe-high-contrast.json> <human-attestation.json> \
    <host-name> <os-build> <output-dir>

The recorder binds the exact signed candidate to the AX-enabled installed
runtime receipts, both automated axe reports, and a named human
VoiceOver/keyboard attestation. It writes qualification.json and publishes the
output directory atomically only after the full accessibility verifier passes.
It never invents or upgrades a human attestation.
"""

from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import re
import shutil
import sys
import tempfile

PRODUCTION_SCHEMA = "dev.sage.native-shell.macos-production/v1"
QUALIFICATION_SCHEMA = "dev.sage.native-shell.macos-accessibility-qualification/v1"
VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
ARCHES = ("arm64", "x86_64")
SHELL_UI_ASSETS = ("index.html", "recovery.css", "recovery.js")
VERIFIED_FLAGS = (
    "codesign",
    "gatekeeper",
    "notarized",
    "stapled",
    "bundle_layout",
    "writable_copy",
)
RUNTIME_FILES = {
    "runtime_result": "runtime-result.json",
    "runtime_pair": "runtime-pair.json",
    "ax_install": "explorer-ax-install.log",
    "ax_reinstall": "explorer-ax-reinstall.log",
}
EVIDENCE_FILES = {
    "runtime_result": "runtime-result.json",
    "runtime_pair": "runtime-pair.json",
    "ax_install": "explorer-ax-install.log",
    "ax_reinstall": "explorer-ax-reinstall.log",
    "axe_standard": "axe-standard.json",
    "axe_high_contrast": "axe-high-contrast.json",
    "human_voiceover": "human-voiceover.json",
}


def fail(message: str) -> None:
    raise SystemExit(f"macOS accessibility qualification recording failed: {message}")


def require(condition: bool, message: str) -> None:
    if not condition:
        fail(message)


def regular_file(path: pathlib.Path, label: str) -> pathlib.Path:
    require(not path.is_symlink(), f"{label} must not be a symlink: {path}")
    require(path.is_file(), f"{label} is missing: {path}")
    return path


def read_json(path: pathlib.Path, label: str) -> dict:
    regular_file(path, label)
    try:
        document = json.loads(path.read_text())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        fail(f"{label} is not readable JSON: {error}")
    require(isinstance(document, dict), f"{label} must be a JSON object")
    return document


def text_field(record: dict, key: str, label: str) -> str:
    value = record.get(key)
    require(isinstance(value, str) and value.strip(), f"{label} is missing")
    return value.strip()


def sha_field(record: dict, key: str, label: str) -> str:
    value = record.get(key)
    require(
        isinstance(value, str) and SHA256_RE.fullmatch(value) is not None,
        f"{label} is not a lowercase SHA-256 digest",
    )
    return value


def candidate_bindings(candidate: dict) -> tuple[str, str, dict]:
    require(
        candidate.get("schema") == PRODUCTION_SCHEMA,
        "production evidence schema mismatch",
    )
    version = text_field(candidate, "version", "production evidence version")
    require(
        VERSION_RE.fullmatch(version) is not None,
        f"production evidence version is not v12.0.x: {version}",
    )
    arch = text_field(candidate, "architecture", "production evidence architecture")
    require(arch in ARCHES, f"unsupported production evidence architecture: {arch}")
    verified = candidate.get("verified")
    require(isinstance(verified, dict), "production evidence verified map is missing")
    for flag in VERIFIED_FLAGS:
        require(
            verified.get(flag) is True,
            f"signed production evidence has not passed: {flag}",
        )
    artifact = candidate.get("shell_artifact")
    shell = candidate.get("shell_executable")
    daemon = candidate.get("bundled_daemon")
    require(isinstance(artifact, dict), "production evidence shell_artifact is missing")
    require(isinstance(shell, dict), "production evidence shell_executable is missing")
    require(isinstance(daemon, dict), "production evidence bundled_daemon is missing")
    shell_ui = candidate.get("shell_ui_sha256")
    require(
        isinstance(shell_ui, dict) and set(shell_ui) == set(SHELL_UI_ASSETS),
        "production evidence shell_ui_sha256 must name the exact three recovery assets",
    )
    bound = {
        "dmg_sha256": sha_field(artifact, "sha256", "production DMG SHA-256"),
        "shell_sha256": sha_field(shell, "sha256", "production shell SHA-256"),
        "daemon_sha256": sha_field(daemon, "sha256", "production daemon SHA-256"),
        "shell_ui_sha256": {
            name: sha_field(
                shell_ui,
                name,
                f"production shell UI {name} SHA-256",
            )
            for name in SHELL_UI_ASSETS
        },
    }
    return version, arch, bound


def verify_output(root: pathlib.Path, version: str) -> dict:
    verifier_path = pathlib.Path(__file__).with_name(
        "verify-native-shell-macos-accessibility.py"
    )
    spec = importlib.util.spec_from_file_location(
        "macos_accessibility_qualification_verifier", verifier_path
    )
    require(
        spec is not None and spec.loader is not None,
        "accessibility verifier could not be loaded",
    )
    verifier = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(verifier)
        return verifier.evaluate(root, version)
    except SystemExit as error:
        fail(str(error))


def main() -> int:
    if len(sys.argv) != 9:
        raise SystemExit(
            "usage: record-native-shell-macos-accessibility-qualification.py "
            "<signed-production-evidence.json> <runtime-diagnostics-dir> "
            "<axe-standard.json> <axe-high-contrast.json> <human-attestation.json> "
            "<host-name> <os-build> <output-dir>"
        )
    candidate_path = pathlib.Path(sys.argv[1])
    runtime_dir = pathlib.Path(sys.argv[2])
    axe_standard = pathlib.Path(sys.argv[3])
    axe_high_contrast = pathlib.Path(sys.argv[4])
    human_attestation = pathlib.Path(sys.argv[5])
    host_name = sys.argv[6].strip()
    os_build = sys.argv[7].strip()
    output = pathlib.Path(sys.argv[8])

    require(host_name, "host name must be non-empty")
    require(os_build, "OS build must be non-empty")
    candidate = read_json(candidate_path, "signed production evidence")
    version, arch, bound = candidate_bindings(candidate)

    require(
        not runtime_dir.is_symlink() and runtime_dir.is_dir(),
        f"runtime diagnostics directory is unavailable: {runtime_dir}",
    )
    runtime_dir = runtime_dir.resolve()
    sources = {}
    for key, name in RUNTIME_FILES.items():
        sources[key] = regular_file(
            runtime_dir / name, f"runtime diagnostic {key}"
        )
    sources["axe_standard"] = regular_file(axe_standard, "standard axe report")
    sources["axe_high_contrast"] = regular_file(
        axe_high_contrast, "high-contrast axe report"
    )
    sources["human_voiceover"] = regular_file(
        human_attestation, "human VoiceOver/keyboard attestation"
    )

    human = read_json(sources["human_voiceover"], "human VoiceOver/keyboard attestation")
    os_version = text_field(human, "os_version", "human attestation os_version")
    require(
        human.get("version") == version
        and human.get("arch") == arch
        and human.get("dmg_sha256") == bound["dmg_sha256"]
        and human.get("shell_sha256") == bound["shell_sha256"]
        and human.get("daemon_sha256") == bound["daemon_sha256"],
        "human attestation does not match the signed production candidate",
    )

    output = output.resolve()
    require(not output.exists(), f"qualification output already exists: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = pathlib.Path(
        tempfile.mkdtemp(prefix=".accessibility-qualification.", dir=output.parent)
    )
    published = False
    try:
        for key, source in sources.items():
            destination = staging / EVIDENCE_FILES[key]
            shutil.copyfile(source, destination)
        manifest = {
            "schema": QUALIFICATION_SCHEMA,
            "version": version,
            "arch": arch,
            "host": {
                "name": host_name,
                "arch": arch,
                "os_version": os_version,
                "os_build": os_build,
            },
            "candidate": bound,
            "evidence": dict(EVIDENCE_FILES),
        }
        (staging / "qualification.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n"
        )
        receipt = verify_output(staging, version)
        os.replace(staging, output)
        published = True
        print(
            f"recorded macOS accessibility qualification for SAGE {receipt['version']} "
            f"{receipt['arch']}: standard_surfaces="
            f"{receipt['checks']['axe_standard']['surfaces']} "
            f"high_contrast_surfaces="
            f"{receipt['checks']['axe_high_contrast']['surfaces']} "
            f"tester={receipt['checks']['human_attestation']['tester']}"
        )
        return 0
    finally:
        if not published and staging.exists():
            shutil.rmtree(staging, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
