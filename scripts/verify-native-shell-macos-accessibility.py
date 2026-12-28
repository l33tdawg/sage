#!/usr/bin/env python3
"""Verify macOS native accessibility qualification evidence.

usage:
  verify-native-shell-macos-accessibility.py <qualification-dir> <output-json> [expected-version]

The qualification directory contains qualification.json plus automated axe
reports, raw native AX transcripts from the AX-enabled exact-candidate runtime
smoke, matching runtime-result/runtime-pair receipts, and a named human
VoiceOver/keyboard attestation. The verifier binds all evidence to the exact
candidate DMG, shell and daemon hashes.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import pathlib
import re
import sys
from collections import Counter

QUALIFICATION_SCHEMA = "dev.sage.native-shell.macos-accessibility-qualification/v1"
VERIFICATION_SCHEMA = "dev.sage.native-shell.macos-accessibility-verification/v1"
AXE_SCHEMA = "dev.sage.cerebrum.axe/v1"
RUNTIME_RESULT_SCHEMA = "dev.sage.native-shell.macos-runtime-result/v1"
HUMAN_SCHEMA = "dev.sage.native-shell.macos-accessibility-human-attestation/v1"
ARCHES = {"arm64"}
VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
MACOS_MAJOR_RE = re.compile(r"^(\d+)(?:\.|$)")
AXE_STANDARD_MIN_SURFACES = 46
AXE_HIGH_CONTRAST_MIN_SURFACES = 84
AXE_HIGH_CONTRAST_MIN_MORE = 38
SHELL_UI_ASSETS = ("index.html", "recovery.css", "recovery.js")
AXE_COUNT_KEYS = (
    "critical",
    "serious",
    "moderate",
    "minor",
    "incompleteCritical",
    "incompleteSerious",
)
AX_REQUIRED_INSTALL_MARKERS = (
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
AX_REQUIRED_REINSTALL_MARKERS = (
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
HUMAN_SURFACES = (
    "launch",
    "daemon_state",
    "browser_fallback",
    "primary_navigation",
    "recovery",
    "camera_permission_denial",
)
HUMAN_CHECKS = (
    "focus",
    "live_status",
    "contrast",
    "zoom_200",
    "light_theme",
    "dark_theme",
    "reduced_motion",
)
HUMAN_PLACEHOLDERS = {"", "tbd", "pending", "unknown", "unverified", "todo"}


def fail(message: str) -> None:
    raise SystemExit(f"macOS accessibility qualification rejected: {message}")


def require(condition: bool, message: str) -> None:
    if not condition:
        fail(message)


def read_json_file(path: pathlib.Path) -> dict:
    require(not path.is_symlink(), f"evidence must not be a symlink: {path}")
    require(path.is_file(), f"evidence file is missing: {path}")
    try:
        value = json.loads(path.read_text())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        fail(f"cannot read JSON evidence {path}: {error}")
    require(isinstance(value, dict), f"evidence is not a JSON object: {path}")
    return value


def read_text_file(path: pathlib.Path) -> str:
    require(not path.is_symlink(), f"evidence must not be a symlink: {path}")
    require(path.is_file(), f"evidence file is missing: {path}")
    try:
        return path.read_text()
    except (OSError, UnicodeDecodeError) as error:
        fail(f"cannot read evidence {path}: {error}")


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
    require(
        path.resolve().is_relative_to(root.resolve()),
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


def validate_shell_ui(value: object, label: str) -> dict:
    require(
        isinstance(value, dict) and set(value) == set(SHELL_UI_ASSETS),
        f"{label} must name the exact three recovery assets",
    )
    return {
        name: sha256_text(value.get(name), f"{label} {name} SHA-256")
        for name in SHELL_UI_ASSETS
    }


def validate_runtime(
    result: dict,
    pair: dict,
    version: str,
    arch: str,
    candidate: dict,
    paths: tuple[pathlib.Path, pathlib.Path],
) -> None:
    result_path, pair_path = paths
    require(result.get("schema") == RUNTIME_RESULT_SCHEMA, f"{result_path}: runtime schema mismatch")
    require(result.get("status") == "passed", f"{result_path}: runtime smoke did not pass")
    require(result.get("version") == version, f"{result_path}: runtime version mismatch")
    require(result.get("host_arch") == arch, f"{result_path}: runtime host was not native {arch}")
    require(result.get("pair_arch") == arch, f"{result_path}: runtime pair architecture mismatch")
    require_macos_26(result.get("os_version"), f"{result_path}: os_version")
    nonempty_text(result.get("os_build"), f"{result_path}: os_build")
    for key in ("dmg_sha256", "shell_sha256", "daemon_sha256"):
        sha256_text(result.get(key), f"{result_path}: {key}")
        require(pair.get(key) == result[key], f"{pair_path}: {key} does not match runtime result")
        require(result.get(key) == candidate[key], f"{result_path}: {key} does not match candidate")
    require(pair.get("host_arch") == arch, f"{pair_path}: host architecture mismatch")
    require(pair.get("pair_arch") == arch, f"{pair_path}: pair architecture mismatch")


def validate_ax_log(path: pathlib.Path, markers: tuple[str, ...], label: str) -> None:
    text = read_text_file(path)
    lines = {line.strip() for line in text.splitlines() if line.strip()}
    require(len(lines) >= len(markers), f"{path}: {label} AX transcript is incomplete")
    for marker in markers:
        require(marker in lines, f"{path}: {label} AX transcript is missing {marker!r}")
    for forbidden in ("FAIL", "Could not operate", "Expected an enabled"):
        require(forbidden not in text, f"{path}: {label} AX transcript contains failure {forbidden!r}")


def validate_axe(
    report: dict,
    path: pathlib.Path,
    version: str,
    daemon_sha: str,
    minimum_surfaces: int,
    minimum_more: int = 0,
    minimum_standard: int = 0,
) -> dict:
    require(report.get("schema") == AXE_SCHEMA, f"{path}: unsupported axe report schema")
    require(
        isinstance(report.get("axe"), str) and report["axe"].strip(),
        f"{path}: axe version is missing",
    )
    candidate = report.get("candidate")
    require(isinstance(candidate, dict), f"{path}: axe candidate binding is missing")
    require(candidate.get("version") == version, f"{path}: axe version does not match candidate")
    require(
        candidate.get("daemon_sha256") == daemon_sha,
        f"{path}: axe daemon hash does not match candidate",
    )
    shell_ui = candidate.get("shell_ui_sha256")
    if not isinstance(shell_ui, dict):
        fail(f"{path}: shell UI hash inventory is missing")
    if set(shell_ui) != set(SHELL_UI_ASSETS):
        fail(f"{path}: shell UI hash inventory must name the exact three recovery assets")
    for name in SHELL_UI_ASSETS:
        sha256_text(shell_ui.get(name), f"{path}: shell UI {name} SHA-256")
    surfaces = report.get("surfaces")
    require(isinstance(surfaces, list), f"{path}: surfaces are missing")
    require(len(surfaces) >= minimum_surfaces, f"{path}: expected at least {minimum_surfaces} scanned surfaces")
    names = set()
    computed = {key: 0 for key in AXE_COUNT_KEYS}
    unresolved = 0
    reviewed = report.get("reviewedIncomplete")
    require(isinstance(reviewed, dict), f"{path}: reviewedIncomplete is missing")
    reviewed_nodes = Counter()
    more_surfaces = 0
    standard_surfaces = 0
    for surface in surfaces:
        require(isinstance(surface, dict), f"{path}: malformed surface")
        name = nonempty_text(surface.get("name"), f"{path}: surface name")
        require(name not in names, f"{path}: duplicate surface {name}")
        names.add(name)
        if surface.get("contrast") == "more":
            more_surfaces += 1
        elif surface.get("contrast") in (None, "no-preference"):
            standard_surfaces += 1
        counts = surface.get("counts")
        require(isinstance(counts, dict), f"{path}: {name} counts are missing")
        for key in AXE_COUNT_KEYS:
            require(
                isinstance(counts.get(key), int)
                and not isinstance(counts.get(key), bool)
                and counts[key] >= 0,
                f"{path}: {name} has invalid {key} count",
            )
            computed[key] += counts[key]
        require(surface.get("violations") == [], f"{path}: {name} has axe violations")
        incomplete = surface.get("seriousIncomplete")
        require(isinstance(incomplete, list), f"{path}: {name} seriousIncomplete is missing")
        incomplete_nodes = 0
        for item in incomplete:
            require(isinstance(item, dict), f"{path}: {name} malformed seriousIncomplete item")
            # dashboard-axe.mjs classifies reviewed CSS backgrounds for this rule only.
            require(item.get("id") == "color-contrast", f"{path}: only color-contrast can use a CSS review")
            require(item.get("impact") == "serious", f"{path}: {name} incomplete item is not serious")
            nodes = item.get("nodes")
            require(isinstance(nodes, list), f"{path}: {name} seriousIncomplete nodes missing")
            incomplete_nodes += len(nodes)
            for node in nodes:
                require(isinstance(node, dict), f"{path}: {name} malformed incomplete node")
                group = nonempty_text(node.get("group"), f"{path}: {name} incomplete group")
                if group == "UNRESOLVED" or group not in reviewed:
                    unresolved += 1
                else:
                    reviewed_nodes[group] += 1
                    review = reviewed.get(group)
                    require(isinstance(review, dict), f"{path}: reviewed incomplete group {group!r} is malformed")
                    method = review.get("method")
                    require(
                        isinstance(method, str) and method.strip(),
                        f"{path}: reviewed incomplete group {group!r} has no method",
                    )
        require(
            counts.get("incompleteSerious") == incomplete_nodes,
            f"{path}: {name} incompleteSerious count does not match its nodes",
        )
    for group, entry in reviewed.items():
        require(
            isinstance(entry, dict) and type(entry.get("nodes")) is int
            and entry["nodes"] == reviewed_nodes[group],
            f"{path}: reviewed node count for {group!r} does not match the scanned surfaces",
        )
    require(
        standard_surfaces >= minimum_standard,
        f"{path}: expected at least {minimum_standard} standard surfaces, found {standard_surfaces}",
    )
    require(
        more_surfaces >= minimum_more,
        f"{path}: expected at least {minimum_more} prefers-contrast:more surfaces, found {more_surfaces}",
    )
    totals = report.get("totals")
    require(isinstance(totals, dict), f"{path}: axe totals are missing")
    for key in AXE_COUNT_KEYS:
        require(
            totals.get(key) == computed[key],
            f"{path}: reported {key} total does not match surface totals",
        )
    require(totals.get("incompleteUnresolved") == unresolved, f"{path}: unresolved incomplete total mismatch")
    for key in ("critical", "serious", "moderate", "minor", "incompleteCritical"):
        require(computed[key] == 0, f"{path}: axe {key} count must be zero, got {computed[key]}")
    require(unresolved == 0, f"{path}: unresolved serious incomplete axe results: {unresolved}")
    require(report.get("severe") == [], f"{path}: severe findings must be empty")
    return {
        "surfaces": len(surfaces),
        "high_contrast_surfaces": more_surfaces,
        "critical": computed["critical"],
        "serious": computed["serious"],
        "moderate": computed["moderate"],
        "minor": computed["minor"],
        "reviewed_incomplete_serious": computed["incompleteSerious"],
        "unresolved_incomplete_serious": unresolved,
        "candidate": candidate,
    }


def validate_human(
    document: dict,
    path: pathlib.Path,
    version: str,
    arch: str,
    candidate: dict,
) -> dict:
    require(document.get("schema") == HUMAN_SCHEMA, f"{path}: human attestation schema mismatch")
    require(document.get("version") == version, f"{path}: human attestation version mismatch")
    require(document.get("arch") == arch, f"{path}: human attestation architecture mismatch")
    for key in ("dmg_sha256", "shell_sha256", "daemon_sha256"):
        require(document.get(key) == candidate[key], f"{path}: human attestation {key} mismatch")
    tester = nonempty_text(document.get("tester"), f"{path}: tester")
    require(tester.lower() not in HUMAN_PLACEHOLDERS, f"{path}: tester is a placeholder")
    tested_on = nonempty_text(document.get("tested_on"), f"{path}: tested_on")
    try:
        dt.date.fromisoformat(tested_on)
    except ValueError:
        fail(f"{path}: tested_on is not an ISO date")
    nonempty_text(document.get("hardware"), f"{path}: hardware")
    require_macos_26(document.get("os_version"), f"{path}: os_version")
    for field in ("voiceover_passed", "keyboard_passed"):
        require(document.get(field) is True, f"{path}: {field} must be true")
    surfaces = document.get("surfaces")
    checks = document.get("checks")
    require(isinstance(surfaces, dict), f"{path}: human surfaces map is missing")
    require(isinstance(checks, dict), f"{path}: human checks map is missing")
    for key in HUMAN_SURFACES:
        require(surfaces.get(key) is True, f"{path}: human surface check is not passed: {key}")
    for key in HUMAN_CHECKS:
        require(checks.get(key) is True, f"{path}: human accessibility check is not passed: {key}")
    results = nonempty_text(document.get("results"), f"{path}: results")
    require(
        results.lower() not in HUMAN_PLACEHOLDERS,
        f"{path}: human results are a placeholder",
    )
    retests = document.get("retests")
    require(isinstance(retests, list), f"{path}: retests must be a list")
    for index, retest in enumerate(retests, start=1):
        require(isinstance(retest, dict), f"{path}: retest {index} is malformed")
        nonempty_text(retest.get("finding"), f"{path}: retest {index} finding")
        nonempty_text(retest.get("result"), f"{path}: retest {index} result")
    return {
        "tester": tester,
        "tested_on": tested_on,
        "hardware": document.get("hardware"),
        "os_version": document.get("os_version"),
        "voiceover_passed": True,
        "keyboard_passed": True,
        "surfaces": {key: True for key in HUMAN_SURFACES},
        "checks": {key: True for key in HUMAN_CHECKS},
        "retests": len(retests),
    }


def evaluate(root: pathlib.Path, expected_version: str | None) -> dict:
    require(root.is_dir() and not root.is_symlink(), f"qualification root is unavailable: {root}")
    root = root.resolve()
    manifest_path = root / "qualification.json"
    manifest = read_json_file(manifest_path)
    require(manifest.get("schema") == QUALIFICATION_SCHEMA, "unsupported accessibility qualification schema")
    version = nonempty_text(manifest.get("version"), "version")
    require(VERSION_RE.fullmatch(version) is not None, f"version is not a qualified v12.0.x release: {version}")
    if expected_version is not None:
        require(
            version == expected_version.removeprefix("v"),
            f"qualification version {version} does not match requested {expected_version}",
        )
    arch = nonempty_text(manifest.get("arch"), "arch")
    require(arch in ARCHES, f"unsupported architecture: {arch}")
    host = manifest.get("host")
    require(isinstance(host, dict), "host is missing")
    require(host.get("arch") == arch, "host.arch must match qualification arch")
    host_name = nonempty_text(host.get("name"), "host.name")
    os_version = require_macos_26(host.get("os_version"), "host.os_version")
    os_build = nonempty_text(host.get("os_build"), "host.os_build")
    candidate = manifest.get("candidate")
    require(isinstance(candidate, dict), "candidate binding is missing")
    bound = {
        "dmg_sha256": sha256_text(candidate.get("dmg_sha256"), "candidate.dmg_sha256"),
        "shell_sha256": sha256_text(candidate.get("shell_sha256"), "candidate.shell_sha256"),
        "daemon_sha256": sha256_text(candidate.get("daemon_sha256"), "candidate.daemon_sha256"),
        "shell_ui_sha256": validate_shell_ui(
            candidate.get("shell_ui_sha256"),
            "candidate.shell_ui_sha256",
        ),
    }

    evidence_map = manifest.get("evidence")
    require(isinstance(evidence_map, dict), "evidence file map is missing")
    fields = (
        "runtime_result",
        "runtime_pair",
        "ax_install",
        "ax_reinstall",
        "axe_standard",
        "axe_high_contrast",
        "human_voiceover",
    )
    paths = {
        field: resolve_reference(root, evidence_map.get(field), f"evidence.{field}")
        for field in fields
    }
    evidence_files = {"qualification.json": sha256_file(manifest_path)}
    for path in paths.values():
        evidence_files[path.relative_to(root).as_posix()] = sha256_file(path)

    runtime = read_json_file(paths["runtime_result"])
    validate_runtime(
        runtime,
        read_json_file(paths["runtime_pair"]),
        version,
        arch,
        bound,
        (paths["runtime_result"], paths["runtime_pair"]),
    )
    require(runtime["os_version"] == os_version, "runtime OS version must match host.os_version")
    require(runtime["os_build"] == os_build, "runtime OS build must match host.os_build")
    validate_ax_log(paths["ax_install"], AX_REQUIRED_INSTALL_MARKERS, "install")
    validate_ax_log(paths["ax_reinstall"], AX_REQUIRED_REINSTALL_MARKERS, "reinstall")

    standard = validate_axe(
        read_json_file(paths["axe_standard"]),
        paths["axe_standard"],
        version,
        bound["daemon_sha256"],
        AXE_STANDARD_MIN_SURFACES,
        minimum_standard=AXE_STANDARD_MIN_SURFACES,
    )
    high_contrast = validate_axe(
        read_json_file(paths["axe_high_contrast"]),
        paths["axe_high_contrast"],
        version,
        bound["daemon_sha256"],
        AXE_HIGH_CONTRAST_MIN_SURFACES,
        AXE_HIGH_CONTRAST_MIN_MORE,
    )
    require(
        standard["candidate"]["shell_ui_sha256"] == high_contrast["candidate"]["shell_ui_sha256"],
        "standard and high-contrast axe reports used different shell UI assets",
    )
    require(
        standard["candidate"]["shell_ui_sha256"] == bound["shell_ui_sha256"],
        f"{paths['axe_standard']}: shell UI hashes do not match candidate",
    )
    require(
        high_contrast["candidate"]["shell_ui_sha256"] == bound["shell_ui_sha256"],
        f"{paths['axe_high_contrast']}: shell UI hashes do not match candidate",
    )
    require(
        standard["candidate"]["version"] == version
        and high_contrast["candidate"]["version"] == version,
        "axe report candidate version mismatch",
    )
    human = validate_human(
        read_json_file(paths["human_voiceover"]),
        paths["human_voiceover"],
        version,
        arch,
        bound,
    )
    require(human["os_version"] == os_version, "human OS version must match host.os_version")

    return {
        "schema": VERIFICATION_SCHEMA,
        "status": "passed",
        "version": version,
        "arch": arch,
        "host": {
            "name": host_name,
            "arch": host.get("arch"),
            "os_version": os_version,
            "os_build": os_build,
        },
        "candidate": bound,
        "checks": {
            "runtime_matches_candidate": True,
            "ax_install_transcript_passed": True,
            "ax_reinstall_transcript_passed": True,
            "axe_standard": standard,
            "axe_high_contrast": high_contrast,
            "human_attestation": human,
        },
        "evidence_files": evidence_files,
        "measurement_limits": [
            "Human VoiceOver/keyboard evidence is the named tester's recorded "
            "attestation and retests; automation cannot verify spoken output.",
            "Automated axe scans the shell recovery HTML source and candidate "
            "daemon UI in Chromium; native AX transcripts cover the exact "
            "candidate installed through the runtime smoke. Physical Increase "
            "Contrast, Reduce Motion, and camera denial remain human checks.",
        ],
    }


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
            "usage: verify-native-shell-macos-accessibility.py "
            "<qualification-dir> <output-json> [expected-version]"
        )
    root = pathlib.Path(sys.argv[1])
    output = pathlib.Path(sys.argv[2])
    expected_version = sys.argv[3] if len(sys.argv) == 4 else None
    receipt = evaluate(root, expected_version)
    write_receipt(output, receipt)
    checks = receipt["checks"]
    print(
        f"macOS accessibility qualification passed for SAGE {receipt['version']} "
        f"{receipt['arch']}: standard_surfaces={checks['axe_standard']['surfaces']} "
        f"high_contrast_surfaces={checks['axe_high_contrast']['surfaces']} "
        f"tester={checks['human_attestation']['tester']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
