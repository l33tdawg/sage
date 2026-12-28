#!/usr/bin/env python3
"""Shared validation for macOS production promotion, rollout, and release handoff."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import pathlib
import re

PROMOTION_SCHEMA = "dev.sage.native-shell.macos-promotion-verification/v1"
PRODUCTION_SCHEMA = "dev.sage.native-shell.macos-production/v1"
ROLLOUT_STAGE_SCHEMA = "dev.sage.native-shell.macos-production-rollout-stage/v1"
HANDOFF_SCHEMA = "dev.sage.native-shell.macos-release-handoff/v1"

VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
MACOS_MAJOR_RE = re.compile(r"^(\d+)(?:\.|$)")
ARCHES = ("arm64",)
TARGETS = {
    "arm64": "aarch64-apple-darwin",
}
SHELL_UI_ASSETS = ("index.html", "recovery.css", "recovery.js")
STAGE_IDS = ("stage-1", "stage-2", "stage-3")
STAGE_CHECKS = (
    "install_verified",
    "launch_single_daemon",
    "data_preserved",
    "health_and_pairing",
    "restart_recovery",
    "core_workflow_smoke",
    "rollback_ready",
)
PLACEHOLDERS = {"", "tbd", "pending", "unknown", "unverified", "todo"}

EXPECTED_BUNDLE_ID = "com.sage.brain"
EXPECTED_MINIMUM_MACOS = "26.0"
EXPECTED_TEAM_ID = "2N7GKZ8D8Z"
EXPECTED_PRODUCT = "SAGE.app"


class EvidenceError(ValueError):
    """A fail-closed production evidence validation error."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise EvidenceError(message)


def positive_int(value: object, label: str) -> int:
    require(
        isinstance(value, int) and not isinstance(value, bool) and value > 0,
        f"{label} must be a positive integer",
    )
    return value


def sha256_text(value: object, label: str) -> str:
    require(
        isinstance(value, str) and SHA256_RE.fullmatch(value) is not None,
        f"{label} must be a lowercase SHA-256 digest",
    )
    return value


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def single_line_text(
    value: object,
    label: str,
    *,
    max_length: int = 240,
    reject_placeholder: bool = True,
) -> str:
    require(isinstance(value, str), f"{label} must be text")
    text = value.strip()
    require(
        bool(text) and ("\n" not in text) and ("\r" not in text),
        f"{label} must be one non-empty line",
    )
    require(len(text) <= max_length, f"{label} exceeds {max_length} characters")
    if reject_placeholder:
        require(text.lower() not in PLACEHOLDERS, f"{label} is a placeholder")
    return text


def validate_release_tag(value: object) -> str:
    require(
        isinstance(value, str) and value.startswith("v") and VERSION_RE.fullmatch(value[1:]) is not None,
        f"release tag must be an exact v12.0.x tag: {value!r}",
    )
    return value


def require_macos_26(value: object, label: str) -> str:
    text = single_line_text(value, label, max_length=80)
    match = MACOS_MAJOR_RE.match(text)
    require(
        match is not None and int(match.group(1)) >= 26,
        f"{label} must be macOS 26 or later",
    )
    return text


def read_json(path: pathlib.Path, label: str) -> dict:
    require(not path.is_symlink(), f"{label} must not be a symlink")
    require(path.is_file(), f"{label} is missing: {path}")
    try:
        document = json.loads(path.read_text())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise EvidenceError(f"{label} is not readable JSON: {path}: {error}") from error
    require(isinstance(document, dict), f"{label} must be a JSON object")
    return document


def reject_symlinks(root: pathlib.Path, label: str) -> None:
    require(root.is_dir() and not root.is_symlink(), f"{label} directory is unavailable: {root}")
    for entry in root.rglob("*"):
        require(not entry.is_symlink(), f"{label} contains an unsupported symlink: {entry}")


def find_unique_regular(root: pathlib.Path, filename: str, label: str) -> pathlib.Path:
    reject_symlinks(root, label)
    matches = [path for path in root.rglob(filename) if path.is_file()]
    require(len(matches) == 1, f"{label}: expected exactly one {filename}, found {len(matches)}")
    return matches[0]


def write_json(path: pathlib.Path, document: dict) -> None:
    import tempfile
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(document, indent=2, sort_keys=True) + "\n")
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def parse_timestamp(value: object, label: str) -> dt.datetime:
    require(isinstance(value, str) and value.strip() == value and value, f"{label} must be RFC3339 text")
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise EvidenceError(f"{label} is not an RFC3339 timestamp: {value!r}") from error
    require(parsed.tzinfo is not None, f"{label} must include a timezone")
    return parsed.astimezone(dt.timezone.utc)


def validate_shell_ui(value: object, label: str) -> dict:
    require(
        isinstance(value, dict) and set(value) == set(SHELL_UI_ASSETS),
        f"{label} must name the exact three recovery assets",
    )
    return {
        name: sha256_text(value.get(name), f"{label} {name} SHA-256")
        for name in SHELL_UI_ASSETS
    }


def validate_architectures(value: object) -> dict:
    require(
        isinstance(value, dict) and set(value) == set(ARCHES),
        "promotion receipt must bind exactly arm64",
    )
    architectures = {}
    for arch in ARCHES:
        record = value.get(arch)
        require(isinstance(record, dict), f"promotion receipt {arch} architecture record is missing")
        normalized = {}
        for key in (
            "dmg_sha256",
            "shell_sha256",
            "daemon_sha256",
            "helper_sha256",
            "production_evidence_sha256",
            "sbom_sha256",
            "runtime_result_sha256",
            "runtime_pair_sha256",
            "first_install_sha256",
            "staged_sha256",
            "reinstall_sha256",
        ):
            normalized[key] = sha256_text(record.get(key), f"promotion receipt {arch}.{key}")
        normalized["shell_ui_sha256"] = validate_shell_ui(
            record.get("shell_ui_sha256"),
            f"promotion receipt {arch}.shell_ui_sha256",
        )
        architectures[arch] = normalized
    return architectures


def validate_promotion_receipt(receipt: dict, expected_tag: str) -> dict:
    expected_tag = validate_release_tag(expected_tag)
    require(
        receipt.get("schema") == PROMOTION_SCHEMA,
        "promotion receipt schema mismatch",
    )
    require(receipt.get("release_tag") == expected_tag, "promotion receipt release tag mismatch")
    version = expected_tag[1:]
    require(receipt.get("version") == version, "promotion receipt version mismatch")
    positive_int(receipt.get("candidate_run_id"), "promotion receipt candidate_run_id")
    positive_int(receipt.get("runtime_run_id"), "promotion receipt runtime_run_id")
    positive_int(receipt.get("performance_run_id"), "promotion receipt performance_run_id")
    positive_int(receipt.get("offline_run_id"), "promotion receipt offline_run_id")
    positive_int(receipt.get("accessibility_run_id"), "promotion receipt accessibility_run_id")

    runtime_artifacts = receipt.get("runtime_artifacts")
    require(
        isinstance(runtime_artifacts, dict) and set(runtime_artifacts) == set(ARCHES),
        "promotion receipt runtime artifact map must bind exactly arm64",
    )
    for arch in ARCHES:
        single_line_text(
            runtime_artifacts.get(arch),
            f"promotion receipt runtime_artifacts.{arch}",
            max_length=160,
        )
    for key in ("performance_artifact", "offline_artifact", "accessibility_artifact"):
        single_line_text(receipt.get(key), f"promotion receipt {key}", max_length=160)

    architectures = validate_architectures(receipt.get("architectures"))

    verification = receipt.get("verification")
    require(isinstance(verification, dict), "promotion receipt verification map is missing")
    for key in (
        "exact_release_match",
        "native_host_architecture",
        "candidate_runtime_hash_match",
        "signed_evidence_complete",
        "sbom_match",
        "performance_qualified",
        "offline_qualified",
        "accessibility_qualified",
    ):
        require(verification.get(key) is True, f"promotion verification is not passed: {key}")
    require(
        verification.get("publishes_release") is False,
        "promotion verification must retain publishes_release=false",
    )

    performance = receipt.get("performance")
    require(isinstance(performance, dict), "promotion performance binding is missing")
    performance_arch = performance.get("arch")
    require(performance_arch in ARCHES, "promotion performance architecture is unsupported")
    require(
        performance.get("shell_sha256") == architectures[performance_arch]["shell_sha256"],
        "promotion performance shell hash does not match candidate",
    )
    require(
        performance.get("daemon_sha256") == architectures[performance_arch]["daemon_sha256"],
        "promotion performance daemon hash does not match candidate",
    )
    runs = performance.get("runs")
    require(
        isinstance(runs, int) and not isinstance(runs, bool) and runs >= 3,
        "promotion performance run count must be at least three",
    )
    require(isinstance(performance.get("workload"), dict), "promotion performance workload is missing")
    require(isinstance(performance.get("baseline"), dict), "promotion performance baseline is missing")
    sha256_text(
        performance.get("qualification_sha256"),
        "promotion performance qualification_sha256",
    )
    sha256_text(
        performance.get("verification_sha256"),
        "promotion performance verification_sha256",
    )

    offline = receipt.get("offline")
    require(isinstance(offline, dict), "promotion offline binding is missing")
    offline_arch = offline.get("arch")
    require(offline_arch in ARCHES, "promotion offline architecture is unsupported")
    require(
        offline.get("shell_sha256") == architectures[offline_arch]["shell_sha256"],
        "promotion offline shell hash does not match candidate",
    )
    require(
        offline.get("daemon_sha256") == architectures[offline_arch]["daemon_sha256"],
        "promotion offline daemon hash does not match candidate",
    )
    sha256_text(offline.get("pins_sha256"), "promotion offline pins_sha256")
    socket_observations = offline.get("socket_observations")
    require(
        isinstance(socket_observations, int)
        and not isinstance(socket_observations, bool)
        and socket_observations > 0,
        "promotion offline socket observations must be positive",
    )
    webkit_processes = offline.get("webkit_xpc_processes")
    require(
        isinstance(webkit_processes, int)
        and not isinstance(webkit_processes, bool)
        and webkit_processes > 0,
        "promotion offline WebKit XPC observations must be positive",
    )
    require(offline.get("socket_offenders") == 0, "promotion offline socket offenders must be zero")
    sha256_text(offline.get("qualification_sha256"), "promotion offline qualification_sha256")
    sha256_text(offline.get("verification_sha256"), "promotion offline verification_sha256")

    accessibility = receipt.get("accessibility")
    require(isinstance(accessibility, dict), "promotion accessibility binding is missing")
    accessibility_arch = accessibility.get("arch")
    require(accessibility_arch in ARCHES, "promotion accessibility architecture is unsupported")
    candidate_accessibility = architectures[accessibility_arch]
    for key in ("dmg_sha256", "shell_sha256", "daemon_sha256"):
        require(
            accessibility.get(key) == candidate_accessibility[key],
            f"promotion accessibility {key} does not match candidate",
        )
    require(
        validate_shell_ui(
            accessibility.get("shell_ui_sha256"),
            "promotion accessibility shell_ui_sha256",
        )
        == candidate_accessibility["shell_ui_sha256"],
        "promotion accessibility shell UI hashes do not match candidate",
    )
    standard_surfaces = accessibility.get("axe_standard_surfaces")
    high_contrast_surfaces = accessibility.get("axe_high_contrast_surfaces")
    require(
        isinstance(standard_surfaces, int)
        and not isinstance(standard_surfaces, bool)
        and standard_surfaces >= 46,
        "promotion accessibility standard axe surfaces must be at least 46",
    )
    require(
        isinstance(high_contrast_surfaces, int)
        and not isinstance(high_contrast_surfaces, bool)
        and high_contrast_surfaces >= 84,
        "promotion accessibility high-contrast axe surfaces must be at least 84",
    )
    single_line_text(
        accessibility.get("tester"),
        "promotion accessibility tester",
        max_length=160,
    )
    sha256_text(
        accessibility.get("qualification_sha256"),
        "promotion accessibility qualification_sha256",
    )
    sha256_text(
        accessibility.get("verification_sha256"),
        "promotion accessibility verification_sha256",
    )

    return {
        "release_tag": expected_tag,
        "version": version,
        "candidate_run_id": receipt["candidate_run_id"],
        "architectures": architectures,
    }


def validate_candidate(candidate_root: pathlib.Path, arch: str, receipt: dict) -> dict:
    require(arch in ARCHES, f"unsupported candidate architecture: {arch}")
    require(
        isinstance(receipt, dict) and isinstance(receipt.get("release_tag"), str),
        "promotion receipt release tag is missing",
    )
    receipt_info = validate_promotion_receipt(receipt, receipt["release_tag"])
    expected = receipt_info["architectures"][arch]
    version = receipt_info["version"]
    evidence_path = find_unique_regular(
        candidate_root,
        "production-evidence.json",
        f"{arch} candidate",
    )
    directory = evidence_path.parent
    evidence = read_json(evidence_path, f"{arch} production evidence")

    require(evidence.get("schema") == PRODUCTION_SCHEMA, f"{arch}: production evidence schema mismatch")
    require(evidence.get("target") == TARGETS[arch], f"{arch}: candidate target mismatch")
    require(evidence.get("architecture") == arch, f"{arch}: candidate architecture mismatch")
    require(evidence.get("version") == version, f"{arch}: candidate version mismatch")
    require(evidence.get("bundle_identifier") == EXPECTED_BUNDLE_ID, f"{arch}: bundle identifier mismatch")
    require(evidence.get("minimum_macos") == EXPECTED_MINIMUM_MACOS, f"{arch}: minimum macOS mismatch")
    require(evidence.get("team_id") == EXPECTED_TEAM_ID, f"{arch}: signing team mismatch")

    verified = evidence.get("verified")
    require(isinstance(verified, dict), f"{arch}: production verification receipt is missing")
    for key in ("codesign", "gatekeeper", "notarized", "stapled", "bundle_layout", "writable_copy"):
        require(verified.get(key) is True, f"{arch}: production verification is not passed: {key}")

    shell_ui = validate_shell_ui(evidence.get("shell_ui_sha256"), f"{arch} production shell_ui_sha256")
    require(shell_ui == expected["shell_ui_sha256"], f"{arch}: shell UI hashes do not match promotion receipt")

    dmg_name = f"SAGE-v{version}-macOS-{arch}.dmg"
    artifact = evidence.get("shell_artifact")
    require(isinstance(artifact, dict), f"{arch}: shell_artifact evidence is missing")
    require(artifact.get("identifier") == EXPECTED_BUNDLE_ID, f"{arch}: DMG identifier mismatch")
    require(artifact.get("package_path") == dmg_name, f"{arch}: DMG package path mismatch")
    dmg_path = directory / dmg_name
    require(dmg_path.is_file() and not dmg_path.is_symlink(), f"{arch}: staged DMG is missing")
    require(dmg_path.stat().st_size == artifact.get("size_bytes"), f"{arch}: staged DMG size mismatch")
    dmg_sha = sha256_file(dmg_path)
    require(artifact.get("sha256") == expected["dmg_sha256"], f"{arch}: DMG evidence hash mismatch")
    require(dmg_sha == expected["dmg_sha256"], f"{arch}: staged DMG hash does not match promotion receipt")

    sidecar = directory / f"{dmg_name}.sha256"
    require(sidecar.is_file() and not sidecar.is_symlink(), f"{arch}: staged DMG sidecar is missing")
    sidecar_fields = sidecar.read_text().strip().split()
    require(
        len(sidecar_fields) == 2 and sidecar_fields[0] == dmg_sha and sidecar_fields[1] == dmg_name,
        f"{arch}: staged DMG sidecar does not match the DMG",
    )

    shell = evidence.get("shell_executable")
    daemon = evidence.get("bundled_daemon")
    helper = evidence.get("update_helper")
    for label, record, identifier, package_path, receipt_key in (
        (
            "shell",
            shell,
            EXPECTED_BUNDLE_ID,
            f"{EXPECTED_PRODUCT}/Contents/MacOS/sage-shell",
            "shell_sha256",
        ),
        (
            "daemon",
            daemon,
            "sage-gui",
            f"{EXPECTED_PRODUCT}/Contents/Resources/binaries/sage-gui",
            "daemon_sha256",
        ),
        (
            "helper",
            helper,
            "sage-update-helper",
            f"{EXPECTED_PRODUCT}/Contents/MacOS/sage-update-helper",
            "helper_sha256",
        ),
    ):
        require(isinstance(record, dict), f"{arch}: {label} evidence is missing")
        require(record.get("identifier") == identifier, f"{arch}: {label} identifier mismatch")
        require(record.get("package_path") == package_path, f"{arch}: {label} package path mismatch")
        require(
            isinstance(record.get("size_bytes"), int)
            and not isinstance(record.get("size_bytes"), bool)
            and record["size_bytes"] > 0,
            f"{arch}: {label} size is invalid",
        )
        digest = sha256_text(record.get("sha256"), f"{arch} {label} sha256")
        require(digest == expected[receipt_key], f"{arch}: {label} hash does not match promotion receipt")

    require(
        sha256_file(evidence_path) == expected["production_evidence_sha256"],
        f"{arch}: production-evidence.json hash does not match promotion receipt",
    )

    for kind, artifact_sha in (
        ("app", shell.get("sha256")),
        ("dmg", artifact.get("sha256")),
    ):
        pair = read_json(directory / f"release-pair-{kind}.json", f"{arch} release-pair-{kind}")
        require(
            pair.get("schema") == "dev.sage.native-shell.release-pair/v1",
            f"{arch}: release-pair-{kind} schema mismatch",
        )
        require(pair.get("target") == TARGETS[arch], f"{arch}: release-pair-{kind} target mismatch")
        require(pair.get("build_version") == version, f"{arch}: release-pair-{kind} version mismatch")
        require(
            pair.get("bundled_daemon", {}).get("sha256") == daemon.get("sha256"),
            f"{arch}: release-pair-{kind} daemon hash mismatch",
        )
        require(
            pair.get("update_helper", {}).get("sha256") == helper.get("sha256"),
            f"{arch}: release-pair-{kind} helper hash mismatch",
        )
        require(
            pair.get("shell_artifact", {}).get("sha256") == artifact_sha,
            f"{arch}: release-pair-{kind} shell artifact hash mismatch",
        )

    sbom_path = directory / f"native-shell-production-{arch}.cdx.json"
    require(sbom_path.is_file() and not sbom_path.is_symlink(), f"{arch}: production SBOM is missing")
    require(
        sha256_file(sbom_path) == expected["sbom_sha256"],
        f"{arch}: production SBOM hash does not match promotion receipt",
    )
    sbom = read_json(sbom_path, f"{arch} production SBOM")
    require(sbom.get("bomFormat") == "CycloneDX", f"{arch}: production SBOM is not CycloneDX")
    component = sbom.get("metadata", {}).get("component")
    require(isinstance(component, dict), f"{arch}: production SBOM component is missing")
    require(component.get("name") == "sage-shell", f"{arch}: production SBOM component name mismatch")
    require(component.get("version") == version, f"{arch}: production SBOM version mismatch")

    return {
        "directory": directory,
        "dmg_path": dmg_path,
        "dmg_sha256": dmg_sha,
        "architecture": arch,
        "version": version,
    }


def load_rollout_stages(
    root: pathlib.Path,
    count: int,
    receipt: dict,
    promotion_receipt_sha256: str,
    promotion_run_id: int,
) -> list[dict]:
    require(count in (1, 2, 3), f"unsupported rollout stage count: {count}")
    require(
        isinstance(receipt, dict) and isinstance(receipt.get("release_tag"), str),
        "promotion receipt release tag is missing",
    )
    receipt_info = validate_promotion_receipt(receipt, receipt["release_tag"])
    promotion_receipt_sha256 = sha256_text(
        promotion_receipt_sha256,
        "promotion receipt SHA-256",
    )
    positive_int(promotion_run_id, "promotion run ID")
    reject_symlinks(root, "rollout evidence")
    expected_names = [f"{stage}.json" for stage in STAGE_IDS[:count]]
    entries = list(root.iterdir())
    require(
        all(entry.is_file() for entry in entries),
        "rollout evidence must contain only stage JSON files",
    )
    actual_names = sorted(path.name for path in entries)
    require(
        actual_names == sorted(expected_names),
        f"rollout evidence must contain exactly {expected_names}, found {actual_names}",
    )

    stages = []
    previous_timestamp = None
    for index, name in enumerate(expected_names, start=1):
        path = root / name
        document = read_json(path, f"rollout stage {index}")
        require(
            document.get("schema") == ROLLOUT_STAGE_SCHEMA,
            f"{name}: rollout stage schema mismatch",
        )
        require(document.get("release_tag") == receipt_info["release_tag"], f"{name}: release tag mismatch")
        require(document.get("version") == receipt_info["version"], f"{name}: version mismatch")
        require(
            document.get("candidate_run_id") == receipt_info["candidate_run_id"],
            f"{name}: candidate run ID does not match promotion receipt",
        )
        require(
            document.get("promotion_run_id") == promotion_run_id,
            f"{name}: promotion run ID mismatch",
        )
        require(
            document.get("promotion_receipt_sha256") == promotion_receipt_sha256,
            f"{name}: promotion receipt hash mismatch",
        )
        require(document.get("stage") == STAGE_IDS[index - 1], f"{name}: stage ID mismatch")
        require(document.get("order") == index, f"{name}: stage order mismatch")

        arch = document.get("architecture")
        require(arch in ARCHES, f"{name}: unsupported architecture")
        expected = receipt_info["architectures"][arch]
        candidate = document.get("candidate")
        require(isinstance(candidate, dict), f"{name}: candidate hash binding is missing")
        for key in ("dmg_sha256", "shell_sha256", "daemon_sha256", "helper_sha256"):
            require(
                candidate.get(key) == expected[key],
                f"{name}: candidate {key} does not match promotion receipt",
            )
        require(
            validate_shell_ui(candidate.get("shell_ui_sha256"), f"{name} candidate shell_ui_sha256")
            == expected["shell_ui_sha256"],
            f"{name}: candidate shell UI hashes do not match promotion receipt",
        )

        operator = single_line_text(document.get("operator"), f"{name} operator", max_length=120)
        summary = single_line_text(document.get("summary"), f"{name} summary", max_length=500)
        host = document.get("host")
        require(isinstance(host, dict), f"{name}: host details are missing")
        host_details = {
            "os_version": require_macos_26(host.get("os_version"), f"{name} host.os_version"),
            "os_build": single_line_text(host.get("os_build"), f"{name} host.os_build", max_length=160),
            "hardware": single_line_text(host.get("hardware"), f"{name} host.hardware", max_length=160),
        }
        checks = document.get("checks")
        require(
            isinstance(checks, dict) and set(checks) == set(STAGE_CHECKS),
            f"{name}: rollout checks must name the exact required checks",
        )
        for key in STAGE_CHECKS:
            require(checks.get(key) is True, f"{name}: rollout check did not pass: {key}")
        recorded_at = parse_timestamp(document.get("recorded_at"), f"{name} recorded_at")
        if previous_timestamp is not None:
            require(
                recorded_at > previous_timestamp,
                f"{name}: rollout stages must be recorded in strict sequential order",
            )
        previous_timestamp = recorded_at
        stages.append(
            {
                "stage": document["stage"],
                "order": index,
                "architecture": arch,
                "operator": operator,
                "summary": summary,
                "host": host_details,
                "recorded_at": document["recorded_at"],
                "checks": {key: True for key in STAGE_CHECKS},
            }
        )
    return stages
