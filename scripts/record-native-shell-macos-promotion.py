#!/usr/bin/env python3
"""Assemble downloaded macOS promotion artifacts and record their verified receipt.

usage:
  record-native-shell-macos-promotion.py \
    <incoming-dir> <output-dir> <release-tag> <candidate-run-id> <runtime-run-id> \
    <runtime-arm64-artifact> <performance-run-id> \
    <performance-artifact> <offline-run-id> <offline-artifact> \
    <accessibility-run-id> <accessibility-artifact>

The incoming directory has the layout written by the manual promotion workflow:
  incoming/candidate/<arch>/**/production-evidence.json
  incoming/runtime/<arch>/**/runtime-result.json
  incoming/performance/**/qualification.json
  incoming/offline/**/qualification.json
  incoming/accessibility/**/qualification.json

The script rejects missing, duplicate, or symlinked evidence, copies each exact
evidence directory into the layout required by
verify-native-shell-macos-promotion.py, runs the nine-budget performance
evaluator, offline qualifier and accessibility verifier with the requested
release version, and writes deterministic verification receipts only after
every gate succeeds. It never publishes or promotes a release.
"""

from __future__ import annotations

import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys

VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
ARTIFACT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
ARCHES = ("arm64",)


def fail(message: str) -> None:
    raise SystemExit(f"macOS promotion recording failed: {message}")


def sha256(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def assemble(
    incoming: pathlib.Path, output: pathlib.Path
) -> tuple[pathlib.Path, pathlib.Path, pathlib.Path, pathlib.Path, pathlib.Path]:
    candidate_root = output / "signed-candidate"
    runtime_root = output / "runtime-evidence"
    performance_root = output / "performance-evidence"
    offline_root = output / "offline-evidence"
    accessibility_root = output / "accessibility-evidence"
    for arch in ARCHES:
        for kind, filename, destination_root in (
            ("candidate", "production-evidence.json", candidate_root),
            ("runtime", "runtime-result.json", runtime_root),
        ):
            source_root = incoming / kind / arch
            if not source_root.is_dir():
                fail(f"{kind} {arch}: downloaded artifact directory is missing: {source_root}")
            matches = list(source_root.rglob(filename))
            if len(matches) != 1:
                fail(f"{kind} {arch}: expected exactly one {filename}, found {len(matches)}")
            source = matches[0]
            if source.is_symlink() or not source.is_file():
                fail(f"{kind} {arch}: {filename} must be a regular file")
            for entry in source.parent.rglob("*"):
                if entry.is_symlink():
                    fail(f"{kind} {arch}: evidence contains an unsupported symlink: {entry}")
            destination = destination_root / arch
            if destination.exists():
                fail(f"duplicate assembled evidence directory: {destination}")
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(source.parent, destination)

    def assemble_manifest(kind: str, destination: pathlib.Path) -> None:
        source_root = incoming / kind
        if source_root.is_symlink() or not source_root.is_dir():
            fail(f"{kind}: downloaded artifact directory is missing: {source_root}")
        matches = list(source_root.rglob("qualification.json"))
        if len(matches) != 1:
            fail(f"{kind}: expected exactly one qualification.json, found {len(matches)}")
        source = matches[0]
        if source.is_symlink() or not source.is_file():
            fail(f"{kind}: qualification.json must be a regular file")
        for entry in source.parent.rglob("*"):
            if entry.is_symlink():
                fail(f"{kind}: evidence contains an unsupported symlink: {entry}")
        if destination.exists():
            fail(f"duplicate assembled {kind} directory: {destination}")
        shutil.copytree(source.parent, destination)

    assemble_manifest("performance", performance_root)
    assemble_manifest("offline", offline_root)
    assemble_manifest("accessibility", accessibility_root)
    return (
        candidate_root,
        runtime_root,
        performance_root,
        offline_root,
        accessibility_root,
    )


def write_receipt(
    output: pathlib.Path,
    release_tag: str,
    version: str,
    candidate_run_id: int,
    runtime_run_id: int,
    runtime_artifacts: dict[str, str],
    performance_run_id: int,
    performance_artifact: str,
    performance: dict,
    offline_run_id: int,
    offline_artifact: str,
    offline: dict,
    accessibility_run_id: int,
    accessibility_artifact: str,
    accessibility: dict,
) -> pathlib.Path:
    architectures = {}
    for arch in ARCHES:
        candidate_dir = output / "signed-candidate" / arch
        runtime_dir = output / "runtime-evidence" / arch
        candidate = json.loads((candidate_dir / "production-evidence.json").read_text())
        architectures[arch] = {
            "dmg_sha256": candidate["shell_artifact"]["sha256"],
            "shell_sha256": candidate["shell_executable"]["sha256"],
            "daemon_sha256": candidate["bundled_daemon"]["sha256"],
            "shell_ui_sha256": candidate["shell_ui_sha256"],
            "helper_sha256": candidate["update_helper"]["sha256"],
            "production_evidence_sha256": sha256(candidate_dir / "production-evidence.json"),
            "sbom_sha256": sha256(candidate_dir / f"native-shell-production-{arch}.cdx.json"),
            "runtime_result_sha256": sha256(runtime_dir / "runtime-result.json"),
            "runtime_pair_sha256": sha256(runtime_dir / "runtime-pair.json"),
            "first_install_sha256": sha256(runtime_dir / "first-install.json"),
            "staged_sha256": sha256(runtime_dir / "staged.json"),
            "reinstall_sha256": sha256(runtime_dir / "reinstall.json"),
        }

    receipt = {
        "schema": "dev.sage.native-shell.macos-promotion-verification/v1",
        "release_tag": release_tag,
        "version": version,
        "candidate_run_id": candidate_run_id,
        "runtime_run_id": runtime_run_id,
        "runtime_artifacts": runtime_artifacts,
        "performance_run_id": performance_run_id,
        "performance_artifact": performance_artifact,
        "performance": {
            "arch": performance["arch"],
            "shell_sha256": performance["candidate"]["shell_sha256"],
            "daemon_sha256": performance["candidate"]["daemon_sha256"],
            "runs": performance["runs"],
            "workload": performance["workload"],
            "baseline": performance["baseline"],
            "qualification_sha256": sha256(
                output / "performance-evidence" / "qualification.json"
            ),
            "verification_sha256": sha256(
                output / "performance-verification.json"
            ),
        },
        "offline_run_id": offline_run_id,
        "offline_artifact": offline_artifact,
        "offline": {
            "arch": offline["arch"],
            "shell_sha256": offline["candidate"]["shell_sha256"],
            "daemon_sha256": offline["candidate"]["daemon_sha256"],
            "pins_sha256": offline["pack"]["pins_sha256"],
            "socket_observations": offline["checks"]["socket_observations"],
            "webkit_xpc_processes": offline["checks"]["webkit_xpc_processes"],
            "socket_offenders": offline["checks"]["socket_offenders"],
            "qualification_sha256": sha256(
                output / "offline-evidence" / "qualification.json"
            ),
            "verification_sha256": sha256(output / "offline-verification.json"),
        },
        "accessibility_run_id": accessibility_run_id,
        "accessibility_artifact": accessibility_artifact,
        "accessibility": {
            "arch": accessibility["arch"],
            "dmg_sha256": accessibility["candidate"]["dmg_sha256"],
            "shell_sha256": accessibility["candidate"]["shell_sha256"],
            "daemon_sha256": accessibility["candidate"]["daemon_sha256"],
            "shell_ui_sha256": accessibility["candidate"]["shell_ui_sha256"],
            "axe_standard_surfaces": accessibility["checks"]["axe_standard"]["surfaces"],
            "axe_high_contrast_surfaces": accessibility["checks"]["axe_high_contrast"]["surfaces"],
            "tester": accessibility["checks"]["human_attestation"]["tester"],
            "qualification_sha256": sha256(
                output / "accessibility-evidence" / "qualification.json"
            ),
            "verification_sha256": sha256(
                output / "accessibility-verification.json"
            ),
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
    destination = output / "promotion-verification.json"
    import tempfile
    fd, tmp_name = tempfile.mkstemp(dir=destination.parent, prefix=f".{destination.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
        os.replace(tmp_name, destination)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return destination


def main() -> int:
    if len(sys.argv) != 13:
        raise SystemExit(
            "usage: record-native-shell-macos-promotion.py "
            "<incoming-dir> <output-dir> <release-tag> <candidate-run-id> "
            "<runtime-run-id> <runtime-arm64-artifact> "
            "<performance-run-id> <performance-artifact> "
            "<offline-run-id> <offline-artifact> "
            "<accessibility-run-id> <accessibility-artifact>"
        )
    incoming = pathlib.Path(sys.argv[1])
    output = pathlib.Path(sys.argv[2])
    release_tag = sys.argv[3]
    candidate_run_id_text = sys.argv[4]
    runtime_run_id_text = sys.argv[5]
    runtime_arm64_artifact = sys.argv[6]
    performance_run_id_text = sys.argv[7]
    performance_artifact = sys.argv[8]
    offline_run_id_text = sys.argv[9]
    offline_artifact = sys.argv[10]
    accessibility_run_id_text = sys.argv[11]
    accessibility_artifact = sys.argv[12]

    if not release_tag.startswith("v") or VERSION_RE.fullmatch(release_tag[1:]) is None:
        fail(f"release tag is not an exact v12.0.x tag: {release_tag}")
    for label, value in (
        ("candidate run id", candidate_run_id_text),
        ("runtime run id", runtime_run_id_text),
        ("performance run id", performance_run_id_text),
        ("offline run id", offline_run_id_text),
        ("accessibility run id", accessibility_run_id_text),
    ):
        if re.fullmatch(r"[1-9][0-9]*", value) is None:
            fail(f"{label} is not a positive integer: {value}")
    for label, value in (
        ("runtime arm64 artifact", runtime_arm64_artifact),
        ("performance artifact", performance_artifact),
        ("offline artifact", offline_artifact),
        ("accessibility artifact", accessibility_artifact),
    ):
        if ARTIFACT_RE.fullmatch(value) is None:
            fail(f"{label} name is invalid: {value}")
    if not incoming.is_dir():
        fail(f"incoming artifact directory is unavailable: {incoming}")
    if output.exists():
        fail(f"output directory must be fresh: {output}")
    output.mkdir(parents=True)

    (
        candidate_root,
        runtime_root,
        performance_root,
        offline_root,
        accessibility_root,
    ) = assemble(incoming, output)
    version = release_tag[1:]
    verifier = pathlib.Path(__file__).with_name("verify-native-shell-macos-promotion.py")
    subprocess.run(
        [
            sys.executable,
            str(verifier),
            str(candidate_root),
            str(runtime_root),
            str(performance_root),
            str(offline_root),
            str(accessibility_root),
            version,
        ],
        check=True,
    )
    evaluator = pathlib.Path(__file__).with_name("evaluate-native-shell-macos-performance.py")
    performance_receipt = output / "performance-verification.json"
    subprocess.run(
        [
            sys.executable,
            str(evaluator),
            str(performance_root),
            str(performance_receipt),
            version,
        ],
        check=True,
    )
    performance = json.loads(performance_receipt.read_text())
    offline_verifier = pathlib.Path(__file__).with_name(
        "verify-native-shell-macos-offline.py"
    )
    offline_receipt = output / "offline-verification.json"
    subprocess.run(
        [
            sys.executable,
            str(offline_verifier),
            str(offline_root),
            str(offline_receipt),
            version,
        ],
        check=True,
    )
    offline = json.loads(offline_receipt.read_text())
    accessibility_verifier = pathlib.Path(__file__).with_name(
        "verify-native-shell-macos-accessibility.py"
    )
    accessibility_receipt = output / "accessibility-verification.json"
    subprocess.run(
        [
            sys.executable,
            str(accessibility_verifier),
            str(accessibility_root),
            str(accessibility_receipt),
            version,
        ],
        check=True,
    )
    accessibility = json.loads(accessibility_receipt.read_text())
    receipt = write_receipt(
        output,
        release_tag,
        version,
        int(candidate_run_id_text),
        int(runtime_run_id_text),
        {"arm64": runtime_arm64_artifact},
        int(performance_run_id_text),
        performance_artifact,
        performance,
        int(offline_run_id_text),
        offline_artifact,
        offline,
        int(accessibility_run_id_text),
        accessibility_artifact,
        accessibility,
    )
    print(f"macOS promotion evidence verified and recorded: {receipt}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
