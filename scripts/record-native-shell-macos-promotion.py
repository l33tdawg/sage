#!/usr/bin/env python3
"""Assemble downloaded macOS promotion artifacts and record their verified receipt.

usage:
  record-native-shell-macos-promotion.py \
    <incoming-dir> <output-dir> <release-tag> <candidate-run-id> <runtime-run-id> \
    <runtime-arm64-artifact> <runtime-x86_64-artifact>

The incoming directory has the layout written by the manual promotion workflow:
  incoming/candidate/<arch>/**/production-evidence.json
  incoming/runtime/<arch>/**/runtime-result.json

The script rejects missing, duplicate, or symlinked evidence, copies each exact
evidence directory into the layout required by
verify-native-shell-macos-promotion.py, runs that verifier with the requested
release version, and writes a deterministic verification receipt only after
the verifier succeeds. It never publishes or promotes a release.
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
ARCHES = ("arm64", "x86_64")


def fail(message: str) -> None:
    raise SystemExit(f"macOS promotion recording failed: {message}")


def sha256(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def assemble(incoming: pathlib.Path, output: pathlib.Path) -> tuple[pathlib.Path, pathlib.Path]:
    candidate_root = output / "signed-candidate"
    runtime_root = output / "runtime-evidence"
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
    return candidate_root, runtime_root


def write_receipt(
    output: pathlib.Path,
    release_tag: str,
    version: str,
    candidate_run_id: int,
    runtime_run_id: int,
    runtime_artifacts: dict[str, str],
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
            "helper_sha256": candidate["update_helper"]["sha256"],
            "production_evidence_sha256": sha256(candidate_dir / "production-evidence.json"),
            "sbom_sha256": sha256(candidate_dir / f"native-shell-production-{arch}.cdx.json"),
            "runtime_result_sha256": sha256(runtime_dir / "runtime-result.json"),
            "runtime_pair_sha256": sha256(runtime_dir / "runtime-pair.json"),
            "first_install_sha256": sha256(runtime_dir / "first-install.json"),
        }

    receipt = {
        "schema": "dev.sage.native-shell.macos-promotion-verification/v1",
        "release_tag": release_tag,
        "version": version,
        "candidate_run_id": candidate_run_id,
        "runtime_run_id": runtime_run_id,
        "runtime_artifacts": runtime_artifacts,
        "architectures": architectures,
        "verification": {
            "exact_release_match": True,
            "native_host_architecture": True,
            "candidate_runtime_hash_match": True,
            "signed_evidence_complete": True,
            "sbom_match": True,
            "publishes_release": False,
        },
    }
    destination = output / "promotion-verification.json"
    temporary = destination.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    os.replace(temporary, destination)
    return destination


def main() -> int:
    if len(sys.argv) != 8:
        raise SystemExit(
            "usage: record-native-shell-macos-promotion.py "
            "<incoming-dir> <output-dir> <release-tag> <candidate-run-id> "
            "<runtime-run-id> <runtime-arm64-artifact> <runtime-x86_64-artifact>"
        )
    incoming = pathlib.Path(sys.argv[1])
    output = pathlib.Path(sys.argv[2])
    release_tag = sys.argv[3]
    candidate_run_id_text = sys.argv[4]
    runtime_run_id_text = sys.argv[5]
    runtime_arm64_artifact = sys.argv[6]
    runtime_x86_64_artifact = sys.argv[7]

    if not release_tag.startswith("v") or VERSION_RE.fullmatch(release_tag[1:]) is None:
        fail(f"release tag is not an exact v12.0.x tag: {release_tag}")
    for label, value in (
        ("candidate run id", candidate_run_id_text),
        ("runtime run id", runtime_run_id_text),
    ):
        if re.fullmatch(r"[1-9][0-9]*", value) is None:
            fail(f"{label} is not a positive integer: {value}")
    for label, value in (
        ("runtime arm64 artifact", runtime_arm64_artifact),
        ("runtime x86_64 artifact", runtime_x86_64_artifact),
    ):
        if ARTIFACT_RE.fullmatch(value) is None:
            fail(f"{label} name is invalid: {value}")
    if not incoming.is_dir():
        fail(f"incoming artifact directory is unavailable: {incoming}")
    if output.exists():
        fail(f"output directory must be fresh: {output}")
    output.mkdir(parents=True)

    candidate_root, runtime_root = assemble(incoming, output)
    version = release_tag[1:]
    verifier = pathlib.Path(__file__).with_name("verify-native-shell-macos-promotion.py")
    subprocess.run(
        [
            sys.executable,
            str(verifier),
            str(candidate_root),
            str(runtime_root),
            version,
        ],
        check=True,
    )
    receipt = write_receipt(
        output,
        release_tag,
        version,
        int(candidate_run_id_text),
        int(runtime_run_id_text),
        {"arm64": runtime_arm64_artifact, "x86_64": runtime_x86_64_artifact},
    )
    print(f"macOS promotion evidence verified and recorded: {receipt}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
