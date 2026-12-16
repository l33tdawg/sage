#!/usr/bin/env python3
"""Assemble and verify macOS offline qualification evidence.

usage:
  record-native-shell-macos-offline-qualification.py \
    <signed-production-evidence.json> <offline-diagnostics-dir> <output-dir>

The recorder accepts the signed candidate's production-evidence.json plus the
diagnostics directory emitted by native-shell-macos-offline-smoke.sh. It copies
only the exact evidence files named by the offline verifier, derives the
candidate and host bindings, writes qualification.json, and re-runs the full
verifier before publishing the output directory.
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
QUALIFICATION_SCHEMA = "dev.sage.native-shell.macos-offline-qualification/v1"
VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
ARCHES = ("arm64", "x86_64")
VERIFIED_FLAGS = (
    "codesign",
    "gatekeeper",
    "notarized",
    "stapled",
    "bundle_layout",
    "writable_copy",
)
DIAGNOSTIC_FILES = {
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
}


def fail(message: str) -> None:
    raise SystemExit(f"macOS offline qualification recording failed: {message}")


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


def verify_output(root: pathlib.Path, version: str) -> dict:
    verifier_path = pathlib.Path(__file__).with_name(
        "verify-native-shell-macos-offline.py"
    )
    spec = importlib.util.spec_from_file_location(
        "macos_offline_qualification_verifier", verifier_path
    )
    require(
        spec is not None and spec.loader is not None,
        "offline verifier could not be loaded",
    )
    verifier = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(verifier)
        return verifier.evaluate(root, version)
    except SystemExit as error:
        fail(str(error))


def main() -> int:
    if len(sys.argv) != 4:
        raise SystemExit(
            "usage: record-native-shell-macos-offline-qualification.py "
            "<signed-production-evidence.json> <offline-diagnostics-dir> <output-dir>"
        )
    candidate_path = pathlib.Path(sys.argv[1])
    diagnostics = pathlib.Path(sys.argv[2])
    output = pathlib.Path(sys.argv[3])

    candidate = read_json(candidate_path, "signed production evidence")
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
    shell = candidate.get("shell_executable")
    daemon = candidate.get("bundled_daemon")
    require(isinstance(shell, dict), "production evidence shell_executable is missing")
    require(isinstance(daemon, dict), "production evidence bundled_daemon is missing")
    shell_sha = sha_field(shell, "sha256", "production shell SHA-256")
    daemon_sha = sha_field(daemon, "sha256", "production daemon SHA-256")

    require(
        not diagnostics.is_symlink() and diagnostics.is_dir(),
        f"offline diagnostics directory is unavailable: {diagnostics}",
    )
    diagnostics = diagnostics.resolve()
    sources = {}
    for key, name in DIAGNOSTIC_FILES.items():
        sources[key] = regular_file(
            diagnostics / name, f"offline diagnostic {key}"
        )

    preflight = read_json(sources["preflight"], "offline preflight")
    require(
        preflight.get("expected_version") == version,
        "offline preflight version does not match signed production evidence",
    )
    require(
        preflight.get("arch") == arch and preflight.get("pair_arch") == arch,
        "offline preflight architecture does not match signed production evidence",
    )
    require(
        preflight.get("shell_sha256") == shell_sha
        and preflight.get("daemon_sha256") == daemon_sha,
        "offline preflight hashes do not match signed production evidence",
    )
    os_version = text_field(preflight, "os_version", "offline preflight os_version")
    os_build = text_field(preflight, "os_build", "offline preflight os_build")

    output = output.resolve()
    require(not output.exists(), f"qualification output already exists: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = pathlib.Path(
        tempfile.mkdtemp(prefix=".offline-qualification.", dir=output.parent)
    )
    published = False
    try:
        for key, source in sources.items():
            destination = staging / DIAGNOSTIC_FILES[key]
            shutil.copyfile(source, destination)
        manifest = {
            "schema": QUALIFICATION_SCHEMA,
            "version": version,
            "arch": arch,
            "host": {
                "arch": arch,
                "os_version": os_version,
                "os_build": os_build,
            },
            "candidate": {
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
            },
            "pack": {
                "version": version,
                "arch": arch,
            },
            "evidence": dict(DIAGNOSTIC_FILES),
        }
        (staging / "qualification.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n"
        )
        receipt = verify_output(staging, version)
        os.replace(staging, output)
        published = True
        print(
            f"recorded macOS offline qualification for SAGE {receipt['version']} "
            f"{receipt['arch']}: sockets={receipt['checks']['socket_observations']} "
            f"webkit_processes={receipt['checks']['webkit_xpc_processes']}"
        )
        return 0
    finally:
        if not published and staging.exists():
            shutil.rmtree(staging, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
