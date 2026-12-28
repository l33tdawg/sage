#!/usr/bin/env python3
"""Assemble and verify macOS nine-budget performance qualification evidence.

usage:
  record-native-shell-macos-performance-qualification.py \
    <signed-production-evidence.json> <runs-root> <metadata.json> <output-dir>

<runs-root> contains at least three run directories. Each run directory must
contain the seven exact raw evidence files required by the performance
evaluator:

  sustained-samples.txt
  sustained.json
  warm-focus.json
  recovery.json
  startup.json
  navigation.jsonl
  presented.json

Collect warm-focus.json and recovery.json together in the installed macOS
runtime harness with SAGE_CHECK_WARM_FOCUS=1, SAGE_CHECK_INSTALLED_RECOVERY=1
and SAGE_PERFORMANCE_BASELINE set to metadata.baseline.name. Use the v2
recovery report with both first launch and post-reinstall timings. Do not
substitute an instrumented outage profile or summaries from a different run.

Save the final JSON line of atlas-native.mjs populated as startup.json.
Each run must reopen 250 committed tasks with the candidate daemon and
a fresh SSCP generation. The two-task returning mode is diagnostic only.

Use the sustained observation paired with sustained.json, not the shorter
after-ready process-samples.txt. The recorded bundle keeps the evaluator's
process-samples.txt name for the sustained data.

<metadata.json> declares host, workload, baseline, and optional
regression_dispositions. The recorder binds the exact signed candidate hashes,
copies only the declared raw files, writes qualification.json, and publishes
the output directory atomically only after all nine budgets pass.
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
QUALIFICATION_SCHEMA = "dev.sage.native-shell.macos-performance-qualification/v1"
VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
ARCHES = ("arm64",)
VERIFIED_FLAGS = (
    "codesign",
    "gatekeeper",
    "notarized",
    "stapled",
    "bundle_layout",
    "writable_copy",
)
RUN_FILES = {
    "process": ("sustained-samples.txt", "process-samples.txt"),
    "sustained": ("sustained.json", "sustained.json"),
    "warm_focus": ("warm-focus.json", "warm-focus.json"),
    "recovery": ("recovery.json", "recovery.json"),
    "startup": ("startup.json", "startup.json"),
    "navigation": ("navigation.jsonl", "navigation.jsonl"),
    "presented": ("presented.json", "presented.json"),
}


def fail(message: str) -> None:
    raise SystemExit(f"macOS performance qualification recording failed: {message}")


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
    dmg = candidate.get("shell_artifact")
    shell = candidate.get("shell_executable")
    daemon = candidate.get("bundled_daemon")
    require(isinstance(dmg, dict), "production evidence shell_artifact is missing")
    require(isinstance(shell, dict), "production evidence shell_executable is missing")
    require(isinstance(daemon, dict), "production evidence bundled_daemon is missing")
    bound = {
        "dmg_sha256": sha_field(dmg, "sha256", "production DMG SHA-256"),
        "shell_sha256": sha_field(shell, "sha256", "production shell SHA-256"),
        "daemon_sha256": sha_field(daemon, "sha256", "production daemon SHA-256"),
    }
    return version, arch, bound


def verify_output(root: pathlib.Path, version: str) -> dict:
    evaluator_path = pathlib.Path(__file__).with_name(
        "evaluate-native-shell-macos-performance.py"
    )
    spec = importlib.util.spec_from_file_location(
        "macos_performance_qualification_evaluator", evaluator_path
    )
    require(
        spec is not None and spec.loader is not None,
        "performance evaluator could not be loaded",
    )
    evaluator = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(evaluator)
        return evaluator.evaluate(root, version)
    except SystemExit as error:
        fail(str(error))


def discover_runs(runs_root: pathlib.Path) -> list[pathlib.Path]:
    require(
        not runs_root.is_symlink() and runs_root.is_dir(),
        f"performance runs directory is unavailable: {runs_root}",
    )
    runs_root = runs_root.resolve()
    entries = list(runs_root.iterdir())
    require(entries, f"performance runs directory is empty: {runs_root}")
    require(
        all(entry.is_dir() and not entry.is_symlink() for entry in entries),
        "performance runs directory must contain only regular run directories",
    )
    runs = sorted(entries, key=lambda path: path.name)
    require(
        len(runs) >= 3,
        "at least three complete performance run directories are required",
    )
    return runs


def main() -> int:
    if len(sys.argv) != 5:
        raise SystemExit(
            "usage: record-native-shell-macos-performance-qualification.py "
            "<signed-production-evidence.json> <runs-root> <metadata.json> <output-dir>"
        )
    candidate_path = pathlib.Path(sys.argv[1])
    runs_root = pathlib.Path(sys.argv[2])
    metadata_path = pathlib.Path(sys.argv[3])
    output = pathlib.Path(sys.argv[4])

    candidate = read_json(candidate_path, "signed production evidence")
    version, arch, candidate_binding = candidate_bindings(candidate)
    metadata = read_json(metadata_path, "performance qualification metadata")

    host = metadata.get("host")
    require(isinstance(host, dict), "metadata host is missing")
    if "arch" in host:
        require(host.get("arch") == arch, "metadata host.arch does not match signed candidate")
    host_record = dict(host)
    host_record["arch"] = arch
    workload = metadata.get("workload")
    require(isinstance(workload, dict), "metadata workload is missing")
    baseline = metadata.get("baseline")
    require(isinstance(baseline, dict), "metadata baseline is missing")
    dispositions = metadata.get("regression_dispositions", {})
    require(isinstance(dispositions, dict), "metadata regression_dispositions must be an object")

    runs = discover_runs(runs_root)
    expected_run_files = sorted(name for name, _destination in RUN_FILES.values())
    sources = []
    seen_sources = {}
    for run in runs:
        actual_run_files = sorted(entry.name for entry in run.iterdir())
        require(
            actual_run_files == expected_run_files,
            f"{run.name}: expected exactly {expected_run_files}, found {actual_run_files}",
        )
        source = {}
        for key, (name, _destination) in RUN_FILES.items():
            path = regular_file(run / name, f"{run.name} {key} evidence")
            # Copying hard links would make a single observation look independent.
            info = path.stat()
            identity = (info.st_dev, info.st_ino)
            if identity in seen_sources:
                fail(f"{path} reuses evidence from {seen_sources[identity]}")
            seen_sources[identity] = path
            source[key] = path
        sources.append((run.name, source))

    output = output.resolve()
    require(not output.exists(), f"qualification output already exists: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    staging = pathlib.Path(
        tempfile.mkdtemp(prefix=".performance-qualification.", dir=output.parent)
    )
    published = False
    try:
        runs_manifest = []
        for run_name, source in sources:
            destination_dir = staging / run_name
            destination_dir.mkdir()
            references = {}
            for key, (_name, destination_name) in RUN_FILES.items():
                shutil.copyfile(source[key], destination_dir / destination_name)
                references[key] = f"{run_name}/{destination_name}"
            runs_manifest.append(references)

        manifest = {
            "schema": QUALIFICATION_SCHEMA,
            "version": version,
            "arch": arch,
            "host": host_record,
            "candidate": candidate_binding,
            "workload": workload,
            "baseline": baseline,
            "regression_dispositions": dispositions,
            "runs": runs_manifest,
        }
        (staging / "qualification.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n"
        )
        receipt = verify_output(staging, version)
        if receipt.get("status") != "passed":
            failed = receipt.get("failed_budgets", []) + receipt.get(
                "undisposed_regressions", []
            )
            require(
                False,
                "performance qualification failed: " + ", ".join(failed),
            )
        os.replace(staging, output)
        published = True
        print(
            f"recorded macOS performance qualification for SAGE {receipt['version']} "
            f"{receipt['arch']}: runs={receipt['runs']} "
            f"budgets={len(receipt['budgets'])}"
        )
        return 0
    finally:
        if not published and staging.exists():
            shutil.rmtree(staging, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
