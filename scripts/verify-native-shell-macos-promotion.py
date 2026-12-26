#!/usr/bin/env python3
"""Require complete signed and installed-runtime evidence before macOS promotion.

usage:
  verify-native-shell-macos-promotion.py <signed-candidate-root> <runtime-evidence-root> <performance-evidence-root> <offline-evidence-root> <accessibility-evidence-root> [expected-version]

Layout:
  <signed-candidate-root>/arm64/production-evidence.json
  <signed-candidate-root>/arm64/release-pair-{app,dmg}.json
  <signed-candidate-root>/arm64/<dmg file>
  <runtime-evidence-root>/arm64/runtime-result.json
  <runtime-evidence-root>/arm64/runtime-pair.json
  <runtime-evidence-root>/arm64/first-install.json
  <runtime-evidence-root>/arm64/staged.json
  <runtime-evidence-root>/arm64/reinstall.json
  <performance-evidence-root>/qualification.json
  <performance-evidence-root>/**  (raw evidence referenced by qualification.json)
  <offline-evidence-root>/qualification.json
  <offline-evidence-root>/**  (raw offline smoke diagnostics)
  <accessibility-evidence-root>/qualification.json
  <accessibility-evidence-root>/**  (axe, AX, and human attestation evidence)
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import pathlib
import re
import sys

EXPECTED_TEAM_ID = "2N7GKZ8D8Z"
EXPECTED_BUNDLE_ID = "com.sage.brain"
EXPECTED_PRODUCT = "SAGE.app"
EXPECTED_MINIMUM_MACOS = "26.0"
ARCHES = {
    "arm64": "aarch64-apple-darwin",
}
VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
MACOS_MAJOR_RE = re.compile(r"^(\d+)(?:\.|$)")
GENERATION_RE = re.compile(r"^[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]$")
EXPECTED_SHELL_UI_ASSETS = ("index.html", "recovery.css", "recovery.js")


def fail(message: str) -> None:
    raise SystemExit(f"macOS promotion evidence rejected: {message}")


def read_json(path: pathlib.Path) -> dict:
    require(not path.is_symlink(), f"evidence must not be a symlink: {path}")
    try:
        value = json.loads(path.read_text())
    except FileNotFoundError:
        fail(f"missing required evidence: {path}")
    except (OSError, json.JSONDecodeError) as error:
        fail(f"cannot read evidence {path}: {error}")
    if not isinstance(value, dict):
        fail(f"evidence is not a JSON object: {path}")
    return value


def require(condition: bool, message: str) -> None:
    if not condition:
        fail(message)


def require_macos_26(value: object, label: str) -> str:
    text = value.strip() if isinstance(value, str) else ""
    match = MACOS_MAJOR_RE.match(text)
    require(
        bool(text) and match is not None and int(match.group(1)) >= 26,
        f"{label} must be macOS 26 or later",
    )
    return text


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_candidate(root: pathlib.Path, arch: str, target: str) -> tuple[str, dict]:
    directory = root / arch
    require(
        directory.is_dir() and not directory.is_symlink(),
        f"{arch}: candidate evidence directory is unavailable or is a symlink",
    )
    evidence = read_json(directory / "production-evidence.json")
    require(
        evidence.get("schema") == "dev.sage.native-shell.macos-production/v1",
        f"{arch}: unsupported production evidence schema",
    )
    version = evidence.get("version")
    require(isinstance(version, str) and VERSION_RE.fullmatch(version) is not None,
            f"{arch}: production version is not a qualified 12.0.x release")
    require(evidence.get("target") == target, f"{arch}: candidate target mismatch")
    require(evidence.get("architecture") == arch, f"{arch}: candidate architecture mismatch")
    require(evidence.get("bundle_identifier") == EXPECTED_BUNDLE_ID,
            f"{arch}: bundle identifier must be {EXPECTED_BUNDLE_ID}")
    require(evidence.get("minimum_macos") == EXPECTED_MINIMUM_MACOS,
            f"{arch}: minimum macOS must be {EXPECTED_MINIMUM_MACOS}")
    require(evidence.get("team_id") == EXPECTED_TEAM_ID,
            f"{arch}: signing team must be {EXPECTED_TEAM_ID}")
    verified = evidence.get("verified")
    require(isinstance(verified, dict) and
            all(verified.get(key) is True for key in
                ("codesign", "gatekeeper", "notarized", "stapled", "bundle_layout", "writable_copy")),
            f"{arch}: production verification receipt is incomplete")

    shell_ui = evidence.get("shell_ui_sha256")
    require(
        isinstance(shell_ui, dict) and set(shell_ui) == set(EXPECTED_SHELL_UI_ASSETS),
        f"{arch}: shell UI hash inventory mismatch",
    )
    for name in EXPECTED_SHELL_UI_ASSETS:
        require(
            re.fullmatch(r"[0-9a-f]{64}", str(shell_ui.get(name, ""))) is not None,
            f"{arch}: shell UI {name} SHA-256 is malformed",
        )

    artifact = evidence.get("shell_artifact")
    require(isinstance(artifact, dict), f"{arch}: shell_artifact evidence is missing")
    require(artifact.get("identifier") == EXPECTED_BUNDLE_ID,
            f"{arch}: shell artifact identifier mismatch")
    dmg_path = directory / str(artifact.get("package_path", ""))
    require(not dmg_path.is_symlink(), f"{arch}: signed DMG must not be a symlink")
    require(dmg_path.name == artifact.get("package_path") and dmg_path.is_file(),
            f"{arch}: signed DMG is missing from candidate directory")
    require(dmg_path.stat().st_size == artifact.get("size_bytes"),
            f"{arch}: signed DMG size does not match evidence")
    require(sha256_file(dmg_path) == artifact.get("sha256"),
            f"{arch}: signed DMG hash does not match evidence")

    daemon = evidence.get("bundled_daemon")
    helper = evidence.get("update_helper")
    shell = evidence.get("shell_executable")
    for label, record, identifier, package_path in (
        ("shell", shell, EXPECTED_BUNDLE_ID, f"{EXPECTED_PRODUCT}/Contents/MacOS/sage-shell"),
        ("daemon", daemon, "sage-gui", f"{EXPECTED_PRODUCT}/Contents/Resources/binaries/sage-gui"),
        ("helper", helper, "sage-update-helper", f"{EXPECTED_PRODUCT}/Contents/MacOS/sage-update-helper"),
    ):
        require(isinstance(record, dict), f"{arch}: {label} evidence is missing")
        require(record.get("identifier") == identifier, f"{arch}: {label} identifier mismatch")
        require(record.get("package_path") == package_path,
                f"{arch}: {label} package path mismatch")
        require(re.fullmatch(r"[0-9a-f]{64}", str(record.get("sha256", ""))) is not None,
                f"{arch}: {label} SHA-256 is malformed")
        require(isinstance(record.get("size_bytes"), int) and record["size_bytes"] > 0,
                f"{arch}: {label} size is invalid")

    for kind, expected_sha in (
        ("app", shell.get("sha256")),
        ("dmg", artifact.get("sha256")),
    ):
        pair = read_json(directory / f"release-pair-{kind}.json")
        require(pair.get("schema") == "dev.sage.native-shell.release-pair/v1",
                f"{arch}: release-pair-{kind} schema mismatch")
        require(pair.get("target") == target, f"{arch}: release-pair-{kind} target mismatch")
        require(pair.get("build_version") == version,
                f"{arch}: release-pair-{kind} version mismatch")
        require(pair.get("bundled_daemon", {}).get("sha256") == daemon.get("sha256"),
                f"{arch}: release-pair-{kind} daemon hash mismatch")
        require(pair.get("update_helper", {}).get("sha256") == helper.get("sha256"),
                f"{arch}: release-pair-{kind} helper hash mismatch")
        require(pair.get("shell_artifact", {}).get("sha256") == expected_sha,
                f"{arch}: release-pair-{kind} shell artifact hash mismatch")

    sbom = read_json(directory / f"native-shell-production-{arch}.cdx.json")
    require(sbom.get("bomFormat") == "CycloneDX",
            f"{arch}: production SBOM is not CycloneDX")
    component = sbom.get("metadata", {}).get("component")
    require(isinstance(component, dict), f"{arch}: production SBOM component is missing")
    require(component.get("name") == "sage-shell",
            f"{arch}: production SBOM component name mismatch")
    require(component.get("version") == version,
            f"{arch}: production SBOM version mismatch")
    return version, evidence


def validate_runtime(root: pathlib.Path, arch: str, version: str, candidate: dict) -> None:
    directory = root / arch
    require(
        directory.is_dir() and not directory.is_symlink(),
        f"{arch}: runtime evidence directory is unavailable or is a symlink",
    )
    result = read_json(directory / "runtime-result.json")
    require(result.get("schema") == "dev.sage.native-shell.macos-runtime-result/v1",
            f"{arch}: unsupported runtime result schema")
    require(result.get("status") == "passed", f"{arch}: installed runtime did not pass")
    require(result.get("version") == version, f"{arch}: installed runtime version mismatch")
    require(result.get("host_arch") == arch, f"{arch}: runtime host was not native {arch}")
    require(result.get("pair_arch") == arch, f"{arch}: installed pair architecture mismatch")
    require_macos_26(result.get("os_version"), f"{arch}: runtime result os_version")
    os_build = result.get("os_build")
    require(
        isinstance(os_build, str) and bool(os_build.strip()),
        f"{arch}: runtime result os_build is missing",
    )

    generations = result.get("generations")
    require(
        isinstance(generations, dict)
        and set(generations) == {"install", "staged", "reinstall"},
        f"{arch}: runtime result must bind install, staged and reinstall generations",
    )
    generation_values = []
    for label in ("install", "staged", "reinstall"):
        value = generations.get(label)
        require(
            isinstance(value, str) and GENERATION_RE.fullmatch(value) is not None,
            f"{arch}: runtime result {label} generation is malformed",
        )
        generation_values.append(value)
    require(
        len(set(generation_values)) == 3,
        f"{arch}: runtime result did not prove three distinct instance generations",
    )

    pair = read_json(directory / "runtime-pair.json")
    require(pair.get("host_arch") == arch, f"{arch}: runtime-pair host architecture mismatch")
    require(pair.get("pair_arch") == arch, f"{arch}: runtime-pair installed architecture mismatch")
    for key, expected, label in (
        ("dmg_sha256", candidate["shell_artifact"]["sha256"], "DMG"),
        ("shell_sha256", candidate["shell_executable"]["sha256"], "shell"),
        ("daemon_sha256", candidate["bundled_daemon"]["sha256"], "daemon"),
    ):
        require(pair.get(key) == expected,
                f"{arch}: runtime {label} hash does not match the signed candidate")
        require(result.get(key) == expected,
                f"{arch}: runtime result {label} hash does not match the signed candidate")
        require(pair.get(key) == result.get(key),
                f"{arch}: runtime pair {label} hash does not match the runtime result")

    daemon = candidate["bundled_daemon"]
    origins = set()
    for stage, name in (("install", "first-install"), ("staged", "staged"), ("reinstall", "reinstall")):
        record = read_json(directory / f"{name}.json")
        status = record.get("status")
        require(isinstance(status, dict), f"{arch}: {name} SSCP status is missing")
        require(status.get("instance_generation") == generations[stage],
                f"{arch}: {name} generation does not match the runtime result")
        require(status.get("daemon_version") == version, f"{arch}: {name} daemon version mismatch")
        require(status.get("state") in ("ready", "degraded"),
                f"{arch}: {name} daemon was not renderable")
        require(type(record.get("daemon_pid")) is int and record["daemon_pid"] > 0,
                f"{arch}: {name} daemon PID is missing")
        require(record.get("daemon_package_path") == daemon["package_path"],
                f"{arch}: {name} daemon package path mismatch")
        require(record.get("daemon_sha256") == daemon["sha256"],
                f"{arch}: {name} daemon hash does not match the signed candidate")
        origin = status.get("ui_origin")
        match = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})", origin) if isinstance(origin, str) else None
        require(match is not None and int(match.group(1)) <= 65535, f"{arch}: {name} invalid UI origin")
        origins.add(origin)
    require(len(origins) == 1, f"{arch}: runtime statuses used different UI origins")


def validate_performance(
    root: pathlib.Path, candidates: dict[str, dict], version: str
) -> dict:
    require(root.is_dir() and not root.is_symlink(),
            f"performance evidence root is unavailable: {root}")
    evaluator_path = pathlib.Path(__file__).with_name(
        "evaluate-native-shell-macos-performance.py"
    )
    spec = importlib.util.spec_from_file_location("macos_performance", evaluator_path)
    require(spec is not None and spec.loader is not None,
            "performance evaluator could not be loaded")
    evaluator = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(evaluator)
        verification = evaluator.evaluate(root, version)
    except SystemExit as error:
        fail(f"performance evidence rejected: {error}")
    require(
        verification.get("status") == "passed",
        "performance qualification failed: "
        + ", ".join(
            verification.get("failed_budgets", [])
            + verification.get("undisposed_regressions", [])
        ),
    )
    arch = verification.get("arch")
    require(arch in ARCHES, f"performance qualification used unsupported architecture: {arch}")
    require(arch in candidates, f"performance architecture {arch} is not in the signed candidate set")
    candidate = candidates[arch]
    require(
        verification.get("candidate", {}).get("dmg_sha256")
        == candidate["shell_artifact"]["sha256"],
        f"{arch}: performance DMG hash does not match the signed candidate",
    )
    require(
        verification.get("candidate", {}).get("shell_sha256")
        == candidate["shell_executable"]["sha256"],
        f"{arch}: performance shell hash does not match the signed candidate",
    )
    require(
        verification.get("candidate", {}).get("daemon_sha256")
        == candidate["bundled_daemon"]["sha256"],
        f"{arch}: performance daemon hash does not match the signed candidate",
    )
    require(
        verification.get("host", {}).get("arch") == arch,
        f"{arch}: performance host was not native {arch}",
    )
    return verification


def validate_offline(
    root: pathlib.Path, candidates: dict[str, dict], version: str
) -> dict:
    require(root.is_dir() and not root.is_symlink(),
            f"offline evidence root is unavailable: {root}")
    verifier_path = pathlib.Path(__file__).with_name(
        "verify-native-shell-macos-offline.py"
    )
    spec = importlib.util.spec_from_file_location("macos_offline", verifier_path)
    require(spec is not None and spec.loader is not None,
            "offline verifier could not be loaded")
    verifier = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(verifier)
        verification = verifier.evaluate(root, version)
    except SystemExit as error:
        fail(f"offline evidence rejected: {error}")
    require(
        verification.get("status") == "passed",
        "offline qualification did not pass",
    )
    arch = verification.get("arch")
    require(arch in ARCHES, f"offline qualification used unsupported architecture: {arch}")
    require(arch in candidates, f"offline architecture {arch} is not in the signed candidate set")
    candidate = candidates[arch]
    require(
        verification.get("candidate", {}).get("shell_sha256")
        == candidate["shell_executable"]["sha256"],
        f"{arch}: offline shell hash does not match the signed candidate",
    )
    require(
        verification.get("candidate", {}).get("daemon_sha256")
        == candidate["bundled_daemon"]["sha256"],
        f"{arch}: offline daemon hash does not match the signed candidate",
    )
    require(
        verification.get("host", {}).get("arch") == arch,
        f"{arch}: offline host was not native {arch}",
    )
    return verification


def validate_accessibility(
    root: pathlib.Path, candidates: dict[str, dict], version: str
) -> dict:
    require(root.is_dir() and not root.is_symlink(),
            f"accessibility evidence root is unavailable: {root}")
    verifier_path = pathlib.Path(__file__).with_name(
        "verify-native-shell-macos-accessibility.py"
    )
    spec = importlib.util.spec_from_file_location("macos_accessibility", verifier_path)
    require(spec is not None and spec.loader is not None,
            "accessibility verifier could not be loaded")
    verifier = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(verifier)
        verification = verifier.evaluate(root, version)
    except SystemExit as error:
        fail(f"accessibility evidence rejected: {error}")
    require(
        verification.get("status") == "passed",
        "accessibility qualification did not pass",
    )
    arch = verification.get("arch")
    require(arch in ARCHES, f"accessibility qualification used unsupported architecture: {arch}")
    require(arch in candidates, f"accessibility architecture {arch} is not in the signed candidate set")
    candidate = candidates[arch]
    checks = (
        ("dmg_sha256", candidate["shell_artifact"]["sha256"], "DMG"),
        ("shell_sha256", candidate["shell_executable"]["sha256"], "shell"),
        ("daemon_sha256", candidate["bundled_daemon"]["sha256"], "daemon"),
    )
    for key, expected, label in checks:
        require(
            verification.get("candidate", {}).get(key) == expected,
            f"{arch}: accessibility {label} hash does not match the signed candidate",
        )
    require(
        verification.get("candidate", {}).get("shell_ui_sha256")
        == candidate["shell_ui_sha256"],
        f"{arch}: accessibility shell UI hashes do not match the signed candidate",
    )
    require(
        verification.get("host", {}).get("arch") == arch,
        f"{arch}: accessibility host was not native {arch}",
    )
    return verification


def main() -> int:
    if len(sys.argv) not in (6, 7):
        raise SystemExit(
            "usage: verify-native-shell-macos-promotion.py "
            "<signed-candidate-root> <runtime-evidence-root> "
            "<performance-evidence-root> <offline-evidence-root> "
            "<accessibility-evidence-root> [expected-version]"
        )
    candidate_root = pathlib.Path(sys.argv[1])
    runtime_root = pathlib.Path(sys.argv[2])
    performance_root = pathlib.Path(sys.argv[3])
    offline_root = pathlib.Path(sys.argv[4])
    accessibility_root = pathlib.Path(sys.argv[5])
    expected_version = None
    if len(sys.argv) == 7:
        expected_version = sys.argv[6].removeprefix("v")
        if VERSION_RE.fullmatch(expected_version) is None:
            fail(f"requested version is not a qualified 12.0.x release: {sys.argv[6]}")
    require(
        candidate_root.is_dir() and not candidate_root.is_symlink(),
        f"candidate root is unavailable or is a symlink: {candidate_root}",
    )
    require(
        runtime_root.is_dir() and not runtime_root.is_symlink(),
        f"runtime evidence root is unavailable or is a symlink: {runtime_root}",
    )

    versions = set()
    candidates = {}
    for arch, target in ARCHES.items():
        version, candidate = validate_candidate(candidate_root, arch, target)
        versions.add(version)
        candidates[arch] = candidate
    require(len(versions) == 1, "signed candidates disagree on release version")
    version = next(iter(versions))
    if expected_version is not None:
        require(
            version == expected_version,
            f"candidate version {version} does not match requested {expected_version}",
        )
    for arch in ARCHES:
        validate_runtime(runtime_root, arch, version, candidates[arch])

    performance = validate_performance(performance_root, candidates, version)
    offline = validate_offline(offline_root, candidates, version)
    accessibility = validate_accessibility(accessibility_root, candidates, version)
    print(
        f"macOS promotion evidence verified for SAGE {version}: Apple Silicon arm64 "
        f"runtime; nine-budget performance on native {performance['arch']}; "
        f"offline pack qualification on native {offline['arch']}; "
        f"accessibility qualification on native {accessibility['arch']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
