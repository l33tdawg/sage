#!/usr/bin/env python3
"""Verify an isolated macOS offline qualification bundle.

usage:
  verify-native-shell-macos-offline.py <qualification-dir> <output-json> [expected-version]

The qualification directory contains qualification.json plus the raw diagnostics
from native-shell-macos-offline-smoke.sh. The verifier binds the tested shell
and daemon hashes to the candidate, checks the exact pinned offline-pack
artifacts, verifies the kernel egress negative control, reviews every sampled
socket and LaunchServices-attributed WebKit XPC process, and confirms the
supervised restart and artifact-loss repair.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import pathlib
import re
import sys

QUALIFICATION_SCHEMA = "dev.sage.native-shell.macos-offline-qualification/v1"
VERIFICATION_SCHEMA = "dev.sage.native-shell.macos-offline-verification/v1"
PREFLIGHT_SCHEMA = "dev.sage.native-shell.macos-offline/v1"
PACK_RUNTIME_SCHEMA = "dev.sage.native-shell.macos-offline-pack-installed/v1"
PINS_SCHEMA = "dev.sage.native-shell.macos-offline-pack-pins/v1"
ARCHES = {"arm64"}
DEFAULT_MODEL_PORTS = {11434, 8082}
VERSION_RE = re.compile(
    r"^12\.0\.(0|[1-9][0-9]*)(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?(\+[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$"
)
UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
ORIGIN_RE = re.compile(r"^http://127\.0\.0\.1:[1-9][0-9]*$")
GENERATION_RE = re.compile(r"^[A-Za-z0-9_-]{43}$")
LOOPBACK_RE = re.compile(r"^(?:127\.\d{1,3}\.\d{1,3}\.\d{1,3}|\[?::1\]?|localhost)$")
EVIDENCE_FIELDS = (
    "preflight",
    "status",
    "status_after_restart",
    "restart",
    "workflow",
    "pack_runtime",
    "pack_repair",
    "negative_control",
    "socket_samples",
    "webkit_processes",
)


def fail(message: str) -> None:
    raise SystemExit(f"macOS offline qualification rejected: {message}")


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
    resolved_root = root.resolve()
    resolved_path = path.resolve()
    require(
        resolved_path.is_relative_to(resolved_root),
        f"{label} escapes the qualification directory: {value!r}",
    )
    return path


def nonempty_text(value: object, label: str) -> str:
    require(isinstance(value, str) and value.strip(), f"{label} must be non-empty text")
    return value.strip()


def positive_int(value: object, label: str) -> int:
    require(
        isinstance(value, int) and not isinstance(value, bool) and value > 0,
        f"{label} must be a positive integer",
    )
    return value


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


def load_pins() -> tuple[dict, str]:
    path = pathlib.Path(__file__).with_name("macos-offline-pack-pins.json")
    document = read_json_file(path)
    require(document.get("schema") == PINS_SCHEMA, "offline-pack pins schema mismatch")
    return document, sha256_file(path)


def pins_for_arch(pins: dict, arch: str) -> list[dict]:
    entries = pins.get("architectures", {}).get(arch)
    expected_names = [
        "ollama-darwin.tgz",
        "llama-b9870-bin-macos-arm64.tar.gz"
        if arch == "arm64"
        else "llama-b9870-bin-macos-x64.tar.gz",
        "nomic-embed-text.gguf",
        "bge-reranker-v2-m3-Q8_0.gguf",
    ]
    require(
        isinstance(entries, list)
        and [entry.get("name") for entry in entries] == expected_names,
        f"offline-pack pins do not name the exact {arch} artifact set",
    )
    for entry in entries:
        positive_int(entry.get("size_bytes"), f"pin {entry.get('name')} size")
        sha256_text(entry.get("sha256"), f"pin {entry.get('name')} SHA-256")
    return entries


def validate_status(
    document: dict, path: pathlib.Path, version: str, label: str
) -> dict:
    status = document.get("status")
    require(isinstance(status, dict), f"{path}: {label} status is missing")
    require(
        status.get("daemon_version") == version,
        f"{path}: {label} daemon version mismatch",
    )
    require(status.get("state") == "ready", f"{path}: {label} daemon was not ready")
    origin = status.get("ui_origin")
    require(
        isinstance(origin, str) and ORIGIN_RE.fullmatch(origin) is not None,
        f"{path}: {label} UI origin is not exact HTTP loopback",
    )
    generation = status.get("instance_generation")
    require(
        isinstance(generation, str) and GENERATION_RE.fullmatch(generation) is not None,
        f"{path}: {label} instance generation is malformed",
    )
    pid = positive_int(document.get("daemon_pid"), f"{path}: {label} daemon PID")
    return {"pid": pid, "generation": generation, "origin": origin}


def validate_negative_control(path: pathlib.Path) -> None:
    text = read_text_file(path)
    for marker in ("external TCP: EPERM", "DNS resolver socket: EPERM"):
        require(marker in text, f"{path}: negative control is missing {marker!r}")


def validate_socket_samples(
    socket_path: pathlib.Path, webkit_path: pathlib.Path, before: dict, after: dict
) -> dict:
    webkit_pids = set()
    webkit_bundles = set()
    for line in read_text_file(webkit_path).splitlines():
        fields = line.rstrip("\n").split("\t")
        if len(fields) < 2:
            continue
        require(fields[0].isdigit(), f"{webkit_path}: invalid PID row")
        webkit_pids.add(fields[0])
        webkit_bundles.add(fields[1])
    require(
        "com.apple.WebKit.Networking" in webkit_bundles,
        f"{webkit_path}: no attributed WebKit Networking XPC process",
    )

    seen = 0
    webkit_seen = 0
    listeners = set()
    offenders = []
    for line in read_text_file(socket_path).splitlines():
        if not line.strip():
            continue
        fields = line.split()
        name = None
        for field in fields:
            if ":" in field and ("->" in field or field.count(":") >= 1):
                name = field
        if not name:
            continue
        seen += 1
        if len(fields) > 1 and fields[1] in webkit_pids:
            webkit_seen += 1
        # lsof -nP: COMMAND PID ... TCP 127.0.0.1:port (LISTEN)
        if len(fields) >= 5 and fields[-3] == "TCP" and fields[-1] == "(LISTEN)":
            listeners.add((fields[1], fields[-2]))
        for endpoint in name.split("->"):
            endpoint = endpoint.strip()
            if not endpoint or endpoint == "*:*":
                continue
            host = endpoint.rsplit(":", 1)[0].strip("[]")
            if host in ("*", "") or LOOPBACK_RE.fullmatch(host) is None:
                offenders.append(line)
                break
            port_match = re.match(r"\d+", endpoint.rsplit(":", 1)[1])
            if port_match and int(port_match.group(0)) in DEFAULT_MODEL_PORTS:
                offenders.append(line)
                break
    require(seen > 0, f"{socket_path}: socket sampler observed no sockets")
    require(
        not offenders,
        f"{socket_path}: observed {len(offenders)} disallowed non-loopback or default-port socket(s)",
    )
    # Each ready daemon listens throughout its settle window. Intermediate
    # repair restarts may add other PIDs; idle WebKit need not open a socket.
    for phase, status in (("initial", before), ("restarted", after)):
        require(
            (str(status["pid"]), status["origin"].removeprefix("http://")) in listeners,
            f"{socket_path}: missing {phase} daemon UI listener",
        )
    return {
        "socket_observations": seen,
        "webkit_xpc_processes": len(webkit_pids),
        "webkit_socket_observations": webkit_seen,
        "socket_offenders": 0,
    }


def validate_pack_artifacts(
    evidence: dict,
    path: pathlib.Path,
    pins: list[dict],
) -> list[dict]:
    require(
        evidence.get("schema") == PACK_RUNTIME_SCHEMA,
        f"{path}: offline pack runtime schema mismatch",
    )
    artifacts = evidence.get("pack_artifacts")
    require(isinstance(artifacts, list) and artifacts, f"{path}: pack_artifacts are missing")
    by_name = {}
    for artifact in artifacts:
        require(isinstance(artifact, dict), f"{path}: malformed pack artifact")
        name = nonempty_text(artifact.get("name"), f"{path}: pack artifact name")
        require(name not in by_name, f"{path}: duplicate pack artifact {name}")
        positive_int(artifact.get("size_bytes"), f"{path}: {name} size")
        sha256_text(artifact.get("sha256"), f"{path}: {name} SHA-256")
        by_name[name] = artifact
    pinned_names = [entry["name"] for entry in pins]
    allowed = set(pinned_names) | {"MANIFEST.json", "SHA256SUMS"}
    unexpected = sorted(set(by_name) - allowed)
    require(not unexpected, f"{path}: unexpected pack artifacts: {unexpected}")
    for pin in pins:
        name = pin["name"]
        actual = by_name.get(name)
        require(actual is not None, f"{path}: pinned pack artifact is missing: {name}")
        require(
            actual["size_bytes"] == pin["size_bytes"],
            f"{path}: {name} size does not match the shared pin",
        )
        require(
            actual["sha256"] == pin["sha256"],
            f"{path}: {name} SHA-256 does not match the shared pin",
        )

    for label, process, marker in (
        ("ollama", evidence.get("managed_ollama"), "ollama"),
        ("reranker", evidence.get("managed_reranker"), "llama-server"),
    ):
        require(isinstance(process, dict), f"{path}: managed {label} record is missing")
        for field in ("installed_binary", "running_executable"):
            relative = nonempty_text(process.get(field), f"{path}: {label} {field}")
            pure = pathlib.PurePosixPath(relative)
            require(
                not pure.is_absolute()
                and all(part not in ("", ".", "..") for part in pure.parts),
                f"{path}: managed {label} path escapes the isolated home",
            )
        require(
            marker in process["installed_binary"]
            and marker in process["running_executable"],
            f"{path}: managed {label} executable name mismatch",
        )
        require(
            process["installed_binary"] == process["running_executable"],
            f"{path}: managed {label} ran a different executable than it installed",
        )
        sha256_text(
            process.get("installed_binary_sha256"),
            f"{path}: managed {label} binary SHA-256",
        )
        positive_int(process.get("pid"), f"{path}: managed {label} PID")
        port = positive_int(process.get("port"), f"{path}: managed {label} port")
        require(port <= 65535, f"{path}: managed {label} port is invalid")
        require(
            port not in DEFAULT_MODEL_PORTS,
            f"{path}: managed {label} used a shared default port",
        )
    require(
        evidence["managed_ollama"]["port"] != evidence["managed_reranker"]["port"],
        f"{path}: managed Ollama and reranker share a port",
    )
    sha256_text(evidence.get("marker_sha256"), f"{path}: pack marker SHA-256")
    return artifacts


def validate_repair(
    repair: dict,
    path: pathlib.Path,
    pins: list[dict],
    runtime: dict,
) -> None:
    require(repair.get("passed") is True, f"{path}: pack artifact repair did not pass")
    for field in (
        "ollama_runtime_removed",
        "embedding_blob_removed",
        "ollama_runtime_restored",
        "embedding_blob_restored",
        "reranker_runtime_restored",
        "reranker_model_restored",
    ):
        require(repair.get(field) is True, f"{path}: missing successful repair bit {field}")
    for field in ("reranker_runtime_truncated_bytes", "reranker_model_truncated_bytes"):
        require(repair.get(field) == 1, f"{path}: expected one-byte truncation for {field}")
    expected = {
        "ollama_runtime_sha256": repair.get("ollama_runtime_sha256"),
        "embedding_blob_sha256": pins[2]["sha256"],
        "reranker_runtime_sha256": repair.get("reranker_runtime_sha256"),
        "reranker_model_sha256": pins[3]["sha256"],
    }
    for field, value in expected.items():
        sha256_text(value, f"{path}: {field}")
    isolated = repair.get("isolated_runtime_repairs")
    require(isinstance(isolated, dict), f"{path}: missing isolated runtime repairs")
    for name in ("ollama_runtime", "reranker_runtime"):
        trial = isolated.get(name)
        require(
            isinstance(trial, dict)
            and type(trial.get("truncated_bytes")) is int
            and trial["truncated_bytes"] == 1
            and trial.get("restored_sha256") == expected[name + "_sha256"],
            f"{path}: no verified isolated repair of {name}",
        )
    recovered = repair.get("recovered_sha256")
    require(isinstance(recovered, dict), f"{path}: recovered hashes are missing")
    for field, value in expected.items():
        require(recovered.get(field) == value, f"{path}: recovered {field} differs from expected")
    require(
        runtime["managed_ollama"]["installed_binary_sha256"] == expected["ollama_runtime_sha256"],
        f"{path}: repaired Ollama runtime differs from the installed runtime",
    )
    require(
        runtime["managed_reranker"]["installed_binary_sha256"]
        == expected["reranker_runtime_sha256"],
        f"{path}: repaired reranker runtime differs from the installed runtime",
    )


def validate_workflow(
    workflow: dict,
    path: pathlib.Path,
    pins: list[dict],
) -> dict:
    require(workflow.get("model_backed") is True, f"{path}: offline workflow was not model-backed")
    require(workflow.get("model_mode") == "offline-pack", f"{path}: workflow was not offline-pack mode")
    require(workflow.get("onboarding_done") is True, f"{path}: onboarding did not persist")
    require(workflow.get("memory_status") == "committed", f"{path}: task was not committed")
    require(workflow.get("task_status") == "planned", f"{path}: task status changed")
    require(
        isinstance(workflow.get("task_memory_id"), str)
        and UUID_RE.fullmatch(workflow["task_memory_id"]) is not None,
        f"{path}: task memory ID is malformed",
    )
    require(workflow.get("verified_after_restart") is True, f"{path}: restart verification is missing")
    require(workflow.get("vector_space") == "ollama", f"{path}: vector space was not managed Ollama")
    embedded = positive_int(workflow.get("embedded_memories"), f"{path}: embedded_memories")
    require(embedded >= 5, f"{path}: expected at least five embedded records")

    memory_ids = workflow.get("memory_ids")
    require(
        isinstance(memory_ids, list)
        and len(memory_ids) == 4
        and all(isinstance(item, str) and UUID_RE.fullmatch(item) is not None for item in memory_ids)
        and len(set(memory_ids)) == 4
        and workflow["task_memory_id"] not in memory_ids,
        f"{path}: memory_ids are incomplete or duplicated",
    )
    with_order = workflow.get("with_reranker_order")
    without_order = workflow.get("without_reranker_order")
    for label, order in (("with", with_order), ("without", without_order)):
        require(
            isinstance(order, list)
            and len(order) == len(memory_ids)
            and set(order) == set(memory_ids),
            f"{path}: {label}-reranker recall order is incomplete",
        )
    require(
        with_order != without_order,
        f"{path}: reranker ablation did not change the candidate order",
    )
    nonempty_text(workflow.get("expected_top_content"), f"{path}: expected_top_content")

    setup = workflow.get("offline_pack_setup")
    require(isinstance(setup, dict), f"{path}: offline_pack_setup is missing")
    require(setup.get("marker_present") is True, f"{path}: install marker was not present")
    require(setup.get("initial_embedding_provider") == "hash", f"{path}: initial provider was not hash")
    embedding = setup.get("embedding_setup")
    require(isinstance(embedding, dict), f"{path}: embedding_setup is missing")
    require(embedding.get("on_ollama", 0) >= 1, f"{path}: Ollama embedding switch did not complete")
    require(embedding.get("provider_after_switch") == "ollama", f"{path}: provider did not switch")
    require(embedding.get("reembed_endpoint_called") is False, f"{path}: unexpected re-embed call")
    require(embedding.get("started_without_download") is True, f"{path}: Ollama was downloaded")
    require(embedding.get("vector_space") == "ollama", f"{path}: embedding vector space mismatch")
    reranker = setup.get("reranker_setup")
    require(isinstance(reranker, dict), f"{path}: reranker_setup is missing")
    require(reranker.get("managed") is True and reranker.get("running") is True,
            f"{path}: managed reranker did not start")
    require(reranker.get("staged_before_start") is True, f"{path}: reranker was not staged locally")
    require(
        isinstance(reranker.get("url"), str) and ORIGIN_RE.fullmatch(reranker["url"]) is not None,
        f"{path}: managed reranker URL is not loopback",
    )
    restored = workflow.get("offline_pack_reranker_restored")
    require(isinstance(restored, dict), f"{path}: reranker restore receipt is missing")
    require(restored.get("managed") is True and restored.get("running") is True,
            f"{path}: managed reranker restore failed")
    require(
        isinstance(restored.get("url"), str)
        and ORIGIN_RE.fullmatch(restored["url"]) is not None,
        f"{path}: restored reranker URL is not loopback",
    )
    after = workflow.get("managed_runtime_after_restart")
    require(isinstance(after, dict), f"{path}: post-restart managed runtime is missing")
    require(after.get("embedding_provider") == "ollama", f"{path}: Ollama did not survive restart")
    require(after.get("vector_space") == "ollama", f"{path}: vector space changed after restart")
    require(after.get("embedded_memories", 0) >= 5, f"{path}: embeddings were lost after restart")
    require(after.get("reranker_managed") is True and after.get("reranker_running") is True,
            f"{path}: reranker did not survive restart")
    require(
        isinstance(after.get("reranker_url"), str)
        and ORIGIN_RE.fullmatch(after["reranker_url"]) is not None,
        f"{path}: post-restart reranker URL is not loopback",
    )
    backup = workflow.get("portable_backup")
    label = f"{path}: portable backup"
    require(isinstance(backup, dict), f"{label} receipt is missing")
    require(backup.get("format") == "origin-aware-v1", f"{label} format mismatch")
    declared = positive_int(backup.get("content_length"), f"{label} content_length")
    received = positive_int(backup.get("received_bytes"), f"{label} received_bytes")
    require(received == declared, f"{label} byte count does not match Content-Length")
    digest = sha256_text(backup.get("sha256"), f"{label} sha256")
    ids = sorted([workflow["task_memory_id"], *memory_ids])
    count = positive_int(backup.get("record_count"), f"{label} record_count")
    require(count == len(ids), f"{label} record count mismatch")
    ids_digest = hashlib.sha256("\n".join(ids).encode()).hexdigest()
    require(backup.get("record_ids_sha256") == ids_digest, f"{label} committed IDs mismatch")
    return {
        "format": backup["format"],
        "content_length": declared,
        "received_bytes": received,
        "sha256": digest,
        "record_count": count,
        "record_ids_sha256": ids_digest,
    }


def evaluate(root: pathlib.Path, expected_version: str | None) -> dict:
    require(root.is_dir() and not root.is_symlink(), f"qualification root is unavailable: {root}")
    root = root.resolve()
    manifest_path = root / "qualification.json"
    manifest = read_json_file(manifest_path)
    require(manifest.get("schema") == QUALIFICATION_SCHEMA, "unsupported offline qualification schema")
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
    os_version = nonempty_text(host.get("os_version"), "host.os_version")
    os_build = nonempty_text(host.get("os_build"), "host.os_build")
    candidate = manifest.get("candidate")
    require(isinstance(candidate, dict), "candidate binding is missing")
    shell_sha = sha256_text(candidate.get("shell_sha256"), "candidate.shell_sha256")
    daemon_sha = sha256_text(candidate.get("daemon_sha256"), "candidate.daemon_sha256")
    pack = manifest.get("pack")
    require(isinstance(pack, dict), "pack binding is missing")
    require(pack.get("version") == version, "pack version must match qualification version")
    require(pack.get("arch") == arch, "pack architecture must match qualification architecture")

    evidence_map = manifest.get("evidence")
    require(isinstance(evidence_map, dict), "evidence file map is missing")
    paths = {
        field: resolve_reference(root, evidence_map.get(field), f"evidence.{field}")
        for field in EVIDENCE_FIELDS
    }
    evidence_files = {"qualification.json": sha256_file(manifest_path)}
    for field, path in paths.items():
        evidence_files[path.relative_to(root).as_posix()] = sha256_file(path)

    pins_document, pins_sha = load_pins()
    pins = pins_for_arch(pins_document, arch)

    preflight = read_json_file(paths["preflight"])
    require(preflight.get("schema") == PREFLIGHT_SCHEMA, "preflight schema mismatch")
    require(preflight.get("expected_version") == version, "preflight version mismatch")
    require(preflight.get("arch") == arch, "preflight host architecture mismatch")
    require(preflight.get("pair_arch") == arch, "preflight installed architecture mismatch")
    require(preflight.get("os_version") == os_version, "preflight OS version mismatch")
    require(preflight.get("os_build") == os_build, "preflight OS build mismatch")
    require(preflight.get("shell_sha256") == shell_sha, "preflight shell hash mismatch")
    require(preflight.get("daemon_sha256") == daemon_sha, "preflight daemon hash mismatch")
    require(preflight.get("kernel_egress_block") is True, "kernel egress block was not active")
    version_match = re.match(r"^(\d+)(?:\.|$)", os_version)
    require(version_match is not None, "preflight OS version is malformed")
    os_major = int(version_match.group(1))
    require(os_major >= 26, "host OS must be macOS 26 or later")
    webkit_proxy_confinement = preflight.get("webkit_proxy_confinement")
    require(
        isinstance(webkit_proxy_confinement, bool),
        "preflight.webkit_proxy_confinement must be boolean",
    )
    webkit_proxy_required = preflight.get("webkit_proxy_confinement_required")
    require(
        isinstance(webkit_proxy_required, bool),
        "preflight.webkit_proxy_confinement_required must be boolean",
    )
    require(
        webkit_proxy_required is (os_major >= 14),
        "preflight WebKit proxy confinement requirement mismatched the host OS",
    )
    if os_major >= 14:
        require(
            webkit_proxy_confinement is True,
            "WebKit proxy confinement was not active",
        )
    webkit_content_rule_confinement = preflight.get(
        "webkit_content_rule_confinement"
    )
    require(
        isinstance(webkit_content_rule_confinement, bool),
        "preflight.webkit_content_rule_confinement must be boolean",
    )
    require(
        preflight.get("webkit_content_rule_confinement_required") is True,
        "preflight omitted required WebKit content-rule confinement",
    )
    require(
        webkit_content_rule_confinement is True,
        "WebKit content-rule confinement was not active",
    )
    require(preflight.get("model_backed") is True, "offline run was not model-backed")
    require(preflight.get("offline_pack") is True, "offline run did not use a complete pack")
    require(preflight.get("model_mode") == "offline-pack", "preflight model mode mismatch")
    require(
        preflight.get("embedding_model_sha256") == pins[2]["sha256"],
        "embedding model hash does not match the shared pin",
    )
    require(
        preflight.get("reranker_model_sha256") == pins[3]["sha256"],
        "reranker model hash does not match the shared pin",
    )
    nonempty_text(preflight.get("enforcement"), "preflight.enforcement")
    validate_negative_control(paths["negative_control"])

    before = validate_status(
        read_json_file(paths["status"]), paths["status"], version, "initial"
    )
    after = validate_status(
        read_json_file(paths["status_after_restart"]),
        paths["status_after_restart"],
        version,
        "restarted",
    )
    require(before["pid"] != after["pid"], "restart did not replace the daemon PID")
    require(
        before["generation"] != after["generation"],
        "restart did not replace the instance generation",
    )

    restart = read_json_file(paths["restart"])
    require(restart.get("state") == "ready", "restarted daemon state is not ready")
    positive_int(restart.get("shell_pid"), "restart.shell_pid")
    require(restart.get("before_pid") == before["pid"], "restart before_pid mismatch")
    require(restart.get("after_pid") == after["pid"], "restart after_pid mismatch")
    require(
        restart.get("before_generation") == before["generation"],
        "restart before_generation mismatch",
    )
    require(
        restart.get("after_generation") == after["generation"],
        "restart after_generation mismatch",
    )

    backup = validate_workflow(read_json_file(paths["workflow"]), paths["workflow"], pins)
    pack_runtime = read_json_file(paths["pack_runtime"])
    validate_pack_artifacts(pack_runtime, paths["pack_runtime"], pins)
    validate_repair(
        read_json_file(paths["pack_repair"]),
        paths["pack_repair"],
        pins,
        pack_runtime,
    )
    socket_summary = validate_socket_samples(
        paths["socket_samples"], paths["webkit_processes"], before, after
    )
    if webkit_proxy_confinement:
        webkit_limit = (
            "The kernel egress block covers the shell, daemon and managed model "
            "processes. LaunchServices-managed WebKit XPC services also use "
            "failover-disabled WKWebsiteDataStore loopback proxy confinement "
            "and a WKContentRuleList that blocks non-loopback HTTP(S) and WS(S) "
            "resource loads; 200 ms socket sampling remains an independent "
            "observation."
        )
    else:
        webkit_limit = (
            "The kernel egress block covers the shell, daemon and managed model "
            "processes. LaunchServices-managed WebKit XPC services use a "
            "WKContentRuleList that blocks non-loopback HTTP(S) and WS(S) "
            "resource loads; macOS 12 and 13 lack public data-store proxy "
            "configuration, so 200 ms socket sampling remains an independent "
            "observation rather than a kernel guarantee."
        )

    return {
        "schema": VERIFICATION_SCHEMA,
        "status": "passed",
        "version": version,
        "arch": arch,
        "host": {
            "arch": host.get("arch"),
            "os_version": os_version,
            "os_build": os_build,
        },
        "candidate": {
            "shell_sha256": shell_sha,
            "daemon_sha256": daemon_sha,
        },
        "pack": {
            "version": pack.get("version"),
            "arch": pack.get("arch"),
            "pins_sha256": pins_sha,
            "artifacts": pins,
        },
        "checks": {
            "kernel_egress_block": True,
            "webkit_proxy_confinement": webkit_proxy_confinement,
            "webkit_content_rule_confinement": webkit_content_rule_confinement,
            "negative_control_denied": True,
            "model_backed": True,
            "offline_pack": True,
            "restart_distinct": True,
            "portable_backup": backup,
            "reranker_ablation_changed_order": True,
            "artifact_loss_repair_passed": True,
            **socket_summary,
        },
        "evidence_files": evidence_files,
        "measurement_limits": [
            webkit_limit,
            "This verifies an isolated clean-profile run with exact candidate "
            "binary hashes, not Gatekeeper installation, physical VoiceOver, or "
            "human onboarding acceptance.",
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
            "usage: verify-native-shell-macos-offline.py "
            "<qualification-dir> <output-json> [expected-version]"
        )
    root = pathlib.Path(sys.argv[1])
    output = pathlib.Path(sys.argv[2])
    expected_version = sys.argv[3] if len(sys.argv) == 4 else None
    receipt = evaluate(root, expected_version)
    write_receipt(output, receipt)
    checks = receipt["checks"]
    print(
        f"macOS offline qualification passed for SAGE {receipt['version']} "
        f"{receipt['arch']}: sockets={checks['socket_observations']} "
        f"webkit_processes={checks['webkit_xpc_processes']} "
        f"offenders={checks['socket_offenders']} repair={checks['artifact_loss_repair_passed']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
