#!/usr/bin/env python3

import contextlib
import hashlib
import importlib.util
import io
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("verify-native-shell-macos-promotion.py")
RECORDER = pathlib.Path(__file__).with_name("record-native-shell-macos-promotion.py")
SPEC = importlib.util.spec_from_file_location("macos_promotion", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)
A11Y_TEST_PATH = pathlib.Path(__file__).with_name(
    "verify-native-shell-macos-accessibility.test.py"
)
A11Y_SPEC = importlib.util.spec_from_file_location("macos_accessibility_test", A11Y_TEST_PATH)
A11Y_TEST = importlib.util.module_from_spec(A11Y_SPEC)
assert A11Y_SPEC is not None and A11Y_SPEC.loader is not None
A11Y_SPEC.loader.exec_module(A11Y_TEST)
OFFLINE_SPEC = importlib.util.spec_from_file_location(
    "macos_offline_test", pathlib.Path(__file__).with_name("verify-native-shell-macos-offline.test.py")
)
assert OFFLINE_SPEC is not None and OFFLINE_SPEC.loader is not None
OFFLINE_TEST = importlib.util.module_from_spec(OFFLINE_SPEC)
OFFLINE_SPEC.loader.exec_module(OFFLINE_TEST)

VERSION = "12.0.0-rc.1"
ARCHES = {
    "arm64": "aarch64-apple-darwin",
}
PHASES = ("flow", "focus", "spin", "drag", "zoom", "playback")
PINS = json.loads(
    (pathlib.Path(__file__).with_name("macos-offline-pack-pins.json")).read_text()
)["architectures"]["arm64"]
OFFLINE_MEMORY_IDS = OFFLINE_TEST.MEMORY_IDS


def write(path: pathlib.Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n")


def read_json(path: pathlib.Path) -> dict:
    return json.loads(path.read_text())


def write_performance_fixture(
    root: pathlib.Path, version: str, shell_sha: str, daemon_sha: str, dmg_sha: str
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    runs = []
    for index in range(1, 4):
        run = root / f"run-{index}"
        run.mkdir(parents=True, exist_ok=True)
        process_lines = []
        for sample in range(120):
            stamp = f"{sample / 4:.3f}"
            process_lines.append(f"{stamp}\tshell\t100\t1\t120000\t0.4")
            process_lines.append(f"{stamp}\tdaemon\t200\t100\t70000\t1.1")
        (run / "process-samples.txt").write_text("\n".join(process_lines) + "\n")
        write(
            run / "sustained.json",
            {
                "schema": "dev.sage.native-shell.macos-performance/v1",
                "window": "sustained",
                "baseline_machine": "qualification-mac",
                "os_version": "27.2.1",
                "os_build": "26B131",
                "build_version": version,
                "arch": "arm64",
                "shell_rss_kib": {"p95": 120000},
                "shell_idle_cpu_percent": {"p95": 0.4},
                "shell_process_count_max": 1,
                "budgets": {"idle_cpu_enforced": True},
            },
        )
        write(
            run / "warm-focus.json",
            {
                "schema": "dev.sage.native-shell.macos-warm-focus/v1",
                "dmg_sha256": dmg_sha,
                "direct_restore_ms": [270.0] * 20,
                "version": version,
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
                "run_id": str(index) * 42 + "A",
                "background": {
                    "exit_ms": [60.0] * 20,
                    "samples_ms": [100.0 - index] + [100.0] * 19,
                    "p50_ms": 100.0,
                    "p95_ms": 100.0,
                },
                "minimized": {
                    "exit_ms": [320.0] * 20,
                    "unminimized_ms": [299.0] * 20,
                    "samples_ms": [300.0 + index] + [300.0] * 19,
                    "p50_ms": 300.0,
                    "p95_ms": 300.0,
                },
            },
        )
        launch = index * 10_000_000_000
        write(
            run / "recovery.json",
            {
                "schema": "dev.sage.native-shell.macos-installed-recovery/v2",
                "version": version,
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
                "dmg_sha256": dmg_sha,
                "arch": "arm64",
                "os_version": "27.2.1",
                "os_build": "26B131",
                "baseline_machine": "qualification-mac",
                "run_id": str(index) * 42 + "A",
                "first_launch": {
                    "generation": str(index) * 42 + "A",
                    "launch_ns": launch - 2_000_000_000,
                    "starting_ns": launch - 1_600_000_000,
                },
                "runs": [
                    {
                        "generation": str(index) * 42 + "E",
                        "replacement_generation": str(index) * 42 + "I",
                        "launch_ns": launch,
                        "starting_ns": launch + 420_000_000,
                        "loss_ns": launch + 2_000_000_000,
                        "retrying_ns": launch + 2_300_000_000,
                    },
                ],
            },
        )
        write(run / "startup.json", {
            "schema": "dev.sage.native-shell.macos-map-startup/v1",
            "version": version,
            "daemon_sha256": daemon_sha,
            "run_id": str(index) * 42 + "M",
            "store_records": 250,
            "launchToReadyMs": 910,
            "readyObservationWidthMs": 15,
            "readyToMapUpperMs": 800,
            "interactionsMs": {"map": 310, "ownership": 54, "back": 10},
        })
        navigation = []
        order = (
            ("WKWebView", 20.0),
            ("Chromium 145.0.1", 10.0),
            ("Chromium 145.0.1", 10.0),
            ("WKWebView", 20.0),
            ("WKWebView", 20.0),
            ("Chromium 145.0.1", 10.0),
        )
        for engine, value in order:
            navigation.append(
                json.dumps(
                    {
                        "engine": engine,
                        "domains": [value] * 25,
                        "back": [value] * 25,
                    }
                )
            )
        (run / "navigation.jsonl").write_text("\n".join(navigation) + "\n")
        offsets = [round(sample * 16.666667, 6) for sample in range(60)]
        write(
            run / "presented.json",
            {
                "schema": "dev.sage.native-shell.presented-frames/v1",
                "host": {"arch": "arm64"},
                "draws": {"size": 500},
                "interactions": {
                    phase: {"frames": len(offsets), "frameOffsetsMs": offsets}
                    for phase in PHASES
                },
                "aggregate": {"medianFps": 60.0, "gapsOver100": 0, "pass": True},
            },
        )
        runs.append(
            {
                "process": f"run-{index}/process-samples.txt",
                "sustained": f"run-{index}/sustained.json",
                "warm_focus": f"run-{index}/warm-focus.json",
                "recovery": f"run-{index}/recovery.json",
                "startup": f"run-{index}/startup.json",
                "navigation": f"run-{index}/navigation.jsonl",
                "presented": f"run-{index}/presented.json",
            }
        )
    write(
        root / "qualification.json",
        {
            "schema": "dev.sage.native-shell.macos-performance-qualification/v1",
            "version": version,
            "arch": "arm64",
            "host": {
                "name": "qualification-mac",
                "arch": "arm64",
                "os_version": "27.2.1",
                "os_build": "26B131",
                "chip": "Apple M5 Max",
                "gpu": "Apple M5 Max",
                "display_hz": 120,
            },
            "candidate": {
                "dmg_sha256": dmg_sha,
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
            },
            "workload": {
                "description": "synthetic 500-record Explorer qualification scene",
                "store_records": 500,
            },
            "baseline": {
                "name": "qualification-mac",
                "previous_release": None,
                "missing_reason": "No published v12 native baseline exists yet.",
            },
            "regression_dispositions": {},
            "runs": runs,
        },
    )


def write_offline_fixture(
    root: pathlib.Path, version: str, shell_sha: str, daemon_sha: str
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    write(
        root / "preflight.json",
        {
            "schema": "dev.sage.native-shell.macos-offline/v1",
            "os_version": "27.2.1",
            "os_build": "26B131",
            "arch": "arm64",
            "pair_arch": "arm64",
            "shell_sha256": shell_sha,
            "daemon_sha256": daemon_sha,
            "kernel_egress_block": True,
            "webkit_content_rule_confinement": True,
            "webkit_content_rule_confinement_required": True,
            "webkit_proxy_confinement": True,
            "webkit_proxy_confinement_required": True,
            "sandbox_negative_control": "external TCP + DNS resolver socket denied (EPERM)",
            "enforcement": "sandbox-exec + proxy sinkholes + continuous socket sampling",
            "expected_version": version,
            "model_mode": "offline-pack",
            "model_backed": True,
            "offline_pack": True,
            "embedding_model_sha256": PINS[2]["sha256"],
            "reranker_model_sha256": PINS[3]["sha256"],
        },
    )
    status = {
        "status": {
            "daemon_version": version,
            "state": "ready",
            "ui_origin": "http://127.0.0.1:56619",
            "instance_generation": "A" * 43,
        }
    }
    write(root / "offline-status.json", {"daemon_pid": 100, **status})
    restarted = json.loads(json.dumps(status))
    restarted["status"]["instance_generation"] = "B" * 43
    write(root / "offline-status-after-restart.json", {"daemon_pid": 200, **restarted})
    write(
        root / "offline-restart.json",
        {
            "state": "ready",
            "shell_pid": 50,
            "before_pid": 100,
            "after_pid": 200,
            "before_generation": "A" * 43,
            "after_generation": "B" * 43,
        },
    )
    runtime_sha = "e" * 64
    reranker_sha = "f" * 64
    write(
        root / "offline-workflow.json",
        {
            "agent_id": "a" * 64,
            "agent_key": "/private/tmp/disposable/bundles/agent.key",
            "embedded_memories": 5,
            "expected_top_content": "The orbital telescope primary reflector is cleaned with isopropyl alcohol.",
            "managed_runtime_after_restart": {
                "embedded_memories": 5,
                "embedding_provider": "ollama",
                "reranker_managed": True,
                "reranker_running": True,
                "reranker_url": "http://127.0.0.1:56624",
                "vector_space": "ollama",
            },
            "memory_ids": OFFLINE_MEMORY_IDS,
            "memory_status": "committed",
            "model_backed": True,
            "model_mode": "offline-pack",
            "offline_pack_reranker_restored": {
                "managed": True,
                "running": True,
                "url": "http://127.0.0.1:56624",
            },
            "offline_pack_setup": {
                "embedding_setup": {
                    "on_ollama": 1,
                    "provider_after_switch": "ollama",
                    "reembed_endpoint_called": False,
                    "started_without_download": True,
                    "vector_space": "ollama",
                },
                "initial_embedding_provider": "hash",
                "marker_present": True,
                "reranker_setup": {
                    "managed": True,
                    "running": True,
                    "staged_before_start": True,
                    "url": "http://127.0.0.1:56624",
                },
            },
            "onboarding_done": True,
            "task_memory_id": OFFLINE_TEST.TASK_ID,
            "portable_backup": OFFLINE_TEST.portable_backup_fixture(),
            "task_status": "planned",
            "vector_space": "ollama",
            "verified_after_restart": True,
            "with_reranker_order": [
                OFFLINE_MEMORY_IDS[0],
                OFFLINE_MEMORY_IDS[1],
                OFFLINE_MEMORY_IDS[2],
                OFFLINE_MEMORY_IDS[3],
            ],
            "without_reranker_order": [
                OFFLINE_MEMORY_IDS[0],
                OFFLINE_MEMORY_IDS[2],
                OFFLINE_MEMORY_IDS[3],
                OFFLINE_MEMORY_IDS[1],
            ],
        },
    )
    write(
        root / "offline-pack-runtime.json",
        {
            "schema": "dev.sage.native-shell.macos-offline-pack-installed/v1",
            "marker_sha256": "1" * 64,
            "pack_artifacts": PINS,
            "managed_ollama": {
                "installed_binary": "ollama/ollama",
                "running_executable": "ollama/ollama",
                "installed_binary_sha256": runtime_sha,
                "pid": 10,
                "port": 55000,
            },
            "managed_reranker": {
                "installed_binary": "llama.cpp/llama-server",
                "running_executable": "llama.cpp/llama-server",
                "installed_binary_sha256": reranker_sha,
                "pid": 11,
                "port": 55001,
            },
        },
    )
    write(
        root / "offline-pack-repair.json",
        {
            "passed": True,
            "isolated_runtime_repairs": {
                "ollama_runtime": {"truncated_bytes": 1, "restored_sha256": runtime_sha},
                "reranker_runtime": {"truncated_bytes": 1, "restored_sha256": reranker_sha},
            },
            "ollama_runtime_removed": True,
            "embedding_blob_removed": True,
            "reranker_runtime_truncated_bytes": 1,
            "reranker_model_truncated_bytes": 1,
            "ollama_runtime_restored": True,
            "embedding_blob_restored": True,
            "reranker_runtime_restored": True,
            "reranker_model_restored": True,
            "ollama_runtime_sha256": runtime_sha,
            "embedding_blob_sha256": PINS[2]["sha256"],
            "reranker_runtime_sha256": reranker_sha,
            "reranker_model_sha256": PINS[3]["sha256"],
            "recovered_sha256": {
                "ollama_runtime_sha256": runtime_sha,
                "embedding_blob_sha256": PINS[2]["sha256"],
                "reranker_runtime_sha256": reranker_sha,
                "reranker_model_sha256": PINS[3]["sha256"],
            },
        },
    )
    (root / "sandbox-negative-control.txt").write_text(
        "external TCP: EPERM\nDNS resolver socket: EPERM\n"
    )
    (root / "socket-samples.txt").write_text(
        "sage-gui 100 user 3u IPv4 0x1 0t0 TCP 127.0.0.1:56619 (LISTEN)\n"
        "ollama 10 user 4u IPv4 0x2 0t0 TCP 127.0.0.1:55000 (LISTEN)\n"
        "SAGENet 301 user 5u IPv4 0x3 0t0 TCP 127.0.0.1:55003->127.0.0.1:55004 (ESTABLISHED)\n"
        "sage-gui 200 user 6u IPv4 0x4 0t0 TCP 127.0.0.1:56619 (LISTEN)\n"
    )
    (root / "webkit-processes.txt").write_text(
        "301\tcom.apple.WebKit.Networking\tSAGE Networking\n"
        "302\tcom.apple.WebKit.GPU\tSAGE Graphics and Media\n"
        "303\tcom.apple.WebKit.WebContent\tSAGE Web Content\n"
    )
    write(
        root / "qualification.json",
        {
            "schema": "dev.sage.native-shell.macos-offline-qualification/v1",
            "version": version,
            "arch": "arm64",
            "host": {
                "arch": "arm64",
                "os_version": "27.2.1",
                "os_build": "26B131",
            },
            "candidate": {
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
            },
            "pack": {"version": version, "arch": "arm64"},
            "evidence": {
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
            },
        },
    )


def write_accessibility_fixture(
    root: pathlib.Path, version: str, dmg_sha: str, shell_sha: str, daemon_sha: str
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    write(
        root / "runtime-result.json",
        {
            "schema": "dev.sage.native-shell.macos-runtime-result/v1",
            "status": "passed",
            "version": version,
            "host_arch": "arm64",
            "pair_arch": "arm64",
            "os_version": "27.2.1",
            "os_build": "26B131",
            "dmg_sha256": dmg_sha,
            "shell_sha256": shell_sha,
            "daemon_sha256": daemon_sha,
        },
    )
    write(
        root / "runtime-pair.json",
        {
            "host_arch": "arm64",
            "pair_arch": "arm64",
            "dmg_sha256": dmg_sha,
            "shell_sha256": shell_sha,
            "daemon_sha256": daemon_sha,
        },
    )
    (root / "explorer-ax-install.log").write_text(
        "\n".join(A11Y_TEST.INSTALL_MARKERS) + "\n"
    )
    (root / "explorer-ax-reinstall.log").write_text(
        "\n".join(A11Y_TEST.REINSTALL_MARKERS) + "\n"
    )
    write(
        root / "axe-standard.json",
        A11Y_TEST.axe_report(version=version, daemon_sha=daemon_sha),
    )
    write(
        root / "axe-high-contrast.json",
        A11Y_TEST.axe_report(
            version=version,
            daemon_sha=daemon_sha,
            surface_count=84,
            more_count=38,
        ),
    )
    write(
        root / "human-voiceover.json",
        {
            "schema": "dev.sage.native-shell.macos-accessibility-human-attestation/v1",
            "version": version,
            "arch": "arm64",
            "dmg_sha256": dmg_sha,
            "shell_sha256": shell_sha,
            "daemon_sha256": daemon_sha,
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
            "retests": [],
        },
    )
    write(
        root / "qualification.json",
        {
            "schema": "dev.sage.native-shell.macos-accessibility-qualification/v1",
            "version": version,
            "arch": "arm64",
            "host": {
                "name": "qualification-mac",
                "arch": "arm64",
                "os_version": "27.2.1",
                "os_build": "26B131",
            },
            "candidate": {
                "dmg_sha256": dmg_sha,
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
                "shell_ui_sha256": dict(A11Y_TEST.SHELL_UI),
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
        },
    )


class PromotionEvidenceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="sage-promotion-test.")
        self.root = pathlib.Path(self.temporary.name)
        self.candidate = self.root / "candidate"
        self.runtime = self.root / "runtime"
        self.performance = self.root / "performance"
        self.offline = self.root / "offline"
        self.accessibility = self.root / "accessibility"
        self.evidence = {}
        self.runtime_pair = {}
        self.runtime_result = {}
        for arch, target in ARCHES.items():
            dmg = self.candidate / arch / f"SAGE-v{VERSION}-macOS-{arch}.dmg"
            dmg.parent.mkdir(parents=True, exist_ok=True)
            dmg.write_bytes(f"signed-dmg-{arch}\n".encode())
            dmg_sha = hashlib.sha256(dmg.read_bytes()).hexdigest()
            shell_sha = hashlib.sha256(f"shell-{arch}".encode()).hexdigest()
            daemon_sha = hashlib.sha256(f"daemon-{arch}".encode()).hexdigest()
            helper_sha = hashlib.sha256(f"helper-{arch}".encode()).hexdigest()
            evidence = {
                "schema": "dev.sage.native-shell.macos-production/v1",
                "target": target,
                "architecture": arch,
                "version": VERSION,
                "bundle_identifier": "com.sage.brain",
                "minimum_macos": "26.0",
                "team_id": "2N7GKZ8D8Z",
                "shell_ui_sha256": dict(A11Y_TEST.SHELL_UI),
                "shell_artifact": {
                    "package_path": dmg.name,
                    "identifier": "com.sage.brain",
                    "size_bytes": dmg.stat().st_size,
                    "sha256": dmg_sha,
                },
                "shell_executable": {
                    "package_path": "SAGE.app/Contents/MacOS/sage-shell",
                    "identifier": "com.sage.brain",
                    "size_bytes": 100,
                    "sha256": shell_sha,
                },
                "bundled_daemon": {
                    "package_path": "SAGE.app/Contents/Resources/binaries/sage-gui",
                    "identifier": "sage-gui",
                    "size_bytes": 200,
                    "sha256": daemon_sha,
                },
                "update_helper": {
                    "package_path": "SAGE.app/Contents/MacOS/sage-update-helper",
                    "identifier": "sage-update-helper",
                    "size_bytes": 50,
                    "sha256": helper_sha,
                },
                "verified": {
                    "codesign": True,
                    "gatekeeper": True,
                    "notarized": True,
                    "stapled": True,
                    "bundle_layout": True,
                    "writable_copy": True,
                },
            }
            self.evidence[arch] = evidence
            write(self.candidate / arch / "production-evidence.json", evidence)
            write(
                self.candidate / arch / f"native-shell-production-{arch}.cdx.json",
                {
                    "bomFormat": "CycloneDX",
                    "specVersion": "1.6",
                    "metadata": {
                        "component": {
                            "name": "sage-shell",
                            "version": VERSION,
                        },
                    },
                },
            )
            for kind, artifact_sha, artifact_path in (
                ("app", shell_sha, f"macos/SAGE.app/Contents/MacOS/sage-shell"),
                ("dmg", dmg_sha, f"dmg/{dmg.name}"),
            ):
                write(
                    self.candidate / arch / f"release-pair-{kind}.json",
                    {
                        "schema": "dev.sage.native-shell.release-pair/v1",
                        "target": target,
                        "build_version": VERSION,
                        "shell_artifact": {
                            "kind": "dmg" if kind == "dmg" else "app-executable",
                            "path": artifact_path,
                            "size_bytes": 100,
                            "sha256": artifact_sha,
                        },
                        "bundled_daemon": {"sha256": daemon_sha},
                        "update_helper": {"sha256": helper_sha},
                    },
                )
            pair = {
                "host_arch": arch,
                "pair_arch": arch,
                "dmg_sha256": dmg_sha,
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
            }
            self.runtime_pair[arch] = pair
            write(self.runtime / arch / "runtime-pair.json", pair)
            result = {
                "schema": "dev.sage.native-shell.macos-runtime-result/v1",
                "status": "passed",
                "version": VERSION,
                "host_arch": arch,
                "pair_arch": arch,
                "os_version": "27.2.1",
                "os_build": "26B131",
                "dmg_sha256": dmg_sha,
                "shell_sha256": shell_sha,
                "daemon_sha256": daemon_sha,
                "generations": {
                    "install": "A" * 43,
                    "staged": "E" * 43,
                    "reinstall": "I" * 43,
                },
            }
            self.runtime_result[arch] = result
            write(self.runtime / arch / "runtime-result.json", result)
            for pid, (stage, generation) in enumerate(result["generations"].items(), start=1234):
                name = "first-install" if stage == "install" else stage
                write(self.runtime / arch / f"{name}.json", {
                    "status": {
                        "api_schema": 1,
                        "control_protocol": 1,
                        "min_shell_protocol": 1,
                        "max_shell_protocol": 1,
                        "daemon_version": VERSION,
                        "state": "ready",
                        "instance_generation": generation,
                        "ui_origin": "http://127.0.0.1:8080",
                        "startup_proof": hashlib.sha256(generation.encode()).hexdigest(),
                    },
                    "daemon_pid": pid,
                    "daemon_package_path": evidence["bundled_daemon"]["package_path"],
                    "daemon_sha256": daemon_sha,
                })
        write_performance_fixture(
            self.performance,
            VERSION,
            self.evidence["arm64"]["shell_executable"]["sha256"],
            self.evidence["arm64"]["bundled_daemon"]["sha256"],
            self.evidence["arm64"]["shell_artifact"]["sha256"],
        )
        write_offline_fixture(
            self.offline,
            VERSION,
            self.evidence["arm64"]["shell_executable"]["sha256"],
            self.evidence["arm64"]["bundled_daemon"]["sha256"],
        )
        write_accessibility_fixture(
            self.accessibility,
            VERSION,
            self.evidence["arm64"]["shell_artifact"]["sha256"],
            self.evidence["arm64"]["shell_executable"]["sha256"],
            self.evidence["arm64"]["bundled_daemon"]["sha256"],
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def invoke(self, expected_version: str | None = None) -> tuple[int, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        previous = sys.argv
        try:
            sys.argv = [
                str(SCRIPT),
                str(self.candidate),
                str(self.runtime),
                str(self.performance),
                str(self.offline),
                str(self.accessibility),
            ]
            if expected_version is not None:
                sys.argv.append(expected_version)
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                try:
                    code = MODULE.main()
                except SystemExit as error:
                    code = error.code if isinstance(error.code, int) else 1
                    stderr.write(str(error))
        finally:
            sys.argv = previous
        return code, stdout.getvalue() + stderr.getvalue()

    def reject(self, marker: str, expected_version: str | None = None) -> None:
        code, output = self.invoke(expected_version)
        self.assertNotEqual(code, 0, output)
        self.assertIn(marker, output)

    def test_complete_matching_evidence_passes(self) -> None:
        code, output = self.invoke("v" + VERSION)
        self.assertEqual(code, 0, output)
        self.assertIn("Apple Silicon arm64", output)

    def test_requested_release_version_must_match_candidates(self) -> None:
        self.reject(
            "requested version is not a qualified 12.0.x release: 12.0",
            "12.0",
        )
        code, output = self.invoke("v12.0.0")
        self.assertNotEqual(code, 0, output)
        self.assertIn(
            f"candidate version {VERSION} does not match requested 12.0.0",
            output,
        )

    def test_symlinked_roots_and_evidence_are_rejected(self) -> None:
        candidate_real = self.root / "candidate-real"
        self.candidate.rename(candidate_real)
        self.candidate.symlink_to(candidate_real, target_is_directory=True)
        self.reject("candidate root is unavailable or is a symlink")

        self.tearDown()
        self.setUp()
        runtime_real = self.root / "runtime-real"
        self.runtime.rename(runtime_real)
        self.runtime.symlink_to(runtime_real, target_is_directory=True)
        self.reject("runtime evidence root is unavailable or is a symlink")

        self.tearDown()
        self.setUp()
        (self.runtime / "arm64" / "runtime-result.json").rename(
            self.runtime / "arm64" / "runtime-result.real.json"
        )
        (self.runtime / "arm64" / "runtime-result.json").symlink_to(
            "runtime-result.real.json"
        )
        self.reject("evidence must not be a symlink")

        self.tearDown()
        self.setUp()
        dmg = self.candidate / "arm64" / f"SAGE-v{VERSION}-macOS-arm64.dmg"
        dmg_real = self.root / "signed-dmg-real"
        dmg.rename(dmg_real)
        dmg.symlink_to(dmg_real)
        self.reject("signed DMG must not be a symlink")

    def test_missing_runtime_receipt_is_rejected(self) -> None:
        (self.runtime / "arm64" / "runtime-result.json").unlink()
        self.reject("missing required evidence")

    def test_translated_or_wrong_arch_runtime_is_rejected(self) -> None:
        self.runtime_result["arm64"]["host_arch"] = "x86_64"
        write(self.runtime / "arm64" / "runtime-result.json", self.runtime_result["arm64"])
        self.reject("runtime host was not native arm64")

    def test_runtime_host_must_meet_macos_26_floor(self) -> None:
        for value in ("15.8.3", "unknown"):
            self.tearDown()
            self.setUp()
            self.runtime_result["arm64"]["os_version"] = value
            write(self.runtime / "arm64" / "runtime-result.json", self.runtime_result["arm64"])
            self.reject("runtime result os_version must be macOS 26 or later")

        self.tearDown()
        self.setUp()
        del self.runtime_result["arm64"]["os_build"]
        write(self.runtime / "arm64" / "runtime-result.json", self.runtime_result["arm64"])
        self.reject("runtime result os_build is missing")

    def test_changed_signed_dmg_is_rejected(self) -> None:
        dmg = self.candidate / "arm64" / f"SAGE-v{VERSION}-macOS-arm64.dmg"
        dmg.write_bytes(b"X" * len(dmg.read_bytes()))
        self.reject("signed DMG hash does not match evidence")

    def test_runtime_must_match_exact_candidate_hashes(self) -> None:
        self.runtime_pair["arm64"]["shell_sha256"] = "0" * 64
        write(self.runtime / "arm64" / "runtime-pair.json", self.runtime_pair["arm64"])
        self.reject("runtime shell hash does not match the signed candidate")

    def test_runtime_result_must_match_exact_candidate_hashes(self) -> None:
        for key, label in (
            ("dmg_sha256", "DMG"),
            ("shell_sha256", "shell"),
            ("daemon_sha256", "daemon"),
        ):
            self.tearDown()
            self.setUp()
            self.runtime_result["arm64"][key] = "0" * 64
            write(self.runtime / "arm64" / "runtime-result.json", self.runtime_result["arm64"])
            self.reject(f"runtime result {label} hash does not match the signed candidate")

    def test_runtime_result_must_prove_three_distinct_generations(self) -> None:
        del self.runtime_result["arm64"]["generations"]["staged"]
        write(self.runtime / "arm64" / "runtime-result.json", self.runtime_result["arm64"])
        self.reject("runtime result must bind install, staged and reinstall generations")

        self.tearDown()
        self.setUp()
        self.runtime_result["arm64"]["generations"]["staged"] = self.runtime_result["arm64"]["generations"]["install"]
        write(self.runtime / "arm64" / "runtime-result.json", self.runtime_result["arm64"])
        self.reject("runtime result did not prove three distinct instance generations")

        self.tearDown()
        self.setUp()
        self.runtime_result["arm64"]["generations"]["reinstall"] = "not-a-generation"
        write(self.runtime / "arm64" / "runtime-result.json", self.runtime_result["arm64"])
        self.reject("runtime result reinstall generation is malformed")

    def test_each_stage_requires_its_own_matching_daemon_status(self) -> None:
        for name in ("first-install", "staged", "reinstall"):
            path = self.runtime / "arm64" / f"{name}.json"
            original = read_json(path)
            with self.subTest(stage=name, field="file"):
                path.unlink()
                self.reject(f"{name}.json")
            for field, value, marker in (
                ("instance_generation", "Q" * 43, "generation does not match"),
                ("daemon_version", "12.0.0", "daemon version mismatch"),
                ("state", "starting", "daemon was not renderable"),
                ("ui_origin", "http://127.0.0.1:9000", "different UI origins"),
                ("daemon_pid", True, "daemon PID"),
                ("daemon_package_path", "other.app/Contents/Resources/binaries/sage-gui", "daemon package path mismatch"),
                ("daemon_sha256", "0" * 64, "daemon hash does not match"),
            ):
                with self.subTest(stage=name, field=field):
                    changed = {**original, "status": dict(original["status"])}
                    target = changed["status"] if field in changed["status"] else changed
                    target[field] = value
                    write(path, changed)
                    self.reject(marker)
            write(path, original)

    def test_runtime_version_must_match_candidate(self) -> None:
        self.runtime_result["arm64"]["version"] = "12.0.0"
        write(self.runtime / "arm64" / "runtime-result.json", self.runtime_result["arm64"])
        self.reject("installed runtime version mismatch")

    def test_missing_or_failing_performance_evidence_is_rejected(self) -> None:
        (self.performance / "qualification.json").unlink()
        self.reject("performance evidence rejected")

        self.tearDown()
        self.setUp()
        path = self.performance / "run-1" / "warm-focus.json"
        document = read_json(path)
        document["minimized"]["samples_ms"] = [600.0] * 20
        write(path, document)
        self.reject("performance qualification failed: warm_focus_p95_ms")

    def test_qualification_cannot_skip_a_slow_first_install(self) -> None:
        path = self.performance / "run-2" / "recovery.json"
        report = read_json(path)
        first = report.pop("first_launch")
        write(path, {**report, "schema": "dev.sage.native-shell.macos-installed-recovery/v1"})
        self.reject("missing or extra installed recovery fields")
        first["starting_ns"] = first["launch_ns"] + 1_000_000_001
        write(path, {**report, "first_launch": first})
        self.reject("performance qualification failed: cold_recovery_paint_p95_ms")

    def test_qualification_cannot_mix_recovery_from_another_install(self) -> None:
        path = self.performance / "run-2" / "recovery.json"
        report = read_json(path)
        other = read_json(self.performance / "run-1" / "recovery.json")
        write(path, other)
        self.reject("installed recovery run_id mismatch")
        write(path, {**report, "runs": other["runs"]})
        self.reject("repeats SSCP generation")
        write(path, {**report, "dmg_sha256": "0" * 64})
        self.reject("installed recovery dmg_sha256 mismatch")

    def test_performance_evidence_must_bind_exact_candidate_hashes(self) -> None:
        # Keep the raw reports internally consistent while testing the
        # separate promotion check against the actual signed candidate.
        arm = self.evidence["arm64"]
        dmg = arm["shell_artifact"]["sha256"]
        write_performance_fixture(
            self.performance, VERSION, arm["shell_executable"]["sha256"],
            arm["bundled_daemon"]["sha256"], "0" * 64
        )
        self.reject("performance DMG hash does not match the signed candidate")
        write_performance_fixture(
            self.performance, VERSION, "0" * 64, arm["bundled_daemon"]["sha256"], dmg
        )
        self.reject("performance shell hash does not match the signed candidate")

        write_performance_fixture(
            self.performance, VERSION, arm["shell_executable"]["sha256"], "0" * 64, dmg
        )
        self.reject("performance daemon hash does not match the signed candidate")

    def test_missing_or_failing_offline_evidence_is_rejected(self) -> None:
        (self.offline / "qualification.json").unlink()
        self.reject("offline evidence rejected")

        self.tearDown()
        self.setUp()
        path = self.offline / "socket-samples.txt"
        path.write_text(
            path.read_text()
            + "ollama 10 user 4u IPv4 0x4 0t0 TCP 203.0.113.4:443->198.51.100.9:443 (ESTABLISHED)\n"
        )
        self.reject("disallowed non-loopback or default-port socket")

    def test_offline_evidence_must_bind_exact_candidate_hashes(self) -> None:
        path = self.offline / "qualification.json"
        document = read_json(path)
        document["candidate"]["shell_sha256"] = "0" * 64
        write(path, document)
        preflight_path = self.offline / "preflight.json"
        preflight = read_json(preflight_path)
        preflight["shell_sha256"] = "0" * 64
        write(preflight_path, preflight)
        self.reject("offline shell hash does not match the signed candidate")

        shell_sha = self.evidence["arm64"]["shell_executable"]["sha256"]
        document["candidate"]["shell_sha256"] = shell_sha
        document["candidate"]["daemon_sha256"] = "0" * 64
        write(path, document)
        preflight["shell_sha256"] = shell_sha
        preflight["daemon_sha256"] = "0" * 64
        write(preflight_path, preflight)
        self.reject("offline daemon hash does not match the signed candidate")

    def test_missing_or_failing_accessibility_evidence_is_rejected(self) -> None:
        (self.accessibility / "qualification.json").unlink()
        self.reject("accessibility evidence rejected")

        self.tearDown()
        self.setUp()
        path = self.accessibility / "human-voiceover.json"
        document = read_json(path)
        document["voiceover_passed"] = False
        write(path, document)
        self.reject("voiceover_passed must be true")

    def test_accessibility_evidence_must_bind_exact_candidate_hashes(self) -> None:
        for key, label in (
            ("dmg_sha256", "DMG"),
            ("shell_sha256", "shell"),
            ("daemon_sha256", "daemon"),
        ):
            self.tearDown()
            self.setUp()
            changed = "0" * 64
            qualification_path = self.accessibility / "qualification.json"
            qualification = read_json(qualification_path)
            qualification["candidate"][key] = changed
            write(qualification_path, qualification)
            for name in ("runtime-result.json", "runtime-pair.json", "human-voiceover.json"):
                target = self.accessibility / name
                record = read_json(target)
                record[key] = changed
                write(target, record)
            if key == "daemon_sha256":
                for name in ("axe-standard.json", "axe-high-contrast.json"):
                    target = self.accessibility / name
                    record = read_json(target)
                    record["candidate"]["daemon_sha256"] = changed
                    write(target, record)
            self.reject(f"accessibility {label} hash does not match the signed candidate")

        self.tearDown()
        self.setUp()
        changed_ui = dict(A11Y_TEST.SHELL_UI)
        changed_ui["recovery.js"] = "0" * 64
        qualification_path = self.accessibility / "qualification.json"
        qualification = read_json(qualification_path)
        qualification["candidate"]["shell_ui_sha256"] = changed_ui
        write(qualification_path, qualification)
        for name in ("axe-standard.json", "axe-high-contrast.json"):
            target = self.accessibility / name
            record = read_json(target)
            record["candidate"]["shell_ui_sha256"] = changed_ui
            write(target, record)
        self.reject("accessibility shell UI hashes do not match the signed candidate")

    def test_candidate_shell_ui_hash_inventory_is_required(self) -> None:
        del self.evidence["arm64"]["shell_ui_sha256"]["recovery.css"]
        write(
            self.candidate / "arm64" / "production-evidence.json",
            self.evidence["arm64"],
        )
        self.reject("shell UI hash inventory mismatch")

        self.evidence["arm64"]["shell_ui_sha256"] = dict(A11Y_TEST.SHELL_UI)
        self.evidence["arm64"]["shell_ui_sha256"]["index.html"] = "not-a-sha256"
        write(
            self.candidate / "arm64" / "production-evidence.json",
            self.evidence["arm64"],
        )
        self.reject("shell UI index.html SHA-256 is malformed")

    def test_wrong_team_and_incomplete_verification_are_rejected(self) -> None:
        self.evidence["arm64"]["team_id"] = "WRONG"
        write(self.candidate / "arm64" / "production-evidence.json", self.evidence["arm64"])
        self.reject("signing team must be 2N7GKZ8D8Z")

        self.evidence["arm64"]["team_id"] = "2N7GKZ8D8Z"
        self.evidence["arm64"]["verified"]["gatekeeper"] = False
        write(self.candidate / "arm64" / "production-evidence.json", self.evidence["arm64"])
        self.reject("production verification receipt is incomplete")

        self.evidence["arm64"]["verified"]["gatekeeper"] = True
        self.evidence["arm64"]["verified"]["writable_copy"] = False
        write(self.candidate / "arm64" / "production-evidence.json", self.evidence["arm64"])
        self.reject("production verification receipt is incomplete")

    def test_missing_or_mismatched_sbom_is_rejected(self) -> None:
        sbom = self.candidate / "arm64" / "native-shell-production-arm64.cdx.json"
        sbom.unlink()
        self.reject("missing required evidence")

        write(
            sbom,
            {
                "bomFormat": "CycloneDX",
                "metadata": {"component": {"name": "sage-shell", "version": "11.26.1"}},
            },
        )
        self.reject("production SBOM version mismatch")

    def materialize_incoming(self) -> pathlib.Path:
        incoming = self.root / "incoming"
        for arch in ARCHES:
            candidate_target = (
                incoming / "candidate" / arch / f"v{VERSION}" / arch
            )
            shutil.copytree(self.candidate / arch, candidate_target)
            runtime_target = (
                incoming
                / "runtime"
                / arch
                / "sage-native-shell-macos-runtime.fixture"
                / "diagnostics"
            )
            shutil.copytree(self.runtime / arch, runtime_target)
        shutil.copytree(
            self.performance,
            incoming / "performance" / "native-shell-performance-v12",
        )
        shutil.copytree(
            self.offline,
            incoming / "offline" / "native-shell-offline-v12",
        )
        shutil.copytree(
            self.accessibility,
            incoming / "accessibility" / "native-shell-accessibility-v12",
        )
        return incoming

    def test_recorder_assembles_exact_evidence_and_writes_receipt(self) -> None:
        incoming = self.materialize_incoming()
        output = self.root / "promotion-output"
        result = subprocess.run(
            [
                sys.executable,
                str(RECORDER),
                str(incoming),
                str(output),
                "v" + VERSION,
                "12345",
                "67890",
                "native-shell-runtime-arm64-v12",
                "98765",
                "native-shell-performance-v12",
                "54321",
                "native-shell-offline-v12",
                "65432",
                "native-shell-accessibility-v12",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        receipt = json.loads((output / "promotion-verification.json").read_text())
        self.assertEqual(
            receipt["schema"],
            "dev.sage.native-shell.macos-promotion-verification/v1",
        )
        self.assertEqual(receipt["release_tag"], "v" + VERSION)
        self.assertEqual(receipt["version"], VERSION)
        self.assertEqual(receipt["candidate_run_id"], 12345)
        self.assertEqual(receipt["runtime_run_id"], 67890)
        self.assertEqual(receipt["performance_run_id"], 98765)
        self.assertEqual(receipt["offline_run_id"], 54321)
        self.assertEqual(receipt["accessibility_run_id"], 65432)
        self.assertEqual(
            receipt["runtime_artifacts"],
            {
                "arm64": "native-shell-runtime-arm64-v12",
            },
        )
        self.assertEqual(receipt["performance_artifact"], "native-shell-performance-v12")
        self.assertEqual(receipt["offline_artifact"], "native-shell-offline-v12")
        self.assertEqual(
            receipt["accessibility_artifact"],
            "native-shell-accessibility-v12",
        )
        self.assertEqual(receipt["performance"]["arch"], "arm64")
        self.assertEqual(receipt["performance"]["runs"], 3)
        self.assertEqual(
            receipt["performance"]["shell_sha256"],
            self.evidence["arm64"]["shell_executable"]["sha256"],
        )
        self.assertEqual(
            receipt["performance"]["daemon_sha256"],
            self.evidence["arm64"]["bundled_daemon"]["sha256"],
        )
        self.assertEqual(receipt["offline"]["arch"], "arm64")
        self.assertEqual(receipt["offline"]["socket_offenders"], 0)
        self.assertEqual(receipt["offline"]["socket_observations"], 4)
        self.assertEqual(
            receipt["offline"]["shell_sha256"],
            self.evidence["arm64"]["shell_executable"]["sha256"],
        )
        self.assertEqual(
            receipt["offline"]["daemon_sha256"],
            self.evidence["arm64"]["bundled_daemon"]["sha256"],
        )
        self.assertEqual(receipt["accessibility"]["arch"], "arm64")
        self.assertEqual(
            receipt["accessibility"]["shell_sha256"],
            self.evidence["arm64"]["shell_executable"]["sha256"],
        )
        self.assertEqual(
            receipt["accessibility"]["daemon_sha256"],
            self.evidence["arm64"]["bundled_daemon"]["sha256"],
        )
        self.assertEqual(
            receipt["accessibility"]["shell_ui_sha256"],
            A11Y_TEST.SHELL_UI,
        )
        self.assertEqual(receipt["accessibility"]["axe_standard_surfaces"], 46)
        self.assertEqual(
            receipt["accessibility"]["axe_high_contrast_surfaces"],
            84,
        )
        for arch in ARCHES:
            self.assertEqual(
                receipt["architectures"][arch]["dmg_sha256"],
                self.evidence[arch]["shell_artifact"]["sha256"],
            )
            self.assertEqual(
                receipt["architectures"][arch]["daemon_sha256"],
                self.evidence[arch]["bundled_daemon"]["sha256"],
            )
            self.assertEqual(
                receipt["architectures"][arch]["shell_ui_sha256"],
                A11Y_TEST.SHELL_UI,
            )
            self.assertTrue(
                (output / "signed-candidate" / arch / "production-evidence.json").is_file()
            )
            self.assertTrue(
                (output / "runtime-evidence" / arch / "runtime-result.json").is_file()
            )
            for name in ("first-install", "staged", "reinstall"):
                raw = (self.runtime / arch / f"{name}.json").read_bytes()
                self.assertEqual(
                    receipt["architectures"][arch][name.replace("-", "_") + "_sha256"],
                    hashlib.sha256(raw).hexdigest(),
                )
        self.assertFalse(receipt["verification"]["publishes_release"])
        self.assertTrue(receipt["verification"]["performance_qualified"])
        self.assertTrue(receipt["verification"]["offline_qualified"])
        self.assertTrue(receipt["verification"]["accessibility_qualified"])
        self.assertTrue((output / "performance-verification.json").is_file())
        self.assertTrue((output / "offline-verification.json").is_file())
        self.assertTrue((output / "accessibility-verification.json").is_file())

    def test_recorder_rejects_requested_release_mismatch(self) -> None:
        incoming = self.materialize_incoming()
        output = self.root / "mismatched-output"
        result = subprocess.run(
            [
                sys.executable,
                str(RECORDER),
                str(incoming),
                str(output),
                "v12.0.0",
                "12345",
                "67890",
                "native-shell-runtime-arm64-v12",
                "98765",
                "native-shell-performance-v12",
                "54321",
                "native-shell-offline-v12",
                "65432",
                "native-shell-accessibility-v12",
            ],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            f"candidate version {VERSION} does not match requested 12.0.0",
            result.stdout + result.stderr,
        )
        self.assertFalse((output / "promotion-verification.json").exists())

    def test_recorder_rejects_missing_performance_artifact(self) -> None:
        incoming = self.materialize_incoming()
        shutil.rmtree(incoming / "performance")
        output = self.root / "performance-missing-output"
        result = subprocess.run(
            [
                sys.executable,
                str(RECORDER),
                str(incoming),
                str(output),
                "v" + VERSION,
                "12345",
                "67890",
                "native-shell-runtime-arm64-v12",
                "98765",
                "native-shell-performance-v12",
                "54321",
                "native-shell-offline-v12",
                "65432",
                "native-shell-accessibility-v12",
            ],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("performance: downloaded artifact directory is missing", result.stdout + result.stderr)
        self.assertFalse((output / "promotion-verification.json").exists())
        self.assertFalse((output / "performance-verification.json").exists())
        self.assertFalse((output / "offline-verification.json").exists())

    def test_recorder_rejects_missing_offline_artifact(self) -> None:
        incoming = self.materialize_incoming()
        shutil.rmtree(incoming / "offline")
        output = self.root / "offline-missing-output"
        result = subprocess.run(
            [
                sys.executable,
                str(RECORDER),
                str(incoming),
                str(output),
                "v" + VERSION,
                "12345",
                "67890",
                "native-shell-runtime-arm64-v12",
                "98765",
                "native-shell-performance-v12",
                "54321",
                "native-shell-offline-v12",
                "65432",
                "native-shell-accessibility-v12",
            ],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("offline: downloaded artifact directory is missing", result.stdout + result.stderr)
        self.assertFalse((output / "promotion-verification.json").exists())
        self.assertFalse((output / "offline-verification.json").exists())

    def test_recorder_rejects_missing_accessibility_artifact(self) -> None:
        incoming = self.materialize_incoming()
        shutil.rmtree(incoming / "accessibility")
        output = self.root / "accessibility-missing-output"
        result = subprocess.run(
            [
                sys.executable,
                str(RECORDER),
                str(incoming),
                str(output),
                "v" + VERSION,
                "12345",
                "67890",
                "native-shell-runtime-arm64-v12",
                "98765",
                "native-shell-performance-v12",
                "54321",
                "native-shell-offline-v12",
                "65432",
                "native-shell-accessibility-v12",
            ],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("accessibility: downloaded artifact directory is missing", result.stdout + result.stderr)
        self.assertFalse((output / "promotion-verification.json").exists())
        self.assertFalse((output / "accessibility-verification.json").exists())


if __name__ == "__main__":
    unittest.main()
