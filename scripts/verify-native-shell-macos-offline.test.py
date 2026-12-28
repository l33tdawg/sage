#!/usr/bin/env python3

from __future__ import annotations

import hashlib
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("verify-native-shell-macos-offline.py")
PINS_PATH = pathlib.Path(__file__).with_name("macos-offline-pack-pins.json")
PINS = json.loads(PINS_PATH.read_text())["architectures"]["arm64"]
VERSION = "12.0.0-rc.1"
ARCH = "arm64"
SHELL_SHA = "c" * 64
DAEMON_SHA = "d" * 64
MEMORY_IDS = [
    "11111111-1111-4111-8111-111111111111",
    "22222222-2222-4222-8222-222222222222",
    "33333333-3333-4333-8333-333333333333",
    "44444444-4444-4444-8444-444444444444",
]
TASK_ID = "55555555-5555-4555-8555-555555555555"


def portable_backup_fixture() -> dict:
    ids = [TASK_ID, *MEMORY_IDS]
    payload = "".join(
        json.dumps({"memory_id": key, "content": "Synthetic café record " + key}, ensure_ascii=False)
        + "\n" for key in ids
    ).encode()
    return {
        "format": "origin-aware-v1",
        "content_length": len(payload),
        "received_bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "record_count": len(ids),
        "record_ids_sha256": hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest(),
    }


def write_json(path: pathlib.Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n")


def read_json(path: pathlib.Path) -> dict:
    return json.loads(path.read_text())


class OfflineQualificationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="sage-offline-qualification.")
        self.root = pathlib.Path(self.temporary.name) / "qualification"
        self.root.mkdir()
        self.manifest = self.write_fixture()
        self.rewrite_manifest()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def rewrite_manifest(self) -> None:
        write_json(self.root / "qualification.json", self.manifest)

    def write_fixture(self) -> dict:
        write_json(
            self.root / "preflight.json",
            {
                "schema": "dev.sage.native-shell.macos-offline/v1",
                "os_version": "27.2.1",
                "os_build": "26B131",
                "arch": ARCH,
                "pair_arch": ARCH,
                "shell_sha256": SHELL_SHA,
                "daemon_sha256": DAEMON_SHA,
                "kernel_egress_block": True,
                "webkit_content_rule_confinement": True,
                "webkit_content_rule_confinement_required": True,
                "webkit_proxy_confinement": True,
                "webkit_proxy_confinement_required": True,
                "sandbox_negative_control": "external TCP + DNS resolver socket denied (EPERM)",
                "enforcement": "sandbox-exec + proxy sinkholes + continuous socket sampling",
                "expected_version": VERSION,
                "model_mode": "offline-pack",
                "model_backed": True,
                "offline_pack": True,
                "embedding_model_sha256": PINS[2]["sha256"],
                "reranker_model_sha256": PINS[3]["sha256"],
            },
        )
        status = {
            "status": {
                "daemon_version": VERSION,
                "state": "ready",
                "ui_origin": "http://127.0.0.1:56619",
                "instance_generation": "A" * 43,
            }
        }
        write_json(
            self.root / "offline-status.json",
            {"daemon_pid": 100, **status},
        )
        restarted = json.loads(json.dumps(status))
        restarted["status"]["instance_generation"] = "B" * 43
        write_json(
            self.root / "offline-status-after-restart.json",
            {"daemon_pid": 200, **restarted},
        )
        write_json(
            self.root / "offline-restart.json",
            {
                "state": "ready",
                "shell_pid": 50,
                "before_pid": 100,
                "after_pid": 200,
                "before_generation": "A" * 43,
                "after_generation": "B" * 43,
            },
        )
        write_json(
            self.root / "offline-workflow.json",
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
                "memory_ids": MEMORY_IDS,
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
                "task_memory_id": TASK_ID,
                "portable_backup": portable_backup_fixture(),
                "task_status": "planned",
                "vector_space": "ollama",
                "verified_after_restart": True,
                "with_reranker_order": [
                    MEMORY_IDS[0],
                    MEMORY_IDS[1],
                    MEMORY_IDS[2],
                    MEMORY_IDS[3],
                ],
                "without_reranker_order": [
                    MEMORY_IDS[0],
                    MEMORY_IDS[2],
                    MEMORY_IDS[3],
                    MEMORY_IDS[1],
                ],
            },
        )
        runtime_sha = "e" * 64
        reranker_sha = "f" * 64
        write_json(
            self.root / "offline-pack-runtime.json",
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
        write_json(
            self.root / "offline-pack-repair.json",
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
        (self.root / "sandbox-negative-control.txt").write_text(
            "external TCP: EPERM\nDNS resolver socket: EPERM\n"
        )
        (self.root / "socket-samples.txt").write_text(
            "sage-gui 100 user 3u IPv4 0x1 0t0 TCP 127.0.0.1:56619 (LISTEN)\n"
            "ollama 10 user 4u IPv4 0x2 0t0 TCP 127.0.0.1:55000 (LISTEN)\n"
            "SAGENet 301 user 5u IPv4 0x3 0t0 TCP 127.0.0.1:55003->127.0.0.1:55004 (ESTABLISHED)\n"
            "sage-gui 200 user 6u IPv4 0x4 0t0 TCP 127.0.0.1:56619 (LISTEN)\n"
        )
        (self.root / "webkit-processes.txt").write_text(
            "301\tcom.apple.WebKit.Networking\tSAGE Networking\n"
            "302\tcom.apple.WebKit.GPU\tSAGE Graphics and Media\n"
            "303\tcom.apple.WebKit.WebContent\tSAGE Web Content\n"
        )
        return {
            "schema": "dev.sage.native-shell.macos-offline-qualification/v1",
            "version": VERSION,
            "arch": ARCH,
            "host": {
                "arch": ARCH,
                "os_version": "27.2.1",
                "os_build": "26B131",
            },
            "candidate": {
                "shell_sha256": SHELL_SHA,
                "daemon_sha256": DAEMON_SHA,
            },
            "pack": {
                "version": VERSION,
                "arch": ARCH,
            },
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
        }

    def invoke(self, expected_version: str | None = None) -> tuple[int, str, dict | None]:
        output = pathlib.Path(self.temporary.name) / "offline-verification.json"
        if output.exists():
            output.unlink()
        command = [sys.executable, str(SCRIPT), str(self.root), str(output)]
        if expected_version is not None:
            command.append(expected_version)
        result = subprocess.run(command, capture_output=True, text=True)
        receipt = read_json(output) if output.exists() else None
        return result.returncode, result.stdout + result.stderr, receipt

    def test_complete_offline_pack_evidence_passes(self) -> None:
        code, output, receipt = self.invoke("v" + VERSION)
        self.assertEqual(code, 0, output)
        self.assertIsInstance(receipt, dict)
        self.assertEqual(
            receipt["schema"],
            "dev.sage.native-shell.macos-offline-verification/v1",
        )
        self.assertEqual(receipt["status"], "passed")
        self.assertEqual(receipt["version"], VERSION)
        self.assertEqual(receipt["arch"], ARCH)
        self.assertEqual(receipt["checks"]["socket_observations"], 4)
        self.assertEqual(receipt["checks"]["webkit_xpc_processes"], 3)
        self.assertEqual(receipt["checks"]["webkit_socket_observations"], 1)
        self.assertEqual(receipt["checks"]["socket_offenders"], 0)
        self.assertTrue(receipt["checks"]["webkit_content_rule_confinement"])
        self.assertTrue(receipt["checks"]["webkit_proxy_confinement"])
        self.assertTrue(receipt["checks"]["artifact_loss_repair_passed"])
        self.assertEqual(receipt["checks"]["portable_backup"], portable_backup_fixture())
        self.assertEqual(len(receipt["evidence_files"]), 11)
        self.assertEqual(len(receipt["measurement_limits"]), 2)

    def test_socket_evidence_covers_both_daemon_listeners(self) -> None:
        path = self.root / "socket-samples.txt"
        initial, model, webkit, final = path.read_text().splitlines(keepends=True)
        for label, samples in (
            ("unrelated", model + webkit),
            ("missing initial", final),
            ("wrong PID", initial + final.replace(" 200 ", " 1200 ")),
            ("wrong port", initial + final.replace(":56619", ":56620")),
            ("client only", initial + final.replace(":56619 (LISTEN)", ":55003->127.0.0.1:56619 (ESTABLISHED)")),
        ):
            with self.subTest(label=label):
                path.write_text(samples)
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn("daemon UI listener", output)
                self.assertIsNone(receipt)

        # Repairs may restart the daemon more than once; WebKit can be idle.
        path.write_text(initial + final.replace(" 200 ", " 150 ") + final)
        code, output, receipt = self.invoke()
        self.assertEqual(code, 0, output)
        self.assertEqual(receipt["checks"]["webkit_socket_observations"], 0)

    def test_portable_backup_must_cover_this_complete_offline_fixture(self) -> None:
        path = self.root / "offline-workflow.json"
        workflow = read_json(path)
        backup = workflow.pop("portable_backup")
        for marker, change in (
            ("receipt is missing", None),
            ("format mismatch", {"format": "legacy"}),
            ("byte count", {"received_bytes": 512}),
            ("content_length", {"content_length": True, "received_bytes": 1}),
            ("received_bytes", {"received_bytes": float(backup["content_length"])}),
            ("sha256", {"sha256": "x" * 64}),
            ("record count", {"record_count": 4}),
            ("committed IDs", {"record_ids_sha256": "0" * 64}),
        ):
            with self.subTest(marker=marker):
                document = dict(workflow)
                if change is not None:
                    document["portable_backup"] = {**backup, **change}
                write_json(path, document)
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn("portable backup " + marker, output)
                self.assertIsNone(receipt)

    def test_each_containment_and_offline_proof_breach_is_rejected(self) -> None:
        cases = []

        def kernel_block_missing() -> None:
            path = self.root / "preflight.json"
            document = read_json(path)
            document["kernel_egress_block"] = False
            write_json(path, document)

        def webkit_proxy_missing() -> None:
            path = self.root / "preflight.json"
            document = read_json(path)
            document["webkit_proxy_confinement"] = False
            write_json(path, document)

        def webkit_content_rule_missing() -> None:
            path = self.root / "preflight.json"
            document = read_json(path)
            document["webkit_content_rule_confinement"] = False
            write_json(path, document)

        def negative_control_missing() -> None:
            (self.root / "sandbox-negative-control.txt").write_text("external TCP: EPERM\n")

        def non_loopback_socket() -> None:
            path = self.root / "socket-samples.txt"
            path.write_text(
                path.read_text()
                + "ollama 10 user 4u IPv4 0x4 0t0 TCP 203.0.113.4:443->198.51.100.9:443 (ESTABLISHED)\n"
            )

        def default_model_port() -> None:
            path = self.root / "socket-samples.txt"
            path.write_text(
                path.read_text()
                + "ollama 10 user 4u IPv4 0x5 0t0 TCP 127.0.0.1:11434 (LISTEN)\n"
            )

        def no_webkit_networking() -> None:
            (self.root / "webkit-processes.txt").write_text(
                "302\tcom.apple.WebKit.GPU\tSAGE Graphics and Media\n"
            )

        def restart_not_distinct() -> None:
            path = self.root / "offline-status-after-restart.json"
            document = read_json(path)
            document["status"]["instance_generation"] = "A" * 43
            write_json(path, document)

        def pack_hash_mismatch() -> None:
            path = self.root / "offline-pack-runtime.json"
            document = read_json(path)
            document["pack_artifacts"][0]["sha256"] = "0" * 64
            write_json(path, document)

        def repair_failed() -> None:
            path = self.root / "offline-pack-repair.json"
            document = read_json(path)
            document["passed"] = False
            write_json(path, document)

        def isolated_repair_missing() -> None:
            path = self.root / "offline-pack-repair.json"
            document = read_json(path)
            del document["isolated_runtime_repairs"]["reranker_runtime"]
            write_json(path, document)

        def ablation_no_change() -> None:
            path = self.root / "offline-workflow.json"
            document = read_json(path)
            document["without_reranker_order"] = list(document["with_reranker_order"])
            write_json(path, document)

        cases = [
            ("kernel egress block was not active", kernel_block_missing),
            ("WebKit proxy confinement was not active", webkit_proxy_missing),
            (
                "WebKit content-rule confinement was not active",
                webkit_content_rule_missing,
            ),
            ("negative control is missing", negative_control_missing),
            ("disallowed non-loopback or default-port socket", non_loopback_socket),
            ("disallowed non-loopback or default-port socket", default_model_port),
            ("no attributed WebKit Networking XPC process", no_webkit_networking),
            ("restart did not replace the instance generation", restart_not_distinct),
            ("SHA-256 does not match the shared pin", pack_hash_mismatch),
            ("pack artifact repair did not pass", repair_failed),
            ("no verified isolated repair of reranker_runtime", isolated_repair_missing),
            ("reranker ablation did not change the candidate order", ablation_no_change),
        ]
        for marker, mutate in cases:
            with self.subTest(case=mutate.__name__):
                self.tearDown()
                self.setUp()
                mutate()
                code, output, receipt = self.invoke()
                self.assertNotEqual(code, 0, output)
                self.assertIn(marker, output)
                self.assertIsNone(receipt)

    def test_pre_macos_26_is_rejected(self) -> None:
        preflight_path = self.root / "preflight.json"
        preflight = read_json(preflight_path)
        preflight["os_version"] = "25.6.1"
        preflight["os_build"] = "24G123"
        write_json(preflight_path, preflight)
        self.manifest["host"]["os_version"] = "25.6.1"
        self.manifest["host"]["os_build"] = "24G123"
        self.rewrite_manifest()
        code, output, receipt = self.invoke("v" + VERSION)
        self.assertNotEqual(code, 0, output)
        self.assertIn("host OS must be macOS 26 or later", output)
        self.assertIsNone(receipt)

    def test_candidate_version_and_pack_bindings_are_enforced(self) -> None:
        path = self.root / "preflight.json"
        document = read_json(path)
        document["shell_sha256"] = "0" * 64
        write_json(path, document)
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("preflight shell hash mismatch", output)

        self.tearDown()
        self.setUp()
        self.manifest["pack"]["version"] = "12.0.0"
        self.rewrite_manifest()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("pack version must match qualification version", output)

        self.tearDown()
        self.setUp()
        code, output, _ = self.invoke("v12.0.0")
        self.assertNotEqual(code, 0)
        self.assertIn("does not match requested", output)

    def test_missing_symlinked_and_traversal_evidence_is_rejected(self) -> None:
        (self.root / "offline-restart.json").unlink()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("evidence.restart is missing", output)

        self.tearDown()
        self.setUp()
        external = pathlib.Path(self.temporary.name) / "outside.json"
        write_json(external, {"passed": True})
        link = self.root / "linked-repair.json"
        link.symlink_to(external)
        self.manifest["evidence"]["pack_repair"] = "linked-repair.json"
        self.rewrite_manifest()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("must not be a symlink", output)

        self.manifest["evidence"]["pack_repair"] = "../outside.json"
        self.rewrite_manifest()
        code, output, _ = self.invoke()
        self.assertNotEqual(code, 0)
        self.assertIn("must stay inside the qualification directory", output)


if __name__ == "__main__":
    unittest.main()
