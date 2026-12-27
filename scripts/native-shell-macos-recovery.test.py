#!/usr/bin/env python3
"""Installed-recovery contracts; no GUI, sockets or signals to real processes."""

import importlib.util
import json
import os
from pathlib import Path
import plistlib
import signal
from types import SimpleNamespace
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch


def load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


probe = load("native-shell-macos-recovery")
gate = load("evaluate-native-shell-macos-performance")
VERSION = "12.0.0-beta.4"
FIRST = (151, "B" * 42 + "E", "1" * 64)
NEXT = (153, "C" * 42 + "I", "2" * 64)
scan_members = probe.daemon_members


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve() / "sage-native-shell-macos-runtime.abc123"
        self.root.mkdir(mode=0o700)
        self.home = self.root / "r"
        self.shell = self.root / "Applications/Test App.app/Contents/MacOS/sage-shell"
        self.daemon = self.shell.parents[1] / "Resources/binaries/sage-gui"
        self.dmg = self.root / "candidate.dmg"
        for path in (self.shell, self.daemon, self.dmg):
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_bytes(path.name.encode())
        (self.shell.parents[1] / "Info.plist").write_bytes(plistlib.dumps({"CFBundleIdentifier": "dev.sage.temp-id"}))
        self.directory = self.root / "diagnostics"
        self.directory.mkdir()
        self.output = self.directory / "recovery.json"
        self.host = dict(arch="arm64", os_version="27.2.1", os_build="27C99")
        self.candidate = dict(shell_sha256=probe.digest(self.shell), daemon_sha256=probe.digest(self.daemon),
                              dmg_sha256=probe.digest(self.dmg))
        self.warm = dict(schema=gate.WARM_FOCUS_SCHEMA, version=VERSION, run_id="A" * 43, **self.candidate)
        self.first = dict(generation=self.warm["run_id"], launch_ns=1, starting_ns=90_000_001)
        self.write("first-install", dict(status=dict(instance_generation=self.warm["run_id"]),
                                         first_launch=self.first))
        self.write("runtime-pair", dict(host_arch="arm64", pair_arch="arm64", **self.candidate))
        self.write("preflight", dict(**self.host, expected_version=VERSION))
        self.write("warm-focus", self.warm)
        self.replace(patch.dict(os.environ, dict(
            SAGE_HOME=str(self.home), SAGE_UI_DIR="", SAGE_NO_BROWSER="1", REST_ADDR="127.0.0.1:51110",
            SAGE_TLS_ADDR="127.0.0.1:51111", SAGE_CMT_RPC_ADDR="tcp://127.0.0.1:51112",
            SAGE_CMT_P2P_ADDR="tcp://127.0.0.1:51113",
        )))
        self.replace(patch.object(probe.os, "uname", return_value=SimpleNamespace(machine="arm64")))
        self.kill = self.replace(patch.object(probe.os, "kill"))
        self.replace(patch.object(probe.os, "getpgid", return_value=150))
        self.check = self.replace(patch.object(probe.subprocess, "check_output", side_effect=self.command))
        self.popen = self.replace(patch.object(probe.subprocess, "Popen"))
        self.app = Mock(pid=150)
        self.app.poll.return_value = None
        self.observer = Mock()
        self.observer.poll.return_value = None
        self.observer.wait.return_value = 0
        self.popen.return_value.__enter__.return_value = self.observer
        self.observer.stdout.readline.side_effect = [b"ready\n", b"starting\n", b"dashboard\n",
                                                     b"retrying\n", b"dashboard\n"]
        self.popen.side_effect = [self.popen.return_value, self.app]
        self.replace(patch.object(probe.select, "select", return_value=([1], [], [])))
        self.replace(patch.object(probe, "uptime_ns", side_effect=[
            100_000_004, 100_000_005, 200_000_005, 220_000_005, 230_000_005, 330_000_005, 430_000_005,
        ]))
        self.members = self.replace(patch.object(probe, "daemon_members"))
        self.members.side_effect = [[(151, 150)], [(151, 150)], [(153, 150)], [(153, 150)], [(153, 1)], []]
        self.query = self.replace(patch.object(probe, "query_status"))
        self.statuses(FIRST, FIRST, NEXT, NEXT)

    def replace(self, item):
        self.addCleanup(item.stop)
        return item.start()

    @staticmethod
    def command(argv, **kwargs):
        return {"-productVersion": "27.2.1", "-buildVersion": "27C99", "comm=": "/usr/bin/test"}[argv[-1]]

    def write(self, name, data):
        (self.directory / (name + ".json")).write_text(json.dumps(data))

    def statuses(self, *peers):
        self.query.side_effect = [dict(daemon_pid=pid, status=dict(instance_generation=g, startup_proof=p))
                                  for pid, g, p in peers]

    def collect(self):
        probe.collect(self.shell, self.dmg, "test-mac")

    def test_real_evaluator_reads_the_producer_and_raw_observations(self):
        self.collect()
        binding = dict(**self.warm, **self.host, baseline_machine="test-mac")
        binding["schema"] = gate.RECOVERY_SCHEMA
        self.assertEqual(gate.evaluate_recovery(self.output, binding, {binding["run_id"]}, set()),
                         (90, [100], [100]))
        self.assertEqual([c.args for c in self.kill.call_args_list], [(151, signal.SIGKILL), (153, signal.SIGTERM)])
        self.assertNotIn("startup_proof", self.output.read_text())
        self.assertEqual(self.query.call_count, 4)

    def test_first_launch_required_before_interruption(self):
        for invalid in (None, dict(self.first, generation=FIRST[1]), dict(self.first, launch_ns=True)):
            with self.subTest(invalid=invalid):
                self.write("first-install", dict(status=dict(instance_generation=self.warm["run_id"]),
                                                 first_launch=invalid))
                with self.assertRaisesRegex(RuntimeError, "first-launch"):
                    self.collect()
                self.popen.assert_not_called()
                self.kill.assert_not_called()

    def test_first_launch_miss_keeps_the_raw_report_but_fails_the_lifecycle(self):
        self.first["starting_ns"] = self.first["launch_ns"] + 1_000_000_001
        self.write("first-install", dict(status=dict(instance_generation=self.warm["run_id"]),
                                         first_launch=self.first))
        with patch.object(probe, "uptime_ns", side_effect=[
                2_000_000_000, 2_000_000_001, 2_100_000_001, 2_120_000_001,
                2_130_000_001, 2_230_000_001, 2_330_000_001]):
            with self.assertRaises(SystemExit) as stopped:
                self.collect()
        self.assertEqual(stopped.exception.code, 42)
        report = json.loads(self.output.read_text())
        self.assertEqual(report["first_launch"], self.first)
        self.assertEqual(report["runs"][0]["replacement_generation"], NEXT[1])

    def test_first_launch_and_interruption_must_share_a_clock(self):
        # A first launch on an uptime clock followed by a process-relative
        # timestamp must never produce a plausible-looking qualification.
        self.first["launch_ns"] += 10**15
        self.first["starting_ns"] += 10**15
        self.write("first-install", dict(status=dict(instance_generation=self.warm["run_id"]),
                                         first_launch=self.first))
        with self.assertRaisesRegex(RuntimeError, "did not precede reinstall"):
            self.collect()
        self.assertFalse(self.output.exists())

    def test_daemon_replaced_before_signal(self):
        self.statuses(FIRST, (151, NEXT[1], NEXT[2]))
        self.members.side_effect = [[(151, 150)], [(151, 150)], [], []]
        with self.assertRaisesRegex(RuntimeError, "Lost ownership"):
            self.collect()
        self.kill.assert_not_called()
        self.assertFalse(self.output.exists())

    def prepare_abort(self):
        self.replace(patch.object(probe.os, "getpgrp", return_value=150))
        self.replace(patch.object(probe.os, "getppid", return_value=140))
        self.replace(patch.object(probe.time, "sleep"))
        self.members.side_effect = scan_members

    def test_abort_reaps_late_child_even_if_no_socket_ever_opens(self):
        self.prepare_abort()
        uid = os.getuid()
        # Wrong owner, group, path, parent and zombie are all out of scope.
        other = (f"200 1 150 {uid + 1} S {self.daemon}\n201 1 999 {uid} S {self.daemon}\n"
                 f"202 1 150 {uid} S /other/sage-gui\n203 209 150 {uid} S {self.daemon}\n"
                 f"204 1 150 {uid} Z {self.daemon}\n205 140 150 {uid} S {self.shell}\n")
        # Daemon becomes visible only after the first supervisor-free snapshot.
        shell = other + f"151 140 150 {uid} S {self.shell}\n"
        daemon = other + f"152 1 150 {uid} S {self.daemon}\n"
        observer = other + f"153 140 150 {uid} S {self.root}/recovery-ax\n"
        self.check.side_effect = ([shell] * 2 + [other] * 4 + [daemon] * 2 + [other] * 3 +
                                  [observer] * 2 + [other] * 3)
        probe.abort_first_install(self.shell, 151, 153)
        self.assertEqual([c.args for c in self.kill.call_args_list],
                         [(151, signal.SIGTERM), (152, signal.SIGTERM), (153, signal.SIGTERM)])
        self.query.assert_not_called()

    def test_abort_does_not_signal_recycled_pid_on_escalation(self):
        self.prepare_abort()
        self.members.side_effect = [[(151, 140)]] * 3 + [[]] * 7
        self.replace(patch.object(probe.time, "monotonic",
                                  side_effect=[0, 0, 16, 16, 16, 16, 17, 17, 17, 17]))
        probe.abort_first_install(self.shell, 151, 0)
        self.kill.assert_called_once_with(151, signal.SIGTERM)

    def test_abort_requires_an_isolated_path(self):
        self.prepare_abort()
        self.root.chmod(0o755)
        with self.assertRaisesRegex(RuntimeError, "private runtime root"):
            probe.abort_first_install(self.shell, 151, 0)
        self.members.assert_not_called()
        self.kill.assert_not_called()

    def test_socket_peer_requires_exact_parent_and_only_child(self):
        for members in ([(151, 149)], [(150, 150)], [(151, 150), (152, 150)], []):
            with self.subTest(members=members):
                self.members.side_effect = [members]
                self.statuses(FIRST)
                with self.assertRaisesRegex(RuntimeError, "only bundled child"):
                    probe.owned_peer(self.app, self.daemon, self.home, VERSION)
        self.kill.assert_not_called()

    def test_stale_proof_after_loss(self):
        self.statuses(FIRST, FIRST, (153, NEXT[1], FIRST[2]))
        self.members.side_effect = [[(151, 150)], [(151, 150)], [(153, 150)], [(153, 1)], []]
        with self.assertRaisesRegex(RuntimeError, "fresh daemon"):
            self.collect()
        self.assertFalse(self.output.exists())
        self.kill.assert_called_with(153, signal.SIGTERM)

    def test_skipped_page_cannot_be_timed_or_trigger_interruption(self):
        self.observer.stdout.readline.side_effect = [b"ready\n", b"dashboard\n"]
        self.members.side_effect = [[], []]
        with self.assertRaisesRegex(RuntimeError, "starting"):
            self.collect()
        self.kill.assert_not_called()
        self.app.terminate.assert_called_once()
        self.assertFalse(self.output.exists())

    def test_missing_permission_stops_before_launch(self):
        self.observer.stdout.readline.side_effect = [b""]
        with self.assertRaisesRegex(RuntimeError, "ready"):
            self.collect()
        self.assertEqual(self.popen.call_count, 1)
        self.kill.assert_not_called()

    def test_replacement_must_stay_ready(self):
        self.statuses(FIRST, FIRST, NEXT, (153, NEXT[1], FIRST[2]))
        with self.assertRaisesRegex(RuntimeError, "stay ready"):
            self.collect()
        self.assertFalse(self.output.exists())

    def test_existing_shell_is_not_activated(self):
        self.check.side_effect = ["27.2.1", "27C99", "/Applications/SAGE.app/Contents/MacOS/sage-shell\n"]
        with self.assertRaisesRegex(RuntimeError, "already running"):
            self.collect()
        self.popen.assert_not_called()

    def test_existing_listener_is_not_contacted(self):
        self.check.side_effect = ["", "n/private/tmp/dev_sage_temp_id_si.sock\n"]
        with patch("os.path.lexists", return_value=True), patch.object(Path, "is_socket", return_value=True), \
             patch.object(Path, "stat", return_value=SimpleNamespace(st_uid=os.getuid(), st_mode=0)):
            with self.assertRaisesRegex(RuntimeError, "already in use"):
                probe.require_idle_shell(self.shell)
        self.popen.assert_not_called()

    def test_isolation_refuses_existing_profile_external_executable_and_shared_ports(self):
        with self.assertRaisesRegex(RuntimeError, "temporary installed"):
            probe.validate_isolation(self.home, Path("/Applications/SAGE.app/Contents/MacOS/sage-shell"))
        for bad in ("127.0.0.1:8080", "0.0.0.0:51110", "127.0.0.1:51111"):
            with patch.dict(os.environ, REST_ADDR=bad), self.assertRaisesRegex(RuntimeError, "ports"):
                self.collect()
        self.home.mkdir()
        with self.assertRaisesRegex(RuntimeError, "fresh private"):
            self.collect()
        self.popen.assert_not_called()

    def test_wrong_focus_run_host_or_installation_stops_before_launch(self):
        self.write("warm-focus", dict(self.warm, run_id="D" * 42 + "E"))
        with self.assertRaisesRegex(RuntimeError, "warm-focus"):
            self.collect()
        self.write("warm-focus", self.warm)
        with patch.object(probe.os, "uname", return_value=SimpleNamespace(machine="x86_64")):
            with self.assertRaisesRegex(RuntimeError, "host mismatch"):
                self.collect()
        self.daemon.write_bytes(b"substituted")
        with self.assertRaisesRegex(RuntimeError, "candidate changed"):
            self.collect()
        self.popen.assert_not_called()

    def test_changed_dmg_during_recovery_never_produces_a_report(self):
        self.app.terminate.side_effect = lambda: self.dmg.write_bytes(b"changed")
        with self.assertRaisesRegex(RuntimeError, "candidate changed"):
            self.collect()
        self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()
