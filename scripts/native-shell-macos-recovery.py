#!/usr/bin/env python3
"""Measure the installed shell in the private macOS lifecycle harness only."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
import runpy
import select
import signal
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from native_shell_macos_status import query_status


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def digest(path):
    require(path.is_file() and path.resolve() == path, "Expected an ordinary test file")
    with path.open("rb") as f:
        h = hashlib.sha256()
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
        return h.hexdigest()


def require_idle_shell(executable):
    # Tauri uses /tmp/<bundle-id>_si.sock even with our own SAGE_HOME.
    # Never probe it by connecting: the listener can interpret EOF as an
    # activation. A previous lifecycle launch can leave an unused socket.
    info = plistlib.loads((executable.parents[1] / "Info.plist").read_bytes())
    identifier = info["CFBundleIdentifier"]
    require(re.fullmatch(r"[A-Za-z0-9.-]+", identifier), "Unexpected bundle identifier")
    endpoint = "/tmp/" + re.sub(r"[.-]", "_", identifier) + "_si.sock"
    processes = subprocess.check_output(["/bin/ps", "-axww", "-o", "comm="], text=True, errors="replace")
    require(not any(Path(p.strip()).name == "sage-shell" for p in processes.splitlines()),
            "A SAGE shell is already running")
    if os.path.lexists(endpoint):
        sock = Path(endpoint)
        require(not sock.is_symlink() and sock.is_socket() and sock.stat().st_uid == os.getuid(),
                "Unexpected Tauri socket")
        sockets = subprocess.check_output(["/usr/sbin/lsof", "-n", "-U", "-Fn"], text=True, errors="replace")
        require(endpoint not in sockets, "App identifier already in use")


def daemon_members(group, executable):
    # Require this UID, process group and exact disposable executable path.
    rows = subprocess.check_output(
        ["/bin/ps", "-axww", "-o", "pid=,ppid=,pgid=,uid=,stat=,comm="], text=True, errors="replace"
    )
    matches = []
    for line in rows.splitlines():
        fields = line.split(None, 5)
        if len(fields) != 6 or fields[5] != str(executable) or fields[4].startswith("Z"):
            continue
        pid, parent, pgid, uid = map(int, fields[:4])
        if uid == os.getuid() and pgid == group:
            matches.append((pid, parent))
    return matches


def abort_first_install(executable, shell_pid, observer_pid):
    # The harness launched the first copy directly. Until SSCP is verified
    # neither a socket nor the PIDs from an incomplete handshake are proof.
    root = executable.parents[4]
    validate_install(root, executable)
    daemon = executable.parents[1] / "Resources/binaries/sage-gui"
    require(daemon.resolve() == daemon, "Unexpected first-install daemon path")
    owner = os.getppid()
    group = os.getpgid(owner)
    require(owner > 1 and group == os.getpgrp(), "Lost first-install harness")
    # Stop the supervisor before scanning for its child. A stopped shell
    # deliberately leaves the daemon alive, reparented to launchd.
    paths = [executable, daemon]
    if observer_pid:
        paths.append(root / "recovery-ax")
    for path in paths:
        sent = set()
        start = time.monotonic()
        quiet = 0
        while quiet < 3:
            elapsed = time.monotonic() - start
            require(elapsed < 20, "First-install child did not stop")
            sig = signal.SIGTERM if elapsed < 15 else signal.SIGKILL
            quiet += 1
            for pid, parent in daemon_members(group, path):
                if path == executable:
                    if parent != owner or shell_pid not in (0, pid):
                        continue
                    shell_pid = pid
                elif path == daemon:
                    if not shell_pid or parent not in (shell_pid, 1):
                        continue
                elif (pid, parent) != (observer_pid, owner):
                    continue
                quiet = 0
                if (pid, sig) in sent:
                    continue
                try:
                    if (pid, parent) in daemon_members(group, path) and os.getpgid(pid) == group:
                        os.kill(pid, sig)
                        sent.add((pid, sig))
                except ProcessLookupError:
                    pass
            time.sleep(0.1)


def owned_peer(shell, daemon, home, version, timeout=60):
    result = query_status(str(home / "run/shell-control.sock"), "http://" + os.environ["REST_ADDR"], version, timeout)
    pid = result["daemon_pid"]
    members = daemon_members(shell.pid, daemon)
    require(shell.poll() is None and members == [(pid, shell.pid)], "SSCP peer is not this shell's only bundled child")
    status = result["status"]
    return pid, status["instance_generation"], status["startup_proof"]


def send(observer, command):
    observer.stdin.write((command + "\n").encode())


def uptime_ns():
    # Match the first launch's DispatchTime.uptimeNanoseconds (mach_absolute_time).
    # macOS Python 3.9's monotonic_ns() instead starts at process initialization.
    return time.clock_gettime_ns(time.CLOCK_UPTIME_RAW)


def observe(observer, expected):
    timeout = 50 if expected == "dashboard" else 12
    readable, _, _ = select.select([observer.stdout], [], [], timeout)
    require(readable and observer.stdout.readline(96) == (expected + "\n").encode(),
            f"Missing installed AX observation: {expected}")
    return uptime_ns()


def finish(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(5)


def stop_daemons(group, daemon, sig, timeout):
    for pid, _ in daemon_members(group, daemon):
        try:
            if os.getpgid(pid) == group:
                os.kill(pid, sig)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + timeout
    while daemon_members(group, daemon):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.1)
    return True


def stop_pair(shell, daemon):
    # A normal shell close leaves its daemon running. Stop the shell first
    # so the supervisor cannot launch another one while we clean up.
    finish(shell)
    if not stop_daemons(shell.pid, daemon, signal.SIGTERM, 15):
        # Take a new path/UID/group snapshot; never reuse the old PID.
        require(stop_daemons(shell.pid, daemon, signal.SIGKILL, 5), "Disposable daemon did not stop")
        raise RuntimeError("Disposable daemon required forced cleanup")


def measure(observer, executable, daemon, home, version):
    observe(observer, "ready")
    launch_ns = uptime_ns()
    shell = subprocess.Popen(
        [str(executable)], start_new_session=True, stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        send(observer, f"watch {shell.pid}")
        starting_ns = observe(observer, "starting")
        send(observer, "dashboard")
        observe(observer, "dashboard")
        original = owned_peer(shell, daemon, home, version)
        pid, generation, proof = original
        # Do not interrupt a pre-existing daemon, a recycled child, or a
        # replacement that appeared between the screen and the measurement.
        require(owned_peer(shell, daemon, home, version, 2) == original
                and os.getpgid(pid) == shell.pid and observer.poll() is None,
                "Lost ownership before interruption")
        loss_ns = uptime_ns()
        os.kill(pid, signal.SIGKILL)
        send(observer, "loss")
        retrying_ns = observe(observer, "retrying")
        replacement = owned_peer(shell, daemon, home, version)
        new_pid, new_generation, new_proof = replacement
        require(pid != new_pid and generation != new_generation and proof != new_proof,
                "No fresh daemon after interruption")
        send(observer, "dashboard")
        observe(observer, "dashboard")
        require(observer.wait(3) == 0 and owned_peer(shell, daemon, home, version, 2) == replacement,
                "Replacement did not stay ready")
        return dict(generation=generation, replacement_generation=new_generation,
                    launch_ns=launch_ns, starting_ns=starting_ns, loss_ns=loss_ns, retrying_ns=retrying_ns)
    finally:
        stop_pair(shell, daemon)


def validate_install(root, executable):
    require(root.resolve() == root and re.fullmatch(r"sage-native-shell-macos-runtime\.[a-zA-Z0-9]{6}", root.name)
            and root.stat().st_uid == os.getuid() and root.stat().st_mode & 0o777 == 0o700,
            "Expected a private runtime root")
    require(executable.is_relative_to(root / "Applications") and
            re.fullmatch(r"[^/]+\.app/Contents/MacOS/sage-shell", str(executable.relative_to(root / "Applications")))
            and executable.resolve() == executable, "Expected the temporary installed shell")


def validate_isolation(home, executable):
    require(home.name == "r" and not home.exists() and home.resolve() == home,
            "Expected a fresh private recovery profile")
    validate_install(home.parent, executable)
    require(os.environ.get("SAGE_UI_DIR") == "" and os.environ.get("SAGE_NO_BROWSER") == "1",
            "Expected the isolated embedded UI")
    ports = set()
    for key in ("REST_ADDR", "SAGE_TLS_ADDR", "SAGE_CMT_RPC_ADDR", "SAGE_CMT_P2P_ADDR"):
        prefix = "tcp://" if key.startswith("SAGE_CMT_") else ""
        value = os.environ.get(key, "")
        match = re.fullmatch(prefix + r"127\.0\.0\.1:([1-9][0-9]{4})", value)
        require(match and 49152 <= int(match[1]) < 65536, "Expected private ephemeral loopback ports")
        ports.add(match[1])
    require(len(ports) == 4, "Test ports overlap")


def identity(directory, executable, daemon, dmg, baseline):
    def read(name):
        return json.loads((directory / (name + ".json")).read_bytes())

    preflight = read("preflight")
    pair = read("runtime-pair")
    warm = read("warm-focus")
    install = read("first-install")
    run_id = install["status"]["instance_generation"]
    first = install.get("first_launch")
    require(isinstance(first, dict) and set(first) == {"generation", "launch_ns", "starting_ns"} and
            first["generation"] == run_id and type(first["launch_ns"]) is int and
            type(first["starting_ns"]) is int and 0 < first["launch_ns"] < first["starting_ns"] < 2**64,
            "Missing or invalid first-launch AX observation")
    host = dict(arch=os.uname().machine,
                os_version=subprocess.check_output(["/usr/bin/sw_vers", "-productVersion"], text=True).strip(),
                os_build=subprocess.check_output(["/usr/bin/sw_vers", "-buildVersion"], text=True).strip())
    require(host["arch"] == pair["pair_arch"] == pair["host_arch"] == "arm64" and
            all(preflight[k] == v for k, v in host.items()), "Recovery host mismatch")
    hashes = dict(shell_sha256=digest(executable), daemon_sha256=digest(daemon), dmg_sha256=digest(dmg))
    require(all(pair[k] == v for k, v in hashes.items()), "Installed candidate changed")
    candidate = dict(**hashes, version=preflight["expected_version"], run_id=run_id)
    require(warm["schema"] == "dev.sage.native-shell.macos-warm-focus/v1" and
            all(warm[k] == v for k, v in candidate.items()), "Different warm-focus run")
    return dict(schema="dev.sage.native-shell.macos-installed-recovery/v2",
                **candidate, **host, baseline_machine=baseline, first_launch=first)


def collect(executable, dmg, baseline):
    home = Path(os.environ["SAGE_HOME"])
    root = home.parent
    validate_isolation(home, executable)
    daemon = executable.parents[1] / "Resources/binaries/sage-gui"
    directory = root / "diagnostics"
    output = directory / "recovery.json"
    probe = root / "recovery-ax"
    require(directory.resolve() == directory and probe.resolve() == probe and
            not output.exists() and baseline.strip(), "Invalid diagnostics, probe or baseline")
    binding = identity(directory, executable, daemon, dmg, baseline)
    require_idle_shell(executable)
    home.mkdir(mode=0o700)
    with subprocess.Popen([str(probe), str(executable)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          bufsize=0) as observer:
        try:
            row = measure(observer, executable, daemon, home, binding["version"])
        finally:
            finish(observer)
    require(not (home / "run/shell-control.sock").exists(), "Recovery socket still present")
    require(binding == identity(directory, executable, daemon, dmg, baseline), "Recovery inputs changed")
    require(binding["run_id"] not in (row["generation"], row["replacement_generation"]),
            "Reused first-install daemon")
    require(binding["first_launch"]["starting_ns"] < row["launch_ns"],
            "First launch did not precede reinstall")
    with output.open("x") as f:
        json.dump(dict(**binding, runs=[row]), f, sort_keys=True, indent=2)
        f.write("\n")
    # Retain the raw report on a miss, but don't let the lifecycle harness
    # write a passing runtime result. Use the same limits as promotion.
    gate = runpy.run_path(str(Path(__file__).with_name("evaluate-native-shell-macos-performance.py")))
    expected = {k: v for k, v in binding.items() if k != "first_launch"}
    first, paints, losses = gate["evaluate_recovery"](output, expected, {binding["run_id"]}, set())
    print(f"Installed AX (ms): first launch {first}, after reinstall {paints[0]}, interruption {losses[0]}")
    for metric, value in gate["recovery_budgets"](first, paints, losses).items():
        if value > gate["BUDGETS"][metric]:
            print(f"Installed recovery failed: {metric} exceeds {gate['BUDGETS'][metric]} ms", file=sys.stderr)
            raise SystemExit(42)


if __name__ == "__main__":
    if sys.platform == "darwin" and len(sys.argv) == 5 and sys.argv[1] == "--abort-first-install":
        abort_first_install(Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
        sys.exit(0)
    if sys.platform == "darwin" and len(sys.argv) == 3 and sys.argv[1] == "--preflight":
        shell = Path(sys.argv[2])
        validate_install(shell.parents[4], shell)
        require_idle_shell(shell)
        sys.exit(0)
    if sys.platform != "darwin" or len(sys.argv) != 4:
        raise SystemExit("macOS only: expected installed test shell, DMG and baseline name")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    collect(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
