#!/usr/bin/env python3
"""Measure the installed shell in the private macOS lifecycle harness only."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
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
    # Only the exact copy launched in this shell's new private session.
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


def owned_peer(shell, daemon, home, version, timeout=60):
    result = query_status(str(home / "run/shell-control.sock"), "http://" + os.environ["REST_ADDR"], version, timeout)
    pid = result["daemon_pid"]
    members = daemon_members(shell.pid, daemon)
    require(shell.poll() is None and members == [(pid, shell.pid)], "SSCP peer is not this shell's only bundled child")
    status = result["status"]
    return pid, status["instance_generation"], status["startup_proof"]


def send(observer, command):
    observer.stdin.write((command + "\n").encode())


def observe(observer, expected):
    timeout = 50 if expected == "dashboard" else 12
    readable, _, _ = select.select([observer.stdout], [], [], timeout)
    require(readable and observer.stdout.readline(96) == (expected + "\n").encode(),
            f"Missing installed AX observation: {expected}")
    return time.monotonic_ns()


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
    launch_ns = time.monotonic_ns()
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
        loss_ns = time.monotonic_ns()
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


def validate_isolation(home, executable):
    root = home.parent
    require(home.name == "r" and not home.exists() and home.resolve() == home and
            re.fullmatch(r"sage-native-shell-macos-runtime\.[a-zA-Z0-9]{6}", root.name)
            and root.stat().st_uid == os.getuid() and root.stat().st_mode & 0o777 == 0o700,
            "Expected a fresh private recovery profile")
    require(executable.is_relative_to(root / "Applications") and
            re.fullmatch(r"[^/]+\.app/Contents/MacOS/sage-shell", str(executable.relative_to(root / "Applications")))
            and executable.resolve() == executable, "Expected the temporary installed shell")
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
    run_id = read("first-install")["status"]["instance_generation"]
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
    return dict(schema="dev.sage.native-shell.macos-installed-recovery/v1",
                **candidate, **host, baseline_machine=baseline)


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
    with output.open("x") as f:
        json.dump(dict(**binding, runs=[row]), f, sort_keys=True, indent=2)
        f.write("\n")
    print("Installed recovery AX observations recorded; evaluate all budgets before qualification.")


if __name__ == "__main__":
    if sys.platform == "darwin" and len(sys.argv) == 3 and sys.argv[1] == "--preflight":
        require_idle_shell(Path(sys.argv[2]))
        sys.exit(0)
    if sys.platform != "darwin" or len(sys.argv) != 4:
        raise SystemExit("macOS only: expected installed test shell, DMG and baseline name")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    collect(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
