#!/usr/bin/env python3
"""Read an isolated macOS shell status with its kernel-reported socket peer."""

import json
import re
import socket
import struct
import sys
import time

SOL_LOCAL = 0
LOCAL_PEERPID = 2
request = json.dumps(
    {"control_protocol": 1, "shell_protocol": 1, "operation": "status"},
    separators=(",", ":"),
).encode()
expected_fields = {
    "control_protocol",
    "daemon_version",
    "api_schema",
    "min_shell_protocol",
    "max_shell_protocol",
    "instance_generation",
    "state",
    "ui_origin",
    "startup_proof",
}
canonical_generation_last = set("AEIMQUYcgkosw048")


def validate(status, expected_origin, expected_version):
    if not isinstance(status, dict) or set(status) != expected_fields:
        raise ValueError("SSCP status schema is not exact")
    if type(status["control_protocol"]) is not int or type(status["api_schema"]) is not int:
        raise ValueError("SSCP control/API protocol has the wrong type")
    if status["control_protocol"] != 1 or status["api_schema"] != 1:
        raise ValueError("SSCP control/API protocol mismatch")
    minimum = status["min_shell_protocol"]
    maximum = status["max_shell_protocol"]
    if type(minimum) is not int or type(maximum) is not int or not (minimum <= 1 <= maximum):
        raise ValueError("SSCP shell protocol is incompatible")
    if minimum > maximum:
        raise ValueError("SSCP shell protocol range is inverted")
    version = status["daemon_version"]
    if not isinstance(version, str) or version != expected_version:
        raise ValueError(f"SSCP daemon version is unsupported: {version!r}")
    generation = status["instance_generation"]
    if not isinstance(generation, str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}", generation):
        raise ValueError("SSCP generation is malformed")
    if generation[-1] not in canonical_generation_last:
        raise ValueError("SSCP generation is not canonical base64url")
    if not isinstance(status["state"], str) or status["state"] not in {"ready", "degraded"}:
        raise ValueError(f"SSCP daemon is not renderable: {status['state']!r}")
    if not isinstance(status["ui_origin"], str) or status["ui_origin"] != expected_origin:
        raise ValueError("SSCP UI origin does not match the isolated REST listener")
    proof = status["startup_proof"]
    if not isinstance(proof, str) or not re.fullmatch(r"[0-9a-f]{64}", proof):
        raise ValueError("SSCP startup proof is missing or malformed")


def read_exact(stream, size):
    chunks = []
    remaining = size
    while remaining:
        chunk = stream.recv(remaining)
        if not chunk:
            raise RuntimeError("SSCP connection closed before the frame completed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def query_status(endpoint, expected_origin, expected_version, timeout=60):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
                stream.settimeout(1)
                stream.connect(endpoint)
                raw_pid = stream.getsockopt(SOL_LOCAL, LOCAL_PEERPID, 4)
                daemon_pid = int.from_bytes(raw_pid, sys.byteorder)
                if daemon_pid <= 0:
                    raise RuntimeError("SSCP peer pid is not derivable")
                stream.sendall(struct.pack(">I", len(request)) + request)
                size = struct.unpack(">I", read_exact(stream, 4))[0]
                if size > 16 * 1024:
                    raise RuntimeError(f"oversized SSCP response: {size}")
                status = json.loads(read_exact(stream, size))
                validate(status, expected_origin, expected_version)
                return {"status": status, "daemon_pid": daemon_pid}
        except (FileNotFoundError, ConnectionRefusedError, TimeoutError, OSError, RuntimeError, ValueError, json.JSONDecodeError) as error:
            last_error = error
            time.sleep(0.1)

    raise SystemExit(f"timed out waiting for authenticated SSCP status: {last_error}")


if __name__ == "__main__":
    print(json.dumps(query_status(*sys.argv[1:4]), sort_keys=True))
