#!/usr/bin/env python3
"""Test-only helper: rewrite a thin Mach-O fixture's macOS minimum version.

Cross-compiled Go test fixtures use the host toolchain's default macOS floor.
Rewrite the existing LC_BUILD_VERSION or LC_VERSION_MIN_MACOSX load command so
portable bundle-verifier tests can exercise an exact v12 floor without
requiring a Darwin linker on Linux or Windows runners.
"""

import pathlib
import struct
import sys

LC_VERSION_MIN_MACOSX = 0x24
LC_BUILD_VERSION = 0x32
PLATFORM_MACOS = 1
MH_MAGIC_64 = 0xFEEDFACF
MH_EXECUTE = 2


def packed_version(text: str) -> int:
    parts = [int(part) for part in text.split(".")]
    if not 1 <= len(parts) <= 3 or any(part < 0 for part in parts):
        raise ValueError(f"invalid macOS version: {text}")
    parts.extend([0] * (3 - len(parts)))
    major, minor, patch = parts
    if major > 0xFFFF or minor > 0xFF or patch > 0xFF:
        raise ValueError(f"macOS version is out of range: {text}")
    return (major << 16) | (minor << 8) | patch


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit("usage: patch-test-macho-minos.py <thin-macho> <version>")
    path = pathlib.Path(sys.argv[1])
    target = packed_version(sys.argv[2])
    with path.open("r+b") as binary:
        header = binary.read(32)
        if len(header) != 32:
            raise SystemExit(f"truncated Mach-O header: {path}")
        magic, _, _, filetype, command_count, command_bytes, _, _ = struct.unpack(
            "<IIIIIIII", header
        )
        if magic != MH_MAGIC_64 or filetype != MH_EXECUTE:
            raise SystemExit(f"expected a thin 64-bit executable Mach-O: {path}")
        commands = bytearray(binary.read(command_bytes))
        if len(commands) != command_bytes:
            raise SystemExit(f"truncated Mach-O load commands: {path}")
        offset = 0
        patched = 0
        for _ in range(command_count):
            if offset + 8 > len(commands):
                raise SystemExit(f"truncated Mach-O load command: {path}")
            command, size = struct.unpack_from("<II", commands, offset)
            if size < 8 or offset + size > len(commands):
                raise SystemExit(f"invalid Mach-O load command size: {path}")
            if command == LC_BUILD_VERSION:
                if size < 24:
                    raise SystemExit(f"truncated LC_BUILD_VERSION: {path}")
                platform, _ = struct.unpack_from("<II", commands, offset + 8)
                if platform == PLATFORM_MACOS:
                    struct.pack_into("<I", commands, offset + 12, target)
                    patched += 1
            elif command == LC_VERSION_MIN_MACOSX:
                if size < 16:
                    raise SystemExit(f"truncated LC_VERSION_MIN_MACOSX: {path}")
                struct.pack_into("<I", commands, offset + 8, target)
                patched += 1
            offset += size
        if patched == 0:
            raise SystemExit(f"Mach-O has no macOS minimum-version load command: {path}")
        binary.seek(32)
        binary.write(commands)


if __name__ == "__main__":
    main()
