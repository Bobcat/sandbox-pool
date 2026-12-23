"""Bounded file records and staging for one private sandbox."""

import os
from pathlib import Path
import struct


MAX_BYTES = 64 * 1024**2
MAX_ENTRIES = 256
MAX_PATH = 1024
MAX_DEPTH = 16
# UTF-8 path length, data length (-1 for a directory), Unix mtime in ns.
HEADER = struct.Struct("!Hiq")
MAX_WIRE = MAX_BYTES + MAX_ENTRIES * (HEADER.size + MAX_PATH)
_FORBIDDEN = frozenset('\\<>%#?|*[];`')


def check_path(path: str) -> None:
    root, *parts = path.split("/")
    if (root not in ("input", "output") or not 1 <= len(parts) <= MAX_DEPTH
            or len(path.encode()) > MAX_PATH or not path.isprintable()
            or _FORBIDDEN.intersection(path)
            or any(part in ("", ".", "..") or len(part.encode()) > 255 for part in parts)):
        raise ValueError("Invalid sandbox path")


class QuotaExceeded(ValueError):
    pass


def records(source, input_count: int = 0, input_bytes: int = 0):
    """Check the parent-first wire format before any path reaches the guest."""
    end = os.fstat(source.fileno()).st_size
    seen = {"input": True, "output": True}
    remaining = MAX_BYTES - input_bytes
    while source.tell() < end:
        if end - source.tell() < HEADER.size or input_count + len(seen) - 2 >= MAX_ENTRIES:
            raise ValueError("Invalid file record")
        length, size, stamp = HEADER.unpack(source.read(HEADER.size))
        finish = source.tell() + length + max(size, 0)
        if length > MAX_PATH or not -1 <= size <= remaining or finish > end:
            raise ValueError("Invalid file record length")
        path = source.read(length).decode()
        check_path(path)
        if path in seen or not seen.get(path.rpartition("/")[0]):
            raise ValueError("Duplicate entry or missing directory")
        seen[path] = size == -1
        remaining -= max(size, 0)
        yield path, size, stamp
        source.seek(finish)


def populate(snapshot: Path, root: Path, guest: int) -> tuple[int, int]:
    """Only the supervisor can reach these fresh mounts until setup finishes."""
    stamps = []
    count = size = 0
    with snapshot.open("rb") as source:
        for name, length, stamp in records(source):
            path = root / name
            if name.startswith("input/"):
                count += 1
                size += max(length, 0)
            if length == -1:
                path.mkdir(mode=0o700)
            else:
                with path.open("xb") as target:
                    remaining = length
                    while remaining:
                        data = source.read(min(remaining, 65536))
                        if not data:
                            raise ValueError("Truncated file")
                        target.write(data)
                        remaining -= len(data)
                path.chmod(0o600)
            os.chown(path, guest, guest)
            stamps.append((path, stamp))
    for path, stamp in reversed(stamps):
        os.utime(path, ns=(stamp, stamp))
        if path.stat().st_mtime_ns != stamp:
            raise ValueError("Unrepresentable modification time")
    return count, size


def read_returned(work: Path, usage: tuple[int, int]) -> bytes:
    with (work / "returned").open("rb") as source:
        if os.fstat(source.fileno()).st_size > MAX_WIRE:
            raise ValueError("Oversized sandbox result")
        for path, _, _ in records(source, *usage):
            if not path.startswith("output/"):
                raise ValueError("Unexpected sandbox result path")
        source.seek(0)
        return source.read()
