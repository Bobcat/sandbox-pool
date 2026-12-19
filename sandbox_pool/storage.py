"""Verify the service's private temporary filesystems before accepting content."""

import os
from pathlib import Path
import resource


RUNS = Path("/var/tmp/sandbox-pool")
_TMPFS_LIMITS = {Path("/var/tmp"): 160 * 1024**2, Path("/tmp"): 16 * 1024**2}
_MOUNTINFO = Path("/proc/self/mountinfo")
_SWAP_MAX = Path("/sys/fs/cgroup/system.slice/sandbox-pool.service/memory.swap.max")
_CORE_FILTER = Path("/proc/self/coredump_filter")


def _verify_mount(path: Path, limit: int, mounts: list[list[str]]) -> None:
    device = path.lstat().st_dev
    expected = f"{os.major(device)}:{os.minor(device)}"
    matches = [fields for fields in mounts if fields[4] == str(path)]
    if len(matches) != 1:
        raise RuntimeError("Missing or stacked temporary mount")
    fields, = matches
    separator = fields.index("-")
    if (fields[2] != expected or fields[3] != "/" or fields[separator + 1] != "tmpfs"
            or "noswap" not in fields[separator + 3].split(",")
            or not {"rw", "nodev", "nosuid", "noexec"} <= set(fields[5].split(","))):
        raise RuntimeError("Unsafe temporary mount")
    fs = os.statvfs(path)
    if not 0 < fs.f_blocks * fs.f_frsize <= limit:
        raise RuntimeError("Unbounded temporary mount")


def verify(directory: Path) -> None:
    mounts = [line.split() for line in _MOUNTINFO.read_text().splitlines()]
    for path, limit in _TMPFS_LIMITS.items():
        _verify_mount(path, limit, mounts)
    if directory.lstat().st_dev != RUNS.parent.lstat().st_dev:
        raise RuntimeError("Staging is outside the verified temporary mount")
    if _SWAP_MAX.read_text().strip() != "0":
        raise RuntimeError("Sandbox Pool requires a zero swap limit")
    if resource.getrlimit(resource.RLIMIT_CORE) != (0, 0) or int(_CORE_FILTER.read_text(), 16) != 0:
        raise RuntimeError("Sandbox Pool requires zero core limits and an empty coredump filter")
