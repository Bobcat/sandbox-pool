"""Reconcile the runner's private staging and delegated cgroups at startup."""

from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import shutil
import stat
import time

from . import storage
from .ipc import valid_run_id


_RUN_PREFIX = "run-"
_RECOVERY_SECONDS = 10

def require_private_directory(path: Path) -> None:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise RuntimeError(f"Runner directory is not private: {path.name}")


def _require_marker(info: os.stat_result, owner_uid: int | None = None) -> None:
    owner_uid = os.geteuid() if owner_uid is None else owner_uid
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != owner_uid or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o600):
        raise RuntimeError("Invalid runner state marker")


@contextmanager
def locked_state(state: Path):
    """Prevent two runner processes from reconciling the same state."""
    require_private_directory(state)
    fd = os.open(state / "pool.lock",
                 os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK, 0o600)
    try:
        _require_marker(os.fstat(fd))
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Runner state is already locked") from None
        yield
    finally:
        os.close(fd)


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _reserve(directory: Path, run_id: str) -> None:
    fd = os.open(directory / run_id, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        _require_marker(os.fstat(fd))
        os.fsync(fd)
    finally:
        os.close(fd)
    _sync_directory(directory)


def _run_groups(unit: Path) -> dict[str, Path]:
    groups = {}
    for path in unit.iterdir():
        if path.is_symlink():
            raise RuntimeError("Unexpected link in the runner cgroup")
        if not path.is_dir() or path.name == "launcher":
            continue
        run_id = path.name.removeprefix(_RUN_PREFIX)
        if path.name == run_id or not valid_run_id(run_id):
            raise RuntimeError("Unexpected cgroup in the runner unit")
        if any(child.is_dir() or child.is_symlink() for child in path.iterdir()):
            raise RuntimeError("Unexpected child of a runner job cgroup")
        groups[run_id] = path
    return groups


def _staged_runs(directory: Path) -> dict[str, Path]:
    runs = {}
    for path in directory.iterdir():
        if not valid_run_id(path.name):
            raise RuntimeError("Unexpected entry in runner staging")
        require_private_directory(path)
        runs[path.name] = path
    return runs


def stop_group(group: Path, deadline: float) -> None:
    (group / "cgroup.kill").write_text("1\n")
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError("Runner cgroup did not empty before the recovery deadline")
        if "populated 0" in (group / "cgroup.events").read_text().splitlines():
            group.rmdir()
            return
        time.sleep(min(0.02, remaining))


def reserve(state: Path, run_id: str) -> None:
    if not valid_run_id(run_id):
        raise ValueError("Invalid run ID")
    _reserve(state / "pending", run_id)


def _settle(state: Path, run_id: str, group: Path | None, work: Path | None,
            deadline: float) -> None:
    if time.monotonic() >= deadline:
        raise RuntimeError("Sandbox Pool recovery deadline expired")
    pending = state / "pending" / run_id
    _require_marker(pending.lstat())
    if group is not None:
        stop_group(group, deadline)
    if work is not None:
        require_private_directory(work)
        if not shutil.rmtree.avoids_symlink_attacks:
            raise RuntimeError("Sandbox Pool requires symlink-safe staging removal")
        shutil.rmtree(work)
        _sync_directory(work.parent)
    pending.unlink()
    _sync_directory(pending.parent)


def settle_run(state: Path, unit: Path, run_id: str, *, seconds: float = _RECOVERY_SECONDS) -> None:
    if not valid_run_id(run_id):
        raise ValueError("Invalid run ID")
    group = unit / f"{_RUN_PREFIX}{run_id}"
    work = storage.RUNS / run_id
    _settle(state, run_id, group if group.exists() else None, work if work.exists() else None,
            time.monotonic() + seconds)


def recover(state: Path, unit: Path) -> None:
    """Reconcile pending jobs before opening the socket, under the state lock."""
    deadline = time.monotonic() + _RECOVERY_SECONDS
    legacy = state / "runs"
    if legacy.is_symlink() or legacy.exists():
        require_private_directory(legacy)
        if any(legacy.iterdir()):
            raise RuntimeError("Recover persistent staging before upgrading Sandbox Pool")
    runs_dir, pending_dir = storage.RUNS, state / "pending"
    for directory in (runs_dir, pending_dir):
        directory.mkdir(mode=0o700, exist_ok=True)
        require_private_directory(directory)
    _sync_directory(state)

    groups, runs = _run_groups(unit), _staged_runs(runs_dir)
    pending = set()
    for marker in pending_dir.iterdir():
        if not valid_run_id(marker.name):
            raise RuntimeError("Unexpected pending marker")
        _require_marker(marker.lstat())
        pending.add(marker.name)
    for run_id in sorted(groups.keys() | runs.keys() | pending):
        if run_id not in pending:
            reserve(state, run_id)
        _settle(state, run_id, groups.get(run_id), runs.get(run_id), deadline)
        print(f"job={run_id} recovered", flush=True)
