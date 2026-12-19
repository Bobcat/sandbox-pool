"""Start a staged OCI bundle only after verifying its Sentry."""

import ctypes
from dataclasses import dataclass
import os
from pathlib import Path
import subprocess
import time
from collections.abc import Callable


_PR_SET_CHILD_SUBREAPER = 36


class GuestDeadline(RuntimeError):
    pass


@dataclass(frozen=True)
class RuntimeIdentity:
    role: str
    pid: int
    uids: tuple[int, ...]
    gids: tuple[int, ...]
    capabilities: int
    seccomp: int
    no_new_privs: int


def runtime_members(group: Path, *, proc: Path = Path("/proc"),
                    cgroups: Path = Path("/sys/fs/cgroup"),
                    job_pid_namespace: bool = False) -> list[RuntimeIdentity]:
    expected = f"0::/{group.relative_to(cgroups)}"
    members = []
    for pid in (group / "cgroup.procs").read_text().split():
        # Inside the verified job namespace, 0 represents an ancestor PID and
        # 1 is the RootlessKit init. Neither can be the Sentry or gofer.
        if job_pid_namespace and pid in {"0", "1"}:
            continue
        if not pid.isascii() or not pid.isdecimal() or int(pid) <= 1:
            raise ValueError("Invalid PID in job cgroup")
        process = proc / pid
        try:
            if (process / "cgroup").read_text().strip() != expected:
                continue
            fields = dict(line.split(":", 1) for line in (process / "status").read_text().splitlines() if ":" in line)
            name = fields["Name"].strip()
            if name == "gvisor_sentry":
                role = "sentry"
            elif name in {"gvisor_gofer", "runsc-gofer"}:
                role = "gofer"
            else:
                args = (process / "cmdline").read_bytes().split(b"\0")
                # The pinned Sentry can re-exec through /proc/self/exe and
                # retain that temporary comm while waiting for start.
                if name == "exe" and args[0] == b"runsc-sandbox" and b"boot" in args[1:]:
                    role = "sentry"
                elif b"gofer" in args[1:]:
                    role = "gofer"
                else:
                    continue
            uids, gids = (tuple(map(int, fields[key].split())) for key in ("Uid", "Gid"))
            if len(uids) != 4 or len(gids) != 4:
                raise ValueError("Invalid credentials in process status")
            if (process / "cgroup").read_text().strip() != expected:
                continue
        except FileNotFoundError:
            continue
        members.append(RuntimeIdentity(role, int(pid), uids, gids, int(fields["CapEff"], 16),
                                       int(fields["Seccomp"]), int(fields["NoNewPrivs"])))
    return members


def _adopt_detached_sentry() -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    zero = ctypes.c_ulong(0)
    if libc.prctl(_PR_SET_CHILD_SUBREAPER, ctypes.c_ulong(1), zero, zero, zero) != 0:
        errno = ctypes.get_errno()
        raise OSError(errno, os.strerror(errno))


def _sentry_pid(pidfile: Path, group: Path) -> int:
    try:
        contents = pidfile.read_text().strip()
    except FileNotFoundError:
        raise RuntimeError("No Sentry verified before start") from None
    if not contents.isdecimal() or int(contents) <= 1:
        raise RuntimeError("No Sentry verified before start")
    proc = (Path("/proc") / contents / "cgroup").read_text().strip()
    relative = group.relative_to("/sys/fs/cgroup")
    if proc != f"0::/{relative}":
        raise RuntimeError("Sentry is outside the job cgroup")
    return int(contents)


def _check_limits(group: Path, limits: dict[str, str]) -> None:
    for controller, expected in limits.items():
        if (group / controller).read_text().strip() != expected:
            raise RuntimeError(f"Sentry hard limit changed: {controller}")


def wait_for_sentry(pid: int, seconds: float, check_cancelled: Callable[[], None]) -> int:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        check_cancelled()
        finished_pid, status = os.waitpid(pid, os.WNOHANG)
        if finished_pid == pid:
            return os.waitstatus_to_exitcode(status)
        time.sleep(0.02)
    raise GuestDeadline("Sentry exit deadline expired")


def create_checked(runtime: list[str], bundle: Path, group: Path, name: str, seconds: float) -> int:
    pidfile = bundle / "sentry.pid"
    # A separate runsc wait can miss the status of a short-lived guest.
    # The pinned runtime's boot process exits with the workload.
    _adopt_detached_sentry()
    subprocess.run([*runtime, "create", "--bundle", str(bundle), "--pid-file", str(pidfile), name],
                   stdin=subprocess.DEVNULL, check=True, timeout=seconds)
    pid = _sentry_pid(pidfile, group)
    try:
        exited, _ = os.waitpid(pid, os.WNOHANG)
    except ChildProcessError:
        raise RuntimeError("Launcher did not adopt the verified Sentry") from None
    if exited != 0:
        raise RuntimeError("Sentry exited before start")
    return pid


def start_checked(runtime: list[str], name: str, pid: int, deadline: float) -> int:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise GuestDeadline("Sentry start deadline expired")
    try:
        subprocess.run([*runtime, "start", name], stdin=subprocess.DEVNULL, check=True, timeout=remaining)
    except subprocess.TimeoutExpired as exc:
        raise GuestDeadline("Sentry start deadline expired") from exc
    return wait_for_sentry(pid, deadline - time.monotonic(), lambda: None)


def verify_unit(group_path: str, *, limits: dict[str, str]) -> Path:
    if Path("/proc/self/cgroup").read_text().strip() != f"0::{group_path}/launcher":
        raise RuntimeError("Start the runner in its delegated systemd unit")
    unit = Path(f"/sys/fs/cgroup{group_path}")
    if unit.stat().st_uid != os.geteuid():
        raise RuntimeError("Runner does not own its delegated cgroup")
    launcher = unit / "launcher"
    if ((unit / "cgroup.procs").read_text().split()
            or (launcher / "cgroup.procs").read_text().split() != [str(os.getpid())]
            or any(entry.is_dir() for entry in launcher.iterdir())):
        raise RuntimeError("Unexpected process or cgroup outside managed runs")
    for controller, expected in limits.items():
        setting = unit / controller
        if setting.read_text().strip() != expected or os.access(setting, os.W_OK):
            raise RuntimeError(f"Runner hard limit is missing or writable: {controller}")
    return unit
