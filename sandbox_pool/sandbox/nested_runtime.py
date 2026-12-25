"""Run each profile under subordinate IDs outside the supervisor and other profile."""

import ctypes
import errno
import os
from pathlib import Path
import select
import signal
import socket
import stat
import struct
import time
from collections.abc import Callable
from enum import StrEnum

from .. import files
from ..profiles import PROFILES
from . import bundle, collector, gvisor_lifecycle


_SUBORDINATE_COUNT = 65536
_SLOT_ID_COUNT = _SUBORDINATE_COUNT // 2
_NOBODY = 65534
_PHASE_SECONDS = 5
_STAGED_ROOT, _SCRATCH = Path("/tmp"), Path("/job")
_RUNTIME_TMP_BYTES = 2 * 1024 * 1024
_MS_RDONLY, _MS_NOSUID, _MS_NODEV, _MS_NOEXEC, _MS_REMOUNT = 1, 2, 4, 8, 32
_MS_REC, _MS_PRIVATE = 1 << 14, 1 << 18
_MS_BIND = 1 << 12
_CLONE_NEWNS, _MNT_DETACH, _PIVOT_ROOT_X86_64 = 0x00020000, 2, 155
_CLONE_NEWIPC, _CLONE_NEWUSER, _CLONE_NEWNET = 0x08000000, 0x10000000, 0x40000000
_NOEXEC = _MS_NOSUID | _MS_NODEV | _MS_NOEXEC
_SEALED = _MS_RDONLY | _NOEXEC
_NOEXEC_STAT = os.ST_NOSUID | os.ST_NODEV | os.ST_NOEXEC
_SEALED_STAT = os.ST_RDONLY | _NOEXEC_STAT
_DEVICES = {"null": 3, "zero": 5, "random": 8, "urandom": 9}
_PID = struct.Struct("!I")
_OUTCOME = struct.Struct("!Bi")
_COMPLETED, _TIMED_OUT = 1, 2


class _RuntimeNotReady(RuntimeError):
    pass


class SetupPhase(StrEnum):
    ATTACH_CGROUP = "attach_cgroup"
    START_ROOTLESSKIT = "start_rootlesskit"
    VERIFY_OUTER_NAMESPACE = "verify_outer_namespace"
    STAGE_ROOT = "stage_root"
    CREATE_NESTED_NAMESPACE = "create_nested_namespace"
    MAP_NESTED_IDS = "map_nested_ids"
    CREATE_GVISOR = "create_gvisor"
    VERIFY_GVISOR = "verify_gvisor"
    RUN_GUEST = "run_guest"
    COLLECT = "collect"


def verify_outer_map(kind: str, account_name: str, account_id: int, protected_ids: set[int]) -> None:
    rows = [tuple(map(int, row.split())) for row in Path(f"/proc/self/{kind}_map").read_text().splitlines()]
    own, others = [], []
    for line in Path(f"/etc/sub{kind}").read_text().splitlines():
        owner, start, count = line.split(":")
        ranges = own if owner in {account_name, str(account_id)} else others
        ranges.append((int(start), int(start) + int(count)))
    if account_id > 0 and len(rows) == 2 and rows[0] == (0, account_id, 1) and len(rows[1]) == 3:
        inner, host, count = rows[1]
        if (inner == 1 and count == _SUBORDINATE_COUNT and host > 0
                and any(start <= host and host + count <= end for start, end in own)
                and not any(start < host + count and host < end for start, end in others)
                and not any(host <= value < host + count for value in protected_ids | {account_id})):
            database = "/etc/passwd" if kind == "uid" else "/etc/group"
            local_ids = (int(line.split(":")[2]) for line in Path(database).read_text().splitlines() if line)
            if not any(host <= value < host + count for value in local_ids):
                return
    raise RuntimeError("Unexpected rootless UID or GID mapping")


def _checked(result: int, operation: str) -> None:
    if result != 0:
        error = ctypes.get_errno()
        raise OSError(error, f"{operation}: {os.strerror(error)}")


def _bind(libc, source: Path, destination: Path, flags: int) -> None:
    _checked(libc.mount(os.fsencode(source), os.fsencode(destination), None, ctypes.c_ulong(_MS_BIND), None),
             f"bind {destination.name}")
    _checked(libc.mount(None, os.fsencode(destination), None,
                        ctypes.c_ulong(_MS_BIND | _MS_REMOUNT | flags), None),
             f"seal {destination.name} bind")


def _mount_input(libc, source: Path, destination: Path) -> None:
    info = source.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o444):
        raise RuntimeError(f"Invalid staged input: {destination.name}")
    destination.touch()
    _bind(libc, source, destination, _SEALED)
    if os.statvfs(destination).f_flag & _SEALED_STAT != _SEALED_STAT:
        raise RuntimeError(f"Staged input is not read-only and noexec: {destination.name}")


def _stage(assets: Path, root: Path, work: Path, profile_name: str,
           launcher_mount: str, launcher_pid_ns: str, owner: int, chat_size: int) -> tuple[int, int]:
    profile = PROFILES[profile_name]
    if not launcher_mount or os.readlink("/proc/self/ns/mnt") == launcher_mount or os.geteuid() != 0:
        raise RuntimeError("Staging requires the separate RootlessKit mount namespace")
    if not launcher_pid_ns or os.readlink("/proc/self/ns/pid") == launcher_pid_ns:
        raise RuntimeError("Staging requires the separate RootlessKit PID namespace")
    libc = ctypes.CDLL(None, use_errno=True)
    _checked(libc.mount(None, b"/", None, ctypes.c_ulong(_MS_REC | _MS_PRIVATE), None), "make mounts private")
    # A new PID namespace alone still sees ancestor processes through inherited procfs.
    _checked(libc.mount(b"proc", b"/proc", b"proc", ctypes.c_ulong(_NOEXEC), None), "mount private procfs")
    if os.readlink("/proc/self") != str(os.getpid()):
        raise RuntimeError("procfs does not show job-local PIDs")
    _checked(libc.mount(b"tmpfs", os.fsencode(root), b"tmpfs", ctypes.c_ulong(_NOEXEC),
                        b"size=2m,mode=0755"), "mount empty runtime root")
    for path in ("proc", "dev", "dev/shm", "dev/mqueue", "run", "job", "tmp", ".old"):
        directory = root / path
        directory.mkdir()
        directory.chmod(0o755)
    _bind(libc, Path("/proc"), root / "proc", _NOEXEC)
    # runsc needs writable task UID/GID maps and reads /proc/meminfo. Keep
    # global sysctls read-only without removing those job-local operations.
    _bind(libc, Path("/proc/sys"), root / "proc/sys", _SEALED)
    for name, minor in _DEVICES.items():
        device = Path("/dev") / name
        info = device.lstat()
        if not stat.S_ISCHR(info.st_mode) or info.st_rdev != os.makedev(1, minor):
            raise RuntimeError(f"Unexpected runtime device: {name}")
        target = root / "dev" / name
        target.touch()
        _bind(libc, device, target, _MS_NOSUID | _MS_NOEXEC)
    for name in bundle.RUNTIME_HASHES:
        target = root / "runtime" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.parent.chmod(0o755)
        target.touch()
        _bind(libc, assets / "runtime" / name, target, _MS_RDONLY | _MS_NOSUID | _MS_NODEV)
    _checked(libc.mount(b"tmpfs", os.fsencode(root / "tmp"), b"tmpfs", ctypes.c_ulong(_NOEXEC),
                        f"size={_RUNTIME_TMP_BYTES},mode=1777".encode()), "mount private runtime temporary files")
    scratch = root / "job"
    _checked(libc.mount(b"tmpfs", os.fsencode(scratch), b"tmpfs", ctypes.c_ulong(_NOEXEC),
                        f"size=48m,mode=0700,uid={owner},gid={owner}".encode()), "mount private job scratch")
    guest = owner + _SLOT_ID_COUNT - 1
    # A full tree can also consume one partially filled page per file.
    capacity = files.MAX_BYTES + files.MAX_ENTRIES * os.sysconf("SC_PAGE_SIZE")
    for name in ("input", "output"):
        mount = scratch / name
        mount.mkdir()
        options = f"size={capacity},nr_inodes=1024,mode=0755,uid={guest},gid={guest}".encode()
        _checked(libc.mount(b"tmpfs", os.fsencode(mount), b"tmpfs", ctypes.c_ulong(_NOEXEC),
                            options), f"mount {name} tree")
        fs = os.statvfs(mount)
        if fs.f_blocks * fs.f_frsize != capacity or fs.f_flag & _NOEXEC_STAT != _NOEXEC_STAT:
            raise RuntimeError("Invalid tree mount")
    usage = files.populate(work / "snapshot", scratch, guest)
    _checked(libc.mount(None, os.fsencode(scratch / "input"), None, ctypes.c_ulong(_MS_REMOUNT | _SEALED),
                        None), "seal input tree")
    image = scratch / "rootfs"
    image.mkdir(mode=0o755)
    image_size = f"size={profile.image_mib}m,mode=0755".encode()
    _checked(libc.mount(b"tmpfs", os.fsencode(image), b"tmpfs", ctypes.c_ulong(_MS_NOSUID | _MS_NODEV),
                        image_size), "mount pinned profile image")
    bundle.stage_bundle(assets, scratch, profile_name)
    _mount_input(libc, work / "program", image / profile.program_name)
    if chat_size:
        _mount_input(libc, work / "chat.json", image / "chat.json")
    (scratch / "config.json").chmod(0o444)
    _checked(libc.mount(None, os.fsencode(image), None, ctypes.c_ulong(_MS_REMOUNT | _MS_RDONLY | _MS_NOSUID | _MS_NODEV),
                        None), "seal fixed image read-only")
    return usage


def _enter_root(libc, root: Path, channel_fd: int) -> None:
    if os.uname().machine != "x86_64":
        raise RuntimeError("The pinned runtime root requires Linux x86_64")
    # Keep only the job's streams and the handshake with the supervisor.
    for fd in map(int, os.listdir("/proc/self/fd")):
        if fd > 2 and fd != channel_fd:
            try:
                os.close(fd)
            except OSError as error:
                if error.errno != errno.EBADF:  # listdir's own already closed FD
                    raise
    expected_root = root.stat().st_dev
    _checked(libc.unshare(_CLONE_NEWNS), "separate runtime worker mounts")
    os.chdir(root)
    _checked(libc.syscall(ctypes.c_long(_PIVOT_ROOT_X86_64), b".", b".old"), "enter the minimal runtime root")
    os.chdir("/")
    _checked(libc.umount2(b"/.old", _MNT_DETACH), "detach inherited filesystem")
    Path("/.old").rmdir()
    _checked(libc.mount(None, b"/", None, ctypes.c_ulong(_MS_REMOUNT | _SEALED), None),
             "seal minimal runtime root")
    if (Path("/").stat().st_dev != expected_root
            or any(os.statvfs(path).f_flag & _SEALED_STAT != _SEALED_STAT for path in ("/", "/proc/sys"))
            or os.readlink("/proc/self") != str(os.getpid())):
        raise RuntimeError("Minimal runtime root or its private procfs could not be verified")


def _receive(channel: socket.socket, size: int, check_cancelled: Callable[[], None],
             *, deadline: float | None = None) -> bytes:
    if deadline is None:
        deadline = time.monotonic() + _PHASE_SECONDS
    result = bytearray()
    while time.monotonic() < deadline:
        check_cancelled()
        if select.select([channel], [], [], 0.05)[0]:
            part = channel.recv(size - len(result))
            if not part:
                raise RuntimeError("Nested runtime closed before its next verified phase")
            result.extend(part)
            if len(result) == size:
                return bytes(result)
    raise RuntimeError("Nested runtime setup timed out")


def _expect(channel: socket.socket, token: bytes, check_cancelled: Callable[[], None]) -> None:
    if _receive(channel, 1, check_cancelled) != token:
        raise RuntimeError("Unexpected message from the nested runtime")


def verify_runtime_members(group: Path, sentry_pid: int, owner: int, *, executable: Path) -> None:
    members = gvisor_lifecycle.runtime_members(group, job_pid_namespace=True)
    sentry_owner = owner + _SLOT_ID_COUNT - 1
    expected = {"gofer": (owner,) * 4, "sentry": (sentry_owner,) * 4}
    if any(entry.uids != expected[entry.role] or entry.gids != expected[entry.role] for entry in members):
        raise RuntimeError("Sentry and gofer did not acquire the subordinate credentials")
    if not (any(entry.role == "sentry" and entry.pid == sentry_pid for entry in members)
            and any(entry.role == "gofer" for entry in members)):
        raise _RuntimeNotReady("Sentry and gofer did not acquire the subordinate credentials")
    if not (Path("/proc") / str(sentry_pid) / "exe").samefile(executable):
        raise RuntimeError("The reported Sentry PID is not running the pinned executable")


def _wait_for_runtime_members(group: Path, sentry_pid: int, owner: int,
                              check_cancelled: Callable[[], None], *, executable: Path) -> None:
    # create can return while the pinned Sentry is still becoming visible
    # in procfs. Wait for identities, without starting the guest or retrying
    # an observation that found wrong credentials.
    deadline = time.monotonic() + 1
    while True:
        try:
            verify_runtime_members(group, sentry_pid, owner, executable=executable)
            return
        except _RuntimeNotReady:
            check_cancelled()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(.025, remaining))


def _verify_inputs(image: Path, profile_name: str, chat_size: int) -> None:
    program = image / PROFILES[profile_name].program_name
    if os.statvfs(program).f_flag & _SEALED_STAT != _SEALED_STAT:
        raise RuntimeError("Guest program is not sealed")
    chat = image / "chat.json"
    if chat_size:
        if chat.stat().st_size != chat_size or os.statvfs(chat).f_flag & _SEALED_STAT != _SEALED_STAT:
            raise RuntimeError("Invalid chat mount")
    elif os.path.lexists(chat):
        raise RuntimeError("Unexpected chat mount")


def _worker(channel: socket.socket, root: Path, group: Path, run_id: str,
            protected: tuple[Path, ...], profile_name: str, deadline: float, chat_size: int) -> None:
    outer_ipc = os.readlink("/proc/self/ns/ipc")
    supervisor_pid = os.getppid()
    libc = ctypes.CDLL(None, use_errno=True)
    _enter_root(libc, root, channel.fileno())
    _checked(libc.unshare(_CLONE_NEWUSER | _CLONE_NEWNET | _CLONE_NEWIPC),
             "create nested user, network and IPC namespaces")
    channel.sendall(b"N")
    _expect(channel, b"M", lambda: None)
    os.setgroups([])
    os.setresgid(0, 0, 0)
    os.setresuid(0, 0, 0)
    temp = os.statvfs("/tmp")
    if (temp.f_flag & _SEALED_STAT != _NOEXEC_STAT
            or temp.f_frsize * temp.f_blocks != _RUNTIME_TMP_BYTES):
        raise RuntimeError("Runtime /tmp is not writable, bounded and noexec")
    if (os.geteuid() != 0 or os.getegid() != 0 or os.getgroups()
            or {name for _, name in socket.if_nameindex()} != {"lo"}
            or os.statvfs(_SCRATCH).f_flag & _NOEXEC_STAT != _NOEXEC_STAT
            or not os.statvfs(_SCRATCH / "rootfs").f_flag & os.ST_RDONLY
            or any(path.exists() for path in protected)):
        raise RuntimeError("Nested runtime is not isolated from supervisor files and cgroups")
    if os.readlink("/proc/self/ns/ipc") == outer_ipc:
        raise RuntimeError("Nested runtime does not have private IPC")
    for pid in {1, supervisor_pid}:
        try:
            os.readlink(f"/proc/{pid}/root")
        except PermissionError:
            continue
        raise RuntimeError("Nested runtime can resolve a supervisor root")
    if (os.statvfs(_SCRATCH / "input").f_flag & _SEALED_STAT != _SEALED_STAT
            or os.statvfs(_SCRATCH / "output").f_flag & _SEALED_STAT != _NOEXEC_STAT):
        raise RuntimeError("Unexpected sandbox file permissions")
    _verify_inputs(_SCRATCH / "rootfs", profile_name, chat_size)
    # Keep gVisor thread counts within the configured CPU and PID limits.
    os.sched_setaffinity(0, set(sorted(os.sched_getaffinity(0))[:2]))
    runtime = bundle.runtime_command(Path("/"), _SCRATCH)
    sentry = gvisor_lifecycle.create_checked(runtime, _SCRATCH, group, run_id, _PHASE_SECONDS)
    channel.sendall(_PID.pack(sentry))
    _expect(channel, b"S", lambda: None)
    try:
        code = gvisor_lifecycle.start_checked(runtime, run_id, sentry, deadline)
    except gvisor_lifecycle.GuestDeadline:
        channel.sendall(_OUTCOME.pack(_TIMED_OUT, 0))
    else:
        channel.sendall(_OUTCOME.pack(_COMPLETED, code))


def run(assets: Path, group: Path, run_id: str, work: Path, profile_name: str, deadline: float,
        launcher_mount: str, launcher_pid_ns: str, protected: tuple[Path, ...],
        check_cancelled: Callable[[], None], report_phase: Callable[[SetupPhase], None]) -> int:
    """Stage the bundle, verify its Sentry and return the actual guest exit status."""
    owner = 1
    limits = PROFILES[profile_name].limits
    report_phase(SetupPhase.STAGE_ROOT)
    chat_size = int(os.environ["SANDBOX_POOL_CHAT_SIZE"])
    usage = _stage(assets, _STAGED_ROOT, work, profile_name, launcher_mount, launcher_pid_ns, owner, chat_size)
    check_cancelled()
    protected = (*protected, group / "cgroup.procs", group.parent / "launcher" / "cgroup.procs",
                 *(group / control for control in limits))
    supervisor, worker = socket.socketpair()
    with supervisor, worker:
        report_phase(SetupPhase.CREATE_NESTED_NAMESPACE)
        pid = os.fork()
        if pid == 0:
            supervisor.close()
            try:
                _worker(worker, _STAGED_ROOT, group, run_id, protected, profile_name, deadline, chat_size)
            except BaseException:
                os._exit(1)
            os._exit(0)
        worker.close()
        reaped = False
        try:
            _expect(supervisor, b"N", check_cancelled)
            report_phase(SetupPhase.MAP_NESTED_IDS)
            child = Path("/proc") / str(pid)
            mapping = f"0 {owner} {_SLOT_ID_COUNT - 1}\n{_NOBODY} {owner + _SLOT_ID_COUNT - 1} 1\n"
            for kind in ("uid", "gid"):
                (child / f"{kind}_map").write_text(mapping)
            report_phase(SetupPhase.CREATE_GVISOR)
            supervisor.sendall(b"M")
            sentry_pid, = _PID.unpack(_receive(supervisor, _PID.size, check_cancelled))
            report_phase(SetupPhase.VERIFY_GVISOR)
            _wait_for_runtime_members(group, sentry_pid, owner, check_cancelled,
                                      executable=assets / "runtime/gvisor-bin/gvisor_sentry")
            gvisor_lifecycle._check_limits(group, limits)
            check_cancelled()
            if time.monotonic() >= deadline:
                raise gvisor_lifecycle.GuestDeadline("Guest deadline expired before start")
            report_phase(SetupPhase.RUN_GUEST)
            supervisor.sendall(b"S")
            kind, code = _OUTCOME.unpack(_receive(supervisor, _OUTCOME.size, check_cancelled,
                                                  deadline=deadline + 0.1))
            _, status = os.waitpid(pid, 0)
            reaped = True
            if os.waitstatus_to_exitcode(status) != 0:
                raise RuntimeError("Nested runtime did not complete successfully")
            if kind == _TIMED_OUT:
                raise gvisor_lifecycle.GuestDeadline("Guest deadline expired")
            if kind != _COMPLETED:
                raise RuntimeError("Unexpected guest outcome")
            if 0 <= code <= 255:
                report_phase(SetupPhase.COLLECT)
                check_cancelled()
                # Only RootlessKit's parent (hidden as 0), init and this supervisor may remain.
                supervisors = {"0", "1", str(os.getpid())}
                while set((group / "cgroup.procs").read_text().split()) - supervisors:
                    check_cancelled()
                    if time.monotonic() >= deadline:
                        raise gvisor_lifecycle.GuestDeadline("Guest teardown timed out")
                    time.sleep(.01)
                output = _STAGED_ROOT / "job/output"
                libc = ctypes.CDLL(None, use_errno=True)
                _checked(libc.mount(None, os.fsencode(output), None,
                                    ctypes.c_ulong(_MS_REMOUNT | _SEALED), None), "seal output tree")
                if os.statvfs(output).f_flag & _SEALED_STAT != _SEALED_STAT:
                    raise RuntimeError("Output tree is not sealed")
                collector.collect(output, work, owner + _SLOT_ID_COUNT - 1, usage)
            return code
        finally:
            if not reaped:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                os.waitpid(pid, 0)
