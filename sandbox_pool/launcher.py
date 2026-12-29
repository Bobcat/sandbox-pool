"""Systemd entry point and the trusted child that attaches to a job cgroup."""

import asyncio
import math
import os
from pathlib import Path
import pwd
import socket
import sys
import time

from . import execution, ipc, recovery, socket_access, storage
from .profiles import PROFILES
from .sandbox import bundle, gvisor_lifecycle, nested_runtime
from .server import Pool


ACCOUNT = "sandbox-pool"
STATE = Path("/var/lib/sandbox-pool")
RUNTIME = Path("/run/sandbox-pool")
UNIT_PATH = "/system.slice/sandbox-pool.service"
UNIT = Path(f"/sys/fs/cgroup{UNIT_PATH}")
UNIT_LIMITS = {
    "memory.max": "3221225472", "memory.swap.max": "0", "pids.max": "128", "cpu.max": "225000 100000",
}


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _same_cgroup(path: Path) -> bool:
    return Path("/proc/self/cgroup").read_text().strip() == f"0::/{path.relative_to('/sys/fs/cgroup')}"


def _record_phase(work: Path, phase: nested_runtime.SetupPhase) -> None:
    temp = work / "setup-phase.next"
    with temp.open("xb") as marker:
        marker.write(phase.value.encode("ascii"))
    temp.replace(work / "setup-phase")


def _child(mode: str, run_id: str, profile: str, deadline_arg: str, assets: Path) -> None:
    deadline = float(deadline_arg)
    _require(ipc.valid_run_id(run_id) and profile in PROFILES
             and math.isfinite(deadline) and 0 < deadline <= time.monotonic() + execution.RUN_SECONDS,
             "Invalid job supervisor arguments")
    runner = pwd.getpwnam(ACCOUNT)
    work = storage.RUNS / run_id
    group = UNIT / f"run-{run_id}"
    recovery.require_private_directory(work)
    gvisor_lifecycle._check_limits(group, PROFILES[profile].limits)
    if mode == "attach":
        _require(os.geteuid() == runner.pw_uid != 0 and _same_cgroup(UNIT / "launcher"),
                 "Unexpected launcher child account or cgroup")
        _record_phase(work, nested_runtime.SetupPhase.ATTACH_CGROUP)
        (group / "cgroup.procs").write_text("0\n")
        _require(_same_cgroup(group), "Launcher child did not enter the job cgroup")
        _record_phase(work, nested_runtime.SetupPhase.START_ROOTLESSKIT)
        argv = ["/usr/bin/rootlesskit", f"--state-dir={work / 'namespace'}", "--pidns", "--",
                *execution.PYTHON, str(assets / "launcher.pyz"), "guest", run_id, profile, deadline_arg]
        if profile in ("bash", "bash_python"):
            # Leave space for pipelines within the job PID limit, including RootlessKit and gVisor.
            os.environ["GOMAXPROCS"] = "1"
        os.execv(argv[0], argv)

    _require(os.geteuid() == os.getegid() == 0 and _same_cgroup(group),
             "Expected the rootless job namespace and its job cgroup")
    _record_phase(work, nested_runtime.SetupPhase.VERIFY_OUTER_NAMESPACE)
    app = pwd.getpwuid(int(os.environ["SANDBOX_POOL_APP_UID"]))
    nested_runtime.verify_outer_map("uid", runner.pw_name, runner.pw_uid, {app.pw_uid})
    nested_runtime.verify_outer_map("gid", runner.pw_name, runner.pw_gid, {app.pw_gid})

    def check_cancelled() -> None:
        _require(not (work / "cancelled").exists(), "Job cancelled")

    try:
        code = nested_runtime.run(
            assets, group, run_id, work, profile, deadline,
            os.environ["SANDBOX_POOL_LAUNCHER_MOUNT_NS"], os.environ["SANDBOX_POOL_LAUNCHER_PID_NS"],
            (STATE, STATE / "pending", storage.RUNS, work), check_cancelled, lambda phase: _record_phase(work, phase),
        )
    except gvisor_lifecycle.GuestDeadline:
        (work / "deadline").touch(exist_ok=False)
        raise SystemExit(1) from None
    with (work / "outcome").open("x", encoding="ascii") as outcome:
        outcome.write(str(code))


async def _serve(assets: Path, app_uid: int) -> None:
    def execute(job: ipc.Job, cancelled) -> dict:
        return execution.execute(assets, UNIT, job, app_uid, cancelled)

    def settle(job: ipc.Job) -> None:
        recovery.settle_run(STATE, UNIT, job.run_id, seconds=execution.CGROUP_CLEANUP_SECONDS)

    pool = Pool(STATE, app_uid, execute, settle)
    with socket_access.listen(RUNTIME, app_uid) as listener:
        await pool.serve(listener)


def main() -> None:
    _require(sys.flags.isolated, "Start the launcher with python3 -I")
    assets = Path(sys.argv[0]).parent
    _require(assets.is_absolute() and Path(sys.argv[0]).name == "launcher.pyz", "Expected the installed launcher")
    if len(sys.argv) == 5 and sys.argv[1] in {"attach", "guest"}:
        try:
            _child(*sys.argv[1:], assets)
        except Exception:
            raise SystemExit(1) from None
        return
    _require(not sys.argv[1:], "Unexpected launcher arguments")

    runner = pwd.getpwnam(ACCOUNT)
    app_uid = int(os.environ["SANDBOX_POOL_APP_UID"])
    pwd.getpwuid(app_uid)
    _require(os.geteuid() == runner.pw_uid and os.getegid() == runner.pw_gid
             and set(os.getgroups()) <= {runner.pw_gid} and len({0, runner.pw_uid, app_uid}) == 3
             and os.environ.get("STATE_DIRECTORY") == str(STATE) and os.environ.get("RUNTIME_DIRECTORY") == str(RUNTIME),
             "Launcher requires its delegated systemd service and separate accounts")
    gvisor_lifecycle.verify_unit(UNIT_PATH, limits=UNIT_LIMITS)
    bundle.verify_assets(assets)
    bundle.verify_profile_assets(assets)
    _require(os.readlink("/proc/self/ns/net") != (assets / "host-net.txt").read_text().strip()
             and {name for _, name in socket.if_nameindex()} == {"lo"}, "Launcher requires a private network namespace")
    os.umask(0o077)
    with recovery.locked_state(STATE):
        storage.verify(storage.RUNS.parent)
        recovery.recover(STATE, UNIT)
        (UNIT / "cgroup.subtree_control").write_text("+cpu +memory +pids\n")
        _require({"cpu", "memory", "pids"} <= set((UNIT / "cgroup.subtree_control").read_text().split()),
                 "Cannot enable job cgroup controllers")
        asyncio.run(_serve(assets, app_uid))
