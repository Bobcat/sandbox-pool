"""Bound execution and capture the outcome of the trusted job supervisor."""

import os
from collections.abc import Callable
from pathlib import Path
import select
import subprocess
import threading
import time

from .ipc import Job
from .profiles import PROFILES, csv, mp3


STDOUT_BYTES = 16 * 1024
STDERR_BYTES = 4 * 1024
OUTPUT_BYTES = 64 * 1024
RUN_SECONDS = 13
CGROUP_CLEANUP_SECONDS = 10
CLEANUP_SECONDS = CGROUP_CLEANUP_SECONDS + 1
DELIVERY_SECONDS = 1
MIN_RUN_SECONDS = 1
GAP = b"\n[... stderr shortened ...]\n"
PYTHON = ("/usr/bin/python3", "-I", "-B")


def _normalize(raw: bytes) -> bytes:
    text = raw.decode("utf-8", errors="replace")
    return "".join(char if char.isprintable() or char in "\t\r\n" else ascii(char)[1:-1]
                   for char in text).encode("utf-8")


def _preview(raw: bytes, limit: int, *, keep_tail: bool = False) -> tuple[str, bool]:
    normalized = _normalize(raw)
    if len(normalized) <= limit:
        return normalized.decode("utf-8"), False
    if keep_tail:
        first = (limit - len(GAP)) // 2
        last = limit - len(GAP) - first
        head = normalized[:first].decode("utf-8", errors="ignore")
        tail = normalized[-last:].decode("utf-8", errors="ignore")
        return head + GAP.decode("ascii") + tail, True
    return normalized[:limit].decode("utf-8", errors="ignore"), True


def result_for(profile: str, streams: tuple[bytes, bytes], code: int | None,
               stop: str | None, overflow_stream: int | None = None) -> dict:
    if stop in {"runtime_failed", "killed", "memory_limit"}:
        # Host failures can leave runtime diagnostics in the guest pipes.
        return {"status": "failed", "reason": stop}
    stdout, stderr = streams
    if not stdout.startswith(b"ready\n"):
        return {"status": "failed", "reason": stop or "runtime_failed"}
    stdout = stdout.removeprefix(b"ready\n")
    if profile in {"csv", "mp3"}:
        if stop is not None or code is None:
            return {"status": "failed", "reason": stop or "runtime_failed"}
        parser = csv.outcome if profile == "csv" else mp3.outcome
        return parser(stdout, code) or {"status": "failed", "reason": "invalid_output"}

    output, output_cut = _preview(stdout, STDOUT_BYTES)
    errors, errors_cut = _preview(stderr, STDERR_BYTES, keep_tail=True)
    return {
        "status": "stopped" if stop else "exited",
        "exit_code": code,
        "stdout": output,
        "stderr": errors,
        "stdout_truncated": output_cut or (stop == "output_limit" and overflow_stream == 0),
        "stderr_truncated": errors_cut or (stop == "output_limit" and overflow_stream == 1),
        "stop_reason": stop,
    }


def _watch(process: subprocess.Popen, deadline: float, cancelled: threading.Event, on_ready: Callable[[], None]
           ) -> tuple[tuple[bytes, bytes], str | None, int | None]:
    assert process.stdout is not None and process.stderr is not None
    streams = (bytearray(), bytearray())
    fds = {process.stdout.fileno(): 0, process.stderr.fileno(): 1}
    guest_ready = False
    while True:
        stop = None
        if cancelled.is_set():
            stop = "cancelled"
        elif time.monotonic() >= deadline:
            stop = "deadline"
        if stop:
            return (bytes(streams[0]), bytes(streams[1])), stop, None
        exited = process.poll() is not None
        ready, _, _ = select.select(list(fds), [], [], 0 if exited else 0.02)
        if exited and not ready:
            return (bytes(streams[0]), bytes(streams[1])), None, None
        for fd in ready:
            remaining = OUTPUT_BYTES - len(streams[0]) - len(streams[1])
            chunk = os.read(fd, min(4096, remaining + 1))
            index = fds[fd]
            if not chunk:
                del fds[fd]
                continue
            streams[index].extend(chunk[:remaining])
            # The fixed guest probe emits this before it runs the workload.
            if not guest_ready and streams[0].startswith(b"ready\n"):
                guest_ready = True
                on_ready()
            if len(chunk) > remaining:
                return (bytes(streams[0]), bytes(streams[1])), "output_limit", index


def _outcome(work: Path, group: Path, returncode: int) -> tuple[int | None, str | None]:
    events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
    if int(events["oom_kill"]) > 0:
        return None, "memory_limit"
    if returncode == 0:
        with (work / "outcome").open("rb") as result:
            code = int(result.read(12))
        if not -127 <= code <= 255:
            raise RuntimeError("Invalid trusted runtime exit code")
        if code < 0:
            return None, "killed"
        return code, None
    if returncode < 0:
        return None, "killed"
    if (work / "deadline").is_file():
        return None, "deadline"
    return None, "runtime_failed"


def execute(assets: Path, state: Path, unit: Path, job: Job, app_uid: int,
            cancelled: threading.Event) -> dict:
    work = state / "runs" / job.run_id
    deadline = min(time.monotonic() + RUN_SECONDS, job.deadline - CLEANUP_SECONDS - DELIVERY_SECONDS)
    if deadline - time.monotonic() < MIN_RUN_SECONDS:
        return {"status": "not_admitted", "reason": "expired"}
    if cancelled.is_set():
        return {"status": "not_admitted", "reason": "cancelled"}
    if job.program is not None:
        program = work / "program"
        program.write_bytes(job.program)
        program.chmod(0o444)
    group = unit / f"run-{job.run_id}"
    group.mkdir()
    for controller, value in PROFILES[job.profile].limits.items():
        (group / controller).write_text(value + "\n")

    command = [*PYTHON, str(assets / "launcher.pyz"), "attach", job.run_id, job.profile, str(deadline)]
    env = {"PATH": "/usr/bin:/bin", "LC_ALL": "C", "SANDBOX_POOL_APP_UID": str(app_uid),
           "SANDBOX_POOL_LAUNCHER_MOUNT_NS": os.readlink("/proc/self/ns/mnt"),
           "SANDBOX_POOL_LAUNCHER_PID_NS": os.readlink("/proc/self/ns/pid")}
    process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, env=env)
    try:
        streams, stop, overflow = _watch(process, deadline, cancelled, (work / "guest-ready").touch)
        code = None
        if stop is None:
            assert process.returncode is not None
            code, stop = _outcome(work, group, process.returncode)
        return result_for(job.profile, streams, code, stop, overflow)
    finally:
        if process.poll() is None:
            (work / "cancelled").touch()
            process.kill()
        try:
            process.wait(timeout=1)
        finally:
            assert process.stdout is not None and process.stderr is not None
            process.stdout.close()
            process.stderr.close()
