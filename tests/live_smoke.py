"""Run fixed workloads through the installed pool during the dc2 cutover."""

import argparse
import asyncio
from contextlib import asynccontextmanager, suppress
from pathlib import Path
import pwd
import time
import uuid

from sandbox_pool import execution, ipc, storage


SOCKET = Path("/run/sandbox-pool/pool.sock")
STATE = Path("/var/lib/sandbox-pool")
SERVICE = "sandbox-pool.service"
CGROUP = Path("/sys/fs/cgroup/system.slice") / SERVICE
CSV = b"name,amount\napples,3\npears,4\n"
MP3 = (bytes.fromhex("fff324c4") + bytes(44)) * 100


@asynccontextmanager
async def connected_pool():
    reader, writer = await asyncio.open_unix_connection(SOCKET)
    try:
        if ipc.peer_uid(writer.get_extra_info("socket")) != pwd.getpwnam("sandbox-pool").pw_uid:
            raise RuntimeError("Unexpected pool identity")
        yield reader, writer
    finally:
        writer.close()
        with suppress(ConnectionError):
            await writer.wait_closed()


@asynccontextmanager
async def job(profile: str, run: str, *, program: str | None, payload: bytes, seconds: float):
    deadline = time.monotonic() + seconds
    source = program.encode() if program is not None else b""
    request = {
        "run_id": run, "profile": profile, "access": "local", "fairness_key": "dc2-smoke",
        "input_size": len(payload), "program_size": len(source), "storage": ipc.STORAGE,
    }
    async with asyncio.timeout_at(deadline), connected_pool() as (reader, writer):
        request["timeout_ms"] = max(0, int((deadline - time.monotonic()) * 1000))
        await ipc.write_frame(writer, request, deadline)
        admitted = await ipc.read_frame(reader, ipc.MAX_REPLY)
        if admitted != {"run_id": run, "status": "admitted", "storage": ipc.STORAGE}:
            raise RuntimeError(f"{profile} was not admitted: {admitted.get('reason', 'unexpected response')}")
        writer.write(source)
        writer.write(payload)
        await writer.drain()
        yield reader


async def call(profile: str, *, program: str | None = None, payload: bytes = b"",
               seconds: float = 35, run: str | None = None) -> dict:
    run = run or uuid.uuid4().hex
    async with job(profile, run, program=program, payload=payload, seconds=seconds) as reader:
        result = await ipc.read_frame(reader, ipc.MAX_REPLY)
        if result.pop("run_id", None) != run:
            raise RuntimeError("Mismatched job ID")
        return result


def require(condition: bool, stage: str) -> None:
    if not condition:
        raise RuntimeError(f"Pool smoke failed at {stage}")


async def check_profiles() -> None:
    python = await call("python", program="print(sum(i * i for i in range(1, 11)))")
    require(python.get("exit_code") == 0 and python.get("stdout", "").strip() == "385", "Python")
    libraries = await call("python", program=(
        "import csv, numpy, pandas\n"
        "print(pandas.read_csv('/input.csv')['amount'].sum())\n"
    ), payload=CSV)
    require(libraries.get("exit_code") == 0 and libraries.get("stdout", "").strip() == "7", "Python libraries")
    for code in (40, 41):
        bash = await call("bash", program=f"printf 'out\\n'; printf 'err\\n' >&2; exit {code}")
        require((bash.get("exit_code"), bash.get("stdout"), bash.get("stderr")) == (code, "out\n", "err\n"),
                f"Bash exit {code}, got exit={bash.get('exit_code')}, "
                f"stdout={bash.get('stdout', '')[:120]!r}, stderr={bash.get('stderr', '')[:240]!r}")
    awk = await call("bash", program="awk 'BEGIN { print 6 * 7 }'")
    require((awk.get("exit_code"), awk.get("stdout"), awk.get("stderr")) == (0, "42\n", ""), "awk in Bash image")
    bash = await call("bash", program="wc -l < /input.csv", payload=CSV)
    require(bash.get("exit_code") == 0 and bash["stdout"].strip() == "3", "Bash with CSV")
    fresh = await call("bash", program="test ! -e /input.csv")
    require(fresh.get("exit_code") == 0, "input isolated from next job")
    for label, payload, rows in (
        ("plain CSV", CSV, 3),
        ("UTF-8 BOM", b"\xef\xbb\xbf" + CSV, 3),
        ("quoted newline", b'name,amount\n"green\napples",3\n', 2),
    ):
        require(await call("csv", payload=payload) == {"status": "ok", "rows": rows, "columns": 2}, label)
    for label, payload in (
        ("ragged rows", b"name,amount\napples\n"),
        ("field too long", b"x" * 16_385 + b"\n"),
        ("too many rows", b"x\n" * 10_001),
        ("too many columns", b"x," * 128 + b"x\n"),
        ("invalid UTF-8", b"name\n\xff\n"),
        ("empty record", b"\n"),
    ):
        require(await call("csv", payload=payload) == {"status": "invalid_csv"}, label)
    full_csv = b"name,amount\n" + (b"x" * 101 + b",1\n") * 9998
    full_csv += b"x" * (1024 * 1024 - len(full_csv) - 3) + b",1\n"
    require(await call("csv", payload=full_csv, seconds=26) == {"status": "ok", "rows": 10_000, "columns": 2},
            "1 MiB CSV within the idle pool budget")
    mp3 = await call("mp3", payload=MP3)
    require(mp3 == {"status": "ok", "duration_ms": 2400}, "MP3 inspection")
    require(await call("mp3", payload=b"Not an MP3") == {"status": "invalid_mp3"}, "invalid MP3")
    failed = await call("python", program=(
        "import os\n"
        "print('before ²', flush=True)\n"
        "os.write(2, b'warning\\n' * 1000)\n"
        "raise ValueError('fixed diagnostic')\n"
    ))
    require(failed.get("exit_code") == 1 and failed["stdout"] == "before ²\n"
            and failed["stderr_truncated"] and failed["stderr"].startswith("warning\n")
            and failed["stderr"].endswith("SANDBOX_PYTHON_ERROR ValueError on line 4: fixed diagnostic\n"),
            "partial output and last error after warnings")
    output = await call("python", program="import os; os.write(1, b'a' * 40_000); os.write(2, b'b' * 40_000)")
    require(output.get("stop_reason") == "output_limit" and output.get("exit_code") is None
            and output["stdout_truncated"] and output["stderr_truncated"]
            and output["stdout"] == "a" * execution.STDOUT_BYTES
            and output["stderr"].replace(execution.GAP.decode(), "") == "b" * (
                execution.STDERR_BYTES - len(execution.GAP)
            ), "combined output stop")
    stopped = await call("python", program="import sys, time; print('before', file=sys.stderr); time.sleep(30)")
    require(stopped.get("stop_reason") == "deadline" and stopped.get("exit_code") is None
            and stopped["stderr"] == "before\n", "timeout and stderr")
    require((await call("bash", program="printf recovered")).get("stdout") == "recovered", "slot cleanup")
    print("PASS all profiles, CSV fixtures, guest failure, output cap and timeout cleanup")


async def admin(*args: str, check: bool = True) -> tuple[int, str]:
    async with asyncio.timeout(3):
        process = await asyncio.create_subprocess_exec("/usr/bin/sudo", "-n", *args,
                                                       stdout=asyncio.subprocess.PIPE)
        stdout, _ = await process.communicate()
    if check and process.returncode:
        raise RuntimeError(f"Lifecycle smoke command failed: {args[0]}")
    return process.returncode, stdout.decode().strip()


async def staging() -> Path:
    _, pid = await admin("/usr/bin/systemctl", "show", "-p", "MainPID", "--value", SERVICE)
    require(pid.isdecimal() and int(pid) > 1, "running service")
    runs = Path("/proc") / pid / "root" / storage.RUNS.relative_to("/")
    await admin("/usr/bin/test", "-d", str(runs))
    return runs


async def check_removed(run: str) -> None:
    for path in (await staging() / run, STATE / "runs" / run, STATE / "pending" / run, CGROUP / f"run-{run}"):
        await admin("/usr/bin/test", "!", "-e", str(path))


async def check_interruption(*, restart: bool) -> None:
    run = uuid.uuid4().hex
    before = None
    if restart:
        _, before = await admin("/usr/bin/systemctl", "show", "-p", "InvocationID", "--value", SERVICE)
        require(bool(before), "previous service invocation")

    async with job("python", run, program="import time; time.sleep(30)", payload=b"", seconds=35) as reader:
        marker = await staging() / run / "guest-ready"
        async with asyncio.timeout(8):
            while (await admin("/usr/bin/test", "-f", str(marker), check=False))[0] != 0:
                await asyncio.sleep(.05)
        _, events = await admin("/usr/bin/cat", str(CGROUP / f"run-{run}" / "cgroup.events"))
        require("populated 1" in events.splitlines(), "verified live job")
        if restart:
            await admin("/usr/bin/systemctl", "kill", "--kill-whom=main", "--signal=KILL", SERVICE)
            try:
                await ipc.read_frame(reader, ipc.MAX_REPLY)
            except (asyncio.IncompleteReadError, ConnectionError):
                pass
            else:
                raise RuntimeError("The job unexpectedly returned a reply after the crash")

    if restart:
        async with asyncio.timeout(15):
            while True:
                _, after = await admin("/usr/bin/systemctl", "show", "-p", "InvocationID", "--value", SERVICE)
                if after and after != before:
                    with suppress(ConnectionError, FileNotFoundError, PermissionError):
                        async with connected_pool():
                            break
                await asyncio.sleep(.05)
        require((await call("bash", program="printf recovered")).get("stdout") == "recovered", "slot after restart")
    else:
        require(await call("mp3", payload=MP3) == {"status": "ok", "duration_ms": 2400}, "MP3 after cancellation")
    await check_removed(run)
    print(f"PASS {('restart' if restart else 'disconnect')} cleanup for {run}")


async def check_lifecycle() -> None:
    await admin("/usr/bin/true")
    await check_interruption(restart=False)
    await check_interruption(restart=True)
    run = uuid.uuid4().hex
    memory = await call("python", run=run, program=(
        "chunks = []\n"
        "for _ in range(33):\n"
        "    chunk = bytearray(64 * 1024 * 1024)\n"
        "    for page in range(0, len(chunk), 4096):\n"
        "        chunk[page] = 1\n"
        "    chunks.append(chunk)\n"
    ))
    require(memory == {"status": "failed", "reason": "memory_limit"}, "job cgroup OOM without runtime output")
    await check_removed(run)
    require((await call("bash", program="printf recovered")).get("stdout") == "recovered", "slot after OOM")
    print(f"PASS job cgroup memory limit and recovery for {run}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lifecycle", action="store_true", help="Run the privileged cutover interruption checks")
    args = parser.parse_args()
    asyncio.run(check_lifecycle() if args.lifecycle else check_profiles())
