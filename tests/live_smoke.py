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
BASH_UTILITIES = r"""
set -euo pipefail
shopt -s globstar
cd /tmp
dir=batch/nested/deeper
mkdir -p "$dir"
printf 'b:2\na:1\na:1\n' > expected
tee "$dir/rows.txt" < expected | sort | uniq > rows
paths=(batch/**/*.txt)
test "${#paths[@]}" = 1
test "$(basename "${paths[0]}")" = rows.txt
test "$(dirname "${paths[0]}")" = "$dir"
test "$(realpath rows)" = /tmp/rows
test "$(ls "$dir")" = rows.txt
test "$(stat -c %s rows)" = 8
du -s batch > usage
test -s usage
find batch -name '*.txt' -print0 | xargs -0 cat | cmp - expected
cut -d: -f1 rows | tr a-z A-Z > keys
cut -d: -f2 rows > values
paste -d: keys values > joined
printf 'A:1\nB:2\n' | diff - joined
cp joined copy
mv copy moved
cmp joined moved
touch -d @123 moved
test "$(stat -c %Y moved)" = 123
test "$(date -u -d @0 +%F)" = 1970-01-01
sleep 0
printf '["blue","amber"]\n' | jq -e '.[] | select(test("^a")) == "amber"'
rm "$dir/rows.txt"
rmdir "$dir" batch/nested batch
"""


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
async def job(profile: str, run: str, *, program: str, seconds: float):
    deadline = time.monotonic() + seconds
    source = program.encode()
    request = {
        "run_id": run, "profile": profile, "access": "local", "fairness_key": "dc2-smoke",
        "program_size": len(source), "storage": ipc.STORAGE,
    }
    async with asyncio.timeout_at(deadline), connected_pool() as (reader, writer):
        request["timeout_ms"] = max(0, int((deadline - time.monotonic()) * 1000))
        await ipc.write_frame(writer, request, deadline)
        admitted = await ipc.read_frame(reader, ipc.MAX_REPLY)
        if admitted != {"run_id": run, "status": "admitted", "storage": ipc.STORAGE}:
            raise RuntimeError(f"{profile} was not admitted: {admitted.get('reason', 'unexpected response')}")
        writer.write(source)
        await writer.drain()
        yield reader


async def call(profile: str, *, program: str, seconds: float = 35, run: str | None = None) -> dict:
    run = run or uuid.uuid4().hex
    async with job(profile, run, program=program, seconds=seconds) as reader:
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
        "import numpy, pandas\n"
        "print(pandas.Series(numpy.array([3, 4])).sum())\n"
    ))
    require(libraries.get("exit_code") == 0 and libraries.get("stdout", "").strip() == "7", "Python libraries")
    for code in (40, 41):
        bash = await call("bash", program=f"printf 'out\\n'; printf 'err\\n' >&2; exit {code}")
        require((bash.get("exit_code"), bash.get("stdout"), bash.get("stderr")) == (code, "out\n", "err\n"),
                f"Bash exit {code}, got exit={bash.get('exit_code')}, "
                f"stdout={bash.get('stdout', '')[:120]!r}, stderr={bash.get('stderr', '')[:240]!r}")
    awk = await call("bash", program="awk 'BEGIN { print 6 * 7 }'")
    require((awk.get("exit_code"), awk.get("stdout"), awk.get("stderr")) == (0, "42\n", ""), "awk in Bash image")
    utilities = await call("bash", program=BASH_UTILITIES)
    require((utilities.get("exit_code"), utilities.get("stdout"), utilities.get("stderr")) == (0, "true\n", ""),
            f"Bash utilities, exit={utilities.get('exit_code')}, stderr={utilities.get('stderr', '')[:240]!r}")
    scratch = await call("bash", program="printf scratch > /tmp/marker")
    require(scratch.get("exit_code") == 0, "writable guest scratch")
    for profile, program in (("bash", "test ! -e /tmp/marker"),
                             ("python", "import os; assert not os.path.exists('/tmp/marker')")):
        fresh = await call(profile, program=program)
        require(fresh.get("exit_code") == 0, f"fresh scratch for {profile} after Bash")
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
    print("PASS Python, Bash, scratch isolation, guest failure, output cap and timeout cleanup")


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

    async with job("python", run, program="import time; time.sleep(30)", seconds=35) as reader:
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
    require((await call("bash", program="printf recovered")).get("stdout") == "recovered", "slot after interruption")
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
