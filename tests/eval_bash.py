"""Verify the installed local Bash candidate and time both variants on an idle pool."""

import asyncio
from math import ceil
import re
from statistics import median
import subprocess
import time
import uuid

from sandbox_pool import execution
from tests.live_smoke import BASH_UTILITIES, CGROUP, SERVICE, admin, call, file_record, require, text_pdf


PROBE = """set -eu
test "$(command -v python3)" = /usr/bin/python3
touch /tmp/marker
python3 <<'PY'
import os, sys
from pathlib import Path
assert sys.version_info[:2] == (3, 12) and sys.dont_write_bytecode
assert os.environ['OPENBLAS_NUM_THREADS'] == os.environ['OMP_NUM_THREADS'] == '1'
import numpy, pandas, pypdf
assert (numpy.__version__, pandas.__version__, pypdf.__version__) == ('2.5.5', '3.1.2', '7.4.2')
a = numpy.ones((256, 256))
assert (a @ a == 256).all() and pandas.Series([1, 2]).sum() == 3
assert len(os.listdir('/proc/self/task')) == 1
assert pypdf.PdfReader('/input/read.pdf').pages[0].extract_text().strip() == 'Sandbox PDF'
assert Path('/chat.json').read_bytes() == b'{}'
for path in ('/input/read.pdf', '/chat.json', '/usr/bin/python3'):
    assert not os.access(path, os.W_OK)
out = Path('/output/value')
out.write_bytes(b'$125')
os.utime(out, ns=(0, 123456789))
PY
"""


async def check_candidate() -> None:
    run = uuid.uuid4().hex
    group = CGROUP / f"run-{run}"
    counters = [str(group / name) for name in ("pids.max", "memory.peak", "pids.peak")]
    probe = asyncio.create_task(call("bash_python", run=run, program=PROBE, chat=b"{}",
                                     snapshot=file_record("input/read.pdf", text_pdf())))
    memory = pids = 0
    while not probe.done():
        await asyncio.sleep(.1)
        if group.is_dir():
            # Job cgroups are private to the pool account and disappear at cleanup.
            rc, values = await admin("-u", "sandbox-pool", "/usr/bin/cat", *counters, check=False)
            if not rc:
                limit, mem, tasks = values.splitlines()
                if limit == "56":
                    memory, pids = int(mem), int(tasks)
    result = await probe
    require(result.get("exit_code") == 0 and result.get("output") == file_record("output/value", b"$125"),
            f"Python in Bash, {result.get('reason')}, stderr={result.get('stderr')}")
    require(memory > 0 and 0 < pids <= 56, f"job cgroup peaks (memory={memory}, pids={pids}, expected limit 56)")
    print(f"PASS Python in Bash, observed job peaks {memory / (1 << 20):.1f} MiB and {pids} PIDs")

    failed = await call("bash_python", snapshot=result["output"], program="""set -eu
test ! -e /tmp/marker
test ! -e /chat.json
test "$(cat /output/value)" = '$125'
rm /output/value
python3 -c 'raise ValueError("fixed diagnostic")'
""")
    require(failed.get("exit_code") == 1 and failed.get("output") == b""
            and failed["stderr"].startswith("Traceback (most recent call last):")
            and failed["stderr"].endswith("ValueError: fixed diagnostic\n"), "traceback and empty replacement")
    stopped = await call("bash_python", program="""touch /output/partial &&
python3 -c 'print("x" * 100000)'
""")
    require(stopped.get("stop_reason") == "output_limit"
            and not {"files_size", "files_error", "output"}.intersection(stopped)
            and stopped["stdout_truncated"] and stopped["stdout"] == "x" * execution.STDOUT_BYTES,
            "bounded stdout and discard after stop")
    utilities = await call("bash_python", program=BASH_UTILITIES)
    require(utilities.get("exit_code") == 0 and utilities["stdout"] == "true\n" and not utilities["stderr"],
            "slot recovery and Bash utilities")
    plain = await call("bash", program="! command -v python3")
    require(plain.get("exit_code") == 0, "plain Bash has no python3 alias")
    print("PASS isolation, traceback, replacement, stop, utilities and plain Bash")


async def startup() -> None:
    imports = "import numpy, pandas, pypdf"
    cases = (("bash", "ls /input"), ("bash_python", "ls /input"),
             ("python", imports), ("bash_python", f"python3 -c '{imports}'"))
    times = {case: {} for case in cases}
    since = int(time.time())
    for i in range(30):
        for profile, program in (reversed(cases) if i % 2 else cases):
            run = uuid.uuid4().hex
            start = time.monotonic()
            result = await call(profile, run=run, program=program)
            times[profile, program][run] = (time.monotonic() - start) * 1000
            require(result.get("exit_code") == 0 and result.get("output") == b""
                    and not result["stdout"] and not result["stderr"], f"{profile} {program} job {run}")
    log = subprocess.check_output(["/usr/bin/journalctl", "-u", SERVICE, "--since", f"@{since}",
                                   "-o", "cat", "--no-pager"], text=True)
    waits = {run: int(ms) for run, ms in re.findall(r"^job=([a-f0-9]{32}) .* queue_ms=(\d+)", log, re.M)}
    print("profile program metric first_ms median_ms p95_ms")
    for (profile, program), samples in times.items():
        for metric, series in (("total", list(samples.values())), ("queue", [waits[run] for run in samples])):
            first, *rest = series
            p95 = sorted(rest)[ceil(.95 * len(rest)) - 1]
            print(profile, program.split()[0], metric, f"{first:.1f} {median(rest):.1f} {p95:.1f}")


async def main() -> None:
    await check_candidate()
    await startup()


if __name__ == "__main__":
    asyncio.run(main())
