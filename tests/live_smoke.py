"""Run fixed workloads through the installed pool during the dc2 cutover."""

import argparse
import asyncio
from contextlib import asynccontextmanager, suppress
from pathlib import Path
import pwd
import time
import uuid

from sandbox_pool import execution, files, ipc, storage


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
async def job(profile: str, run: str, *, program: str, seconds: float, snapshot: bytes = b"", chat: bytes = b""):
    deadline = time.monotonic() + seconds
    source = program.encode()
    request = {
        "run_id": run, "profile": profile, "access": "local", "fairness_key": "dc2-smoke",
        "program_size": len(source), "files_size": len(snapshot), "chat_size": len(chat), "storage": ipc.STORAGE,
    }
    async with asyncio.timeout_at(deadline), connected_pool() as (reader, writer):
        request["timeout_ms"] = max(0, int((deadline - time.monotonic()) * 1000))
        await ipc.write_frame(writer, request, deadline)
        admitted = await ipc.read_frame(reader, ipc.MAX_REPLY)
        if admitted != {"run_id": run, "status": "admitted", "storage": ipc.STORAGE}:
            raise RuntimeError(f"{profile} was not admitted: {admitted.get('reason', 'unexpected response')}")
        writer.write(source)
        writer.write(snapshot)
        writer.write(chat)
        await writer.drain()
        yield reader


async def call(profile: str, *, program: str, seconds: float = 35, run: str | None = None,
               snapshot: bytes = b"", chat: bytes = b"") -> dict:
    run = run or uuid.uuid4().hex
    async with job(profile, run, program=program, seconds=seconds, snapshot=snapshot, chat=chat) as reader:
        result = await ipc.read_frame(reader, ipc.MAX_REPLY)
        if result.pop("run_id", None) != run:
            raise RuntimeError("Mismatched job ID")
        if result.get("status") == "exited" and "files_error" not in result:
            size = result.pop("files_size")
            require(type(size) is int and 0 <= size <= files.MAX_WIRE, "output size")
            result["output"] = await reader.readexactly(size)
        return result


def require(condition: bool, stage: str) -> None:
    if not condition:
        raise RuntimeError(f"Pool smoke failed at {stage}")


def file_record(path: str, data: bytes | None = b"", stamp: int = 123456789) -> bytes:
    name = path.encode()
    return files.HEADER.pack(len(name), -1 if data is None else len(data), stamp) + name + (data or b"")


async def check_files() -> None:
    raw = file_record("input/Q&A.bin", b"raw\0\xff")
    bash = await call("bash", snapshot=raw + file_record("output/old", b"remove"), program="""
set -eu
if touch '/input/Q&A.bin' 2>/dev/null || touch /input/new 2>/dev/null; then exit 8; fi
cp '/input/Q&A.bin' /output/copy
mv /output/copy '/output/é + 1'
touch -d @123 '/output/é + 1'
mkdir /output/folder
rm /output/old
touch /tmp/marker
exit 1
""")
    require(bash.get("exit_code") == 1 and bash.get("output") and not bash["stderr"], "Bash file changes")
    python = await call("python", snapshot=raw + bash["output"], program="""
from pathlib import Path
assert not Path('/tmp/marker').exists()
original = Path('/input/Q&A.bin')
assert original.stat().st_mtime_ns == 123456789
try:
    original.write_bytes(b'changed')
except OSError:
    pass
else:
    raise AssertionError('writable input')
out = Path('/output')
assert sorted(p.name for p in out.iterdir()) == ['folder', 'é + 1']
copy = out / 'é + 1'
assert copy.read_bytes() == original.read_bytes() == b'raw\\0\\xff'
assert copy.stat().st_mtime_ns == 123000000000
copy.unlink()
(out / 'folder').rmdir()
""")
    require(python.get("exit_code") == 0 and python.get("output") == b"", "Python replacement tree")
    partial = await call("python", program="""
import os
with open('/output/partial', 'wb') as f:
    f.write(b'bytes')
os.utime('/output/partial', ns=(0, 123456789))
raise ValueError('fixed error')
""")
    require(partial.get("exit_code") == 1 and "fixed error" in partial["stderr"]
            and partial.get("output") == file_record("output/partial", b"bytes"), "partial file on exception")
    for action, reason in (("os.symlink('/input/Q&A.bin', '/output/link')", "invalid_tree"),
                           ("open('/output/bad#name', 'w').close()", "invalid_tree"),
                           ("open('/output/x', 'w').close(); os.chmod('/output/x', 0)", "unreadable"),
                           (f"open('/output/big', 'wb').truncate({files.MAX_BYTES - 4})", "quota")):
        result = await call("python", snapshot=raw + file_record("output/old", b"old"),
                            program=f"import os\nos.unlink('/output/old')\n{action}\nprint('kept')")
        require(result.get("exit_code") == 0 and result["stdout"] == "kept\n"
                and result.get("files_error") == reason and "output" not in result, f"discard {reason}")
    print("PASS read-only input, Bash to Python, mtime, empty replacement, partial write and discards")


def text_pdf() -> bytes:
    text = b"BT /F1 12 Tf 25 100 Td (Sandbox PDF) Tj ET"
    objects = (
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] /Contents 4 0 R "
        b"/Resources << /Font << /F1 5 0 R >> >> >>",
        b"<< /Length %d >>\nstream\n%s\nendstream" % (len(text), text),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    )
    pdf = b"%PDF-1.4\n"
    xref = b"xref\n0 6\n0000000000 65535 f \n"
    for number, obj in enumerate(objects, 1):
        xref += b"%010d 00000 n \n" % len(pdf)
        pdf += b"%d 0 obj\n%s\nendobj\n" % (number, obj)
    return pdf + xref + b"trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % len(pdf)


async def check_chat() -> None:
    chat = b'{"turns":[]}\n'.ljust(ipc.MAX_CHAT)
    snapshot = file_record("input/chat.json", b"upload".ljust(files.MAX_BYTES))
    programs = {
        "bash": """
set -eu
test "$(stat -c %s /chat.json)" = 8388608
test "$(stat -c %s /input/chat.json)" = 67108864
test "$(head -c 6 /input/chat.json)" = upload
test "$(head -c 12 /chat.json)" = '{"turns":[]}'
if echo bad 2>/dev/null >> /chat.json; then exit 8; fi
""",
        "python": """
from pathlib import Path
chat = Path('/chat.json')
assert chat.read_bytes() == b'{"turns":[]}\\n'.ljust(8 << 20)
upload = Path('/input/chat.json')
assert upload.stat().st_size == 64 << 20 and upload.open('rb').read(6) == b'upload'
try:
    chat.write_bytes(b'bad')
except OSError:
    pass
else:
    raise AssertionError('chat was writable')
""",
    }
    for profile, program in programs.items():
        result = await call(profile, program=program, snapshot=snapshot, chat=chat, seconds=55)
        require(result.get("exit_code") == 0 and result.get("output") == b"", f"{profile} full chat and files")
        absent = "test ! -e /chat.json" if profile == "bash" else "import os; assert not os.path.exists('/chat.json')"
        require((await call(profile, program=absent)).get("exit_code") == 0, f"{profile} no inherited chat")
    print("PASS read-only chat, full upload with the same name and cleanup in both profiles")


async def check_profiles() -> None:
    await check_chat()
    await check_files()
    for profile, tail in (("python", "print(42)"), ("bash", "echo 42")):
        for size in (16_384, 16_385, 20_480):
            program = f"#é\n{tail}".encode().rjust(size).decode()
            result = await call(profile, program=program)
            require(result.get("exit_code") == 0 and result["stdout"] == "42\n", f"{profile} {size} bytes")
    python = await call("python", program="print(sum(i * i for i in range(1, 11)))")
    require(python.get("exit_code") == 0 and python.get("stdout", "").strip() == "385", "Python")
    libraries = await call("python", program=(
        "import numpy, pandas\n"
        "print(pandas.Series(numpy.array([3, 4])).sum())\n"
    ))
    require(libraries.get("exit_code") == 0 and libraries.get("stdout", "").strip() == "7", "Python libraries")
    pdf = await call("python", snapshot=file_record("input/read.pdf", text_pdf()), program=(
        "from pypdf import PdfReader\n"
        "print(PdfReader('/input/read.pdf').pages[0].extract_text())\n"
    ))
    require(pdf.get("exit_code") == 0 and pdf["stdout"].strip() == "Sandbox PDF", "PDF text extraction")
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
    stopped = await call("python", program=(
        "import sys, time; open('/output/partial', 'w').close(); print('before', file=sys.stderr); time.sleep(30)"
    ))
    require(stopped.get("stop_reason") == "deadline" and stopped.get("exit_code") is None
            and stopped["stderr"] == "before\n", "timeout and stderr")
    for result in (output, stopped):
        require(not {"files_size", "files_error", "output"}.intersection(result), "no files after a stop")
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
