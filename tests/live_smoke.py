"""Run fixed workloads through the installed pool during the dc2 cutover."""

import asyncio
from pathlib import Path
import pwd
import time
import uuid

from sandbox_pool import ipc


SOCKET = Path("/run/sandbox-pool/pool.sock")
CSV = b"name,amount\napples,3\npears,4\n"
MP3 = (bytes.fromhex("fff324c4") + bytes(44)) * 100


async def call(profile: str, *, program: str | None = None, payload: bytes = b"") -> dict:
    run = uuid.uuid4().hex
    started = time.monotonic()
    request = {
        "run_id": run, "profile": profile, "access": "local", "fairness_key": "dc2-smoke",
        "deadline_utc_ms": int((time.time() + 22) * 1000), "input_size": len(payload),
    }
    if program is not None:
        request["program"] = program
    async with asyncio.timeout(23):
        reader, writer = await asyncio.open_unix_connection(SOCKET)
        try:
            if ipc.peer_uid(writer.get_extra_info("socket")) != pwd.getpwnam("sandbox-pool").pw_uid:
                raise RuntimeError("Unexpected pool identity")
            await ipc.write_frame(writer, request, started + 3)
            admitted = await ipc.read_frame(reader, ipc.MAX_REPLY)
            if admitted != {"run_id": run, "status": "admitted"}:
                raise RuntimeError(f"{profile} was not admitted")
            if payload:
                writer.write(payload)
                await writer.drain()
            result = await ipc.read_frame(reader, ipc.MAX_REPLY)
            if result.pop("run_id", None) != run:
                raise RuntimeError("Mismatched job ID")
            return result
        finally:
            writer.close()
            await writer.wait_closed()


def require(condition: bool, stage: str) -> None:
    if not condition:
        raise RuntimeError(f"Pool smoke failed at {stage}")


async def main() -> None:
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
                f"Bash exit {code}")
    csv = await call("csv", payload=CSV)
    require(csv == {"status": "ok", "rows": 3, "columns": 2}, "CSV inspection")
    mp3 = await call("mp3", payload=MP3)
    require(mp3 == {"status": "ok", "duration_ms": 2400}, "MP3 inspection")
    require(await call("mp3", payload=b"Not an MP3") == {"status": "invalid_mp3"}, "invalid MP3")
    stopped = await call("python", program="while True: pass")
    require(stopped.get("stop_reason", stopped.get("reason")) == "deadline" and stopped.get("exit_code") is None,
            "timeout")
    require((await call("bash", program="printf recovered")).get("stdout") == "recovered", "slot cleanup")
    print("PASS Python, libraries, Bash exit codes, CSV, MP3 and timeout cleanup through Sandbox Pool")


if __name__ == "__main__":
    asyncio.run(main())
