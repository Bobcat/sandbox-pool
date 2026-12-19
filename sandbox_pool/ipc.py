"""Length-prefixed Unix socket messages for the first local client."""

import asyncio
from dataclasses import dataclass
import json
import re
import socket
import struct
import time

from .profiles import PROFILES


FRAME = struct.Struct("!I")
PEER = struct.Struct("=iII")
MAX_HEADER = 6 * 4096 + 1024
MAX_REPLY = 6 * (16 * 1024 + 4 * 1024) + 2048
MAX_PROGRAM = 4096
MAX_DEADLINE_S = 300
TOKEN = re.compile(r"[a-zA-Z0-9_-]{1,128}")
FIELDS = {"run_id", "profile", "deadline_utc_ms", "fairness_key", "access", "input_size"}


@dataclass(frozen=True)
class Job:
    uid: int
    run_id: str
    profile: str
    deadline: float
    key: str
    size: int
    program: bytes | None

    @property
    def identity(self) -> tuple[int, str]:
        return self.uid, self.run_id


def valid_run_id(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value) is not None


def peer_uid(sock: socket.socket) -> int:
    if sock.family != socket.AF_UNIX or sock.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_STREAM:
        raise PermissionError("Sandbox Pool requires a Unix stream socket")
    _, uid, _ = PEER.unpack(sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, PEER.size))
    return uid


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate request field")
        result[key] = value
    return result


async def read_frame(reader: asyncio.StreamReader, limit: int) -> dict:
    size, = FRAME.unpack(await reader.readexactly(FRAME.size))
    if not 0 < size <= limit:
        raise ValueError("Invalid frame size")
    record = json.loads((await reader.readexactly(size)).decode("utf-8"), object_pairs_hook=unique_fields)
    if not isinstance(record, dict):
        raise ValueError("Expected an object")
    return record


def parse_job(record: dict, uid: int, *, wall_clock=time.time, clock=time.monotonic) -> Job:
    name = record.get("profile")
    if not isinstance(name, str) or name not in PROFILES or record.get("access") != "local":
        raise ValueError("Profile or access class is unavailable")
    profile = PROFILES[name]
    expected = FIELDS | {"program"} if profile.has_program else FIELDS
    if record.keys() != expected or not valid_run_id(record["run_id"]):
        raise ValueError("Invalid job header")
    key, size, deadline_ms = (record[key] for key in ("fairness_key", "input_size", "deadline_utc_ms"))
    if (not isinstance(key, str) or not TOKEN.fullmatch(key)
            or type(size) is not int or not (0 if profile.has_program else 1) <= size <= profile.input_limit
            or type(deadline_ms) is not int or not 0 < deadline_ms < 2**53):
        raise ValueError("Invalid job metadata")
    remaining = deadline_ms / 1000 - wall_clock()
    if remaining > MAX_DEADLINE_S:
        raise ValueError("Deadline exceeds the local pool limit")
    program = None
    if profile.has_program:
        source = record["program"]
        if not isinstance(source, str) or not source.strip() or "\0" in source:
            raise ValueError("Invalid program")
        program = source.encode("utf-8")
        if len(program) > MAX_PROGRAM:
            raise ValueError("Program exceeds the byte limit")
    return Job(uid, record["run_id"], name, clock() + remaining, key, size, program)


async def write_frame(writer: asyncio.StreamWriter, record: dict, deadline: float) -> None:
    encoded = json.dumps(record, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    if len(encoded) > MAX_REPLY:
        raise ValueError("Result exceeds the frame limit")
    async with asyncio.timeout_at(deadline):
        writer.write(FRAME.pack(len(encoded)) + encoded)
        await writer.drain()
