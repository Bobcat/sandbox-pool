"""Length-prefixed Unix socket messages for the first local client."""

import asyncio
from dataclasses import dataclass
import json
import re
import socket
import struct
import time

from .files import MAX_WIRE
from .profiles import PROFILES


FRAME = struct.Struct("!I")
PEER = struct.Struct("=iII")
MAX_HEADER = 1024
STORAGE = "volatile-v2"
MAX_CHAT = 8 << 20
MAX_REPLY = 6 * (16 * 1024 + 4 * 1024) + 2048
MAX_PROGRAM = 20 * 1024
MAX_TIMEOUT_MS = 300_000
TOKEN = re.compile(r"[a-zA-Z0-9_-]{1,128}")
FIELDS = {"run_id", "profile", "timeout_ms", "fairness_key", "access", "program_size", "files_size", "chat_size", "storage"}


@dataclass(frozen=True)
class Job:
    uid: int
    run_id: str
    profile: str
    deadline: float
    key: str
    program_size: int
    files_size: int
    chat_size: int
    public: bool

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


def parse_job(record: dict, uid: int, *, clock=time.monotonic) -> Job:
    received_at = clock()
    name = record.get("profile")
    if (not isinstance(name, str) or name not in PROFILES or record.get("access") not in ("local", "public")
            or (name == "bash_python" and record["access"] != "local")):
        raise ValueError("Profile or access class is unavailable")
    if record.keys() != FIELDS or record["storage"] != STORAGE or not valid_run_id(record["run_id"]):
        raise ValueError("Invalid job header")
    key, timeout_ms = record["fairness_key"], record["timeout_ms"]
    if (not isinstance(key, str) or not TOKEN.fullmatch(key)
            or type(timeout_ms) is not int or not 0 <= timeout_ms <= MAX_TIMEOUT_MS):
        raise ValueError("Invalid job metadata")
    length = record["program_size"]
    if type(length) is not int or not 1 <= length <= MAX_PROGRAM:
        raise ValueError("Invalid program size")
    files_size = record["files_size"]
    if type(files_size) is not int or not 0 <= files_size <= MAX_WIRE:
        raise ValueError("Invalid snapshot size")
    chat_size = record["chat_size"]
    if type(chat_size) is not int or not 0 <= chat_size <= MAX_CHAT:
        raise ValueError("Invalid chat size")
    return Job(uid, record["run_id"], name, received_at + timeout_ms / 1000, key, length, files_size, chat_size,
               record["access"] == "public")


async def write_frame(writer: asyncio.StreamWriter, record: dict, deadline: float) -> None:
    encoded = json.dumps(record, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    if len(encoded) > MAX_REPLY:
        raise ValueError("Result exceeds the frame limit")
    async with asyncio.timeout_at(deadline):
        writer.write(FRAME.pack(len(encoded)) + encoded)
        await writer.drain()
