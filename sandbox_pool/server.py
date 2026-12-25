"""One FIFO queue and one execution slot for the local sandbox service."""

import asyncio
import os
from collections import deque
from collections.abc import Callable
from pathlib import Path
import threading
import time

from . import execution, files, ipc, recovery, storage
from .sandbox.nested_runtime import SetupPhase


MAX_CONNECTIONS = 16
MAX_QUEUED = 8
MAX_PUBLIC_QUEUED = MAX_QUEUED - 1
QUEUE_SECONDS = 20
HEADER_SECONDS = 1
UPLOAD_SECONDS = 30
CHUNK = 64 * 1024
CONTROL_RESERVE = 16 * 1024**2
MIN_REMAINING = execution.CLEANUP_SECONDS + execution.DELIVERY_SECONDS + execution.MIN_RUN_SECONDS


class CleanupFailed(RuntimeError):
    pass


class Pool:
    def __init__(self, state: Path, app_uid: int,
                 execute: Callable[[ipc.Job, threading.Event], dict],
                 settle: Callable[[ipc.Job], None]):
        self.state = state
        self.app_uid = app_uid
        self.execute = execute
        self.settle = settle
        self.active: ipc.Job | None = None
        self.queue: deque[tuple[ipc.Job, asyncio.Event]] = deque()
        self.connections: set[asyncio.Task] = set()
        self.failed = asyncio.Event()

    def connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.failed.is_set() or len(self.connections) >= MAX_CONNECTIONS:
            writer.transport.abort()
            return
        writer.transport.set_write_buffer_limits(high=0)
        task = asyncio.create_task(self._connection(reader, writer))
        self.connections.add(task)
        task.add_done_callback(self.connections.discard)

    async def serve(self, listener) -> None:
        server = await asyncio.start_unix_server(self.connect, sock=listener, limit=CHUNK,
                                                 backlog=MAX_CONNECTIONS)
        async with server:
            print("Sandbox Pool ready", flush=True)
            await self.failed.wait()
        if self.connections:
            await asyncio.wait(self.connections, timeout=1)
        raise RuntimeError("Sandbox Pool stopped admission after an internal error")

    def _advance(self) -> None:
        if self.active is None and self.queue and not self.failed.is_set():
            self.active, admitted = self.queue.popleft()
            admitted.set()

    def _enqueue(self, job: ipc.Job, admitted: asyncio.Event) -> str | None:
        if self.failed.is_set():
            return "restart"
        if self.active is not None and job.identity == self.active.identity:
            return "duplicate"
        for queued, _ in self.queue:
            if job.identity == queued.identity:
                return "duplicate"
        if len(self.queue) >= MAX_QUEUED or any(
            job.uid == queued.uid and job.key == queued.key for queued, _ in self.queue
        ):
            return "queue_full"
        if job.public and sum(queued.public for queued, _ in self.queue) >= MAX_PUBLIC_QUEUED:
            return "queue_full"
        self.queue.append((job, admitted))
        self._advance()
        return None

    def _release(self, job: ipc.Job) -> None:
        if self.active is job:
            self.active = None
            self._advance()

    async def _wait_turn(self, job: ipc.Job, reader: asyncio.StreamReader) -> str | None:
        if job.deadline - time.monotonic() < MIN_REMAINING:
            return "expired"
        admitted = asyncio.Event()
        if reason := self._enqueue(job, admitted):
            return reason
        if admitted.is_set():
            return None

        disconnected = asyncio.create_task(reader.read(1))
        turn = asyncio.create_task(admitted.wait())
        restarting = asyncio.create_task(self.failed.wait())
        disposition = "cancelled"
        try:
            budget = min(QUEUE_SECONDS, max(0, job.deadline - time.monotonic() - MIN_REMAINING))
            await asyncio.wait((disconnected, turn, restarting), timeout=budget,
                               return_when=asyncio.FIRST_COMPLETED)
            if self.failed.is_set():
                disposition = "restart"
            elif disconnected.done():
                disposition = "cancelled"
            elif job.deadline - time.monotonic() < MIN_REMAINING:
                disposition = "expired"
            elif admitted.is_set():
                disposition = None
            else:
                disposition = "queue_timeout"
            return disposition
        finally:
            for task in disconnected, turn, restarting:
                if not task.done():
                    task.cancel()
            await asyncio.gather(disconnected, turn, restarting, return_exceptions=True)
            if disposition is not None:
                if self.active is job:
                    self._release(job)
                elif (job, admitted) in self.queue:
                    self.queue.remove((job, admitted))

    async def _send(self, writer: asyncio.StreamWriter, job: ipc.Job, *, payload: bytes = b"", **record) -> None:
        delivery = time.monotonic() + execution.DELIVERY_SECONDS
        # A refusal should still be diagnosable if it was stale on arrival.
        deadline = delivery if record["status"] == "not_admitted" else min(delivery, job.deadline)
        await ipc.write_frame(writer, {"run_id": job.run_id, **record}, deadline)
        if payload:
            async with asyncio.timeout_at(deadline):
                view = memoryview(payload)
                for start in range(0, len(view), CHUNK):
                    writer.write(view[start:start + CHUNK])
                    await writer.drain()

    async def _transfer(self, reader: asyncio.StreamReader, job: ipc.Job, work: Path) -> tuple[int, int]:
        deadline = min(job.deadline - MIN_REMAINING, time.monotonic() + UPLOAD_SECONDS)
        async with asyncio.timeout_at(deadline):
            program = await reader.readexactly(job.program_size)
            if b"\0" in program or not program.decode("utf-8").strip():
                raise ValueError("Invalid program")
            with (work / "program").open("xb") as target:
                target.write(program)
            (work / "program").chmod(0o444)

            async def receive(path: Path, remaining: int, mode: int) -> None:
                with path.open("xb") as target:
                    while remaining:
                        data = await reader.readexactly(min(remaining, CHUNK))
                        target.write(data)
                        remaining -= len(data)
                path.chmod(mode)

            snapshot = work / "snapshot"
            await receive(snapshot, job.files_size, 0o400)
            if job.chat_size:
                await receive(work / "chat.json", job.chat_size, 0o444)
            count = size = 0
            with snapshot.open("rb") as source:
                for path, length, _ in files.records(source):
                    if path.startswith("input/"):
                        count += 1
                        size += max(length, 0)
            return count, size

    async def _run(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, job: ipc.Job,
                   queued_at: float) -> None:
        if job.deadline - time.monotonic() < MIN_REMAINING:
            await self._send(writer, job, status="not_admitted", reason="expired")
            return

        recovery.reserve(self.state, job.run_id)
        started = time.monotonic()
        execution_started = None
        result = None
        payload = b""
        phase = None
        work = storage.RUNS / job.run_id
        try:
            recovery.require_private_directory(storage.RUNS)
            work.mkdir(mode=0o700)
            storage.verify(work)
            fs = os.statvfs(work)
            required = job.program_size + job.files_size + job.chat_size + files.MAX_WIRE + CONTROL_RESERVE
            if required > fs.f_bavail * fs.f_frsize:
                result = {"status": "not_admitted", "reason": "input_capacity"}
            elif job.deadline - time.monotonic() < MIN_REMAINING:
                result = {"status": "not_admitted", "reason": "expired"}
            if result is not None:
                await self._send(writer, job, **result)
                return
            await self._send(writer, job, status="admitted", storage=ipc.STORAGE)
            try:
                usage = await self._transfer(reader, job, work)
            except ValueError:
                result = {"status": "not_admitted", "reason": "invalid"}
            except TimeoutError:
                result = {"status": "not_admitted", "reason": "expired"}
            else:
                cancelled = threading.Event()

                async def watch() -> None:
                    try:
                        await reader.read(1)
                    except OSError:
                        pass
                    cancelled.set()

                disconnected = asyncio.create_task(watch())
                try:
                    execution_started = time.monotonic()
                    result = await asyncio.to_thread(self.execute, job, cancelled)
                    if not cancelled.is_set() and result["status"] == "exited":
                        if (work / "discarded").exists():
                            result["files_error"] = (work / "discarded").read_text()
                        else:
                            try:
                                payload = await asyncio.to_thread(files.read_returned, work, usage)
                            except ValueError:
                                result["files_error"] = "invalid_tree"
                            else:
                                result["files_size"] = len(payload)
                    if cancelled.is_set():
                        result = None
                finally:
                    disconnected.cancel()
                    await asyncio.gather(disconnected, return_exceptions=True)
                if result and result.get("reason") == "runtime_failed":
                    phase = self._phase(work)
        finally:
            execution_ended = time.monotonic()
            try:
                await asyncio.to_thread(self.settle, job)
            except Exception as exc:
                raise CleanupFailed("Job cleanup could not be verified") from exc
            run_ms = int(1000 * (execution_ended - execution_started)) if execution_started is not None else 0
            outcome = f"status={(result or {}).get('status', 'no_result')}"
            if result and result["status"] == "not_admitted":
                outcome += f" reason={result['reason']}"
            print(f"job={job.run_id} profile={job.profile} {outcome}"
                  f" queue_ms={int(1000 * (started - queued_at))} execution_ms={run_ms}"
                  f" cleanup_ms={int(1000 * (time.monotonic() - execution_ended))}"
                  + (f" phase={phase}" if phase else ""), flush=True)
        if result is not None:
            await self._send(writer, job, payload=payload, **result)

    @staticmethod
    def _phase(work: Path) -> str:
        try:
            with (work / "setup-phase").open("r", encoding="ascii") as marker:
                return SetupPhase(marker.read(64)).value
        except (OSError, ValueError):
            return "unknown"

    async def _connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            if ipc.peer_uid(writer.get_extra_info("socket")) != self.app_uid:
                return
            async with asyncio.timeout(HEADER_SECONDS):
                header = await ipc.read_frame(reader, ipc.MAX_HEADER)
            try:
                job = ipc.parse_job(header, self.app_uid)
            except ValueError:
                run_id = header.get("run_id")
                if ipc.valid_run_id(run_id):
                    await ipc.write_frame(writer, {"run_id": run_id, "status": "not_admitted", "reason": "invalid"},
                                          time.monotonic() + execution.DELIVERY_SECONDS)
                return

            queued_at = time.monotonic()
            reason = await self._wait_turn(job, reader)
            if reason:
                if reason != "cancelled":
                    await self._send(writer, job, status="not_admitted", reason=reason)
                return
            try:
                await self._run(reader, writer, job, queued_at)
            except (ConnectionError, asyncio.IncompleteReadError, TimeoutError):
                return
            except Exception as error:
                print(f"job={job.run_id} stopping admission error={type(error).__name__}", flush=True)
                self.failed.set()
                if not writer.is_closing():
                    await self._send(writer, job, status="failed", reason="restart")
            finally:
                self._release(job)
        except (OSError, ValueError, RecursionError, asyncio.IncompleteReadError):
            return
        finally:
            writer.transport.abort()
