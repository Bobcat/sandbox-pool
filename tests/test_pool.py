import asyncio
from collections import deque
import contextlib
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
import uuid

from sandbox_pool import execution, ipc, recovery
from sandbox_pool.profiles import csv, mp3
from sandbox_pool.server import Pool


def header(key="guest", profile="bash", *, source="printf ok", size=0, seconds=15):
    body = {
        "run_id": uuid.uuid4().hex,
        "profile": profile,
        "deadline_utc_ms": int((time.time() + seconds) * 1000),
        "fairness_key": key,
        "access": "local",
        "input_size": size,
    }
    if source is not None:
        body["program"] = source
    return body


class ContractTests(unittest.TestCase):
    def test_deadline_is_converted_to_monotonic_at_receipt(self):
        record = header()
        record["deadline_utc_ms"] = 120_000
        job = ipc.parse_job(record, 1000, wall_clock=lambda: 100, clock=lambda: 50)
        self.assertEqual(job.deadline, 70)
        earlier = ipc.parse_job(record, 1000, wall_clock=lambda: 130, clock=lambda: 50)
        self.assertEqual(earlier.deadline, 40)
        self.assertEqual(job.deadline, 70)

    def test_only_local_fixed_profiles_and_bounded_input_are_accepted(self):
        cases = [
            header(profile="mp3", source=None, size=0),
            header(profile="csv", source=None, size=csv.MAX_BYTES + 1),
            header(profile="python", source="é" * 2049),
            header(profile="bash", size=True),
            {**header(), "access": "public"},
            {**header(), "run_id": "../anything"},
            {**header(), "mount": "/home"},
        ]
        for body in cases:
            with self.subTest(profile=body["profile"]), self.assertRaises(ValueError):
                ipc.parse_job(body, 1000)

    def test_csv_and_mp3_return_typed_results(self):
        self.assertEqual(execution.result_for("csv", (b"ready\n2 3\n", b""), 0, None),
                         {"status": "ok", "rows": 2, "columns": 3})
        self.assertEqual(execution.result_for("csv", (b"ready\ninvalid\n", b""), 0, None),
                         {"status": "invalid_csv"})
        data = b'ready\n{"format":{"format_name":"mp3","duration":"2.4"}}'
        self.assertEqual(execution.result_for("mp3", (data, b""), 0, None),
                         {"status": "ok", "duration_ms": 2400})
        self.assertEqual(mp3.outcome(b"", 1), {"status": "invalid_mp3"})

    def test_exit_codes_and_timeout_are_distinct(self):
        for profile in ("python", "bash"):
            for code in (40, 41):
                result = execution.result_for(profile, (b"ready\n0\n", b"error"), code, None)
                self.assertEqual((result["status"], result["exit_code"], result["stderr"]),
                                 ("exited", code, "error"))
                self.assertEqual(result["stdout"], "0\n")
        timeout = execution.result_for("bash", (b"ready\npartial", b""), None, "deadline")
        self.assertEqual((timeout["status"], timeout["stdout"], timeout["stop_reason"]),
                         ("stopped", "partial", "deadline"))
        self.assertEqual(execution.result_for("python", (b"unverified", b"private"), None, None),
                         {"status": "failed", "reason": "runtime_failed"})

    def test_output_limits_are_measured_after_normalization_and_keep_stderr_tail(self):
        result = execution.result_for(
            "python", (b"ready\n" + b"\xff\x1b" * 10_000, b"warning\n" * 1000 + b"Error: failed\n"),
            None, "output_limit", 0,
        )
        self.assertLessEqual(len(result["stdout"].encode("utf-8")), execution.STDOUT_BYTES)
        self.assertLessEqual(len(result["stderr"].encode("utf-8")), execution.STDERR_BYTES)
        self.assertIn("\\x1b", result["stdout"])
        self.assertTrue(result["stderr"].endswith("Error: failed\n"))
        self.assertTrue(result["stdout_truncated"])
        self.assertTrue(result["stderr_truncated"])
        self.assertEqual(result["stop_reason"], "output_limit")


class RecoveryTests(unittest.TestCase):
    def test_startup_removes_pending_upload_and_preserves_no_receipts(self):
        with tempfile.TemporaryDirectory() as root:
            state = Path(root) / "state"
            unit = Path(root) / "unit"
            state.mkdir(mode=0o700)
            unit.mkdir()
            with recovery.locked_state(state):
                recovery.recover(state, unit)
                job_id = uuid.uuid4().hex
                recovery.reserve(state, job_id)
                staging = state / "runs" / job_id
                staging.mkdir(mode=0o700)
                (staging / "input").write_bytes(b"unfinished")
                recovery.recover(state, unit)
                self.assertEqual(list((state / "pending").iterdir()), [])
                self.assertEqual(list((state / "runs").iterdir()), [])
                self.assertEqual({entry.name for entry in state.iterdir()}, {"pending", "runs", "pool.lock"})

    def test_recovery_refuses_unrecognized_staging(self):
        with tempfile.TemporaryDirectory() as root:
            state = Path(root) / "state"
            unit = Path(root) / "unit"
            state.mkdir(mode=0o700)
            unit.mkdir()
            recovery.recover(state, unit)
            (state / "runs" / "unknown").mkdir(mode=0o700)
            with self.assertRaises(RuntimeError):
                recovery.recover(state, unit)


class SocketTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.root = Path(self.work.name)
        self.state = self.root / "state"
        self.state.mkdir(mode=0o700)
        self.unit = self.root / "cgroups"
        self.unit.mkdir()
        recovery.recover(self.state, self.unit)
        self.executions = deque()
        self.active_event = threading.Event()
        self.release_active = threading.Event()
        self.cancelled = threading.Event()
        self.fail_cleanup = False

        def execute(job, stop):
            self.executions.append(job)
            self.active_event.set()
            until = time.monotonic() + 4
            while not self.release_active.is_set() and not stop.wait(0.01):
                if time.monotonic() >= until:
                    raise RuntimeError("The test did not release its job")
            if stop.is_set():
                self.cancelled.set()
            if job.size:
                self.assertEqual((self.state / "runs" / job.run_id / "input").stat().st_size, job.size)
            return {"status": "exited", "exit_code": 0, "stdout": job.profile}

        def settle(job):
            if self.fail_cleanup:
                raise RuntimeError("Test cleanup failure")
            recovery.settle_run(self.state, self.unit, job.run_id)

        self.pool = Pool(self.state, os.getuid(), execute, settle)
        self.socket = self.root / "pool.sock"
        self.server = await asyncio.start_unix_server(self.pool.connect, path=self.socket)
        self.writers = []

    async def asyncTearDown(self):
        for writer in self.writers:
            writer.close()
        self.release_active.set()
        for writer in self.writers:
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()
        self.server.close()
        await self.server.wait_closed()
        if self.pool.connections:
            await asyncio.wait_for(asyncio.gather(*self.pool.connections), 5)

    async def request(self, record):
        reader, writer = await asyncio.open_unix_connection(self.socket)
        self.writers.append(writer)
        await ipc.write_frame(writer, record, time.monotonic() + 2)
        return reader, writer

    async def receive(self, reader):
        return await asyncio.wait_for(ipc.read_frame(reader, ipc.MAX_REPLY), 2)

    async def queue_length(self, size):
        async with asyncio.timeout(2):
            while len(self.pool.queue) != size:
                await asyncio.sleep(.01)

    async def test_one_slot_fifo_and_per_guest_queue_limit(self):
        first, _ = await self.request(header("a"))
        self.assertEqual((await self.receive(first))["status"], "admitted")
        second, upload = await self.request(header("b", "mp3", source=None, size=3))
        await self.queue_length(1)
        third, _ = await self.request(header("c"))
        await self.queue_length(2)
        duplicate, _ = await self.request(header("b"))
        self.assertEqual((await self.receive(duplicate))["reason"], "queue_full")
        self.assertEqual(len(list((self.state / "pending").iterdir())), 1)
        self.release_active.set()
        self.assertEqual((await self.receive(first))["status"], "exited")
        self.assertEqual((await self.receive(second))["status"], "admitted")
        upload.write(b"mp3")
        await upload.drain()
        self.assertEqual((await self.receive(second))["stdout"], "mp3")
        self.assertEqual((await self.receive(third))["status"], "admitted")
        self.assertEqual((await self.receive(third))["status"], "exited")
        self.assertEqual([job.key for job in self.executions], ["a", "b", "c"])
        self.assertEqual(list((self.state / "pending").iterdir()), [])

    async def test_disconnect_removes_queued_job_and_cancels_active_job(self):
        first, active = await self.request(header("a"))
        self.assertEqual((await self.receive(first))["status"], "admitted")
        self.assertTrue(await asyncio.to_thread(self.active_event.wait, 2))
        _, queued = await self.request(header("b"))
        await self.queue_length(1)
        queued.close()
        await self.queue_length(0)
        active.close()
        self.assertTrue(await asyncio.to_thread(self.cancelled.wait, 2))
        self.release_active.set()
        next_reply, _ = await self.request(header("c"))
        self.assertEqual((await self.receive(next_reply))["status"], "admitted")
        self.assertEqual((await self.receive(next_reply))["status"], "exited")
        self.assertEqual([job.key for job in self.executions], ["a", "c"])

    async def test_interrupted_upload_is_cleaned_before_next_job(self):
        first, upload = await self.request(header("a", "csv", source=None, size=100))
        self.assertEqual((await self.receive(first))["status"], "admitted")
        upload.write(b"not complete")
        await upload.drain()
        upload.close()
        self.release_active.set()
        next_reply, _ = await self.request(header("b"))
        self.assertEqual((await self.receive(next_reply))["status"], "admitted")
        self.assertEqual((await self.receive(next_reply))["status"], "exited")
        self.assertEqual([job.key for job in self.executions], ["b"])
        self.assertEqual(list((self.state / "pending").iterdir()), [])

    async def test_cleanup_failure_stops_admission(self):
        self.fail_cleanup = True
        first, _ = await self.request(header("a"))
        self.assertEqual((await self.receive(first))["status"], "admitted")
        waiting, _ = await self.request(header("b"))
        await self.queue_length(1)
        self.release_active.set()
        self.assertEqual((await self.receive(first))["reason"], "restart")
        self.assertEqual((await self.receive(waiting))["reason"], "restart")
        self.assertEqual([job.key for job in self.executions], ["a"])
        self.assertEqual(len(list((self.state / "pending").iterdir())), 1)

    async def test_stale_deadline_and_duplicate_active_id_are_refused(self):
        stale, _ = await self.request(header(seconds=-1))
        self.assertEqual((await self.receive(stale))["reason"], "expired")
        record = header()
        first, _ = await self.request(record)
        self.assertEqual((await self.receive(first))["status"], "admitted")
        duplicate, _ = await self.request(record)
        self.assertEqual((await self.receive(duplicate))["reason"], "duplicate")
        self.release_active.set()
        self.assertEqual((await self.receive(first))["status"], "exited")
