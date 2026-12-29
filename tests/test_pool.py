import asyncio
from collections import deque
import contextlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from sandbox_pool import execution, files, ipc, recovery, server, storage
from sandbox_pool.profiles import PROFILES
from sandbox_pool.server import Pool
from tests.live_smoke import file_record


def header(key="guest", profile="bash", *, source="printf ok", timeout_ms=30_000):
    return {
        "run_id": uuid.uuid4().hex,
        "profile": profile,
        "timeout_ms": timeout_ms,
        "fairness_key": key,
        "access": "local",
        "program_size": len(source.encode()),
        "files_size": 0,
        "chat_size": 0,
        "storage": "volatile-v2",
    }


class ContractTests(unittest.TestCase):
    def test_deadline_is_converted_to_monotonic_at_receipt(self):
        clock = Mock(return_value=50)
        job = ipc.parse_job(header(timeout_ms=20_500), 1000, clock=clock)
        self.assertEqual(job.deadline, 70.5)
        clock.assert_called_once_with()
        self.assertEqual(ipc.parse_job(header(timeout_ms=0), 1000, clock=clock).deadline, 50)

    def test_only_local_jobs_can_use_the_evaluation_profile(self):
        self.assertEqual(set(PROFILES), {"python", "bash", "bash_python"})
        self.assertEqual(PROFILES["bash_python"].limits, PROFILES["bash"].limits)
        self.assertEqual(PROFILES["bash_python"].image_mib, 256)
        for access, profiles in (("local", PROFILES), ("public", ("python", "bash"))):
            for name in profiles:
                body = {**header(profile=name, source="é" * 10_240), "access": access}
                self.assertEqual(ipc.parse_job(body, 1000).program_size, ipc.MAX_PROGRAM)
                with self.assertRaises(ValueError):
                    ipc.parse_job({**body, "program_size": ipc.MAX_PROGRAM + 1}, 1000)
        old_header = header()
        del old_header["timeout_ms"]
        old_header["deadline_utc_ms"] = 1_000_000_000
        cases = [
            header(profile="unknown"),
            {**header(profile="bash_python"), "access": "public"},
            {**header(), "input_size": 0},
            {k: v for k, v in header().items() if k != "files_size"},
            {**header(), "storage": "volatile-v1"},
            {k: v for k, v in header().items() if k != "chat_size"},
            *({**header(), "chat_size": bad} for bad in (False, None, -1, 0.1, ipc.MAX_CHAT + 1)),
            {**header(), "files_size": False},
            {**header(), "files_size": -1},
            {**header(), "files_size": files.MAX_WIRE + 1},
            header(timeout_ms=True),
            header(timeout_ms=-1),
            header(timeout_ms=ipc.MAX_TIMEOUT_MS + 1),
            old_header,
            {k: v for k, v in header().items() if k != "storage"},
            {**header(), "storage": "disk"},
            {**header(), "program": "printf legacy"},
            {**header(), "program_size": True},
            {**header(), "program_size": -1},
            header(source=""),
            {**header(), "access": "other"},
            {**header(), "access": []},
            {k: v for k, v in header().items() if k != "access"},
            {**header(), "run_id": "../anything"},
            {**header(), "mount": "/home"},
        ]
        for body in cases:
            with self.subTest(profile=body["profile"]), self.assertRaises(ValueError):
                ipc.parse_job(body, 1000)

    def test_exit_codes_and_timeout_are_distinct(self):
        for code in (40, 41):
            result = execution.result_for((b"ready\n0\n", b"error"), code, None)
            self.assertEqual((result["status"], result["exit_code"], result["stderr"]),
                             ("exited", code, "error"))
            self.assertEqual(result["stdout"], "0\n")
        timeout = execution.result_for((b"ready\npartial", b""), None, "deadline")
        self.assertEqual((timeout["status"], timeout["stdout"], timeout["stop_reason"]),
                         ("stopped", "partial", "deadline"))
        self.assertEqual(execution.result_for((b"unverified", b"private"), None, None),
                         {"status": "failed", "reason": "runtime_failed"})

    def test_host_failures_do_not_return_captured_output(self):
        for reason in ("runtime_failed", "killed", "memory_limit"):
            result = execution.result_for((b"ready\npartial", b"runtime diagnostic"), None, reason)
            self.assertEqual(result, {"status": "failed", "reason": reason})

    def test_output_limits_are_measured_after_normalization_and_keep_stderr_tail(self):
        result = execution.result_for(
            (b"ready\n" + b"\xff\x1b" * 10_000, b"warning\n" * 1000 + b"Error: failed\n"),
            None, "output_limit", 0,
        )
        self.assertLessEqual(len(result["stdout"].encode("utf-8")), execution.STDOUT_BYTES)
        self.assertLessEqual(len(result["stderr"].encode("utf-8")), execution.STDERR_BYTES)
        self.assertIn("\\x1b", result["stdout"])
        self.assertTrue(result["stderr"].endswith("Error: failed\n"))
        self.assertTrue(result["stdout_truncated"])
        self.assertTrue(result["stderr_truncated"])
        self.assertEqual(result["stop_reason"], "output_limit")


class ExecutionTests(unittest.TestCase):
    def watch(self, source, *, seconds=2, cancel_on_ready=False):
        cancelled = threading.Event()
        on_ready = Mock(side_effect=cancelled.set if cancel_on_ready else None)
        with subprocess.Popen([sys.executable, "-I", "-B", "-c", source], stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as process:
            try:
                result = execution._watch(process, time.monotonic() + seconds, cancelled, on_ready)
            finally:
                if process.poll() is None:
                    process.kill()
        return result, on_ready

    def test_watch_stops_at_combined_stream_cap(self):
        (streams, stop, overflow), ready = self.watch(
            "import sys; sys.stdout.buffer.write(b'ready\\n' + b'a' * 40_000); sys.stdout.flush(); "
            "sys.stderr.buffer.write(b'b' * 40_000); sys.stderr.flush()"
        )
        self.assertEqual(stop, "output_limit")
        self.assertIn(overflow, (0, 1))
        self.assertEqual(len(streams[0]) + len(streams[1]), execution.OUTPUT_BYTES)
        self.assertGreaterEqual(len(streams[0]), execution.OUTPUT_BYTES - 40_000)
        self.assertGreaterEqual(len(streams[1]), execution.OUTPUT_BYTES - 40_006)
        ready.assert_called_once_with()

    def test_watch_stops_on_disconnect(self):
        (_, stop, _), ready = self.watch("import time; print('ready', flush=True); time.sleep(10)",
                                       cancel_on_ready=True)
        ready.assert_called_once_with()
        self.assertEqual(stop, "cancelled")

    def test_watch_stops_at_deadline(self):
        (_, stop, _), _ = self.watch("import time; time.sleep(10)", seconds=.1)
        self.assertEqual(stop, "deadline")

    def test_expired_job_is_refused_before_any_launch(self):
        missing = Path("/nonexistent")
        job = ipc.parse_job(header(timeout_ms=0), os.getuid())
        self.assertEqual(execution.execute(missing, missing, job, os.getuid(), threading.Event()),
                         {"status": "not_admitted", "reason": "expired"})

    def test_guest_exit_status_host_signal_and_cgroup_oom(self):
        with tempfile.TemporaryDirectory() as root:
            work = Path(root)
            events = work / "memory.events"
            events.write_text("oom 0\noom_kill 0\n")
            for code, expected in ((137, (137, None)), (-9, (None, "killed"))):
                (work / "outcome").write_text(str(code))
                self.assertEqual(execution._outcome(work, work, 0), expected)
            self.assertEqual(execution._outcome(work, work, -9), (None, "killed"))
            events.write_text("oom 2\noom_kill 1\n")
            self.assertEqual(execution._outcome(work, work, 0), (None, "memory_limit"))
            self.assertEqual(execution._outcome(work, work, 1), (None, "memory_limit"))


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.mounts = [
            "32 1 0:27 / /var/tmp rw,nosuid,nodev,noexec - tmpfs tmpfs rw,size=163840k,noswap",
            "33 1 0:28 / /tmp rw,nosuid,nodev,noexec - tmpfs tmpfs rw,size=16384k,noswap",
        ]
        self.work = storage.RUNS / "job"
        self.device = os.makedev(0, 27)

        def info(path):
            if path == self.work:
                return Mock(st_dev=self.device)
            return Mock(st_dev=os.makedev(0, 28 if path == Path("/tmp") else 27))

        self.enterContext(patch.object(Path, "lstat", info))
        self.filesystems = {
            Path("/var/tmp"): Mock(f_blocks=160 * 1024**2 // 4096, f_frsize=4096),
            Path("/tmp"): Mock(f_blocks=16 * 1024**2 // 4096, f_frsize=4096),
        }
        self.enterContext(patch.object(os, "statvfs", side_effect=self.filesystems.__getitem__))
        self.settings = {storage._SWAP_MAX: "0", storage._CORE_FILTER: "00000000"}
        self.enterContext(patch.object(Path, "read_text", lambda path:
                                       "\n".join(self.mounts) if path == storage._MOUNTINFO else self.settings[path]))
        self.core = self.enterContext(patch.object(storage.resource, "getrlimit", return_value=(0, 0)))

    def test_require_the_actual_bounded_noswap_mount_and_helper_tmp(self):
        storage.verify(self.work)
        original = self.mounts
        for old, new in (("noswap", "swap"), ("tmpfs", "ext4"), ("0:27", "0:29"),
                         ("noexec", "exec"), ("nosuid", "suid"), ("nodev", "dev"),
                         (" / /var/tmp", " /other /var/tmp")):
            self.mounts = [original[0].replace(old, new), original[1]]
            with self.subTest(option=old), self.assertRaises(RuntimeError):
                storage.verify(self.work)
        for incomplete in (original[:1], original[1:], original * 2):
            self.mounts = incomplete
            with self.assertRaises(RuntimeError):
                storage.verify(self.work)

    def test_each_mount_refuses_one_block_over_its_own_limit(self):
        storage.verify(self.work)
        for path, fs in self.filesystems.items():
            with self.subTest(path=path), patch.object(fs, "f_blocks", fs.f_blocks + 1):
                with self.assertRaises(RuntimeError):
                    storage.verify(self.work)

    def test_reject_different_work_device_swap_or_core_limits(self):
        self.device = os.makedev(0, 29)
        with self.assertRaises(RuntimeError):
            storage.verify(self.work)
        self.device = os.makedev(0, 27)
        for key, value in ((storage._SWAP_MAX, "max"), (storage._CORE_FILTER, "00000033")):
            with patch.dict(self.settings, {key: value}), self.assertRaises(RuntimeError):
                storage.verify(self.work)
        self.core.return_value = (0, -1)
        with self.assertRaises(RuntimeError):
            storage.verify(self.work)


class RecoveryTests(unittest.TestCase):
    def test_startup_removes_staged_program_and_preserves_no_receipts(self):
        with tempfile.TemporaryDirectory() as root:
            state = Path(root) / "state"
            self.enterContext(patch.object(storage, "RUNS", Path(root) / "volatile"))
            unit = Path(root) / "unit"
            state.mkdir(mode=0o700)
            unit.mkdir()
            with recovery.locked_state(state):
                recovery.recover(state, unit)
                job_id = uuid.uuid4().hex
                recovery.reserve(state, job_id)
                staging = storage.RUNS / job_id
                staging.mkdir(mode=0o700)
                (staging / "program").write_bytes(b"unfinished")
                recovery.recover(state, unit)
                self.assertEqual(list((state / "pending").iterdir()), [])
                self.assertEqual(list(storage.RUNS.iterdir()), [])
                self.assertEqual({entry.name for entry in state.iterdir()}, {"pending", "pool.lock"})

    def test_recovery_refuses_unrecognized_staging(self):
        with tempfile.TemporaryDirectory() as root:
            state = Path(root) / "state"
            self.enterContext(patch.object(storage, "RUNS", Path(root) / "volatile"))
            unit = Path(root) / "unit"
            state.mkdir(mode=0o700)
            unit.mkdir()
            recovery.recover(state, unit)
            (storage.RUNS / "unknown").mkdir(mode=0o700)
            with self.assertRaises(RuntimeError):
                recovery.recover(state, unit)

    def test_missing_tmpfs_after_restart_and_legacy_disk_staging(self):
        with tempfile.TemporaryDirectory() as root:
            self.enterContext(patch.object(storage, "RUNS", Path(root) / "volatile"))
            state, unit = Path(root) / "state", Path(root) / "unit"
            state.mkdir(mode=0o700)
            unit.mkdir()
            recovery.recover(state, unit)
            recovery.reserve(state, uuid.uuid4().hex)
            storage.RUNS.rmdir()
            recovery.recover(state, unit)
            self.assertEqual(list((state / "pending").iterdir()), [])
            (state / "runs").mkdir(mode=0o700)
            (state / "runs" / "leftover").touch()
            with self.assertRaisesRegex(RuntimeError, "Recover persistent"):
                recovery.recover(state, unit)
            self.assertTrue((state / "runs" / "leftover").exists())


class SocketTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.root = Path(self.work.name)
        self.state = self.root / "state"
        self.state.mkdir(mode=0o700)
        self.unit = self.root / "cgroups"
        self.unit.mkdir()
        self.enterContext(patch.object(storage, "RUNS", self.root / "volatile"))
        self.verify = self.enterContext(patch.object(storage, "verify"))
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
            (storage.RUNS / job.run_id / "returned").write_bytes(b"")
            return {"status": "exited", "exit_code": 0, "stdout": job.profile}

        def settle(job):
            if self.fail_cleanup:
                raise RuntimeError("Test cleanup failure")
            recovery.settle_run(self.state, self.unit, job.run_id)

        self.pool = Pool(self.state, os.getuid(), execute, settle)
        self.socket = self.root / "pool.sock"
        self.server = await asyncio.start_unix_server(self.pool.connect, path=self.socket)
        self.writers = []
        self.programs = {}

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

    async def request(self, record, *, program=b"printf ok"):
        reader, writer = await asyncio.open_unix_connection(self.socket)
        self.writers.append(writer)
        if program is not None:
            self.programs[reader] = (writer, program)
        await ipc.write_frame(writer, record, time.monotonic() + 2)
        return reader, writer

    async def receive(self, reader):
        reply = await asyncio.wait_for(ipc.read_frame(reader, ipc.MAX_REPLY), 2)
        if reply["status"] == "admitted":
            self.assertEqual(reply["storage"], "volatile-v2")
            if reader in self.programs:
                writer, program = self.programs.pop(reader)
                writer.write(program)
                await writer.drain()
        return reply

    async def queue_length(self, size):
        async with asyncio.timeout(2):
            while len(self.pool.queue) != size:
                await asyncio.sleep(.01)

    async def test_program_is_staged_only_after_admission_in_volatile_storage(self):
        source = "# " + "é" * 10_239
        record = header(profile="python", source=source)
        reader, writer = await self.request(record, program=None)
        work = storage.RUNS / record["run_id"]
        self.assertEqual(await self.receive(reader),
                         {"run_id": work.name, "status": "admitted", "storage": "volatile-v2"})
        self.verify.assert_called_once_with(work)
        self.assertEqual(list(work.iterdir()), [])
        writer.write(source.encode())
        await writer.drain()
        self.assertTrue(await asyncio.to_thread(self.active_event.wait, 2))
        program = work / "program"
        self.assertEqual(set(work.iterdir()), {program, work / "snapshot"})
        self.assertEqual((work / "snapshot").read_bytes(), b"")
        self.assertEqual(program.read_bytes(), source.encode())
        self.assertEqual(program.stat().st_mode & 0o777, 0o444)
        self.assertEqual([p.relative_to(self.state) for p in self.state.rglob("*") if p.is_file()],
                         [Path("pending") / work.name])
        self.assertEqual((self.state / "pending" / work.name).read_bytes(), b"")
        self.release_active.set()
        self.assertEqual((await self.receive(reader))["status"], "exited")
        self.assertFalse(work.exists())

    async def test_opaque_transfer_returns_complete_output_after_cleanup_on_exit_one(self):
        snapshot = file_record("input/test", b"\0\xff") + file_record("output/old")
        output = file_record("output/next", b"\xff\0" * server.CHUNK)

        def execute(job, stop):
            work = storage.RUNS / job.run_id
            self.assertEqual((work / "snapshot").read_bytes(), snapshot)
            self.assertEqual((work / "snapshot").stat().st_mode & 0o777, 0o400)
            (work / "returned").write_bytes(output)
            return execution.result_for((b"ready\nok", b"warning"), 1, None)

        self.pool.execute = execute
        request = {**header(), "files_size": len(snapshot)}
        reader, _ = await self.request(request, program=b"printf ok" + snapshot)
        self.assertEqual((await self.receive(reader))["status"], "admitted")
        reply = await self.receive(reader)
        self.assertFalse((storage.RUNS / request["run_id"]).exists())
        self.assertEqual((reply["exit_code"], reply["stderr"], reply["files_size"]), (1, "warning", len(output)))
        self.assertEqual(await reader.readexactly(len(output)), output)

    async def test_discard_and_stop_never_send_a_partial_tree(self):
        for stop in (None, "output_limit"):
            def execute(job, cancelled):
                work = storage.RUNS / job.run_id
                (work / "collecting").write_bytes(b"unfinished")
                (work / "discarded").write_text("quota")
                return execution.result_for((b"ready\nkept", b""), None if stop else 1, stop)

            self.pool.execute = execute
            reader, _ = await self.request(header())
            self.assertEqual((await self.receive(reader))["status"], "admitted")
            reply = await self.receive(reader)
            self.assertNotIn("files_size", reply)
            self.assertEqual(reply.get("files_error"), None if stop else "quota")
            self.assertEqual(reply["stdout"], "kept")
            self.assertEqual(await reader.read(), b"")

    async def test_bad_collector_record_discards_only_this_replacement(self):
        def execute(job, stop):
            (storage.RUNS / job.run_id / "returned").write_bytes(file_record("input/unexpected"))
            return execution.result_for((b"ready\nkept", b""), 1, None)

        self.pool.execute = execute
        reader, _ = await self.request(header())
        self.assertEqual((await self.receive(reader))["status"], "admitted")
        reply = await self.receive(reader)
        self.assertEqual((reply["files_error"], reply["exit_code"], reply["stdout"]), ("invalid_tree", 1, "kept"))
        self.assertNotIn("files_size", reply)
        self.assertFalse(self.pool.failed.is_set())

    async def test_chat_is_separate_from_uploads_and_disappears_before_reply(self):
        tree = file_record("input/chat.json", b"upload")
        chat = b"{}" + b" " * (ipc.MAX_CHAT - 2)
        for profile in PROFILES:
            request = {**header(profile=profile), "files_size": len(tree), "chat_size": len(chat)}
            work = storage.RUNS / request["run_id"]

            def execute(job, stop):
                self.assertEqual((work / "snapshot").read_bytes(), tree)
                self.assertEqual((work / "chat.json").stat().st_mode & 0o777, 0o444)
                self.assertEqual((work / "chat.json").read_bytes(), chat)
                (work / "returned").write_bytes(b"")
                return execution.result_for((b"ready\nok", b""), 0, None)

            self.pool.execute = execute
            reader, writer = await self.request(request, program=None)
            self.assertEqual((await self.receive(reader))["status"], "admitted")
            self.assertEqual(list(work.iterdir()), [])
            writer.write(b"printf ok" + tree + chat)
            await writer.drain()
            self.assertEqual((await self.receive(reader))["files_size"], 0)
            self.assertFalse(work.exists())

    async def test_disconnect_during_chat_transfer_discards_the_incomplete_job(self):
        reader, writer = await self.request({**header(), "chat_size": ipc.MAX_CHAT},
                                            program=b"printf ok" + b"x" * (server.CHUNK + 1))
        self.assertEqual((await self.receive(reader))["status"], "admitted")
        writer.close()
        await asyncio.wait_for(asyncio.gather(*self.pool.connections), 2)
        self.assertFalse(self.executions)
        self.assertFalse(self.pool.failed.is_set())
        self.assertEqual(list(storage.RUNS.iterdir()), [])
        self.assertEqual(list((self.state / "pending").iterdir()), [])

    async def test_invalid_and_interrupted_snapshots_are_cleaned_before_launch(self):
        snapshot = file_record("input/../escape")
        for missing in (0, 1):
            reader, writer = await self.request({**header(), "files_size": len(snapshot) + missing},
                                                program=b"printf ok" + snapshot)
            self.assertEqual((await self.receive(reader))["status"], "admitted")
            if missing:
                writer.close()
            else:
                self.assertEqual((await self.receive(reader))["reason"], "invalid")
            await asyncio.wait_for(asyncio.gather(*self.pool.connections), 2)
            self.assertFalse(self.pool.failed.is_set())
            self.assertFalse(self.executions)
            self.assertEqual(list(storage.RUNS.iterdir()), [])
            self.assertEqual(list((self.state / "pending").iterdir()), [])

    async def test_admission_reserves_space_for_both_directions_and_control_files(self):
        request = {**header(), "files_size": files.MAX_WIRE, "chat_size": ipc.MAX_CHAT}
        required = request["program_size"] + 2 * files.MAX_WIRE + ipc.MAX_CHAT + server.CONTROL_RESERVE
        self.assertLess(required, 160 * 1024**2)
        with patch.object(server.os, "statvfs", return_value=Mock(f_bavail=required - 1, f_frsize=1)):
            await self.check_refusal_after_reservation(request, "input_capacity")

    async def test_recheck_before_each_admission_and_stop_on_unsafe_storage(self):
        self.release_active.set()
        first, _ = await self.request(header())
        self.assertEqual((await self.receive(first))["status"], "admitted")
        self.assertEqual((await self.receive(first))["status"], "exited")
        self.verify.side_effect = RuntimeError("unverified")
        second, _ = await self.request(header())
        self.assertEqual((await self.receive(second))["reason"], "restart")
        self.assertTrue(self.pool.failed.is_set())
        self.assertEqual(self.verify.call_count, 2)
        self.assertEqual(len(self.executions), 1)
        self.assertEqual(list(storage.RUNS.iterdir()), [])

    async def test_nonprivate_staging_stops_admission_before_creating_a_job(self):
        storage.RUNS.chmod(0o755)
        record = header()
        reader, _ = await self.request(record, program=None)
        self.assertEqual(await self.receive(reader),
                         {"run_id": record["run_id"], "status": "failed", "reason": "restart"})
        self.assertTrue(self.pool.failed.is_set())
        self.verify.assert_not_called()
        self.assertFalse(self.executions)
        self.assertEqual(list(storage.RUNS.iterdir()), [])
        self.assertEqual(list((self.state / "pending").iterdir()), [])

    async def check_refusal_after_reservation(self, record, reason):
        with patch.object(server, "print", create=True) as log:
            reader, _ = await self.request(record, program=None)
            self.assertEqual(await self.receive(reader),
                             {"run_id": record["run_id"], "status": "not_admitted", "reason": reason})
            await asyncio.wait_for(asyncio.gather(*self.pool.connections), 2)
        log.assert_called_once()
        self.assertIn(f"status=not_admitted reason={reason}", log.call_args.args[0])
        self.assertFalse(self.executions)
        self.assertEqual(list(storage.RUNS.iterdir()), [])
        self.assertEqual(list((self.state / "pending").iterdir()), [])

    async def test_insufficient_program_space_refuses_admission(self):
        with patch.object(server.os, "statvfs", return_value=Mock(f_bavail=0, f_frsize=4096)):
            await self.check_refusal_after_reservation(header(), "input_capacity")

    async def test_verification_can_consume_the_remaining_admission_budget(self):
        with patch.object(server, "time") as clock:
            clock.monotonic.return_value = time.monotonic()

            def advance_clock(work):
                clock.monotonic.return_value = self.pool.active.deadline - server.MIN_REMAINING + 1

            self.verify.side_effect = advance_clock
            await self.check_refusal_after_reservation(header(), "expired")
            self.verify.assert_called_once()

    async def test_invalid_and_partial_programs_do_not_launch_or_block_the_pool(self):
        for data in (b" ", b"\0", b"\xff"):
            reader, _ = await self.request(header(source="x"), program=data)
            self.assertEqual((await self.receive(reader))["status"], "admitted")
            self.assertEqual((await self.receive(reader))["reason"], "invalid")
        reader, writer = await self.request(header(), program=b"half")
        self.assertEqual((await self.receive(reader))["status"], "admitted")
        writer.close()
        await asyncio.wait_for(asyncio.gather(*self.pool.connections), 2)
        self.assertFalse(self.pool.failed.is_set())
        self.assertFalse(self.executions)
        self.assertEqual(list(storage.RUNS.iterdir()), [])
        self.assertEqual(list((self.state / "pending").iterdir()), [])
        self.release_active.set()
        next_reply, _ = await self.request(header())
        self.assertEqual((await self.receive(next_reply))["status"], "admitted")
        self.assertEqual((await self.receive(next_reply))["status"], "exited")

    async def test_one_slot_fifo_and_per_guest_queue_limit(self):
        first, _ = await self.request(header("a"))
        self.assertEqual((await self.receive(first))["status"], "admitted")
        second, _ = await self.request(header("b", "python", source="print(1)"), program=b"print(1)")
        await self.queue_length(1)
        third, _ = await self.request(header("c"))
        await self.queue_length(2)
        duplicate, _ = await self.request(header("b"))
        self.assertEqual((await self.receive(duplicate))["reason"], "queue_full")
        self.assertEqual(len(list((self.state / "pending").iterdir())), 1)
        self.release_active.set()
        self.assertEqual((await self.receive(first))["status"], "exited")
        self.assertEqual((await self.receive(second))["status"], "admitted")
        self.assertEqual((await self.receive(second))["stdout"], "python")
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
        stale, _ = await self.request(header(timeout_ms=0))
        self.assertEqual((await self.receive(stale))["reason"], "expired")
        record = header()
        first, _ = await self.request(record)
        self.assertEqual((await self.receive(first))["status"], "admitted")
        duplicate, _ = await self.request(record)
        self.assertEqual((await self.receive(duplicate))["reason"], "duplicate")
        self.release_active.set()
        self.assertEqual((await self.receive(first))["status"], "exited")

    async def test_wrong_peer_receives_no_reply(self):
        self.pool.app_uid = os.getuid() + 1
        reader, writer = await asyncio.open_unix_connection(self.socket)
        self.writers.append(writer)
        self.assertEqual(await asyncio.wait_for(reader.read(1), 2), b"")
        self.assertEqual(list(self.executions), [])

    async def test_public_guests_leave_room_for_local_work_in_the_same_fifo(self):
        first, _ = await self.request({**header("active"), "access": "public"})
        self.assertEqual((await self.receive(first))["status"], "admitted")
        waiting = []
        for index in range(server.MAX_PUBLIC_QUEUED):
            reader, _ = await self.request({**header(f"guest-{index}"), "access": "public"})
            waiting.append(reader)
            await self.queue_length(index + 1)
        refused, _ = await self.request({**header("another"), "access": "public"})
        self.assertEqual((await self.receive(refused))["reason"], "queue_full")
        local, _ = await self.request(header("local"))
        await self.queue_length(len(waiting) + 1)
        self.release_active.set()
        self.assertEqual((await self.receive(first))["status"], "exited")
        for reader in [*waiting, local]:
            self.assertEqual((await self.receive(reader))["status"], "admitted")
            self.assertEqual((await self.receive(reader))["status"], "exited")
        self.assertEqual(self.executions[-1].key, "local")

    async def test_full_global_queue_rejects_another_guest(self):
        first, _ = await self.request(header("active"))
        self.assertEqual((await self.receive(first))["status"], "admitted")
        waiting = []
        for index in range(server.MAX_QUEUED):
            reader, _ = await self.request(header(f"guest-{index}"))
            waiting.append(reader)
            await self.queue_length(index + 1)
        excess, _ = await self.request(header("excess"))
        self.assertEqual((await self.receive(excess))["reason"], "queue_full")
        self.release_active.set()
        self.assertEqual((await self.receive(first))["status"], "exited")
        for reader in waiting:
            self.assertEqual((await self.receive(reader))["status"], "admitted")
            self.assertEqual((await self.receive(reader))["status"], "exited")

    async def test_waiting_limit_is_scoped_to_peer_and_fairness_key(self):
        peer = self.pool.app_uid
        active = ipc.parse_job(header("active"), peer)
        first_guest = ipc.parse_job(header("guest"), peer)
        other_peer = ipc.parse_job(header("guest"), peer + 1)
        self.assertIsNone(self.pool._enqueue(active, asyncio.Event()))
        self.assertIsNone(self.pool._enqueue(first_guest, asyncio.Event()))
        self.assertIsNone(self.pool._enqueue(other_peer, asyncio.Event()))
        self.assertEqual([job for job, _ in self.pool.queue], [first_guest, other_peer])

    async def test_invalid_budget_gets_typed_refusal(self):
        record = header(timeout_ms=ipc.MAX_TIMEOUT_MS + 1)
        reader, _ = await self.request(record)
        self.assertEqual(await self.receive(reader),
                         {"run_id": record["run_id"], "status": "not_admitted", "reason": "invalid"})

    async def test_encoded_reply_fits_limit(self):
        writer = Mock(drain=AsyncMock())
        result = execution.result_for(
            (b"ready\n" + "é".encode() * execution.STDOUT_BYTES,
             "\U0001F600".encode() * execution.STDERR_BYTES), None, "output_limit"
        )
        await ipc.write_frame(writer, {"run_id": uuid.uuid4().hex, **result}, time.monotonic() + 1)
        frame, = writer.write.call_args.args
        size, = ipc.FRAME.unpack_from(frame)
        self.assertEqual(size, len(frame) - ipc.FRAME.size)
        self.assertLessEqual(size, ipc.MAX_REPLY)
