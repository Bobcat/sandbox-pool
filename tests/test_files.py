import io
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from sandbox_pool import files
from sandbox_pool.sandbox import collector
from tests.live_smoke import file_record as record


class FileTests(unittest.TestCase):
    def setUp(self):
        self.work = Path(self.enterContext(TemporaryDirectory()))
        self.snapshot = self.work / "snapshot"
        self.output = self.work / "output"
        self.output.mkdir()
        (self.work / "input").mkdir()

    def collect(self, count=0, size=0):
        with io.BytesIO() as data:
            root = os.open(self.output, os.O_RDONLY | os.O_DIRECTORY)
            try:
                collector.write_tree(root, data, count, size)
            finally:
                os.close(root)
            return data.getvalue()

    def test_roundtrip_preserves_bytes_names_and_directory_times(self):
        original = record("input/Q&A.pdf", b"\xff\0")
        tree = record("output/é + (1)", None, -123456789) + record("output/é + (1)/test", b"\0\xff")
        self.snapshot.write_bytes(original + tree)
        with patch.object(os, "chown") as chown:
            usage = files.populate(self.snapshot, self.work, 32768)
        self.assertEqual(chown.call_count, 3)
        chown.assert_called_with(self.output / "é + (1)/test", 32768, 32768)
        self.assertEqual(usage, (1, 2))
        self.assertEqual((self.work / "input/Q&A.pdf").read_bytes(), b"\xff\0")
        self.assertEqual(self.collect(*usage), tree)
        (self.output / "é + (1)/test").unlink()
        os.utime(self.output / "é + (1)", ns=(0, 0))
        self.assertEqual(self.collect(*usage), record("output/é + (1)", None, 0))
        (self.output / "é + (1)").rmdir()
        self.assertEqual(self.collect(*usage), b"")

    def test_paths_have_bounded_components_depth_and_utf8_size(self):
        path = "input/" + ("a" * 255 + "/") * 3 + "é" * 125
        self.assertEqual(len(path.encode()), files.MAX_PATH)
        files.check_path(path)
        files.check_path("output/" + "a/" * 15 + "x")
        for bad in (path + "x", "output/" + "a/" * 16 + "x", "/input/x", "tmp/x", "input",
                    "output//x", "output/x/", "input/../x", "output/./x", "input/" + "é" * 128):
            with self.subTest(path=bad), self.assertRaises(ValueError):
                files.check_path(bad)
        for char in "\\<>%#?|*[];\x60\n\t\0\u00a0\u202e":
            with self.subTest(char=char), self.assertRaises(ValueError):
                files.check_path("input/a" + char + "b")

    def test_invalid_or_incomplete_trees_never_pass_validation(self):
        file = record("output/a", b"b")
        for bad in (b"x", file[:-1], file * 2, record("input/a/b"), file + record("output/a/b"),
                    files.HEADER.pack(1, 0, 0) + b"\xff", files.HEADER.pack(8, -2, 0) + b"output/a",
                    b"".join(record(f"output/{i}") for i in range(files.MAX_ENTRIES + 1))):
            self.snapshot.write_bytes(bad)
            with self.subTest(length=len(bad)), self.snapshot.open("rb") as source, self.assertRaises(ValueError):
                list(files.records(source))

    def test_only_output_within_remaining_quota_can_be_delivered(self):
        for result, usage in ((record("input/z"), (0, 0)), (record("output/a"), (256, 0)),
                              (record("output/a", b"x"), (1, files.MAX_BYTES))):
            (self.work / "returned").write_bytes(result)
            with self.assertRaises(ValueError):
                files.read_returned(self.work, usage)

    def test_collector_rejects_links_special_files_and_invalid_names(self):
        outside = self.work / "outside"
        outside.write_bytes(b"private")
        entry = self.output / "test"
        for create in (lambda: entry.symlink_to(outside), lambda: entry.symlink_to(self.work / "input"),
                       lambda: entry.hardlink_to(outside), lambda: os.mkfifo(entry)):
            create()
            with self.assertRaises(ValueError):
                self.collect()
            entry.unlink()
        (self.output / "invalid#name").touch()
        with self.assertRaises(ValueError):
            self.collect()

    def test_combined_quotas_count_directories_and_sparse_file_size(self):
        (self.output / "empty").mkdir()
        with (self.output / "file").open("xb") as target:
            target.truncate(1)
        self.collect(254, files.MAX_BYTES - 1)
        for usage in ((255, 0), (1, files.MAX_BYTES)):
            with self.assertRaises(files.QuotaExceeded):
                self.collect(*usage)
        os.truncate(self.output / "file", files.MAX_BYTES + 1)
        with self.assertRaises(files.QuotaExceeded):
            self.collect()
