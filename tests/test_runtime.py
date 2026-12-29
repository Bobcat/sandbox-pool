import io
import json
import os
from pathlib import Path
import tarfile
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from sandbox_pool.sandbox import bundle, gvisor_lifecycle, nested_runtime


class RuntimeTests(TestCase):
    def test_guest_images_have_the_python_platform_directory_and_only_their_required_libraries(self):
        libs = {"lib/x86_64-linux-gnu/libtinfo.so.6", "lib/x86_64-linux-gnu/libreadline.so.8",
                "lib/x86_64-linux-gnu/libcrypto.so.3"}
        python_only_lib = "lib/x86_64-linux-gnu/libfixture.so.1"
        extension = "usr/lib/python3.12/lib-dynload/fixture.so"
        with TemporaryDirectory() as tmp:
            assets = Path(tmp)
            bash_only = {"usr/bin/jq", "lib/x86_64-linux-gnu/libjq.so.1"}
            interpreter = "usr/bin/python3.12"
            for name in bash_only | {interpreter}:
                path = assets / "image" / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"fixture")
            with tarfile.open(assets / bundle.PYTHON_LIBS_NAME, "w") as tar:
                for name in sorted(libs | {extension, python_only_lib}):
                    member = tarfile.TarInfo(name)
                    member.size = 3
                    tar.addfile(member, io.BytesIO(b"lib"))
            for profile in ("bash", "python", "bash_python"):
                work = assets / profile
                root = work / "rootfs"
                (root / "usr/bin").mkdir(parents=True)
                with (patch.object(bundle, "IMAGE_HASHES", {interpreter: ""}),
                      patch.object(bundle, "BASH_IMAGE_HASHES", dict.fromkeys(bash_only))):
                    bundle.stage_bundle(assets, work, profile)
                with self.subTest(profile=profile):
                    config = json.loads((work / "config.json").read_text())
                    mounts = {m["destination"]: m for m in config["mounts"]}
                    for path, mode in (("/input", "ro"), ("/output", "rw")):
                        self.assertTrue((root / path[1:]).is_dir())
                        self.assertEqual(mounts[path], {
                            "destination": path, "source": "/job" + path, "type": "bind",
                            "options": ["bind", mode, "nosuid", "nodev", "noexec"],
                        })
                    self.assertEqual(mounts["/tmp"]["type"], "tmpfs")
                    self.assertIn("size=256k", mounts["/tmp"]["options"])
                    for name in libs:
                        self.assertTrue((root / name).is_file())
                    for name in bash_only:
                        self.assertEqual((root / name).is_file(), profile != "python")
                    self.assertEqual((root / python_only_lib).is_file(), profile != "bash")
                    directory = root / "usr/lib/python3.12/lib-dynload"
                    self.assertTrue(directory.is_dir())
                    self.assertEqual(list(directory.iterdir()), [] if profile == "bash" else [root / extension])
                    alias = root / "usr/bin/python3"
                    self.assertEqual(alias.exists(), profile == "bash_python")
                    if profile == "bash_python":
                        self.assertFalse(alias.is_symlink())
                        self.assertTrue(alias.samefile(root / interpreter))

    def test_nested_worker_rechecks_absence_size_and_seals_before_gvisor(self):
        for profile in bundle.PROFILES:
            with TemporaryDirectory() as tmp, patch.object(os, "statvfs") as flags:
                root = Path(tmp)
                sealed = nested_runtime._SEALED_STAT
                flags.return_value = Mock(f_flag=sealed)
                nested_runtime._verify_inputs(root, profile, 0)
                with self.assertRaises(FileNotFoundError):
                    nested_runtime._verify_inputs(root, profile, 2)
                chat = root / "chat.json"
                chat.write_bytes(b"{}")
                nested_runtime._verify_inputs(root, profile, 2)
                self.assertEqual(flags.call_args.args, (chat,))
                for size in (0, 1, 3):
                    with self.assertRaises(RuntimeError):
                        nested_runtime._verify_inputs(root, profile, size)
                for flag in (os.ST_RDONLY, os.ST_NOEXEC, os.ST_NOSUID, os.ST_NODEV):
                    flags.side_effect = [Mock(f_flag=sealed), Mock(f_flag=sealed ^ flag)]
                    with self.assertRaisesRegex(RuntimeError, "Invalid chat mount"):
                        nested_runtime._verify_inputs(root, profile, 2)

    def test_incomplete_bash_library_set_fails_before_launch(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive = root / bundle.PYTHON_LIBS_NAME
            with tarfile.open(archive, "w") as tar:
                for name in ("libtinfo.so.6", "libreadline.so.8"):
                    tar.addfile(tarfile.TarInfo(f"lib/x86_64-linux-gnu/{name}"))
            with self.assertRaisesRegex(RuntimeError, "Missing required libraries"):
                bundle._stage_archive_libs(archive, root, only=bundle.BASH_ARCHIVE_LIBS)

    def test_wait_preserves_the_exit_status_even_at_old_reserved_codes(self):
        for code in (0, 40, 41):
            with self.subTest(code=code), patch.object(os, "waitpid", return_value=(123, code << 8)):
                self.assertEqual(gvisor_lifecycle.wait_for_sentry(123, 1, lambda: None), code)

    def test_every_profile_uses_the_same_network_and_directfs_policy(self):
        args = bundle.runtime_command(Path("/assets"), Path("/work"))
        self.assertIn("--network=none", args)
        self.assertIn("--directfs=false", args)

    def test_runtime_requires_subordinate_ids_and_pinned_sentry_executable(self):
        sentry = gvisor_lifecycle.RuntimeIdentity("sentry", 23, (32768,) * 4, (32768,) * 4, 0, 2, 1)
        gofer = gvisor_lifecycle.RuntimeIdentity("gofer", 24, (1,) * 4, (1,) * 4, 0, 2, 1)
        group = Path("/fake-cgroup")
        pin = Path("/assets/runtime/gvisor-bin/gvisor_sentry")
        with patch.object(gvisor_lifecycle, "runtime_members", return_value=[sentry, gofer]):
            with patch.object(Path, "samefile", return_value=True) as matches:
                nested_runtime.verify_runtime_members(group, 23, 1, executable=pin)
                matches.assert_called_once_with(pin)
            with patch.object(Path, "samefile", return_value=False):
                with self.assertRaisesRegex(RuntimeError, "pinned executable"):
                    nested_runtime.verify_runtime_members(group, 23, 1, executable=pin)
            with self.assertRaisesRegex(RuntimeError, "subordinate credentials"):
                nested_runtime.verify_runtime_members(group, 23, 2, executable=pin)
