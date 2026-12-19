import os
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from sandbox_pool.sandbox import bundle, gvisor_lifecycle, nested_runtime


class RuntimeTests(TestCase):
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
