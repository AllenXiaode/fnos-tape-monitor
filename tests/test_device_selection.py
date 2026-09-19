"""Regression coverage for keeping a second drive separate from the first."""
from support import APP_DIR
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import tape_monitor
from tape_devices import configured_devices, read_only_mode


class DeviceSelectionTests(unittest.TestCase):
    def setUp(self):
        self.env = {"TAPE_MONITOR_ST_DEVICE": "/dev/st1", "TAPE_MONITOR_NST_DEVICE": "/dev/nst1", "TAPE_MONITOR_SG_DEVICE": "/dev/sg5"}

    def test_explicit_second_drive_wins_even_when_sysfs_lists_production_first(self):
        listing = "[0:0:22:0] tape IBM ULTRIUM-HH6 H991 /dev/st0 /dev/sg4\n[0:0:23:0] tape IBM ULT3580-HH6 G9P1 /dev/st1 /dev/sg5"
        with patch.dict(os.environ, self.env):
            self.assertEqual(tape_monitor.detect_devices(listing), ("/dev/st1", "/dev/nst1", "/dev/sg5"))

    def test_partial_configuration_cannot_fall_back_to_first_drive(self):
        for missing in self.env:
            with self.subTest(missing=missing):
                with self.assertRaises(ValueError):
                    configured_devices({k: v for k, v in self.env.items() if k != missing})

    def test_reject_mismatched_or_unsafe_nodes(self):
        for key, value in (("TAPE_MONITOR_NST_DEVICE", "/dev/nst0"), ("TAPE_MONITOR_SG_DEVICE", "/dev/sda"), ("TAPE_MONITOR_ST_DEVICE", "/dev/st1/../st0")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                configured_devices({**self.env, key: value})

    def test_native_deployment_keeps_existing_default(self):
        self.assertIsNone(configured_devices({}))


class DockerDirectoryTests(unittest.TestCase):
    def load_prepare(self):
        # The executable entrypoint prepends its installed app path. Keep that
        # out of later tests, which must import the checkout under test.
        with patch.object(sys, "path", list(sys.path)):
            return runpy.run_path(str(APP_DIR.parent / "deploy/docker/entrypoint.py"))["prepare_state_directory"]

    def test_fresh_bind_directories_get_required_permissions(self):
        prepare = self.load_prepare()
        with tempfile.TemporaryDirectory() as tmp:
            for private, mode in ((False, 0o750), (True, 0o700)):
                path = Path(tmp) / str(private)
                path.mkdir(mode=0o755)
                path.chmod(0o755)
                prepare(path, private=private)
                self.assertEqual(path.stat().st_mode & 0o777, mode)

    def test_existing_unsafe_data_and_symlinks_are_not_silently_repaired(self):
        prepare = self.load_prepare()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cache"
            path.mkdir()
            path.chmod(0o755)
            (path / "keep").write_text("existing data")
            with self.assertRaises(RuntimeError):
                prepare(path, private=True)
            self.assertEqual((path / "keep").read_text(), "existing data")
            self.assertEqual(path.stat().st_mode & 0o777, 0o755)
            link = Path(tmp) / "alias"
            link.symlink_to(path, target_is_directory=True)
            with self.assertRaises(RuntimeError):
                prepare(link)


class DockerReadOnlyTests(unittest.TestCase):
    def test_bad_mode_cannot_silently_enable_writes(self):
        self.assertFalse(read_only_mode({}))
        self.assertTrue(read_only_mode({"TAPE_MONITOR_READ_ONLY": "1"}))
        with self.assertRaises(ValueError):
            read_only_mode({"TAPE_MONITOR_READ_ONLY": "readonly"})

    def test_write_entrypoints_reject_before_lock_or_worker_launch(self):
        calls = [
            lambda: tape_monitor.create_format_preflight("127.0.0.1"),
            lambda: tape_monitor.start_format_job({}, "127.0.0.1"),
            lambda: tape_monitor.start_archive_job([]),
            lambda: tape_monitor.start_archive_batch_workflow([], {}, "TAPE"),
            lambda: tape_monitor.create_directory_delete_preflight("Archive/example", "127.0.0.1"),
            lambda: tape_monitor.start_tape_directory_delete_job({}, "127.0.0.1"),
            lambda: tape_monitor.start_tape_delete_job({}),
            lambda: tape_monitor.continue_or_release_task("archive", "job"),
            tape_monitor._prepare_archive_root,
        ]
        with patch.dict(os.environ, {"TAPE_MONITOR_READ_ONLY": "1"}), \
             patch.object(tape_monitor, "run") as launch, \
             patch.object(tape_monitor, "tape_start_lock") as lock:
            for call in calls:
                with self.subTest(call=call), self.assertRaisesRegex(RuntimeError, "只读磁带机"):
                    call()
            launch.assert_not_called()
            lock.assert_not_called()

    def test_read_only_mount_never_queues_archive_initializer(self):
        with patch.object(tape_monitor, "READ_ONLY", True), patch.object(tape_monitor, "run") as run:
            self.assertTrue(tape_monitor._schedule_archive_root_after_mount()["skipped"])
            run.assert_not_called()
        with patch.object(tape_monitor, "READ_ONLY", False):
            self.assertTrue(tape_monitor.tape_access_policy({"write_protect": "1"})["read_only"])
            self.assertFalse(tape_monitor.tape_access_policy({"write_protect": "0"})["read_only"])

    def test_mount_requires_physical_protection_and_matching_drive(self):
        base = {"TAPE_MONITOR_ST_DEVICE": "/dev/st1", "TAPE_MONITOR_NST_DEVICE": "/dev/nst1",
                "TAPE_MONITOR_SG_DEVICE": "/dev/sg5", "TAPE_MONITOR_EXPECTED_DRIVE_SERIAL": "TESTDRIVE002",
                "TAPE_MONITOR_READ_ONLY": "1"}
        for serial, wp, allowed in [("TESTDRIVE002", "1", True), ("TESTDRIVE002", "0", False),
                                     ("TESTDRIVE002", "unknown", False), ("wrong", "1", False)]:
            def query(args, **kwargs):
                output = f"Unit serial number: {serial}\n" if args[0] == "sg_inq" else f"Write protect: {wp}\n"
                return subprocess.CompletedProcess(args, 0, stdout=output)
            with self.subTest(serial=serial, wp=wp), patch.dict(os.environ, base), \
                 patch.object(sys, "path", sys.path.copy()), \
                 patch.object(subprocess, "run", side_effect=query), patch.object(os, "execv") as execute:
                if allowed:
                    runpy.run_path(str(APP_DIR.parent / "deploy/docker/ltfs-mount.py"))
                    self.assertIn("ro", execute.call_args.args[1])
                    self.assertEqual(os.environ["TAPE_MONITOR_LTFS_PROTECTED_READ"], "1")
                else:
                    with self.assertRaises(SystemExit):
                        runpy.run_path(str(APP_DIR.parent / "deploy/docker/ltfs-mount.py"))
                    execute.assert_not_called()

    def test_container_paths_and_environment_serialization(self):
        with patch.object(sys, "path", sys.path.copy()):
            module = runpy.run_path(str(APP_DIR.parent / "deploy/docker/entrypoint.py"))
        build = module["container_environment"]
        env = build({"TAPE_MONITOR_READ_ONLY": "1", "TAPE_MONITOR_MAX_FILE_BYTES": "123456"})
        self.assertEqual(env["TAPE_MONITOR_READ_ONLY"], "1")
        self.assertEqual(env["TAPE_MONITOR_MAX_FILE_BYTES"], "123456")
        for key, value in [("TAPE_MONITOR_STAGING_DIR", "/elsewhere"), ("TAPE_MONITOR_PORT", "19096")]:
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "fixed inside"):
                build({key: value})
        line = module["systemd_environment_line"]({"TAPE_MONITOR_EXAMPLE": '100% $name "quoted"'})
        self.assertIn('100%% $name \\"quoted\\"', line)
        with self.assertRaises(ValueError):
            module["systemd_environment_line"]({"TAPE_MONITOR_EXAMPLE": "first\nsecond"})
