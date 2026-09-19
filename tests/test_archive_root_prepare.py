from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock


ROOT = APP_DIR
sys.path.insert(0, str(ROOT))

import archive_root
import tape_archive_root_worker
import tape_monitor


class ArchiveRootModuleTests(unittest.TestCase):
    def test_create_is_idempotent_and_validated(self):
        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch.object(archive_root.os.path, "ismount", return_value=True), \
             mock.patch.object(archive_root, "_linux_mount_id", return_value=41):
            root = Path(tmp)
            first = archive_root.ensure_archive_root(root)
            second = archive_root.ensure_archive_root(root)
            checked = archive_root.validate_archive_root(root)
            self.assertTrue(first["created"])
            self.assertFalse(second["created"])
            self.assertFalse(checked["created"])
            self.assertTrue((root / "Archive").is_dir())
            self.assertEqual((root / "Archive").stat().st_mode & 0o777, 0o755)

    def test_symlink_archive_root_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as outside, \
             mock.patch.object(archive_root.os.path, "ismount", return_value=True), \
             mock.patch.object(archive_root, "_linux_mount_id", return_value=41):
            root = Path(tmp)
            (root / "Archive").symlink_to(Path(outside), target_is_directory=True)
            with self.assertRaises((OSError, RuntimeError)):
                archive_root.ensure_archive_root(root)

    def test_cross_mount_archive_root_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch.object(archive_root.os.path, "ismount", return_value=True), \
             mock.patch.object(
                 archive_root,
                 "_linux_mount_id",
                 side_effect=(41, 42),
             ):
            root = Path(tmp)
            with self.assertRaisesRegex(RuntimeError, "越过当前挂载边界"):
                archive_root.ensure_archive_root(root)

    def test_writable_helper_rejects_read_only_namespace(self):
        readonly = mock.Mock(f_flag=getattr(archive_root.os, "ST_RDONLY", 1))
        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch.object(archive_root.os.path, "ismount", return_value=True), \
             mock.patch.object(archive_root.os, "fstatvfs", return_value=readonly), \
             mock.patch.object(archive_root, "_linux_mount_id", return_value=41):
            with self.assertRaisesRegex(RuntimeError, "未获得 LTFS 写权限"):
                archive_root.ensure_archive_root(Path(tmp))

    def test_worker_requires_empty_capabilities_and_no_new_privileges(self):
        safe = """CapInh:\t0000000000000000
CapPrm:\t0000000000000000
CapEff:\t0000000000000000
CapBnd:\t0000000000000000
CapAmb:\t0000000000000000
NoNewPrivs:\t1
"""
        unsafe = safe.replace("CapEff:\t0000000000000000", "CapEff:\t0000000000000001")
        with tempfile.TemporaryDirectory() as tmp:
            status = Path(tmp) / "status"
            status.write_text(safe, encoding="utf-8")
            tape_archive_root_worker.require_confinement(status)
            status.write_text(unsafe, encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "capabilities"):
                tape_archive_root_worker.require_confinement(status)

    def test_archive_worker_uses_shared_fd_safe_validator(self):
        source = (ROOT / "tape_archive_worker.py").read_text(encoding="utf-8")
        self.assertIn("archive_root.validate_archive_root(MOUNT_DIR)", source)
        self.assertNotIn("ARCHIVE_DIR.mkdir(mode=0o755, exist_ok=True)", source)


class MonitorArchiveRootPreparationTests(unittest.TestCase):
    def test_helper_code_is_staged_without_exposing_the_application_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            app = root / "app"
            app.mkdir()
            worker = app / "tape_archive_root_worker.py"
            module = app / "archive_root.py"
            worker.write_text("print('worker')\n", encoding="utf-8")
            module.write_text("VALUE = 1\n", encoding="utf-8")
            runtime = root / "fnos-tape-archive-root-runtime"
            with mock.patch.object(tape_monitor, "APP_DIR", app), \
                 mock.patch.object(tape_monitor, "ARCHIVE_ROOT_WORKER", worker), \
                 mock.patch.object(tape_monitor, "ARCHIVE_ROOT_RUNTIME_DIR", runtime):
                staged = tape_monitor._stage_archive_root_worker()
            self.assertEqual(staged, runtime / worker.name)
            self.assertEqual(staged.read_text(encoding="utf-8"), "print('worker')\n")
            self.assertEqual((runtime / module.name).read_text(encoding="utf-8"), "VALUE = 1\n")
            self.assertEqual(runtime.stat().st_mode & 0o777, 0o500)
            self.assertEqual(staged.stat().st_mode & 0o777, 0o500)
            self.assertEqual((runtime / module.name).stat().st_mode & 0o777, 0o400)
            self.assertEqual({item.name for item in runtime.iterdir()}, {worker.name, module.name})

    def test_existing_root_does_not_launch_writable_helper(self):
        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch.object(archive_root.os.path, "ismount", return_value=True), \
             mock.patch.object(archive_root, "_linux_mount_id", return_value=57), \
             mock.patch.object(tape_monitor, "TAPE_MOUNT_DIR", Path(tmp)), \
             mock.patch.object(tape_monitor, "ARCHIVE_ROOT_DIR", Path(tmp) / "Archive"), \
             mock.patch.object(tape_monitor, "run") as launch:
            (Path(tmp) / "Archive").mkdir()
            tape_monitor._prepare_archive_root()
            launch.assert_not_called()

    def test_missing_root_uses_narrow_transient_helper_then_revalidates(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as app_tmp, \
             mock.patch.object(archive_root.os.path, "ismount", return_value=True), \
             mock.patch.object(archive_root, "_linux_mount_id", return_value=57), \
             mock.patch.object(tape_monitor, "TAPE_MOUNT_DIR", Path(tmp)), \
             mock.patch.object(tape_monitor, "ARCHIVE_ROOT_DIR", Path(tmp) / "Archive"), \
             mock.patch.object(tape_monitor, "APP_DIR", Path(app_tmp)), \
             mock.patch.object(tape_monitor, "ARCHIVE_ROOT_WORKER", Path(app_tmp) / "tape_archive_root_worker.py"), \
             mock.patch.object(tape_monitor, "_stage_archive_root_worker", return_value=Path(app_tmp) / "tape_archive_root_worker.py"), \
             mock.patch.object(tape_monitor.uuid, "uuid4", return_value=mock.Mock(hex="0123456789abcdef")):
            worker = Path(app_tmp) / "tape_archive_root_worker.py"
            worker.write_text("# candidate helper\n", encoding="utf-8")
            launches = []

            def launch(command, timeout):
                launches.append((command, timeout))
                archive_root.ensure_archive_root(Path(tmp))
                return {"ok": True, "output": "created"}

            with mock.patch.object(tape_monitor, "run", side_effect=launch):
                tape_monitor._prepare_archive_root()
            self.assertTrue((Path(tmp) / "Archive").is_dir())
            self.assertEqual(len(launches), 1)
            command, timeout = launches[0]
            self.assertEqual(timeout, 330)
            self.assertIn("--wait", command)
            self.assertIn("--property=CapabilityBoundingSet=", command)
            self.assertIn("--property=PrivateDevices=yes", command)
            writable = [value for value in command if value.startswith("--property=ReadWritePaths=")]
            self.assertEqual(writable, ["--property=ReadWritePaths=" + str(Path(tmp))])

    def test_failed_helper_cannot_create_archive_job(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as app_tmp, \
             mock.patch.object(archive_root.os.path, "ismount", return_value=True), \
             mock.patch.object(archive_root, "_linux_mount_id", return_value=57), \
             mock.patch.object(tape_monitor, "TAPE_MOUNT_DIR", Path(tmp)), \
             mock.patch.object(tape_monitor, "ARCHIVE_ROOT_DIR", Path(tmp) / "Archive"), \
             mock.patch.object(tape_monitor, "APP_DIR", Path(app_tmp)), \
             mock.patch.object(tape_monitor, "ARCHIVE_ROOT_WORKER", Path(app_tmp) / "tape_archive_root_worker.py"), \
             mock.patch.object(tape_monitor, "_stage_archive_root_worker", return_value=Path(app_tmp) / "tape_archive_root_worker.py"), \
             mock.patch.object(tape_monitor.uuid, "uuid4", return_value=mock.Mock(hex="0123456789abcdef")), \
             mock.patch.object(tape_monitor, "run", return_value={"ok": False, "output": "sandbox denied"}):
            (Path(app_tmp) / "tape_archive_root_worker.py").write_text("# helper\n", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "sandbox denied"):
                tape_monitor._prepare_archive_root()
            self.assertFalse((Path(tmp) / "Archive").exists())

    def test_mount_schedules_the_same_narrow_helper_after_ltfs(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as app_tmp, \
             mock.patch.object(tape_monitor, "TAPE_MOUNT_DIR", Path(tmp)), \
             mock.patch.object(tape_monitor, "APP_DIR", Path(app_tmp)), \
             mock.patch.object(tape_monitor, "ARCHIVE_ROOT_WORKER", Path(app_tmp) / "tape_archive_root_worker.py"), \
             mock.patch.object(tape_monitor, "_stage_archive_root_worker", return_value=Path(app_tmp) / "tape_archive_root_worker.py"), \
             mock.patch.object(tape_monitor, "LTFS_SERVICE", "fnos-tape-ltfs.service"), \
             mock.patch.object(tape_monitor.uuid, "uuid4", return_value=mock.Mock(hex="fedcba9876543210")), \
             mock.patch.object(tape_monitor, "run", return_value={"ok": True, "output": "queued"}) as launch:
            (Path(app_tmp) / "tape_archive_root_worker.py").write_text("# helper\n", encoding="utf-8")
            result = tape_monitor._schedule_archive_root_after_mount()
            command = launch.call_args.args[0]
            self.assertEqual(launch.call_args.kwargs["timeout"], 15)
            self.assertNotIn("--wait", command)
            self.assertNotIn("--pipe", command)
            self.assertIn("--no-block", command)
            self.assertIn("--property=After=fnos-tape-ltfs.service", command)
            self.assertIn("--property=Requires=fnos-tape-ltfs.service", command)
            self.assertEqual(result["unit"], "fnos-tape-prepare-root-fedcba987654.service")

    def test_mount_control_queues_archive_root_initializer(self):
        source = (ROOT / "tape_monitor.py").read_text(encoding="utf-8")
        block = source[source.index("def control_ltfs_service"):source.index("def staging_inline_delete_policy")]
        self.assertIn("_schedule_archive_root_after_mount()", block)


if __name__ == "__main__":
    unittest.main()
