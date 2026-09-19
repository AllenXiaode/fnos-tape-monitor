
from support import APP_DIR, WEB_DIR, VENDOR_DIR
from contextlib import ExitStack, nullcontext
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import tape_monitor as monitor
import tape_reload_worker as worker


def result(text="", code=0):
    return {"ok": code == 0, "returncode": code, "timed_out": False, "output": text}


EJECTED = result("Not Ready: Logical unit not ready, initializing command required", 2)
ABSENT = result("Not Ready: Medium not present", 2)
LOADING = result("Not Ready: Logical unit is in process of becoming ready", 2)
INQUIRY = result("PQual=0  PDT=1  RMB=1\nVendor identification: IBM\nProduct identification: ULTRIUM-HH6\nUnit serial number: REPLACE_WITH_DRIVE_SERIAL")


class ReloadStatusTests(unittest.TestCase):
    def test_only_initializing_required_is_reloadable(self):
        self.assertTrue(worker.reloadable_ready_result(EJECTED))
        for r in (ABSENT, LOADING, result(), result("unit attention", 6),
                  {**EJECTED, "timed_out": True}, {**EJECTED, "returncode": 124}):
            self.assertFalse(worker.reloadable_ready_result(r), r)

    def test_status_distinguishes_ejected_from_actually_loading(self):
        self.assertEqual(monitor.classify_unmounted_media(EJECTED, result())[0], "ejected")
        self.assertEqual(monitor.classify_unmounted_media(LOADING, result())[0], "loading")
        self.assertEqual(monitor.classify_unmounted_media(ABSENT, result())[0], "empty")
        self.assertEqual(monitor.classify_unmounted_media(result(), result())[0], "ready")

    def test_empty_authority_wins(self):
        self.assertEqual(monitor.classify_unmounted_media(EJECTED, result("DR_OPEN"))[0], "empty")

    def test_ejected_arms_but_does_not_automatically_load_or_mount(self):
        with mock.patch.object(monitor, "AUTO_MOUNT_KNOWN_MEDIA_ENABLED", True), mock.patch.object(monitor, "control_ltfs_service") as mount:
            state = monitor.maybe_auto_mount_known_media({"media": {"state": "ejected", "ltfs_mounted": False}})
            self.assertEqual(state["phase"], "waiting")
            mount.assert_not_called()

    def test_reload_is_a_conflicting_tape_task(self):
        names = ("delete_job_snapshot", "format_job_snapshot", "staging_cleanup_job_snapshot", "verify_job_snapshot", "archive_job_snapshot", "batch_job_snapshot", "eject_job_snapshot")
        with ExitStack() as stack:
            for name in names:
                stack.enter_context(mock.patch.object(monitor, name, return_value={"status": "none"}))
            stack.enter_context(mock.patch.object(monitor, "reload_job_snapshot", return_value={"status": "running"}))
            self.assertTrue(monitor.any_tape_job_active())

    def test_reload_logs_are_recognized(self):
        self.assertEqual(monitor._task_log_file_kind("20260907T210000-1234abcd.reload.state.json", {}), ("reload", False))


class ReloadWorkerTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.job = "20260907T210000-1234abcd"
        self.spec = {"job_id": self.job, "unit": f"fnos-tape-reload-{self.job.lower()}.service", "created_at": "2026-09-07T21:00:00+08:00", "drive_serial": "REPLACE_WITH_DRIVE_SERIAL", "sg_device": "/dev/sg4"}
        self.path = self.root / (self.job + ".reload.json")
        worker.atomic_json(self.path, self.spec)
        self.digest = hashlib.sha256(self.path.read_bytes()).hexdigest()
        self.state = self.root / "tape-reload.json"
        self.history = self.root / (self.job + ".reload.state.json")
        for p in (self.state, self.history):
            worker.atomic_json(p, {**self.spec, "status": "queued", "load_attempted": False})
        for key, value in {"JOBS_DIR": self.root, "STATE_FILE": self.state, "OPERATION_LOCK": self.root / "operation.lock", "STAGING_LOCK": self.root / "staging.lock", "MAINTENANCE_FLAG": self.root / "maintenance", "MOUNT_DIR": self.root / "mount"}.items():
            self.stack.enter_context(mock.patch.object(worker, key, value))
        self.stack.enter_context(mock.patch.object(worker.time, "sleep"))
        self.ready = [EJECTED, LOADING, result()]
        self.load = result("SCSI Status: Good")
        self.inquiry = INQUIRY
        self.ltfs = result("inactive", 3)
        self.commands = []
        self.stack.enter_context(mock.patch.object(worker, "run_command", side_effect=self.fake_command))

    def fake_command(self, args, _timeout):
        self.commands.append(args)
        if args[0] == "systemctl": return self.ltfs
        if args[0] == "sg_inq": return self.inquiry
        if args[0] == "sg_raw": return self.load
        if args[0] == "sg_turs": return self.ready.pop(0)
        raise AssertionError(args)

    def loads(self):
        return [a for a in self.commands if a[0] == "sg_raw"]

    def execute(self):
        return worker.main(str(self.path), self.digest)

    def test_success_is_one_load_and_readiness_not_command_ack(self):
        self.assertEqual(self.execute(), 0)
        self.assertEqual(self.loads(), [["sg_raw", "--timeout=120", "/dev/sg4", "1b", "01", "00", "00", "01", "00"]])
        state = json.loads(self.state.read_text())
        self.assertEqual(state["status"], "passed")
        self.assertTrue(state["load_attempted"])
        self.assertEqual(len([a for a in self.commands if a[0] == "sg_turs"]), 3)

    def test_removed_cartridge_never_loads(self):
        self.ready = [ABSENT]
        self.assertEqual(self.execute(), 1)
        self.assertFalse(self.loads())

    def test_already_ready_never_loads(self):
        self.ready = [result()]
        self.assertEqual(self.execute(), 1)
        self.assertFalse(self.loads())

    def test_second_drive_model_uses_exact_serial_and_tape_type(self):
        self.inquiry = result(INQUIRY["output"].replace("ULTRIUM-HH6", "ULT3580-HH6"))
        self.assertEqual(self.execute(), 0)
        self.assertEqual(len(self.loads()), 1)

    def test_disk_with_matching_serial_never_receives_load(self):
        self.inquiry = result(INQUIRY["output"].replace("PDT=1", "PDT=0"))
        self.assertEqual(self.execute(), 1)
        self.assertFalse(self.loads())

    def test_wrong_device_never_loads(self):
        self.inquiry = result(INQUIRY["output"].replace("REPLACE_WITH_DRIVE_SERIAL", "OTHER"))
        self.assertEqual(self.execute(), 1)
        self.assertFalse(self.loads())

    def test_active_ltfs_never_loads(self):
        self.ltfs = result("active")
        self.assertEqual(self.execute(), 1)
        self.assertFalse(self.loads())

    def test_maintenance_never_loads(self):
        (self.root / "maintenance").touch()
        self.assertEqual(self.execute(), 1)
        self.assertFalse(self.loads())

    def test_load_failure_has_no_retry(self):
        self.load = result("load failed", 2)
        self.assertEqual(self.execute(), 1)
        self.assertEqual(len(self.loads()), 1)

    def test_timeout_is_failure_not_success(self):
        self.ready = [EJECTED, LOADING]
        with mock.patch.object(worker, "READY_TIMEOUT_SECONDS", 0):
            self.assertEqual(self.execute(), 1)
        self.assertEqual(len(self.loads()), 1)
        self.assertIn("超时", json.loads(self.state.read_text())["error"])

    def test_duplicate_worker_never_sends_second_load(self):
        self.assertEqual(self.execute(), 0)
        with self.assertRaisesRegex(RuntimeError, "不会重复"):
            self.execute()
        self.assertEqual(len(self.loads()), 1)

    def test_tampered_spec_never_sends_load(self):
        with self.assertRaisesRegex(ValueError, "内容已变化"):
            worker.main(str(self.path), "0" * 64)
        self.assertFalse(self.loads())


class ReloadAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        for name in ("tape_start_lock", "operation_lock", "staging_operation_lock"):
            self.stack.enter_context(mock.patch.object(monitor, name, side_effect=lambda: nullcontext()))
        self.conflicts = self.stack.enter_context(mock.patch.object(monitor, "_ensure_no_conflicting_tape_job"))
        self.stack.enter_context(mock.patch.object(monitor, "playback_activity_snapshot", return_value={"active": False}))
        self.mounted = self.stack.enter_context(mock.patch.object(monitor, "ltfs_is_mounted", return_value=False))
        self.stack.enter_context(mock.patch.object(monitor, "ltfs_service_activity", return_value={"active": "inactive"}))
        self.stack.enter_context(mock.patch.object(worker, "require_drive"))
        self.stack.enter_context(mock.patch.object(monitor, "_set_auto_mount_state"))
        for key, value in {"JOBS_DIR": self.root, "RELOAD_STATE_FILE": self.root / "tape-reload.json", "RELOAD_WORKER": Path(worker.__file__)}.items():
            self.stack.enter_context(mock.patch.object(monitor, key, value))
        self.ready = EJECTED
        self.calls = []
        def run(args, **_kwargs):
            self.calls.append(args)
            if args[0] == "lsscsi": return result("[0:0:4:0] tape IBM ULTRIUM-HH6 H991 /dev/st0 /dev/sg4")
            if args[0] == "sg_turs": return self.ready
            if args[0] == "systemd-run": return result("Running as unit")
            raise AssertionError(args)
        self.stack.enter_context(mock.patch.object(monitor, "run", side_effect=run))

    def test_admits_queued_worker_with_no_automatic_restart(self):
        state = monitor.start_reload_job({"confirm": True})
        self.assertEqual(state["status"], "queued")
        command = next(a for a in self.calls if a[0] == "systemd-run")
        self.assertIn("--property=Restart=no", command)
        self.assertEqual(len(command[-1]), 64)
        self.assertEqual(json.loads(monitor.RELOAD_STATE_FILE.read_text())["job_id"], state["job_id"])
        self.assertFalse(any(a[0] == "sg_raw" for a in self.calls))

    def test_mounted_rejected_before_device_access(self):
        self.mounted.return_value = True
        with self.assertRaisesRegex(RuntimeError, "LTFS"):
            monitor.start_reload_job({"confirm": True})
        self.assertFalse(self.calls)

    def test_busy_rejected_before_device_access(self):
        self.conflicts.side_effect = RuntimeError("task busy")
        with self.assertRaisesRegex(RuntimeError, "busy"):
            monitor.start_reload_job({"confirm": True})
        self.assertFalse(self.calls)

    def test_removed_between_page_and_click_is_rejected(self):
        self.ready = ABSENT
        with self.assertRaisesRegex(RuntimeError, "已取走"):
            monitor.start_reload_job({"confirm": True})
        self.assertFalse(any(a[0] == "systemd-run" for a in self.calls))

    def test_confirmation_and_no_device_override(self):
        for body in ({}, {"confirm": False}, {"confirm": True, "sg_device": "/dev/sg0"}):
            with self.assertRaises(ValueError): monitor.start_reload_job(body)
        self.assertFalse(self.calls)


if __name__ == "__main__":
    unittest.main()
