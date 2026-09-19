
from support import APP_DIR, WEB_DIR, VENDOR_DIR
#!/usr/bin/env python3
from contextlib import contextmanager
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import tape_catalog
import tape_monitor


def ready_status() -> dict:
    return {
        "media": {
            "state": "ready",
            "ltfs_mounted": False,
            "maintenance": False,
            "ltfs_transitioning": False,
        }
    }


@contextmanager
def available_start_lock():
    yield object()


class KnownMediaAutoMountTests(unittest.TestCase):
    def setUp(self) -> None:
        self.enabled = tape_monitor.AUTO_MOUNT_KNOWN_MEDIA_ENABLED
        tape_monitor.AUTO_MOUNT_KNOWN_MEDIA_ENABLED = True
        with tape_monitor.AUTO_MOUNT_STATE_LOCK:
            tape_monitor.AUTO_MOUNT_STATE.clear()
            tape_monitor.AUTO_MOUNT_STATE.update({
                "enabled": True,
                "armed": True,
                "phase": "waiting",
                "known_media": None,
                "media_serial": None,
                "message": "等待插入已知磁带",
                "updated_at": None,
                "retry_after_monotonic": 0.0,
            })

    def tearDown(self) -> None:
        tape_monitor.AUTO_MOUNT_KNOWN_MEDIA_ENABLED = self.enabled

    def test_known_media_requires_trusted_catalog_sync(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with mock.patch.object(tape_monitor, "CHECKSUM_DIR", root):
                tape_catalog.record_volume({"media_serial": "TAPE001"}, root)
                self.assertIsNone(tape_monitor.known_media_catalog_record("TAPE001"))
                tape_catalog.record_volume({
                    "media_serial": "TAPE001",
                    "last_catalog_sync_at": "2026-09-03T17:00:00+08:00",
                }, root)
                record = tape_monitor.known_media_catalog_record("TAPE001")
                self.assertEqual(record["media_serial"], "TAPE001")

    @mock.patch.object(tape_monitor, "import_job_active", return_value=False)
    @mock.patch.object(tape_monitor, "register_job_active", return_value=False)
    @mock.patch.object(tape_monitor, "any_tape_job_active", return_value=False)
    def test_ready_known_media_starts_ltfs_once(self, *_checks):
        result = {"media": {"media_serial": "TAPE001"}}
        with mock.patch.object(
            tape_monitor, "control_ltfs_service", return_value=result
        ) as control:
            state = tape_monitor.maybe_auto_mount_known_media(
                ready_status(), now_monotonic=10.0
            )
        control.assert_called_once_with("start", known_media_only=True)
        self.assertEqual(state["phase"], "mounting")
        self.assertEqual(state["media_serial"], "TAPE001")
        self.assertIs(state["known_media"], True)

    @mock.patch.object(tape_monitor, "import_job_active", return_value=False)
    @mock.patch.object(tape_monitor, "register_job_active", return_value=False)
    @mock.patch.object(tape_monitor, "any_tape_job_active", return_value=False)
    def test_unknown_media_is_suppressed_until_removal(self, *_checks):
        error = tape_monitor.AutoMountUnknownMedia("NEW001")
        with mock.patch.object(
            tape_monitor, "control_ltfs_service", side_effect=error
        ) as control:
            first = tape_monitor.maybe_auto_mount_known_media(
                ready_status(), now_monotonic=10.0
            )
            second = tape_monitor.maybe_auto_mount_known_media(
                ready_status(), now_monotonic=20.0
            )
            tape_monitor.maybe_auto_mount_known_media({
                "media": {"state": "empty", "ltfs_mounted": False}
            }, now_monotonic=21.0)
            third = tape_monitor.maybe_auto_mount_known_media(
                ready_status(), now_monotonic=22.0
            )
        self.assertEqual(control.call_count, 2)
        self.assertEqual(first["phase"], "unknown")
        self.assertEqual(second["phase"], "suppressed")
        self.assertEqual(third["phase"], "unknown")
        self.assertEqual(third["media_serial"], "NEW001")

    @mock.patch.object(tape_monitor, "import_job_active", return_value=False)
    @mock.patch.object(tape_monitor, "register_job_active", return_value=False)
    @mock.patch.object(tape_monitor, "any_tape_job_active", return_value=False)
    def test_ready_tape_is_not_remounted_after_a_deliberate_unmount(self, *_checks):
        with tape_monitor.AUTO_MOUNT_STATE_LOCK:
            tape_monitor.AUTO_MOUNT_STATE["armed"] = False
        with mock.patch.object(tape_monitor, "control_ltfs_service") as control:
            state = tape_monitor.maybe_auto_mount_known_media(
                ready_status(), now_monotonic=10.0
            )
        control.assert_not_called()
        self.assertEqual(state["phase"], "suppressed")

    @mock.patch.object(tape_monitor, "any_tape_job_active", return_value=True)
    def test_active_tape_job_defers_without_touching_drive(self, _active):
        with mock.patch.object(tape_monitor, "control_ltfs_service") as control:
            state = tape_monitor.maybe_auto_mount_known_media(
                ready_status(), now_monotonic=10.0
            )
        control.assert_not_called()
        self.assertEqual(state["phase"], "busy")

    def test_control_rejects_unknown_before_persisting_or_starting_service(self):
        media = {"media_serial": "NEW001"}
        with tempfile.TemporaryDirectory() as folder, \
             mock.patch.object(tape_monitor, "tape_start_lock", available_start_lock), \
             mock.patch.object(tape_monitor, "_exact_recovery_pending_media_control", return_value=None), \
             mock.patch.object(tape_monitor, "any_tape_job_active", return_value=False), \
             mock.patch.object(tape_monitor, "register_job_active", return_value=False), \
             mock.patch.object(tape_monitor, "import_job_active", return_value=False), \
             mock.patch.object(tape_monitor, "MAINTENANCE_FLAG", Path(folder) / "maintenance"), \
             mock.patch.object(tape_monitor, "acquire_operation_lock", return_value=object()), \
             mock.patch.object(tape_monitor, "release_operation_lock"), \
             mock.patch.object(tape_monitor, "inspect_media_identity", return_value=media), \
             mock.patch.object(tape_monitor, "known_media_catalog_record", return_value=None), \
             mock.patch.object(tape_monitor.tape_catalog, "set_current_media") as persist, \
             mock.patch.object(tape_monitor, "run") as run:
            with self.assertRaises(tape_monitor.AutoMountUnknownMedia):
                tape_monitor.control_ltfs_service("start", known_media_only=True)
        persist.assert_not_called()
        run.assert_not_called()

    def test_status_api_projection_does_not_mutate_cached_status(self):
        source = {"media": {"state": "ready", "ltfs_mounted": False}}
        with mock.patch.object(tape_monitor, "get_status", return_value=source):
            projected = tape_monitor.status_with_auto_mount()
        self.assertNotIn("auto_mount", source["media"])
        self.assertTrue(projected["media"]["auto_mount"]["enabled"])


if __name__ == "__main__":
    unittest.main()
