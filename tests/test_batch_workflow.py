from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import importlib
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock


class BatchWorkflowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.app = self.root / "app"
        self.staging = self.app / "staging"
        self.jobs = self.app / "jobs"
        self.checksums = self.app / "checksums"
        for path in (self.staging, self.jobs, self.checksums):
            path.mkdir(parents=True, exist_ok=True)
        self.env = mock.patch.dict(os.environ, {
            "TAPE_MONITOR_APP_DIR": str(self.app),
            "TAPE_MONITOR_STAGING_DIR": str(self.staging),
            "TAPE_MONITOR_JOBS_DIR": str(self.jobs),
            "TAPE_MONITOR_CHECKSUM_DIR": str(self.checksums),
            "TAPE_MONITOR_REGISTER_STATE": str(self.jobs / "staging-register.json"),
            "TAPE_MONITOR_BATCH_STATE": str(self.jobs / "staging-register-batch-workflow.json"),
            "TAPE_MONITOR_VERIFY_STATE": str(self.jobs / "tape-verify.json"),
            "TAPE_MONITOR_EJECT_STATE": str(self.jobs / "tape-eject.json"),
            "TAPE_MONITOR_OPERATION_LOCK": str(self.root / "operation.lock"),
            "TAPE_MONITOR_STAGING_OPERATION_LOCK": str(self.root / "staging.lock"),
            "TAPE_MONITOR_START_LOCK": str(self.root / "start.lock"),
            "TAPE_MONITOR_MAINTENANCE_FLAG": str(self.root / "maintenance"),
            "TAPE_MONITOR_PORT": "0",
        })
        self.env.start()
        import tape_catalog
        import tape_monitor
        importlib.reload(tape_catalog)
        self.monitor = importlib.reload(tape_monitor)
        (self.staging / "new.bin").write_bytes(b"new")

    def tearDown(self) -> None:
        self.env.stop()
        self.temp.cleanup()

    def start_all(self) -> dict:
        with mock.patch.object(self.monitor, "ltfs_is_mounted", return_value=True):
            return self.monitor.start_register_batch_workflow(
                ["new.bin"], {"write": True, "verify": True, "eject": True},
            )

    def write_archive_job(
        self,
        archive_id: str,
        *,
        status: str = "passed",
        phase: str = "completed",
        with_result: bool = True,
        created_at: str = "2099-01-01T00:00:00+08:00",
    ) -> dict:
        source = self.staging / "new.bin"
        info = source.lstat()
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        unit = f"fnos-tape-archive-{archive_id.lower()}.service"
        spec = {
            "job_id": archive_id,
            "unit": unit,
            "created_at": created_at,
            "files": ["new.bin"],
            "file_specs": [{
                "path": "new.bin",
                "size": info.st_size,
                "sha256": digest,
                "stat_dev": info.st_dev,
                "stat_ino": info.st_ino,
                "stat_mtime_ns": info.st_mtime_ns,
            }],
            "verification_mode": "quick",
            "media": {"media_serial": "TAPE001"},
        }
        results = []
        if with_result:
            results.append({
                "archive_job_id": archive_id,
                "name": "new.bin",
                "tape_path": "Archive/new.bin",
                "size": info.st_size,
                "sha256": digest,
                "write_status": "passed",
                "quick_verified": True,
            })
        state = {
            "job_id": archive_id,
            "unit": unit,
            "created_at": created_at,
            "updated_at": created_at,
            "status": status,
            "phase": phase,
            "requested_files": ["new.bin"],
            "verification_mode": "quick",
            "media_serial": "TAPE001",
            "write_status": "passed" if status == "passed" else "failed",
            "completed_files": len(results),
            "results": results,
        }
        (self.jobs / f"{archive_id}.spec.json").write_text(
            json.dumps(spec), encoding="utf-8"
        )
        (self.jobs / f"{archive_id}.state.json").write_text(
            json.dumps(state), encoding="utf-8"
        )
        return state

    def test_capacity_error_is_reported_only_after_verify_and_eject(self) -> None:
        workflow = self.start_all()
        job_id = workflow["job_id"]
        self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "starting-register")

        register_id = "20260902T180001-11111111"
        with mock.patch.object(
            self.monitor, "start_register_batch_job",
            return_value={"job_id": register_id, "status": "queued"},
        ):
            self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "registering")
        with mock.patch.object(
            self.monitor, "register_job_snapshot",
            return_value={"job_id": register_id, "status": "passed", "phase": "completed"},
        ):
            self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "starting-archive")

        archive_id = "20260902T180002-22222222"
        with (
            mock.patch.object(self.monitor, "archive_job_snapshot", return_value={"status": "none"}),
            mock.patch.object(self.monitor, "staging_snapshot", return_value={"eligible_files": ["new.bin"]}),
            mock.patch.object(
                self.monitor, "start_archive_job",
                return_value={"job_id": archive_id, "status": "queued"},
            ),
        ):
            self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "writing")

        capacity = {
            "job_id": archive_id,
            "status": "failed",
            "phase": "capacity-exhausted",
            "capacity_exhausted": True,
            "requires_manual_review": False,
            "needs_recovery": False,
            "mutation_started": False,
            "mutation_committed": True,
            "completed_files": 0,
            "unwritten_files": 1,
        }
        with mock.patch.object(self.monitor, "_batch_bound_archive_snapshot", return_value=capacity):
            delayed = self.monitor.reconcile_batch_workflow()
        self.assertEqual(delayed["status"], "running")
        self.assertEqual(delayed["phase"], "starting-verify")
        self.assertTrue(delayed["capacity_exhausted"])
        self.assertEqual(delayed["deferred_error_count"], 1)
        self.assertNotIn("error", delayed)

        verify_id = "20260902T180003-33333333"
        with (
            mock.patch.object(self.monitor, "verify_job_snapshot", return_value={"status": "none"}),
            mock.patch.object(
                self.monitor, "start_verify_job",
                return_value={"job_id": verify_id, "status": "queued", "total_files": 1},
            ),
        ):
            self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "verifying")
        with mock.patch.object(
            self.monitor, "verify_job_snapshot",
            return_value={"job_id": verify_id, "status": "passed", "phase": "completed"},
        ):
            self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "starting-eject")

        eject_id = "20260902T180004-44444444"
        with (
            mock.patch.object(self.monitor, "eject_job_snapshot", return_value={"status": "none"}),
            mock.patch.object(
                self.monitor, "start_eject_job",
                return_value={"job_id": eject_id, "status": "queued"},
            ),
        ):
            self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "ejecting")
        with mock.patch.object(
            self.monitor, "eject_job_snapshot",
            return_value={"job_id": eject_id, "status": "passed", "phase": "completed"},
        ):
            final = self.monitor.reconcile_batch_workflow()
        self.assertEqual(final["status"], "failed")
        self.assertEqual(final["phase"], "completed-with-errors")
        self.assertEqual(final["completed_stages"], ["register", "write", "verify", "eject"])
        self.assertIn("磁带空间不足", final["error"])

    def test_non_capacity_archive_failure_stops_before_verify(self) -> None:
        workflow = self.start_all()
        state = self.monitor._write_batch_workflow_state(
            workflow["job_id"],
            status="running",
            phase="writing",
            current_stage="write",
            register_job_id="20260902T180001-11111111",
            archive_job_id="20260902T180002-22222222",
            completed_stages=["register"],
        )
        unsafe_failure = {
            "job_id": state["archive_job_id"],
            "status": "failed",
            "phase": "failed",
            "requires_manual_review": False,
            "error": "write checksum mismatch",
        }
        with mock.patch.object(self.monitor, "_batch_bound_archive_snapshot", return_value=unsafe_failure):
            final = self.monitor.reconcile_batch_workflow()
        self.assertEqual(final["status"], "failed")
        self.assertEqual(final["phase"], "failed")
        self.assertNotIn("verify_job_id", final)

    def test_writing_uses_exact_bound_archive_when_global_snapshot_points_elsewhere(self) -> None:
        workflow = self.start_all()
        archive_id = "20260902T180002-22222222"
        self.monitor._write_batch_workflow_state(
            workflow["job_id"],
            status="running",
            phase="writing",
            current_stage="write",
            archive_job_id=archive_id,
            completed_stages=["register"],
        )
        self.write_archive_job(archive_id)
        with mock.patch.object(
            self.monitor,
            "archive_job_snapshot",
            return_value={"job_id": "20260902T170000-aaaaaaaa", "status": "passed"},
        ):
            advanced = self.monitor.reconcile_batch_workflow()
        self.assertEqual(advanced["status"], "running")
        self.assertEqual(advanced["phase"], "starting-verify")
        self.assertEqual(advanced["archive_job_id"], archive_id)
        self.assertFalse(advanced["requires_manual_review"])

    def test_batch_verify_starts_for_all_pending_files_on_current_tape(self) -> None:
        workflow = self.start_all()
        archive_id = "20260902T180002-22222222"
        self.write_archive_job(archive_id)
        self.monitor._write_batch_workflow_state(
            workflow["job_id"],
            status="running",
            phase="starting-verify",
            current_stage="verify",
            archive_job_id=archive_id,
            completed_stages=["register", "write"],
        )
        verify_id = "20260902T180003-33333333"
        with (
            mock.patch.object(self.monitor, "verify_job_snapshot", return_value={"status": "none"}),
            mock.patch.object(
                self.monitor,
                "start_verify_job",
                return_value={"job_id": verify_id, "status": "queued", "total_files": 1},
            ) as start_verify,
        ):
            state = self.monitor.reconcile_batch_workflow()
        self.assertEqual(state["phase"], "verifying")
        start_verify.assert_called_once_with(
            None, batch_workflow_job_id=workflow["job_id"]
        )

    def test_operator_recovery_accepts_only_completed_exact_archive(self) -> None:
        workflow = self.start_all()
        archive_id = "20260902T180002-22222222"
        self.write_archive_job(archive_id, created_at=workflow["created_at"])
        running = self.monitor._write_batch_workflow_state(
            workflow["job_id"],
            status="running",
            phase="writing",
            current_stage="write",
            archive_job_id=archive_id,
            register_job_id="20260902T180001-11111111",
            completed_stages=["register"],
        )
        failed = self.monitor._batch_fail(
            running,
            "写入子任务 authority 已变化",
            requires_manual_review=True,
        )
        self.assertTrue(failed["requires_manual_review"])
        with mock.patch.object(
            self.monitor,
            "mounted_media_identity",
            return_value={"media_serial": "TAPE001"},
        ):
            recovered = self.monitor.recover_batch_workflow_archive_authority_failure(
                workflow["job_id"], archive_id, defer_verify=True
            )
        self.assertEqual(recovered["status"], "passed")
        self.assertEqual(recovered["phase"], "completed-with-deferred-verify")
        self.assertEqual(recovered["completed_stages"], ["register", "write"])
        self.assertFalse(recovered["requires_manual_review"])
        self.assertTrue(recovered["verify_deferred_to_manual"])
        self.assertNotIn("error", recovered)
        reread = self.monitor.batch_job_snapshot()
        self.assertEqual(reread, recovered)
        self.assertEqual(reread["phase"], "completed-with-deferred-verify")
        public = self.monitor.public_batch_job_state(recovered)
        self.assertTrue(public["verify_deferred_to_manual"])
        self.assertIn("手动启动", public["message"])

    def test_manual_review_confirmation_stops_batch_and_unlocks_without_followup(self) -> None:
        workflow = self.start_all()
        running = self.monitor._write_batch_workflow_state(
            workflow["job_id"],
            status="running",
            phase="writing",
            current_stage="write",
            register_job_id="20260902T180001-11111111",
            archive_job_id="20260902T180002-22222222",
            completed_stages=["register"],
        )
        failed = self.monitor._batch_fail(
            running,
            "写入子任务 authority 已变化",
            requires_manual_review=True,
        )
        with (
            mock.patch.object(
                self.monitor, "_transient_unit_absence_proven", return_value=True
            ),
            mock.patch.object(self.monitor, "start_verify_job") as start_verify,
            mock.patch.object(self.monitor, "start_eject_job") as start_eject,
        ):
            preflight = self.monitor.create_manual_review_preflight(
                "batch", workflow["job_id"], "browser-session"
            )
            response = self.monitor.resolve_manual_review({
                "confirm": True,
                "preflight_token": preflight["preflight_token"],
                "confirmation": "确认复核",
            }, "browser-session")

        self.assertEqual(preflight["kind"], "batch")
        self.assertEqual(preflight["completed_stage_labels"], ["登记"])
        self.assertEqual(preflight["pending_stage_labels"], ["写入", "回读校验", "退带"])
        self.assertIn("不会自动继续写入、回读校验或退带", preflight["warning"])
        self.assertEqual(response["job"]["status"], "failed")
        self.assertEqual(response["job"]["phase"], "manual-review-resolved")
        self.assertFalse(response["job"]["requires_manual_review"])
        resolved = self.monitor.batch_job_snapshot()
        self.assertEqual(resolved["phase"], "manual-review-resolved")
        self.assertFalse(resolved["requires_manual_review"])
        self.assertFalse(self.monitor.batch_job_active(resolved))
        self.assertEqual(resolved["error"], failed["error"])
        self.assertIn("需手动执行", resolved["message"])
        start_verify.assert_not_called()
        start_eject.assert_not_called()
        backups = list(self.jobs.glob(
            f"{workflow['job_id']}.batch-manual-review-original-*.json"
        ))
        self.assertEqual(len(backups), 1)
        self.assertEqual(
            json.loads(backups[0].read_text(encoding="utf-8")), failed
        )
        self.assertTrue((
            self.jobs / f"{workflow['job_id']}.batch-manual-review-resolution.json"
        ).is_file())


if __name__ == "__main__":
    unittest.main()
