from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import copy
import hashlib
import json
from contextlib import ExitStack
from pathlib import Path
import unittest
from unittest import mock

import test_batch_workflow as batch_fixture
from test_offline_staging_cleanup import _record_and_proof


class AutomaticCleanupTests(batch_fixture.BatchWorkflowTests):
    archive_id = "20260907T200001-aabbcc11"
    verify_id = "20260907T200002-aabbcc22"

    def start_auto(self, names=None, eject=True):
        with mock.patch.object(self.monitor, "ltfs_is_mounted", return_value=True):
            return self.monitor.start_register_batch_workflow(
                names or ["new.bin"], {"write": True, "verify": True, "cleanup": True, "eject": eject},
            )

    def ready(self, names=None):
        state = self.start_auto(names)
        self.write_archive_job(self.archive_id)
        return self.monitor._write_batch_workflow_state(
            state["job_id"], status="running", phase="starting-cleanup", current_stage="cleanup",
            archive_job_id=self.archive_id, verify_job_id=self.verify_id,
            completed_stages=["register", "write", "verify"],
        )

    def verify(self, **updates):
        return {"job_id": self.verify_id, "status": "passed", "phase": "completed",
                "readback_io_mode": "o_direct", "full_readback_verified": True,
                "proof_status": "passed", "requires_manual_review": False, **updates}

    def candidate(self, name="new.bin", archive_id=None, verify_id=None):
        """Actual small NAS file, sidecar, catalog and v4 proof (no tape access)."""
        m = self.monitor
        target = self.staging / name
        if not target.exists():
            target.write_bytes(b"other")
        target.chmod(0o640)
        info = target.stat()
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        record, proof = _record_and_proof(media_serial="TAPE001", tape_path="Archive/" + name,
                                          digest=digest, size=info.st_size)
        record["archive_job_id"] = archive_id or self.archive_id
        record["archive_generation_id"] = record["archive_job_id"] + ":1"
        proof.update(archive_generation_id=record["archive_generation_id"],
                     generation_fingerprint=m.staging_cleanup.archive_generation_fingerprint(record),
                     verification_job_id=verify_id or self.verify_id)
        record_path = m.tape_catalog.media_record_path("TAPE001", "Archive/" + name, self.checksums)
        record_path.parent.mkdir(parents=True, exist_ok=True)
        m.atomic_json_file(record_path, record)
        metadata = {
            "state": "archived", "staging_relative_path": name, "size": info.st_size, "sha256": digest,
            "stat_dev": info.st_dev, "stat_ino": info.st_ino, "stat_mtime_ns": info.st_mtime_ns,
            "tape_path": "Archive/" + name, "archive_job_id": record["archive_job_id"],
            "archive_generation_id": record["archive_generation_id"],
            "cleanup_schema_version": m.staging_cleanup.PROOF_VERSION,
            "cleanup_assurance": m.staging_cleanup.CLEANUP_PROOF_ASSURANCE,
            "cleanup_media_serial": "TAPE001", "cleanup_proof_digest": m.staging_cleanup.proof_digest(proof),
            "readback_io_mode": "o_direct", "readback_status": "passed", "proof_status": "passed",
            "physical_media_read_verified": False, "full_readback_verified": True, "verified": True,
        }
        m.atomic_json_file(target.parent / ("." + target.name + ".meta.json"), metadata)
        with mock.patch.object(m, "ltfs_is_mounted", return_value=False):
            return next(item for item in m._staging_cleanup_candidates()[1] if item["name"] == name)

    def test_opt_in_requires_both_write_and_full_readback(self):
        for write, verify in [(False, False), (True, False), (False, True)]:
            with self.assertRaisesRegex(ValueError, "同时勾选"):
                self.monitor.start_register_batch_workflow(["new.bin"],
                    {"write": write, "verify": verify, "cleanup": True, "eject": False})
        self.assertFalse(self.monitor.BATCH_STATE_FILE.exists())

    def test_old_three_option_spec_and_state_remain_valid_and_default_off(self):
        state = self.start_all()
        self.assertFalse(state["cleanup_requested"])
        spec = self.monitor._trusted_batch_workflow_spec(state["job_id"])
        spec["options"].pop("cleanup")
        state.pop("cleanup_requested")
        self.monitor.atomic_json_file(self.monitor._batch_workflow_spec_path(state["job_id"]), spec)
        self.monitor._write_current_task_state(self.monitor.BATCH_STATE_FILE, state)
        self.assertEqual(self.monitor.reconcile_batch_workflow()["phase"], "starting-register")

    def test_cleanup_runs_only_after_verify_and_before_eject(self):
        state = self.start_auto()
        self.monitor._write_batch_workflow_state(state["job_id"], status="running", phase="verifying",
            current_stage="verify", completed_stages=["register", "write"], verify_job_id=self.verify_id)
        with mock.patch.object(self.monitor, "verify_job_snapshot", return_value=self.verify()):
            after = self.monitor.reconcile_batch_workflow()
        self.assertEqual(after["phase"], "starting-cleanup")
        self.assertEqual(after["completed_stages"], ["register", "write", "verify"])
        after = self.monitor._batch_advance_after_stage(after, "cleanup")
        self.assertEqual(after["phase"], "starting-eject")
        self.assertIn("cleanup", after["completed_stages"])

    def test_verify_failure_keeps_files_and_never_launches_cleanup_or_eject(self):
        state = self.start_auto()
        self.monitor._write_batch_workflow_state(state["job_id"], status="running", phase="verifying",
            current_stage="verify", completed_stages=["register", "write"], verify_job_id=self.verify_id)
        with (mock.patch.object(self.monitor, "verify_job_snapshot", return_value=self.verify(status="failed")),
              mock.patch.object(self.monitor, "start_staging_cleanup_job") as cleanup,
              mock.patch.object(self.monitor, "start_eject_job") as eject):
            self.assertEqual(self.monitor.reconcile_batch_workflow()["status"], "failed")
            cleanup.assert_not_called(); eject.assert_not_called()
        self.assertTrue((self.staging / "new.bin").exists())

    def test_filters_other_batch_even_with_a_valid_readback_proof(self):
        state = self.ready()
        own = self.candidate()
        other = self.candidate("other.bin")
        with mock.patch.object(self.monitor, "verify_job_snapshot", return_value=self.verify()):
            self.assertEqual(self.monitor._batch_cleanup_items(state["job_id"], [own, other]), [own])

    def test_same_name_changed_inode_or_digest_or_source_is_not_deleted(self):
        state = self.ready()
        own = self.candidate()
        for key in ["ino", "size", "mtime_ns", "dev"]:
            changed = copy.deepcopy(own)
            changed["staging_identity"][key] += 1
            with mock.patch.object(self.monitor, "verify_job_snapshot", return_value=self.verify()):
                self.assertEqual(self.monitor._batch_cleanup_items(state["job_id"], [changed]), [])
        spec_path = self.monitor._batch_workflow_spec_path(state["job_id"])
        spec = self.monitor._trusted_batch_workflow_spec(state["job_id"])
        spec["cleanup_sources"]["new.bin"]["stat_ino"] += 1
        self.monitor.atomic_json_file(spec_path, spec)
        with mock.patch.object(self.monitor, "verify_job_snapshot", return_value=self.verify()):
            self.assertEqual(self.monitor._batch_cleanup_items(state["job_id"], [own]), [])

    def test_other_archive_or_old_verify_proof_never_authorizes_batch_cleanup(self):
        state = self.ready()
        for kwargs in [{"archive_id": "20260906T200001-aabbcc11"}, {"verify_id": "20260906T200002-aabbcc22"}]:
            own = self.candidate(**kwargs)
            with mock.patch.object(self.monitor, "verify_job_snapshot", return_value=self.verify()):
                self.assertEqual(self.monitor._batch_cleanup_items(state["job_id"], [own]), [])

    def test_current_verify_must_be_bound_full_readback_with_proof(self):
        state = self.ready()
        own = self.candidate()
        for changed in [{"job_id": "20260906T200002-aabbcc22"}, {"status": "running"},
                        {"readback_io_mode": "buffered"}, {"proof_status": "pending"},
                        {"full_readback_verified": False}, {"requires_manual_review": True}]:
            with (mock.patch.object(self.monitor, "verify_job_snapshot", return_value=self.verify(**changed)),
                  self.assertRaisesRegex(RuntimeError, "完整回读子任务")):
                self.monitor._batch_cleanup_items(state["job_id"], [own])

    def test_batch_options_and_initial_identity_cannot_be_forged(self):
        state = self.start_all()
        self.monitor._write_batch_workflow_state(state["job_id"], cleanup_requested=True)
        self.assertTrue(self.monitor.reconcile_batch_workflow()["requires_manual_review"])
        spec_path = self.monitor._batch_workflow_spec_path(state["job_id"])
        spec = self.monitor._trusted_batch_workflow_spec(state["job_id"])
        spec["options"]["cleanup"] = True
        self.monitor.atomic_json_file(spec_path, spec)
        with self.assertRaisesRegex(RuntimeError, "冻结的暂存文件身份"):
            self.monitor._trusted_batch_workflow_spec(state["job_id"])

    def test_scoped_preflight_and_admission_bind_child_before_launch(self):
        state = self.ready()
        own = self.candidate()
        self.candidate("other.bin")
        m = self.monitor
        worker_file = (APP_DIR / "tape_staging_cleanup_worker.py")
        runtime = {"staging": self.staging, "jobs": self.jobs, "checksums": self.checksums,
                   "runtime": self.app, "worker": worker_file}
        def launch(command, **_):
            if command[0] == "systemd-run":
                current = m.batch_job_snapshot()
                self.assertEqual(current["phase"], "cleaning")
                child_spec = m._read_trusted_json_file(self.jobs / (current["cleanup_job_id"] + ".staging-cleanup.json"))
                self.assertEqual([item["name"] for item in child_spec["items"]], ["new.bin"])
                self.assertEqual(child_spec["candidate_digest"], current["cleanup_candidate_digest"])
                self.assertEqual(child_spec["launch_nonce"], current["cleanup_launch_nonce"])
            return {"ok": True, "output": "", "returncode": 0}
        with (mock.patch.object(m, "ltfs_is_mounted", return_value=False),
              mock.patch.object(m, "verify_job_snapshot", return_value=self.verify()),
              mock.patch.object(m, "STAGING_CLEANUP_WORKER", worker_file),
              mock.patch.object(m, "_stage_offline_staging_cleanup_runtime", return_value=runtime),
              mock.patch.object(m, "run", side_effect=launch)):
            preflight = m.create_staging_cleanup_preflight(state["job_id"], batch_workflow_job_id=state["job_id"])
            self.assertEqual(preflight["file_count"], 1)
            self.assertEqual(preflight["retained_files"], 0)
            child = m.start_staging_cleanup_job({"confirm": True, "confirmation": "确认删除",
                "preflight_token": preflight["preflight_token"]}, state["job_id"], batch_workflow_job_id=state["job_id"])
        self.assertEqual(child["total_files"], 1)
        with (mock.patch.object(m, "staging_cleanup_job_snapshot", return_value=child),
              mock.patch.object(m, "start_staging_cleanup_job") as relaunch):
            self.assertEqual(m.reconcile_batch_workflow()["phase"], "cleaning")
            relaunch.assert_not_called()
        child.update(status="passed", phase="completed", completed_files=1)
        with mock.patch.object(m, "staging_cleanup_job_snapshot", return_value=child):
            self.assertEqual(m.reconcile_batch_workflow()["phase"], "starting-eject")
        self.assertTrue((self.staging / "other.bin").exists())

    def test_preflight_token_cannot_cross_manual_and_batch_admission(self):
        state = self.ready()
        self.candidate()
        m = self.monitor
        with (mock.patch.object(m, "ltfs_is_mounted", return_value=False),
              mock.patch.object(m, "verify_job_snapshot", return_value=self.verify())):
            p = m.create_staging_cleanup_preflight(state["job_id"], batch_workflow_job_id=state["job_id"])
            with self.assertRaisesRegex(ValueError, "批处理授权不匹配"):
                m.start_staging_cleanup_job({"confirm": True, "confirmation": "确认删除", "preflight_token": p["preflight_token"]}, state["job_id"])

    def test_capacity_skip_still_cleans_verified_subset_before_final_error(self):
        (self.staging / "unwritten.bin").write_bytes(b"keep")
        state = self.ready(["new.bin", "unwritten.bin"])
        self.candidate()
        m = self.monitor
        state = m._write_batch_workflow_state(state["job_id"], capacity_exhausted=True,
            unwritten_files=1, deferred_error_count=1)
        with (mock.patch.object(m, "ltfs_is_mounted", return_value=False),
              mock.patch.object(m, "verify_job_snapshot", return_value=self.verify())):
            p = m.create_staging_cleanup_preflight(state["job_id"], batch_workflow_job_id=state["job_id"])
        self.assertEqual((p["file_count"], p["retained_files"]), (1, 1))
        state = m._write_batch_workflow_state(state["job_id"], cleanup_files=1, cleanup_retained_files=1)
        self.assertEqual(m._batch_advance_after_stage(state, "cleanup")["phase"], "starting-eject")
        final = m._batch_advance_after_stage(m.batch_job_snapshot(), "eject")
        self.assertEqual(final["phase"], "completed-with-errors")
        self.assertIn("磁带空间不足", final["error"])
        self.assertTrue((self.staging / "unwritten.bin").exists())

    def test_no_candidates_never_launches_cleanup(self):
        state = self.ready()
        m = self.monitor
        with (mock.patch.object(m, "ltfs_is_mounted", return_value=False),
              mock.patch.object(m, "verify_job_snapshot", return_value=self.verify()),
              mock.patch.object(m, "start_staging_cleanup_job") as cleanup):
            after = m.reconcile_batch_workflow()
        self.assertEqual(after["phase"], "starting-eject")
        self.assertEqual(after["cleanup_retained_files"], 1)
        cleanup.assert_not_called()

    def test_changed_cleanup_child_blocks_eject_and_does_not_retry(self):
        state = self.ready()
        m = self.monitor
        m._write_batch_workflow_state(state["job_id"], phase="cleaning",
            cleanup_job_id="20260907T200003-aabbcc33", cleanup_candidate_digest="a"*64,
            cleanup_launch_nonce="b"*64, cleanup_files=1, cleanup_retained_files=0)
        with (mock.patch.object(m, "staging_cleanup_job_snapshot", return_value={"status": "none"}),
              mock.patch.object(m, "start_staging_cleanup_job") as cleanup,
              mock.patch.object(m, "start_eject_job") as eject):
            self.assertTrue(m.reconcile_batch_workflow()["requires_manual_review"])
            cleanup.assert_not_called(); eject.assert_not_called()


if __name__ == "__main__":
    unittest.main()
