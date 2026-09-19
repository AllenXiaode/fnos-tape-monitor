from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR
import fcntl
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import unittest
from unittest import mock

import test_per_file_verify as verify_fixture


class ConcurrentRegistrationTests(verify_fixture.PerFileVerifyTests):
    def launch_registration(self, name='fresh.bin'):
        m = self.monitor
        path = self.staging / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_bytes(b'new movie')
        with mock.patch.object(m, 'REGISTER_WORKER', (APP_DIR / 'tape_stage_register_worker.py')), \
             mock.patch.object(m, 'run', return_value={'ok': True, 'output': ''}):
            return m.start_register_batch_job([name])

    def register_worker(self):
        import tape_stage_register_worker
        worker = importlib.reload(tape_stage_register_worker)
        worker.REGISTER_LOCK = self.root / 'register.lock'
        return worker

    def test_new_registration_does_not_take_operation_lock_or_change_queue(self):
        self.prepare_running()
        m = self.monitor
        paths = [m.BATCH_STATE_FILE, m.VERIFY_STATE_FILE,
                 m._per_file_plan_path(m.batch_job_snapshot()['job_id'])]
        before = {p: p.read_bytes() for p in paths}
        with m.OPERATION_LOCK.open('a+') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            job = self.launch_registration()
            self.assertTrue(job['staging_only'])
            spec_path = self.jobs / (job['job_id'] + '.register.json')
            self.assertEqual(self.read(spec_path)['protected_names'], ['new.bin', 'second.bin'])
            worker = self.register_worker()
            original = worker.hash_stable_file
            def hash_without_staging_lock(*args, **kwargs):
                with m.staging_operation_lock():
                    pass
                return original(*args, **kwargs)
            with mock.patch.object(worker, 'hash_stable_file', side_effect=hash_without_staging_lock):
                self.assertEqual(worker.main(str(spec_path)), 0)
        self.assertEqual(before, {p: p.read_bytes() for p in paths})
        self.assertTrue(self.read(m.REGISTER_STATE_FILE)['staging_only'])
        self.assertEqual(self.read(self.staging / '.fresh.bin.meta.json')['state'], 'staged')

    def test_original_scope_and_path_prefixes_are_never_registered(self):
        self.prepare_running()
        for name in ['new.bin', 'second.bin', 'new.bin/nested']:
            with self.subTest(name=name), self.assertRaisesRegex(RuntimeError, '原回读队列'):
                self.monitor._staging_only_registration_scope([name])
        self.assertEqual(self.monitor._staging_only_registration_scope(['new.bin2']), ['new.bin', 'second.bin'])

    def test_other_busy_tasks_manual_review_and_reserved_queue_still_block(self):
        self.prepare_running()
        m = self.monitor
        for kind in ['archive', 'eject', 'reload', 'delete', 'format', 'import', 'register']:
            with self.subTest(kind=kind), mock.patch.object(m, kind+'_job_snapshot', return_value={'status':'running'}):
                with self.assertRaises(RuntimeError): m._staging_only_registration_scope(['fresh.bin'])
        with mock.patch.object(m, 'verify_job_snapshot', return_value={'status':'failed','requires_manual_review':True}):
            with self.assertRaisesRegex(RuntimeError, '人工复核'): m._staging_only_registration_scope(['fresh.bin'])
        with mock.patch.object(m, 'task_control_snapshot', return_value={'status':'paused'}):
            with self.assertRaisesRegex(RuntimeError, '保留'): m._staging_only_registration_scope(['fresh.bin'])

    def test_old_batch_and_verification_specs_cannot_be_replaced(self):
        self.prepare_running()
        m = self.monitor
        before = m.BATCH_STATE_FILE.read_bytes()
        with self.assertRaises(RuntimeError):
            m.start_register_batch_workflow(['new.bin'], {'write':True,'verify':True,'cleanup':True,'eject':True})
        self.assertEqual(before, m.BATCH_STATE_FILE.read_bytes())
        spec_path = self.jobs / (m.verify_job_snapshot()['job_id']+'.verify.json')
        spec_path.unlink()
        with self.assertRaises(OSError): m._staging_only_registration_scope(['fresh.bin'])

    def test_register_does_not_interrupt_next_verify_or_eject(self):
        self.prepare_running(False, True)
        m = self.monitor
        registration = self.launch_registration()
        self.pass_current(); m.reconcile_batch_workflow()
        with mock.patch.object(m,'VERIFY_WORKER',(APP_DIR / 'tape_verify_worker.py')), \
             mock.patch.object(m,'ensure_proof_namespace',return_value={}), \
             mock.patch.object(m,'_verify_worker_launch_command',return_value=['isolated-test']), \
             mock.patch.object(m,'run',return_value={'ok':True,'output':''}):
            after = m.reconcile_batch_workflow()
        self.assertEqual(after['phase'], 'verifying', after)
        self.assertEqual(m.verify_job_snapshot()['tape_path'], self.paths[1])
        self.pass_current(); m.reconcile_batch_workflow(); state = m.reconcile_batch_workflow()
        self.assertEqual(state['phase'], 'starting-eject')
        with mock.patch.object(m,'EJECT_WORKER',(APP_DIR / 'tape_eject_worker.py')), \
             mock.patch.object(m,'run',return_value={'ok':True,'output':'[0:0:0:0] tape IBM ULTRIUM /dev/st0 /dev/sg4','returncode':0}):
            after = m.reconcile_batch_workflow()
        self.assertEqual(after['phase'], 'ejecting', after)
        self.assertEqual(m.register_job_snapshot()['job_id'], registration['job_id'])

    def test_batch_cleanup_continues_with_registration_and_only_deletes_old_scope(self):
        self.prepare_running(); m = self.monitor
        registration = self.launch_registration()
        self.pass_current(); m.reconcile_batch_workflow()
        child, cleanup_spec = self.launch_real_cleanup()
        after = m.batch_job_snapshot()
        spec = self.read(cleanup_spec)
        self.assertEqual([i['name'] for i in spec['items']], ['new.bin'])
        # Publish new metadata between preflight/launch and the actual cleanup.
        worker = self.register_worker()
        self.assertEqual(worker.main(str(self.jobs/(registration['job_id']+'.register.json'))), 0)
        self.assertTrue((self.staging/'.fresh.bin.meta.json').is_file())
        self.assertTrue((self.staging/'fresh.bin').is_file())
        self.assertEqual(m.batch_job_snapshot()['job_id'], after['job_id'])
        if sys.platform.startswith('linux'):
            import tape_staging_cleanup_worker
            cleanup_worker=importlib.reload(tape_staging_cleanup_worker)
            with mock.patch.object(cleanup_worker.signal,'signal'), mock.patch.object(cleanup_worker,'require_unprivileged_runtime'):
                self.assertEqual(cleanup_worker.main(str(cleanup_spec)),0,self.read(cleanup_worker.STATE_FILE))
            self.assertFalse((self.staging/'new.bin').exists())
            self.assertTrue((self.staging/'fresh.bin').exists())
            self.assertTrue((self.staging/'.fresh.bin.meta.json').exists())

    def test_non_independent_registration_cannot_bypass_any_guard(self):
        m = self.monitor
        job = self.launch_registration()
        with mock.patch.object(m, 'any_tape_job_active', return_value=False):
            with self.assertRaises(RuntimeError): m._ensure_no_conflicting_tape_job()
            m._ensure_no_conflicting_tape_job(allow_staging_registration=True)
            spec_path = self.jobs/(job['job_id']+'.register.json')
            spec = self.read(spec_path); spec['staging_only'] = False
            m.atomic_json_file(spec_path,spec)
            with self.assertRaises(RuntimeError): m._ensure_no_conflicting_tape_job(allow_staging_registration=True)

    def test_legacy_worker_still_holds_exclusive_tape_lock(self):
        job = self.launch_registration(); m=self.monitor
        spec_path=self.jobs/(job['job_id']+'.register.json')
        spec=self.read(spec_path);spec['staging_only']=False;m.atomic_json_file(spec_path,spec)
        worker=self.register_worker()
        with m.operation_lock(), mock.patch.object(worker,'hash_stable_file') as hash_file:
            self.assertEqual(worker.main(str(spec_path)),2)
        hash_file.assert_not_called()

    def test_live_register_lock_prevents_false_orphan_reconciliation(self):
        m=self.monitor;job=self.launch_registration()
        job.update(status='running',updated_at='2000-01-01T00:00:00+00:00')
        with mock.patch.object(m,'REGISTER_LOCK',self.root/'register.lock'), mock.patch.object(m,'run',return_value={'output':'inactive'}):
            with m.REGISTER_LOCK.open('a+') as fd:
                fcntl.flock(fd,fcntl.LOCK_EX)
                self.assertEqual(m.reconcile_active_job(job,m.REGISTER_STATE_FILE),job)

    def test_short_registration_commit_contention_is_waited_out(self):
        m = self.monitor
        ready = threading.Event()
        def short_commit():
            with m.STAGING_OPERATION_LOCK.open('a+') as fd:
                fcntl.flock(fd, fcntl.LOCK_EX)
                ready.set(); time.sleep(0.2)
        thread = threading.Thread(target=short_commit)
        thread.start(); self.assertTrue(ready.wait(2))
        try:
            with m.staging_operation_lock(wait_seconds=2) as lease:
                lease.require_live()
        finally:
            thread.join(2)

    def test_worker_waits_for_cleanup_then_rejects_modified_copy(self):
        self.prepare_running()
        job = self.launch_registration(); m = self.monitor
        worker = self.register_worker(); original = worker.hash_stable_file
        def mutate(*args, **kwargs):
            result = original(*args, **kwargs)
            (self.staging/'fresh.bin').write_bytes(b'copy resumed after hash')
            return result
        with mock.patch.object(worker,'hash_stable_file',side_effect=mutate):
            self.assertEqual(worker.main(str(self.jobs/(job['job_id']+'.register.json'))), 1)
        self.assertFalse((self.staging/'.fresh.bin.meta.json').exists())
        self.assertEqual(m.verify_job_snapshot()['status'],'running')

    def test_worker_commit_waits_without_holding_tape_lock(self):
        self.prepare_running(); job = self.launch_registration(); m=self.monitor
        spec_path = self.jobs/(job['job_id']+'.register.json')
        env = {**os.environ, 'TAPE_MONITOR_REGISTER_LOCK':str(self.root/'register.lock')}
        with m.STAGING_OPERATION_LOCK.open('a+') as fd:
            fcntl.flock(fd, fcntl.LOCK_EX)
            process = subprocess.Popen([sys.executable, str((APP_DIR / 'tape_stage_register_worker.py')),str(spec_path)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                deadline=time.monotonic()+5
                while time.monotonic()<deadline and self.read(m.REGISTER_STATE_FILE).get('phase')!='hashing':
                    time.sleep(0.02)
                self.assertIsNone(process.poll())
                self.assertFalse((self.staging/'.fresh.bin.meta.json').exists())
                with m.operation_lock(): pass
                fcntl.flock(fd,fcntl.LOCK_UN)
                out,err=process.communicate(timeout=5)
                self.assertEqual(process.returncode,0,(out,err))
            finally:
                if process.poll() is None:
                    process.terminate(); process.communicate(timeout=5)
        self.assertTrue((self.staging/'.fresh.bin.meta.json').is_file())


if __name__ == '__main__':
    unittest.main()
