from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR
import copy
import hashlib
import importlib
import json
import sys
from contextlib import ExitStack
from pathlib import Path
import unittest
from unittest import mock

import test_batch_workflow as batch_fixture
import test_batch_autocleanup as cleanup_fixture
from test_register_request_guard import _handler


class PerFileVerifyTests(unittest.TestCase):
    setUpBase = batch_fixture.BatchWorkflowTests.setUp
    tearDown = batch_fixture.BatchWorkflowTests.tearDown
    candidate = cleanup_fixture.AutomaticCleanupTests.candidate
    write_archive_job = batch_fixture.BatchWorkflowTests.write_archive_job
    archive_id = '20260908T150001-1234abcd'
    verify_id = '20260908T150002-1234abcd'

    def setUp(self):
        self.setUpBase()
        self.staging.chmod(0o750)
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        m = self.monitor
        self.media = {'media_serial': 'TAPE001', 'mount_session_id': 'a'*64}
        for name, value in [('mounted_media_identity', self.media), ('ltfs_is_mounted', True),
                            ('mounted_tape_record_status', {'available': True}), ('_transient_unit_absence_proven', True)]:
            self.stack.enter_context(mock.patch.object(m, name, return_value=value))
        self.paths = ['Archive/new.bin', 'Archive/second.bin']
        self.candidate('new.bin'); self.candidate('second.bin')
        self.stack.enter_context(mock.patch.object(m, 'pending_full_verify_paths', return_value=self.paths))
        self.stack.enter_context(mock.patch.object(m, 'checksum_area_snapshot', return_value={}))
        self.counter = 0
        self.launches = []

    def start(self, cleanup=True, eject=True):
        return self.monitor.start_verify_batch_workflow(self.paths, {'cleanup':cleanup,'eject':eject}, 'TAPE001')

    def read(self, path):
        return json.loads(path.read_text())

    def fake_verify(self, paths, *, batch_workflow_job_id):
        m = self.monitor
        state, spec = m._per_file_child_authority(batch_workflow_job_id, 'verify')
        plan = m._per_file_plan(state, spec)
        item = plan['items'][state['verify_queue_completed_files']]
        self.assertEqual(paths, [item['tape_path']])
        self.counter += 1
        job_id = f'20260908T1600{self.counter:02d}-1234abcd'
        unit = 'fnos-tape-verify-' + job_id.lower() + '.service'
        child_spec = {'job_id':job_id,'unit':unit,'media_serial':'TAPE001','items':[{
            **item,'cleanup_binding_required':False,'cleanup_binding':None}]}
        child = {'job_id':job_id,'unit':unit,'status':'running','phase':'reading','media_serial':'TAPE001',
            'readback_io_mode':'o_direct','total_files':1,'completed_files':0,'failed_files':0,
            'current_bytes':0,'current_size':item['size'],'total_bytes':item['size'],'tape_path':item['tape_path'],
            'created_at':state['created_at'],'updated_at':state['updated_at'],'started_at':state['created_at'],
            'pause_supported':True,'requires_manual_review':False}
        m.atomic_json_file(self.jobs/(job_id+'.verify.json'),child_spec)
        m.atomic_json_file(m.VERIFY_STATE_FILE,child)
        m._bind_archive_workflow_child(batch_workflow_job_id,'verify',job_id)
        self.launches.append(('verify',item['tape_path']))
        return child

    def prepare_running(self, cleanup=True, eject=True):
        self.start(cleanup,eject)
        self.monitor.reconcile_batch_workflow()
        with mock.patch.object(self.monitor,'start_verify_job',side_effect=self.fake_verify):
            state = self.monitor.reconcile_batch_workflow()
        self.assertEqual(state['phase'],'verifying')
        return state

    def pass_current(self, **updates):
        m=self.monitor
        child=self.read(m.VERIFY_STATE_FILE)
        child.update(status='passed',phase='completed',full_readback_verified=True,readback_status='passed',
            proof_status='passed',verified=True,completed_files=1,passed_files=1,**updates)
        m.atomic_json_file(m.VERIFY_STATE_FILE,child)
        candidate=self.candidate(child['tape_path'][8:],verify_id=child['job_id'])
        return child,candidate

    def test_new_dialog_scope_is_frozen_and_both_followups_default_off(self):
        state=self.start(False,False)
        spec=self.monitor._trusted_batch_workflow_spec(state['job_id'])
        self.assertEqual(spec['workflow_kind'],'verify')
        self.assertEqual(spec['names'],self.paths)
        self.assertEqual(spec['options'],{'write':False,'verify':True,'cleanup':False,'eject':False})
        self.assertNotIn('cleanup_sources',spec)

    def test_opt_in_freezes_exact_staging_source_identity(self):
        state=self.start()
        spec=self.monitor._trusted_batch_workflow_spec(state['job_id'])
        self.assertEqual(set(spec['cleanup_sources']),{'new.bin','second.bin'})
        self.assertEqual(spec['cleanup_sources']['new.bin']['stat_ino'],(self.staging/'new.bin').stat().st_ino)

    def test_wrong_tape_or_changed_pending_set_rejected_before_persist(self):
        for paths,serial in [(self.paths,'WRONG'),([self.paths[0]],'TAPE001')]:
            with self.assertRaises(RuntimeError):
                self.monitor.start_verify_batch_workflow(paths,{'cleanup':True,'eject':True},serial)
        self.assertFalse(self.monitor.BATCH_STATE_FILE.exists())

    def test_unverified_file_never_starts_cleanup_or_next_file(self):
        state=self.prepare_running()
        with mock.patch.object(self.monitor,'create_staging_cleanup_preflight') as clean:
            self.assertEqual(self.monitor.reconcile_batch_workflow(),state)
        clean.assert_not_called()
        self.assertEqual(self.launches,[('verify',self.paths[0])])

    def test_passed_file_cleanup_scope_contains_only_this_file(self):
        self.prepare_running()
        child,own=self.pass_current()
        state=self.monitor.reconcile_batch_workflow()
        other=self.candidate('second.bin',verify_id=child['job_id'])
        self.assertEqual(state['phase'],'starting-cleanup')
        self.assertEqual(self.monitor._batch_cleanup_items(state['job_id'],[own,other]),[own])
        self.assertEqual(self.monitor._batch_cleanup_allowed_names(state['job_id'],self.monitor._trusted_batch_workflow_spec(state['job_id'])),{'new.bin'})

    def test_replaced_source_and_old_proof_are_never_deleted(self):
        self.prepare_running(); child,own=self.pass_current(); state=self.monitor.reconcile_batch_workflow()
        changed=copy.deepcopy(own);changed['staging_identity']['ino']+=1
        self.assertEqual(self.monitor._batch_cleanup_items(state['job_id'],[changed]),[])
        old=self.candidate('new.bin',verify_id='20260907T160001-1234abcd')
        self.assertEqual(self.monitor._batch_cleanup_items(state['job_id'],[old]),[])

    def test_wrong_child_spec_or_queue_digest_fails_closed(self):
        state=self.prepare_running();child,_=self.pass_current()
        path=self.jobs/(child['job_id']+'.verify.json');spec=self.read(path)
        spec['items'][0]['tape_path']=self.paths[1];self.monitor.atomic_json_file(path,spec)
        with self.assertRaises(RuntimeError):self.monitor._per_file_verified_child(state,self.monitor._trusted_batch_workflow_spec(state['job_id']))
        plan=self.monitor._per_file_plan_path(state['job_id']);data=self.read(plan);data['selection']['items'].reverse();self.monitor.atomic_json_file(plan,data)
        with self.assertRaises(RuntimeError):self.monitor._per_file_plan(state,self.monitor._trusted_batch_workflow_spec(state['job_id']))

    def test_cleaning_must_finish_before_next_verify_and_eject(self):
        state=self.prepare_running();child,_=self.pass_current();state=self.monitor.reconcile_batch_workflow()
        cleanup={'job_id':'20260908T170001-1234abcd','unit':'fnos-tape-staging-cleanup-20260908t170001-1234abcd.service','status':'running','completed_files':0}
        state=self.monitor._write_batch_workflow_state(state['job_id'],phase='cleaning',cleanup_job_id=cleanup['job_id'],cleanup_current_files=1)
        with mock.patch.object(self.monitor,'_batch_cleanup_snapshot',return_value=cleanup),mock.patch.object(self.monitor,'start_verify_job',side_effect=self.fake_verify):
            self.assertEqual(self.monitor.reconcile_batch_workflow()['phase'],'cleaning')
            self.assertEqual(len(self.launches),1)
            cleanup.update(status='passed',completed_files=1)
            state=self.monitor.reconcile_batch_workflow()
            self.assertEqual(state['phase'],'starting-verify');self.assertEqual(state['cleanup_files'],1)
            self.assertEqual(state['verify_queue_completed_files'],1)
            state=self.monitor.reconcile_batch_workflow()
            self.assertEqual(self.launches[-1],('verify',self.paths[1]))
        self.assertNotIn('eject',state['completed_stages'])

    def test_no_cleanup_runs_all_files_then_eject_with_full_queue_totals(self):
        state=self.prepare_running(cleanup=False)
        self.pass_current();state=self.monitor.reconcile_batch_workflow()
        self.assertEqual(state['verify_queue_completed_files'],1)
        with mock.patch.object(self.monitor,'start_verify_job',side_effect=self.fake_verify):self.monitor.reconcile_batch_workflow()
        self.pass_current();state=self.monitor.reconcile_batch_workflow();state=self.monitor.reconcile_batch_workflow()
        self.assertEqual(state['phase'],'starting-eject')
        self.assertEqual(state['verify_queue_total_files'],2)
        self.assertEqual(state['verify_queue_completed_bytes'],state['verify_queue_total_bytes'])
        self.assertEqual(state['completed_stages'],['verify'])
        self.monitor._per_file_child_authority(state['job_id'],'eject')

    def test_failed_readback_keeps_current_file_and_never_cleans_or_ejects(self):
        self.prepare_running();child=self.read(self.monitor.VERIFY_STATE_FILE)
        child.update(status='failed',phase='failed',error='SHA mismatch')
        self.monitor.atomic_json_file(self.monitor.VERIFY_STATE_FILE,child)
        with mock.patch.object(self.monitor,'start_staging_cleanup_job') as cleanup,mock.patch.object(self.monitor,'start_eject_job') as eject:
            self.assertEqual(self.monitor.reconcile_batch_workflow()['status'],'failed')
            cleanup.assert_not_called();eject.assert_not_called()
        self.assertTrue((self.staging/'new.bin').exists())

    def test_monitor_restart_preserves_plan_and_cursor_without_duplicate_launch(self):
        state=self.prepare_running();self.pass_current();state=self.monitor.reconcile_batch_workflow()
        restored=importlib.reload(self.monitor)
        with mock.patch.object(restored,'mounted_tape_record_status',return_value={'available':True}):
            spec=restored._trusted_batch_workflow_spec(state['job_id'])
            self.assertEqual(len(restored._per_file_plan(restored.batch_job_snapshot(),spec)['items']),2)
            restored._per_file_cleanup_authority(state['job_id'])

    def test_pause_holds_current_child_and_cleanup_cursor(self):
        state=self.prepare_running()
        self.monitor.request_task_pause('verify',state['verify_job_id'])
        reserved=self.monitor.task_control_snapshot()
        self.assertEqual(reserved['batch']['verify_queue_completed_files'],0)
        self.assertEqual(self.monitor.reconcile_batch_workflow()['status'],'paused')
        self.assertTrue(reserved['batch']['cleanup_requested']);self.assertTrue(reserved['batch']['eject_requested'])

    def test_new_register_and_archive_requests_opt_into_per_file_without_rewriting_old_specs(self):
        with mock.patch.object(self.monitor,'ltfs_is_mounted',return_value=True):
            state=self.monitor.start_register_batch_workflow(['new.bin'],{'write':True,'verify':True,'cleanup':True,'eject':True},per_file_cleanup=True)
        self.assertEqual(self.monitor._trusted_batch_workflow_spec(state['job_id'])['cleanup_mode'],'per-file')

    def test_same_origin_and_explicit_confirmation_required_for_new_endpoint(self):
        payload={'confirm':True,'paths':self.paths,'options':{'cleanup':True,'eject':True},'media_serial':'TAPE001'}
        with mock.patch.object(self.monitor,'start_verify_batch_workflow',return_value={'job_id':'test'}) as start:
            for body,origin in [({**payload,'confirm':False},'http://localhost'),(payload,'http://evil.test')]:
                handler=_handler(host='localhost',origin=origin)
                handler.path='/api/tape/verify-workflow'
                handler.read_json_body=mock.Mock(return_value=body)
                handler.send_bytes=mock.Mock()
                handler.do_POST()
            start.assert_not_called()

    def test_confirmed_verify_endpoint_routes_exact_frozen_selection(self):
        handler=_handler(host='127.0.0.1:19092',origin='http://127.0.0.1:19092')
        handler.path='/api/tape/verify-workflow'
        handler.read_json_body=mock.Mock(return_value={'confirm':True,'paths':self.paths,'media_serial':'TAPE001','options':{'cleanup':True,'eject':True}})
        handler.send_bytes=mock.Mock()
        with mock.patch.object(self.monitor,'start_verify_batch_workflow',return_value={'status':'queued'}) as start:
            handler.do_POST()
        self.assertEqual(handler.send_bytes.call_args.args[0],202)
        start.assert_called_once_with(self.paths,{'cleanup':True,'eject':True},'TAPE001')

    def test_bad_passed_child_authority_stops_parent_instead_of_waiting_forever(self):
        state=self.prepare_running();child,_=self.pass_current()
        path=self.jobs/(child['job_id']+'.verify.json');spec=self.read(path)
        spec['items'][0]['tape_path']=self.paths[1];self.monitor.atomic_json_file(path,spec)
        result=self.monitor.reconcile_batch_workflow()
        self.assertEqual(result['status'],'failed')
        self.assertTrue(result['requires_manual_review'])

    def test_invalid_parent_spec_stops_without_uncaught_exception(self):
        state=self.start();p=self.monitor._batch_workflow_spec_path(state['job_id']);spec=self.read(p)
        spec['options']['verify']=False;self.monitor.atomic_json_file(p,spec)
        after=self.monitor.reconcile_batch_workflow()
        self.assertEqual(after['status'],'failed');self.assertTrue(after['requires_manual_review'])

    def test_lost_verify_launch_reply_keeps_exact_child_without_duplicate_launch(self):
        self.start();self.monitor.reconcile_batch_workflow()
        def launch_then_disconnect(*args,**kwargs):
            self.fake_verify(*args,**kwargs)
            raise RuntimeError('launch reply lost')
        with mock.patch.object(self.monitor,'start_verify_job',side_effect=launch_then_disconnect) as launch:
            result=self.monitor.reconcile_batch_workflow()
            self.assertEqual(result['phase'],'verifying')
            self.assertEqual(self.monitor.reconcile_batch_workflow()['verify_job_id'],result['verify_job_id'])
            launch.assert_called_once()

    def launch_real_cleanup(self):
        m=self.monitor;state=m.batch_job_snapshot()
        worker_file=(APP_DIR / 'tape_staging_cleanup_worker.py')
        runtime={'staging':self.staging,'jobs':self.jobs,'checksums':self.checksums,'runtime':self.app,'worker':worker_file}
        with mock.patch.object(m,'ltfs_is_mounted',return_value=False),mock.patch.object(m,'STAGING_CLEANUP_WORKER',worker_file),mock.patch.object(m,'_stage_offline_staging_cleanup_runtime',return_value=runtime),mock.patch.object(m,'run',return_value={'ok':True,'output':'','returncode':0}):
            preflight=m.create_staging_cleanup_preflight(state['job_id'],batch_workflow_job_id=state['job_id'])
            self.assertEqual(preflight['file_count'],1)
            child=m.start_staging_cleanup_job({'confirm':True,'confirmation':'确认删除','preflight_token':preflight['preflight_token']},state['job_id'],batch_workflow_job_id=state['job_id'])
        return child,self.jobs/(child['job_id']+'.staging-cleanup.json')

    @unittest.skipUnless(sys.platform.startswith('linux'), 'real cleanup requires Linux renameat2; run on isolated NAS fixtures')
    def test_real_cleanup_transaction_removes_one_fixture_before_next_read(self):
        self.prepare_running();self.pass_current();self.monitor.reconcile_batch_workflow()
        child,spec_path=self.launch_real_cleanup()
        self.assertEqual([x['name'] for x in self.read(spec_path)['items']],['new.bin'])
        import tape_staging_cleanup_worker
        worker=importlib.reload(tape_staging_cleanup_worker)
        # Only the Linux capability sandbox is mocked; the real deletion,
        # proof validation, journal and identity-CAS run on tiny temp fixtures.
        with mock.patch.object(worker.signal,'signal'),mock.patch.object(worker,'require_unprivileged_runtime'):
            result=worker.main(str(spec_path))
            self.assertEqual(result,0,self.read(worker.STATE_FILE))
        self.assertFalse((self.staging/'new.bin').exists())
        self.assertTrue((self.staging/'second.bin').exists())
        after=self.monitor.reconcile_batch_workflow()
        self.assertEqual(after['phase'],'starting-verify',after)
        self.assertEqual(after['cleanup_files'],1)
        self.assertEqual(after['verify_queue_completed_files'],1)
        with mock.patch.object(self.monitor,'start_verify_job',side_effect=self.fake_verify):
            self.monitor.reconcile_batch_workflow()
        self.assertEqual(self.launches[-1],('verify',self.paths[1]))
        # Pausing the next child retains the already-cleaned prefix; resume
        # needs only this whole-file child, never the deleted source again.
        current=self.read(self.monitor.VERIFY_STATE_FILE)
        self.monitor.request_task_pause('verify',current['job_id'])
        current.update(status='paused',phase='paused',results=[],current_bytes=0)
        self.monitor.atomic_json_file(self.monitor.VERIFY_STATE_FILE,current)
        with mock.patch.object(self.monitor,'ensure_proof_namespace',return_value={}),mock.patch.object(self.monitor,'_verify_worker_launch_command',return_value=['isolated-resume']),mock.patch.object(self.monitor,'run',return_value={'ok':True}) as run:
            self.monitor.continue_or_release_task('verify',current['job_id'])
        run.assert_called_once()
        resumed=self.monitor.batch_job_snapshot()
        self.assertEqual(resumed['verify_queue_completed_files'],1)
        self.assertEqual(resumed['cleanup_files'],1)
        self.assertTrue(resumed['cleanup_requested']);self.assertTrue(resumed['eject_requested'])
        self.assertFalse((self.staging/'new.bin').exists())
        self.assertEqual([i['tape_path'] for i in self.read(self.jobs/(current['job_id']+'.verify.json'))['items']],[self.paths[1]])

    def test_cleanup_failure_never_advances_or_ejects(self):
        state=self.prepare_running();self.pass_current();state=self.monitor.reconcile_batch_workflow()
        self.monitor._write_batch_workflow_state(state['job_id'],phase='cleaning',cleanup_job_id='20260908T180001-1234abcd',cleanup_current_files=1)
        with mock.patch.object(self.monitor,'_batch_cleanup_snapshot',return_value={'status':'failed','error':'identity changed','requires_manual_review':True}),mock.patch.object(self.monitor,'start_eject_job') as eject:
            after=self.monitor.reconcile_batch_workflow()
        self.assertEqual(after['status'],'failed');self.assertEqual(after['verify_queue_completed_files'],0)
        self.assertTrue(after['requires_manual_review']);eject.assert_not_called()

    def test_no_staging_source_is_verified_without_cleanup_of_other_files(self):
        with mock.patch.object(self.monitor,'staging_checksum_references',return_value={}):
            self.start()
        self.monitor.reconcile_batch_workflow()
        with mock.patch.object(self.monitor,'start_verify_job',side_effect=self.fake_verify):self.monitor.reconcile_batch_workflow()
        self.pass_current();self.monitor.reconcile_batch_workflow()
        with mock.patch.object(self.monitor,'ltfs_is_mounted',return_value=False),mock.patch.object(self.monitor,'start_staging_cleanup_job') as cleanup:
            after=self.monitor.reconcile_batch_workflow()
        self.assertEqual(after['verify_queue_completed_files'],1,after)
        cleanup.assert_not_called()
        self.assertTrue((self.staging/'new.bin').exists())

    def test_actual_verify_launcher_binds_one_file_before_launch_and_rejects_other_media(self):
        self.start();self.monitor.reconcile_batch_workflow();m=self.monitor
        state=m._prepare_per_file_plan(m.batch_job_snapshot(),m._trusted_batch_workflow_spec(m.batch_job_snapshot()['job_id']))
        with mock.patch.object(m,'VERIFY_WORKER',(APP_DIR / 'tape_verify_worker.py')),mock.patch.object(m,'ensure_proof_namespace',return_value={}),mock.patch.object(m,'_verify_worker_launch_command',return_value=['isolated-test-command']),mock.patch.object(m,'run',return_value={'ok':True,'output':''}) as run:
            with mock.patch.object(m,'mounted_media_identity',return_value={**self.media,'media_serial':'OTHER'}):
                with self.assertRaises(RuntimeError):m.start_verify_job([self.paths[0]],batch_workflow_job_id=state['job_id'])
            run.assert_not_called()
            child=m.start_verify_job([self.paths[0]],batch_workflow_job_id=state['job_id'])
        frozen=self.read(self.jobs/(child['job_id']+'.verify.json'))
        self.assertEqual([i['tape_path'] for i in frozen['items']],[self.paths[0]])
        self.assertTrue(frozen['items'][0]['cleanup_binding_required'])
        self.assertEqual(m.batch_job_snapshot()['verify_job_id'],child['job_id'])

    def test_actual_eject_launcher_uses_frozen_verify_media_only_after_entire_queue(self):
        self.prepare_running(False,True)
        for i in range(2):
            self.pass_current();self.monitor.reconcile_batch_workflow()
            if i==0:
                with mock.patch.object(self.monitor,'start_verify_job',side_effect=self.fake_verify):self.monitor.reconcile_batch_workflow()
        state=self.monitor.reconcile_batch_workflow();self.assertEqual(state['phase'],'starting-eject')
        m=self.monitor
        with mock.patch.object(m,'EJECT_WORKER',(APP_DIR / 'tape_eject_worker.py')),mock.patch.object(m,'run',return_value={'ok':True,'output':'[0:0:0:0] tape IBM ULTRIUM /dev/st0 /dev/sg4','returncode':0}) as run:
            with mock.patch.object(m,'mounted_media_identity',return_value={**self.media,'media_serial':'OTHER'}):
                with self.assertRaisesRegex(RuntimeError,'介质不一致'):m.start_eject_job(batch_workflow_job_id=state['job_id'])
            self.assertFalse(any(call.args[0][0]=='systemd-run' for call in run.call_args_list))
            child=m.start_eject_job(batch_workflow_job_id=state['job_id'])
        self.assertEqual(child['media_serial'],'TAPE001')
        self.assertEqual(m.batch_job_snapshot()['eject_job_id'],child['job_id'])

    def test_register_followup_plan_cannot_switch_to_another_tape(self):
        m=self.monitor
        state=m.start_register_batch_workflow(['new.bin'],{'write':True,'verify':True,'cleanup':True,'eject':False},per_file_cleanup=True)
        self.write_archive_job(self.archive_id)
        state=m._write_batch_workflow_state(state['job_id'],status='running',phase='starting-verify',current_stage='verify',completed_stages=['register','write'],archive_job_id=self.archive_id)
        with mock.patch.object(m,'mounted_media_identity',return_value={'media_serial':'OTHER'}),mock.patch.object(m,'start_verify_job') as start:
            after=m.reconcile_batch_workflow()
        self.assertEqual(after['status'],'failed')
        start.assert_not_called()

    def test_register_and_selected_write_cleanup_only_the_current_batch_file(self):
        m=self.monitor
        for kind in ['register','archive']:
            with self.subTest(kind=kind):
                # Independent fixtures in this same temporary staging directory.
                m.BATCH_STATE_FILE.unlink(missing_ok=True)
                m.VERIFY_STATE_FILE.unlink(missing_ok=True)
                self.candidate('new.bin')
                kwargs={'per_file_cleanup':True}
                if kind=='archive':kwargs.update(workflow_kind='archive',expected_media_serial='TAPE001')
                with mock.patch.object(m,'staging_snapshot',return_value={'eligible_files':['new.bin']}):
                    state=m.start_register_batch_workflow(['new.bin'],{'write':True,'verify':True,'cleanup':True,'eject':False},**kwargs)
                self.write_archive_job(self.archive_id)
                state=m._write_batch_workflow_state(state['job_id'],status='running',phase='starting-verify',current_stage='verify',completed_stages=['write'] if kind=='archive' else ['register','write'],archive_job_id=self.archive_id)
                with mock.patch.object(m,'start_verify_job',side_effect=self.fake_verify):state=m.reconcile_batch_workflow()
                child,own=self.pass_current();state=m.reconcile_batch_workflow()
                other=self.candidate('second.bin',verify_id=child['job_id'])
                self.assertEqual(m._batch_cleanup_items(state['job_id'],[own,other]),[own])

    def test_capacity_skip_verifies_only_written_subset_and_defers_final_error(self):
        m=self.monitor
        with mock.patch.object(m,'staging_snapshot',return_value={'eligible_files':['new.bin','second.bin']}):
            state=m.start_archive_batch_workflow(['new.bin','second.bin'],{'verify':True,'cleanup':True,'eject':True},'TAPE001',per_file_cleanup=True)
        spec=m._trusted_batch_workflow_spec(state['job_id'])
        child=self.write_archive_job(self.archive_id)
        archive_path=self.jobs/(self.archive_id+'.spec.json');archive=self.read(archive_path)
        archive.update(files=spec['names'],file_specs=spec['archive_selection']['file_specs'])
        m.atomic_json_file(archive_path,archive)
        child.update(status='failed',phase='capacity-exhausted',requested_files=spec['names'],total_files=2,
            total_bytes=sum(i['size'] for i in archive['file_specs']),capacity_exhausted=True,
            requires_manual_review=False,needs_recovery=False,mutation_started=False,mutation_committed=True,unwritten_files=1)
        m.atomic_json_file(self.jobs/(self.archive_id+'.state.json'),child)
        m._write_batch_workflow_state(state['job_id'],status='running',phase='writing',current_stage='write',archive_job_id=self.archive_id)
        self.assertEqual(m.reconcile_batch_workflow()['phase'],'starting-verify')
        with mock.patch.object(m,'start_verify_job',side_effect=self.fake_verify):state=m.reconcile_batch_workflow()
        self.assertEqual(state['verify_queue_total_files'],1,state)
        self.pass_current();state=m.reconcile_batch_workflow()
        self.assertEqual(m._batch_cleanup_allowed_names(state['job_id'],spec),{'new.bin'})
        m._write_batch_workflow_state(state['job_id'],phase='cleaning',cleanup_job_id='20260908T180001-1234abcd',cleanup_current_files=1)
        with mock.patch.object(m,'_batch_cleanup_snapshot',return_value={'status':'passed','unit':'test.service','completed_files':1}):
            self.assertEqual(m.reconcile_batch_workflow()['verify_queue_completed_files'],1)
        state=m.reconcile_batch_workflow()
        self.assertEqual(state['phase'],'starting-eject')
        finished=m._batch_advance_after_stage(state,'eject')
        self.assertEqual(finished['phase'],'completed-with-errors')
        self.assertIn('磁带空间不足',finished['error'])
        self.assertTrue((self.staging/'second.bin').exists())


if __name__=='__main__':unittest.main()
