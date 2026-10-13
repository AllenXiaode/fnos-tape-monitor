from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import ast
import copy
import contextlib
import datetime
from pathlib import Path
import threading
import time
import types
import unittest
from unittest.mock import Mock, patch

import tape_capacity as capacity
import test_task_pause as pause_tests


def baseline(**changes):
    return dict(dict(total=1000, used=400, free=600, media_serial='TAPE001',
                     mount_key='mount-1', job_id='write-1', generated_at='2026-09-08T12:00:00+08:00'), **changes)


def writing(**changes):
    return dict(dict(job_id='write-1', status='running', phase='writing', media_serial='TAPE001',
                     tape_capacity_baseline=baseline(), capacity_written_bytes=150,
                     processed_bytes=100, current_bytes=50, current_size=200), **changes)


class ArithmeticTests(unittest.TestCase):
    def test_prewrite_free_minus_all_written_bytes(self):
        result = capacity.from_job(writing(), 'TAPE001', 'mount-1')
        self.assertEqual((result['used'], result['free'], result['total']), (550, 450, 1000))

    def test_file_completion_and_readback_do_not_double_count(self):
        for phase in ('writing', 'verifying-quick', 'file-completed', 'auto-verifying', 'paused', 'completed'):
            result = capacity.from_job(writing(phase=phase, processed_bytes=900, current_bytes=900), 'TAPE001', 'mount-1')
            self.assertEqual(result['free'], 450)

    def test_pause_resume_rebases_instead_of_subtracting_completed_again(self):
        job = writing(tape_capacity_baseline=baseline(used=550, free=450),
                      capacity_written_bytes=20, processed_bytes=150, current_bytes=20)
        self.assertEqual(capacity.from_job(job, 'TAPE001', 'mount-1')['free'], 430)

    def test_recovering_existing_destination_does_not_consume_capacity(self):
        job = writing(phase='recovering-existing-destination', capacity_written_bytes=0, current_bytes=800)
        self.assertEqual(capacity.from_job(job, 'TAPE001', 'mount-1')['free'], 600)

    def test_reclaimed_staging_bytes_have_no_effect(self):
        self.assertEqual(capacity.from_job(writing(freed_bytes=999), 'TAPE001', 'mount-1')['free'], 450)

    def test_full_tape_and_negative_free_are_clamped(self):
        for job in (writing(capacity_exhausted=True), writing(capacity_written_bytes=2000)):
            result = capacity.from_job(job, 'TAPE001', 'mount-1')
            self.assertEqual((result['used'], result['free']), (1000, 0))

    def test_missing_wrong_media_job_mount_or_bad_numbers_fail_closed(self):
        for change in ({'tape_capacity_baseline': None}, {'job_id': 'new-job'},
                       {'media_serial': 'OTHER'}, {'capacity_written_bytes': -1},
                       {'capacity_written_bytes': True}, {'capacity_written_bytes': '150'},
                       {'tape_capacity_baseline': baseline(total=0)},
                       {'tape_capacity_baseline': baseline(free=9000)}):
            self.assertIsNone(capacity.from_job(writing(**change), 'TAPE001', 'mount-1'))
        self.assertIsNone(capacity.from_job(writing(), 'TAPE001', 'mount-2'))
        self.assertIsNone(capacity.from_job(writing(), 'OTHER', 'mount-1'))

    def test_capture_is_optional_and_mount_transition_invalidates_it(self):
        with patch.object(capacity, 'mount_key', return_value='mount-1'), patch.object(capacity.shutil, 'disk_usage', side_effect=OSError):
            self.assertIsNone(capacity.capture(Path('/not-tape'), 'TAPE001'))
        with patch.object(capacity, 'mount_key', side_effect=['mount-1', 'mount-2']), patch.object(capacity.shutil, 'disk_usage', return_value=types.SimpleNamespace(total=1000, free=600)):
            self.assertIsNone(capacity.capture(Path('/not-tape'), 'TAPE001'))

    def test_capture_and_restart_reconstruct_from_persisted_job(self):
        with patch.object(capacity, 'mount_key', return_value='mount-1'), patch.object(capacity.shutil, 'disk_usage', return_value=types.SimpleNamespace(total=1000, free=600)) as usage:
            base = capacity.capture(Path('/not-tape'), 'TAPE001', job_id='write-1')
            self.assertEqual(base['job_id'], 'write-1')
            result = capacity.from_job(writing(tape_capacity_baseline=copy.deepcopy(base)), 'TAPE001', 'mount-1')
            self.assertEqual(result['free'], 450)
            usage.assert_called_once()

    def test_mount_identity_reads_only_kernel_metadata_not_root_stats(self):
        values = {'/proc/sys/kernel/random/boot_id': 'boot-1',
                  '/proc/1/mountinfo': '34 20 0:41 / /mnt/tape-ltfs rw - fuse.ltfs ltfs rw',
                  '/proc/self/mountinfo': '34 20 0:41 / /mnt/tape-ltfs rw - fuse.ltfs ltfs rw'}
        with patch.object(Path, 'read_text', lambda p: values[str(p)]), patch.object(Path, 'stat', side_effect=AssertionError('no LTFS stats')):
            first = capacity.mount_key(Path('/mnt/tape-ltfs'))
            self.assertIsNotNone(first)
            values['/proc/sys/kernel/random/boot_id'] = 'boot-2'
            self.assertNotEqual(first, capacity.mount_key(Path('/mnt/tape-ltfs')))
            values['/proc/self/mountinfo'] = ''
            self.assertIsNone(capacity.mount_key(Path('/mnt/tape-ltfs')))


class MountNamespaceTests(unittest.TestCase):
    def setUp(self):
        self.host = '34 20 0:41 / /mnt/tape-ltfs rw,relatime shared:9 - fuse.ltfs ltfs rw'
        self.local = '81 60 0:41 / /mnt/tape-ltfs ro,relatime - fuse.ltfs ltfs rw'
        self.values = {'/proc/sys/kernel/random/boot_id': 'boot-1',
                       '/proc/1/mountinfo': self.host,
                       '/proc/self/mountinfo': self.local}

    def key(self):
        with patch.object(Path, 'read_text', lambda p: self.values[str(p)]):
            return capacity.mount_key(Path('/mnt/tape-ltfs'))

    def test_worker_and_web_namespace_share_capacity_baseline(self):
        first = self.key()
        self.assertIsNotNone(first)
        self.values['/proc/self/mountinfo'] = self.host
        self.assertEqual(first, self.key())
        job = writing(tape_capacity_baseline=baseline(mount_key=first))
        self.assertEqual(capacity.from_job(job, 'TAPE001', self.key())['free'], 450)

    def test_host_remount_invalidates_old_baseline(self):
        first = self.key()
        self.values['/proc/1/mountinfo'] = self.host.replace('34 20', '35 20')
        self.assertNotEqual(first, self.key())

    def test_missing_mismatched_stacked_and_malformed_mounts_fail_closed(self):
        for value in ('', self.local.replace('0:41', '0:42'),
                      self.local + '\n' + self.local, '34 20 0:41 / /mnt/tape-ltfs rw'):
            with self.subTest(value=value):
                self.values['/proc/self/mountinfo'] = value
                self.assertIsNone(self.key())

    def test_transition_during_snapshot_fails_closed(self):
        with patch.object(Path, 'read_text', side_effect=[
            'boot-1', self.host, self.local, self.host.replace('34 20', '35 20')
        ]):
            self.assertIsNone(capacity.mount_key(Path('/mnt/tape-ltfs')))

    def test_inaccessible_host_mountinfo_disables_optional_estimate(self):
        with patch.object(Path, 'read_text', side_effect=PermissionError):
            self.assertIsNone(capacity.mount_key(Path('/mnt/tape-ltfs')))


class MonitorCapacityTests(unittest.TestCase):
    def setUp(self):
        self.contexts = contextlib.ExitStack()
        self.addCleanup(self.contexts.close)
        tree = ast.parse((APP_DIR / 'tape_monitor.py').read_text())
        functions = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in ('tape_capacity_snapshot', 'progress_snapshot')]
        self.scope = dict(tape_capacity=capacity, _TAPE_CAPACITY_CACHE_LOCK=threading.Lock(),
                          _TAPE_CAPACITY_CACHE={}, TAPE_MOUNT_DIR=Path('/not-tape'), CHECKSUM_DIR='/not-catalog',
                          tape_catalog=types.SimpleNamespace(get_current_media=Mock(return_value={'media_serial': 'TAPE001', 'present': True})),
                          MAINTENANCE_FLAG=types.SimpleNamespace(exists=Mock(return_value=False)),
                          tape_start_lock=Mock(side_effect=contextlib.nullcontext), operation_lock=Mock(side_effect=contextlib.nullcontext),
                          playback_activity_snapshot=Mock(return_value={'active': False}), time=time, datetime=datetime.datetime,
                          public_task_control=lambda: {'status': 'none'})
        for kind in ('archive', 'verify', 'eject', 'reload', 'delete', 'format', 'batch', 'staging_cleanup', 'register', 'import'):
            self.scope[kind + '_job_snapshot'] = Mock(return_value={'status': 'none'})
        for name in ('public_job_state', 'public_delete_job_state', 'public_register_job_state', 'public_batch_job_state', 'public_staging_cleanup_job_state'):
            self.scope[name] = lambda j: {k:v for k,v in j.items() if k != 'tape_capacity_baseline'}
        exec(compile(ast.Module(body=functions, type_ignores=[]), '<capacity-monitor-test>', 'exec'), self.scope)
        self.mount = self.contexts.enter_context(patch.object(capacity, 'mount_key', return_value='mount-1'))
        self.usage = self.contexts.enter_context(patch.object(capacity.shutil, 'disk_usage', return_value=types.SimpleNamespace(total=1000, free=600)))

    def snapshot(self, job=None, **kwargs):
        return self.scope['tape_capacity_snapshot'](job or {'status': 'none'}, **kwargs)

    def test_progress_during_write_no_ltfs_io_or_locks(self):
        self.scope['archive_job_snapshot'].return_value = writing()
        for _ in range(3):
            self.assertEqual(self.scope['progress_snapshot']()['tape_capacity']['free'], 450)
        self.usage.assert_not_called()
        self.scope['tape_start_lock'].assert_not_called()
        self.scope['operation_lock'].assert_not_called()
        self.scope['playback_activity_snapshot'].assert_not_called()

    def test_idle_refresh_then_progress_retains_actual_capacity(self):
        first = self.snapshot(probe_idle=True)
        self.assertFalse(first['estimated'])
        self.assertEqual(first['free'], 600)
        self.assertEqual(self.scope['progress_snapshot']()['tape_capacity']['free'], 600)
        self.snapshot(probe_idle=True)
        self.usage.assert_called_once()

    def test_old_inflight_worker_does_not_reuse_idle_capacity(self):
        self.snapshot(probe_idle=True)
        self.assertEqual(self.snapshot({'status': 'running', 'job_id': 'old'})['state'], 'pending')
        self.usage.assert_called_once()

    def test_new_written_bytes_invalidate_idle_cache(self):
        job = writing(status='passed')
        self.snapshot(job, probe_idle=True)
        self.assertEqual(self.snapshot(writing(capacity_written_bytes=200))['free'], 400)

    def test_restarted_monitor_has_no_cache_but_job_capacity_survives(self):
        self.scope['_TAPE_CAPACITY_CACHE'].clear()
        self.assertEqual(self.snapshot(writing())['free'], 450)
        self.usage.assert_not_called()

    def test_same_media_remount_other_media_and_unmount_clear_capacity(self):
        self.snapshot(probe_idle=True)
        self.mount.return_value = 'mount-2'
        self.assertEqual(self.snapshot(writing())['state'], 'pending')
        self.mount.return_value = None
        self.assertEqual(self.snapshot(writing())['state'], 'unavailable')
        self.mount.return_value = 'mount-1'
        self.scope['tape_catalog'].get_current_media.return_value = {'media_serial': 'OTHER'}
        self.assertEqual(self.snapshot(writing())['state'], 'pending')
        self.scope['tape_catalog'].get_current_media.return_value = {'media_serial': 'TAPE001', 'present': False}
        self.assertEqual(self.snapshot(writing())['state'], 'unavailable')

    def test_readback_cleanup_register_or_review_never_probes(self):
        for job in ({'status': 'running'}, {'status': 'queued'}, {'status': 'failed', 'requires_manual_review': True}):
            self.assertEqual(self.snapshot(writing(status='passed'), jobs=[job], probe_idle=True)['free'], 450)
        self.usage.assert_not_called()
        self.scope['tape_start_lock'].assert_not_called()

    def test_admission_race_and_lock_contention_do_not_probe(self):
        self.scope['verify_job_snapshot'].return_value = {'status': 'running'}
        self.snapshot(probe_idle=True)
        self.usage.assert_not_called()
        self.scope['tape_start_lock'].side_effect = RuntimeError('busy')
        self.snapshot(probe_idle=True)
        self.usage.assert_not_called()

    def test_maintenance_and_playback_block_probes(self):
        self.scope['playback_activity_snapshot'].return_value = {'active': True}
        self.snapshot(probe_idle=True)
        self.scope['MAINTENANCE_FLAG'].exists.return_value = True
        self.assertEqual(self.snapshot(writing())['state'], 'unavailable')
        self.usage.assert_not_called()

    def test_postwrite_idle_refresh_replaces_calculated_capacity(self):
        job = writing(status='passed')
        self.usage.return_value.free = 420
        result = self.snapshot(job, probe_idle=True)
        self.assertEqual(result['free'], 420)
        self.assertFalse(result['estimated'])
        self.assertEqual(self.snapshot(job)['free'], 420)


class CapacityWorkerTests(unittest.TestCase):
    setUp = pause_tests.TaskPauseTests.setUp
    setUpBase = pause_tests.TaskPauseTests.setUpBase
    tearDown = pause_tests.TaskPauseTests.tearDown
    register_source = pause_tests.TaskPauseTests.register_source
    start_selected = pause_tests.TaskPauseTests.start_selected
    write_archive_job = pause_tests.TaskPauseTests.write_archive_job
    archive_fixture = pause_tests.TaskPauseTests.archive_fixture
    write = pause_tests.TaskPauseTests.write
    archive_id = pause_tests.TaskPauseTests.archive_id
    verify_id = pause_tests.TaskPauseTests.verify_id

    def test_real_write_persisted_progress_and_resume_no_double_deduction(self):
        records, captures = [], []
        real_atomic = self.monitor.tape_catalog.atomic_json
        total, free = 2 * 1024**3, 1024**3
        first_size = self.worker.CHUNK + 2048

        def capture(path, serial, *, job_id=None):
            self.assertEqual(job_id, self.archive_id)
            # No Archive payload exists on the first launch; the first file is
            # already committed when the paused queue is resumed.
            remaining = free if not captures else free - first_size
            captures.append(remaining)
            return dict(total=total, free=remaining, used=total-remaining, media_serial=serial,
                        job_id=job_id, mount_key='test-mount', generated_at=str(len(captures)))

        def record(path, state):
            if Path(path).name == self.archive_id + '.state.json':
                records.append(copy.deepcopy(state))
            return real_atomic(path, state)

        with patch.object(capacity, 'capture', side_effect=capture), patch.object(self.monitor.tape_catalog, 'atomic_json', side_effect=record):
            pause_tests.TaskPauseTests.test_real_archive_worker_finishes_current_file_then_resumes_remaining_only(self)
        self.assertEqual(captures, [free, free-first_size])
        paused = next(s for s in records if s.get('status') == 'paused')
        self.assertEqual(paused['capacity_written_bytes'], first_size)
        self.assertEqual(capacity.from_job(paused, 'TAPE001', 'test-mount')['free'], free-first_size)
        done = records[-1]
        self.assertEqual(done['status'], 'passed')
        self.assertEqual(done['capacity_written_bytes'], len(b'second'))
        self.assertEqual(done['processed_bytes'], first_size+len(b'second'))
        self.assertEqual(capacity.from_job(done, 'TAPE001', 'test-mount')['free'], free-first_size-len(b'second'))
        for state in records:
            if state.get('phase') == 'writing' and state.get('tape_capacity_baseline', {}).get('generated_at') == '1':
                self.assertEqual(state['capacity_written_bytes'], state['current_bytes'])


if __name__ == '__main__':
    unittest.main()
