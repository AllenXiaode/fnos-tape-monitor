"""Real isolated writer pause/resume, with synthetic capacity (no tape I/O)."""
import copy
from pathlib import Path
import unittest
from unittest.mock import patch

import tape_capacity
from test_task_pause import TaskPauseTests


class CapacityWorkerTests(unittest.TestCase):
    setUp = TaskPauseTests.setUp
    setUpBase = TaskPauseTests.setUpBase
    tearDown = TaskPauseTests.tearDown
    register_source = TaskPauseTests.register_source
    start_selected = TaskPauseTests.start_selected
    write_archive_job = TaskPauseTests.write_archive_job
    archive_fixture = TaskPauseTests.archive_fixture
    write = TaskPauseTests.write
    archive_id = TaskPauseTests.archive_id
    verify_id = TaskPauseTests.verify_id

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

        with patch.object(tape_capacity, 'capture', side_effect=capture), patch.object(self.monitor.tape_catalog, 'atomic_json', side_effect=record):
            TaskPauseTests.test_real_archive_worker_finishes_current_file_then_resumes_remaining_only(self)
        self.assertEqual(captures, [free, free-first_size])
        paused = next(s for s in records if s.get('status') == 'paused')
        self.assertEqual(paused['capacity_written_bytes'], first_size)
        self.assertEqual(tape_capacity.from_job(paused, 'TAPE001', 'test-mount')['free'], free-first_size)
        done = records[-1]
        self.assertEqual(done['status'], 'passed')
        self.assertEqual(done['capacity_written_bytes'], len(b'second'))
        self.assertEqual(done['processed_bytes'], first_size+len(b'second'))
        self.assertEqual(tape_capacity.from_job(done, 'TAPE001', 'test-mount')['free'], free-first_size-len(b'second'))
        for state in records:
            if state.get('phase') == 'writing' and state.get('tape_capacity_baseline', {}).get('generated_at') == '1':
                self.assertEqual(state['capacity_written_bytes'], state['current_bytes'])


if __name__ == '__main__':
    unittest.main()
