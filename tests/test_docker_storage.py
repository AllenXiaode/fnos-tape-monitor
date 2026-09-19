"""Refuse storage layouts that would hide data or write into the image layer."""
from support import APP_DIR
from pathlib import Path
import runpy
import sys
import tempfile
import unittest
from unittest.mock import patch


class DockerStorageTests(unittest.TestCase):
    def setUp(self):
        with patch.object(sys, 'path', sys.path.copy()):
            module = runpy.run_path(str(APP_DIR.parent / 'deploy/docker/entrypoint.py'))
        self.prepare = module['prepare_storage']
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.home, self.app = self.root / 'home', self.root / 'app'
        self.stage = self.app / 'staging'
        for path in (self.home, self.stage):
            path.mkdir(parents=True, mode=0o750)
        self.mounts = {self.home, self.stage}
        self.patch = patch.dict(self.prepare.__globals__, is_mountpoint=lambda path: path in self.mounts)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.run = self.enterContext(patch('subprocess.run'))

    def prepare_layout(self):
        self.prepare(self.home, self.app, self.root / 'ltfs', self.root / 'import')

    def test_missing_mapping_fails_before_any_internal_mount(self):
        for missing in (self.home, self.stage):
            with self.subTest(missing=missing):
                self.mounts.remove(missing)
                with self.assertRaisesRegex(RuntimeError, 'mapping is missing'):
                    self.prepare_layout()
                self.mounts.add(missing)
        self.run.assert_not_called()

    def test_existing_data_is_never_hidden(self):
        target = self.app / 'jobs'
        target.mkdir()
        keep = target / 'old-job.json'
        keep.write_bytes(b'preserve this task')
        with self.assertRaisesRegex(RuntimeError, 'hide existing'):
            self.prepare_layout()
        self.assertEqual(keep.read_bytes(), b'preserve this task')
        self.run.assert_not_called()

    def test_different_existing_bind_is_not_replaced(self):
        target = self.app / 'checksums'
        target.mkdir()
        self.mounts.add(target)
        with self.assertRaisesRegex(RuntimeError, 'Conflicting data mapping'):
            self.prepare_layout()
        self.run.assert_not_called()

    def test_state_symlink_cannot_redirect_initialization(self):
        outside = self.root / 'outside'
        outside.mkdir()
        (outside / 'keep').write_bytes(b'unmodified')
        (self.home / 'jobs').symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(RuntimeError, 'Untrusted persistent directory'):
            self.prepare_layout()
        self.assertEqual((outside / 'keep').read_bytes(), b'unmodified')
        self.run.assert_not_called()
