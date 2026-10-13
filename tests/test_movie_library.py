from support import APP_DIR, WEB_DIR

import contextlib
import http.client
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest import mock

import movie_library as movies
import tape_monitor as monitor


def entry(path='Archive/示例电影 (2024)/示例电影.1080p.mkv', serial='MEDIA001'):
    return dict(tape_path=path, name=Path(path).name, media_serial=serial,
                tape_serial=serial, volume_name='TEST', size=1024)


class MovieLibraryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def metadata(self, records):
        directory = self.root / 'movie-library'
        directory.mkdir(exist_ok=True)
        (directory / 'metadata.json').write_text(json.dumps({'movies': records}))

    def test_catalog_alone_produces_movie_without_metadata_or_poster(self):
        result = movies.snapshot([entry()], self.root, 1)
        self.assertEqual(result['total'], 1)
        movie = result['movies'][0]
        self.assertEqual((movie['title'], movie['year']), ('示例电影', 2024))
        self.assertIsNone(movie['poster_url'])
        self.assertEqual(movie['locations'][0]['media_serial'], 'MEDIA001')
        self.assertEqual(list(self.root.iterdir()), [])

    def test_series_extras_and_non_video_files_are_excluded(self):
        result = movies.snapshot([
            entry(), entry('Archive/剧集/剧集.S01E01.mkv'),
            entry('Archive/示例电影 (2024)/extras/trailer.mp4'),
            entry('Archive/示例电影 (2024)/poster.jpg'),
        ], self.root, 1)
        self.assertEqual(result['total'], 1)
        self.assertEqual(result['excluded_episode_files'], 1)

    def test_curated_metadata_merges_titles_and_deduplicates_tape_locations(self):
        first = entry()
        second = entry('Archive/Example (2024)/Example.2160p.mkv', 'MEDIA002')
        inferred, _ = movies.inventory([first, second])
        records = {movie['key']: {'douban_id': 'test-id', 'title': '统一片名',
                   'douban_rating': 8.2, 'imdb_rating': 7.9,
                   'poster_file': 'a' * 64 + '.jpg'} for movie in inferred}
        self.metadata(records)
        result = movies.snapshot([first, first, second], self.root, 2)
        movie = result['movies'][0]
        self.assertEqual((result['total'], movie['version_count'], movie['tape_count']), (1, 2, 2))
        self.assertEqual(movie['title'], '统一片名')
        self.assertEqual(movie['douban_rating'], 8.2)
        self.assertEqual(movie['poster_url'], '/movie-posters/' + 'a' * 64 + '.jpg')

    def test_invalid_poster_reference_is_not_exposed(self):
        key = movies.inventory([entry()])[0][0]['key']
        self.metadata({key: {'poster_file': '../outside.jpg'}})
        self.assertIsNone(movies.snapshot([entry()], self.root, 1)['movies'][0]['poster_url'])

    def test_corrupt_metadata_fails_instead_of_showing_empty_success(self):
        self.metadata({})
        (self.root / 'movie-library/metadata.json').write_text('{')
        with self.assertRaises(ValueError):
            movies.snapshot([entry()], self.root, 1)


class MovieHTTPTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.reader = self.stack.enter_context(mock.patch.object(
            monitor, '_catalog_file_search_entries', return_value=([entry()], 1, 1)))
        self.stack.enter_context(mock.patch.multiple(monitor, CHECKSUM_DIR=self.root, WEB_DIR=WEB_DIR))
        self.stack.enter_context(mock.patch.object(monitor, 'run', side_effect=AssertionError('no device commands')))
        self.server = monitor.RestrictedThreadingHTTPServer(('127.0.0.1', 0), monitor.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.stop)

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def get(self, path):
        connection = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=5)
        connection.request('GET', path)
        response = connection.getresponse()
        result = response.status, dict(response.getheaders()), response.read()
        connection.close()
        return result

    def test_api_reads_offline_catalog_and_reports_catalog_failure(self):
        code, _, body = self.get('/api/movies')
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(body)['total'], 1)
        self.reader.side_effect = RuntimeError('private detail')
        code, _, body = self.get('/api/movies')
        self.assertEqual(code, 409)
        self.assertNotIn(b'private detail', body)

    def test_assets_work_in_structured_and_flat_deployment(self):
        for directory in (WEB_DIR, self.root):
            if directory == self.root:
                for name in ('movies.js', 'movies.css'):
                    (directory / name).write_bytes((WEB_DIR / name).read_bytes())
            with mock.patch.object(monitor, 'WEB_DIR', directory):
                for name in ('movies.js', 'movies.css'):
                    code, headers, body = self.get('/' + name + '?v=test')
                    self.assertEqual(code, 200)
                    self.assertEqual(body, (WEB_DIR / name).read_bytes())
                    self.assertIn("style-src 'self'", headers['Content-Security-Policy'])
        self.reader.assert_not_called()

    def test_poster_route_serves_only_local_regular_files(self):
        directory = self.root / 'movie-library/posters'
        directory.mkdir(parents=True)
        name = 'a' * 64 + '.jpg'
        target = directory / name
        target.write_bytes(b'test image')
        code, headers, body = self.get('/movie-posters/' + name)
        self.assertEqual((code, headers['Content-Type'], body), (200, 'image/jpeg', b'test image'))
        self.assertEqual(self.get('/movie-posters/../metadata.json')[0], 404)
        target.unlink()
        target.symlink_to(self.root / 'outside.jpg')
        (self.root / 'outside.jpg').write_bytes(b'private')
        self.assertEqual(self.get('/movie-posters/' + name)[0], 404)
        self.reader.assert_not_called()
