#!/usr/bin/env python3
from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

from contextlib import ExitStack
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

import tape_monitor


class PlaybackReleaseAuthorityTests(unittest.TestCase):
    def setUp(self) -> None:
        with tape_monitor.PLAYBACK_TOKEN_LOCK:
            tape_monitor.PLAYBACK_TOKENS.clear()
            tape_monitor.PLAYBACK_RELEASE_TOKENS.clear()

    def tearDown(self) -> None:
        with tape_monitor.PLAYBACK_TOKEN_LOCK:
            tape_monitor.PLAYBACK_TOKENS.clear()
            tape_monitor.PLAYBACK_RELEASE_TOKENS.clear()

    @staticmethod
    def records(*, legacy: bool = False) -> tuple[str, str]:
        playback_token = "p" * 40
        release_token = "r" * 40
        expires = time.monotonic() + 60
        tape_monitor.PLAYBACK_TOKENS[playback_token] = {
            "client_ip": "192.168.1.50",
            "cache_name": "cache-a",
            "lease_id": "lease-a",
            "expires": expires,
        }
        release_record = {
            "client_ip": "192.168.1.50",
            "cache_name": "cache-a",
            "lease_id": "lease-a",
            "expires": expires,
        }
        if not legacy:
            release_record["playback_token"] = playback_token
        tape_monitor.PLAYBACK_RELEASE_TOKENS[release_token] = release_record
        return playback_token, release_token

    def test_consume_atomically_revokes_release_and_playback_tokens(self) -> None:
        playback_token, release_token = self.records()

        released = tape_monitor.consume_playback_release_token(
            release_token, "192.168.1.50"
        )

        self.assertEqual(released["playback_token"], playback_token)
        self.assertNotIn(playback_token, tape_monitor.PLAYBACK_TOKENS)
        self.assertNotIn(release_token, tape_monitor.PLAYBACK_RELEASE_TOKENS)
        with self.assertRaises(ValueError):
            tape_monitor.resolve_playback_token(playback_token, "192.168.1.50")

    def test_consume_rejects_client_cache_or_lease_mismatch_without_revoking(self) -> None:
        mismatches = {
            "client": ("client_ip", "192.168.1.51"),
            "cache": ("cache_name", "cache-b"),
            "lease": ("lease_id", "lease-b"),
        }
        for name, (field, value) in mismatches.items():
            with self.subTest(name=name):
                self.setUp()
                playback_token, release_token = self.records()
                tape_monitor.PLAYBACK_TOKENS[playback_token][field] = value

                with self.assertRaises(ValueError):
                    tape_monitor.consume_playback_release_token(
                        release_token, "192.168.1.50"
                    )

                self.assertIn(playback_token, tape_monitor.PLAYBACK_TOKENS)
                self.assertIn(release_token, tape_monitor.PLAYBACK_RELEASE_TOKENS)

    def test_legacy_release_record_resolves_unique_matching_playback(self) -> None:
        playback_token, release_token = self.records(legacy=True)

        released = tape_monitor.consume_playback_release_token(
            release_token, "192.168.1.50"
        )

        self.assertNotIn("playback_token", released)
        self.assertNotIn(playback_token, tape_monitor.PLAYBACK_TOKENS)
        self.assertNotIn(release_token, tape_monitor.PLAYBACK_RELEASE_TOKENS)

    def test_legacy_release_record_rejects_ambiguous_match(self) -> None:
        playback_token, release_token = self.records(legacy=True)
        duplicate = dict(tape_monitor.PLAYBACK_TOKENS[playback_token])
        tape_monitor.PLAYBACK_TOKENS["q" * 40] = duplicate

        with self.assertRaises(ValueError):
            tape_monitor.consume_playback_release_token(
                release_token, "192.168.1.50"
            )

        self.assertIn(release_token, tape_monitor.PLAYBACK_RELEASE_TOKENS)
        self.assertEqual(len(tape_monitor.PLAYBACK_TOKENS), 2)


class OriginalFileLanGuardTests(unittest.TestCase):
    @staticmethod
    def handler(host: str, client: str, **headers: str) -> tape_monitor.Handler:
        handler = object.__new__(tape_monitor.Handler)
        handler.headers = {"Host": host, **headers}
        handler.client_address = (client, 54321)
        handler.send_bytes = mock.Mock()
        return handler

    def test_public_transcode_client_cannot_fetch_original_file(self) -> None:
        handler = self.handler(
            "tape.example.test",
            "127.0.0.1",
            **{
                "X-Forwarded-For": "203.0.113.25",
                "X-Real-IP": "203.0.113.25",
            },
        )
        with mock.patch.object(
            tape_monitor,
            "safe_tape_relative_path",
            side_effect=AssertionError("public request must stop before LTFS access"),
        ):
            handler.send_tape_file("Archive/movie.mkv")

        self.assertEqual(handler.send_bytes.call_args.args[0], 403)

    def test_untrusted_host_cannot_fetch_original_file_from_lan_peer(self) -> None:
        handler = self.handler("media.example.test", "192.168.1.50")
        with mock.patch.object(
            tape_monitor,
            "safe_tape_relative_path",
            side_effect=AssertionError("untrusted host must stop before LTFS access"),
        ):
            handler.send_tape_file("Archive/movie.mkv")

        self.assertEqual(handler.send_bytes.call_args.args[0], 403)

    def test_trusted_lan_request_reaches_normal_file_validation(self) -> None:
        handler = self.handler("192.168.1.10:19092", "192.168.1.50")
        with mock.patch.object(
            tape_monitor,
            "safe_tape_relative_path",
            side_effect=ValueError("validation reached"),
        ) as validate:
            handler.send_tape_file("Archive/movie.mkv")

        validate.assert_called_once_with("Archive/movie.mkv")
        self.assertEqual(handler.send_bytes.call_args.args[0], 400)


class PlayerAssetCacheTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.artplayer = root / "artplayer.js"
        self.hls = root / "hls.min.js"
        self.artplayer.write_bytes(b"window.Artplayer = function() {};\n")
        self.hls.write_bytes(b"window.Hls = function() {};\n")
        self.stack = ExitStack()
        self.stack.enter_context(
            mock.patch.object(tape_monitor, "ARTPLAYER_JS_PATH", self.artplayer)
        )
        self.stack.enter_context(
            mock.patch.object(tape_monitor, "HLS_JS_PATH", self.hls)
        )

        class QuietHandler(tape_monitor.Handler):
            def log_message(self, _format: str, *_args) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), QuietHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.stack.close()
        self.temp.cleanup()

    def test_versioned_player_assets_are_revalidated(self) -> None:
        for path in ("/artplayer.js", "/hls.min.js"):
            with self.subTest(path=path):
                connection = HTTPConnection(
                    "127.0.0.1", self.server.server_port, timeout=3
                )
                connection.request("GET", path, headers={"Host": "127.0.0.1"})
                response = connection.getresponse()
                self.assertEqual(response.status, 200)
                self.assertTrue(response.read())
                self.assertEqual(
                    response.getheader("Cache-Control"),
                    "no-cache, max-age=0, must-revalidate",
                )
                connection.close()


class StaticLayoutTests(unittest.TestCase):
    def test_real_http_assets_in_new_and_legacy_deployment_layouts(self) -> None:
        resources = {
            "/": WEB_DIR / "index.html",
            "/play": WEB_DIR / "play.html",
            "/play.js?v=layout-check": WEB_DIR / "play.js",
            "/artplayer.js": VENDOR_DIR / "artplayer.js",
            "/hls.min.js": VENDOR_DIR / "hls.min.js",
            "/qrcode.js": VENDOR_DIR / "qrcode.js",
            "/qrcode_UTF8.js": VENDOR_DIR / "qrcode_UTF8.js",
        }
        code = '''
import json, sys, threading
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
import tape_monitor as monitor

expected = json.loads(sys.argv[1])
# Static resources are tested after setup; lifecycle redirects have separate tests.
monitor.installation_settings_snapshot = lambda: {"setup_required": False}
assert monitor.DIRECTORY_HTML_PATH.read_bytes()
server = ThreadingHTTPServer(("127.0.0.1", 0), monitor.Handler)
thread = threading.Thread(target=server.serve_forever, daemon=True)
thread.start()
try:
    for url, file in expected.items():
        connection = HTTPConnection("127.0.0.1", server.server_port, timeout=5)
        connection.request("GET", url)
        response = connection.getresponse()
        assert response.status == 200, (url, response.status)
        assert response.read() == Path(file).read_bytes(), url
        connection.close()
finally:
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)
'''
        with tempfile.TemporaryDirectory() as temporary:
            legacy = Path(temporary)
            for source in [*resources.values(), WEB_DIR / "tape_directory.html"]:
                shutil.copyfile(source, legacy / source.name)
            for layout in (APP_DIR, legacy):
                expected = {
                    url: str(source if layout == APP_DIR else legacy / source.name)
                    for url, source in resources.items()
                }
                with self.subTest(layout=layout.name):
                    environment = dict(os.environ, TAPE_MONITOR_APP_DIR=str(layout))
                    environment["PYTHONPATH"] = str(APP_DIR)
                    result = subprocess.run(
                        [sys.executable, "-c", code, json.dumps(expected)],
                        env=environment, capture_output=True, text=True, timeout=20,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
