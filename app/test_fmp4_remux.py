#!/usr/bin/env python3
"""HTTP contract tests for private fMP4 HLS LAN remux assets."""

from __future__ import annotations

from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
import os
import tempfile
import threading
import unittest

import tape_monitor


class Fmp4RemuxHttpTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

        class QuietHandler(tape_monitor.Handler):
            def log_message(self, _format: str, *_args) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), QuietHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        tape_monitor.WEB_TRANSCODE_CURRENT = None
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.temp.cleanup()

    def request(self, path: str):
        connection = HTTPConnection(
            "127.0.0.1", self.server.server_port, timeout=3
        )
        connection.request("GET", path, headers={"Host": "127.0.0.1"})
        response = connection.getresponse()
        body = response.read()
        headers = dict(response.getheaders())
        connection.close()
        return response.status, headers, body

    def test_playlist_rewrites_init_and_media_assets_with_private_token(self) -> None:
        session = tape_monitor.WebTranscodeSession(
            "Archive/movie.mkv", "127.0.0.1", "lan"
        )
        session.delivery_mode = "lan-remux"
        session.output_dir = self.root / session.output_name
        session.output_dir.mkdir(mode=0o700)
        (session.output_dir / "index.m3u8").write_text(
            "#EXTM3U\n"
            "#EXT-X-MAP:URI=\"init.mp4\"\n"
            "#EXTINF:4,\n"
            "segment-00000000.m4s\n",
            encoding="utf-8",
        )
        (session.output_dir / "init.mp4").write_bytes(b"private-init")
        (session.output_dir / "segment-00000000.m4s").write_bytes(
            b"private-fragment"
        )
        session.status = "ready"
        session.assets_generation = session.generation
        tape_monitor.WEB_TRANSCODE_CURRENT = session
        query = f"token={session.access_token}&generation=0"

        status, _headers, body = self.request(
            f"/api/tape/transcode/{session.session_id}/index.m3u8?{query}"
        )
        playlist = body.decode()
        self.assertEqual(status, 200)
        self.assertIn(f'URI="init.mp4?{query}"', playlist)
        self.assertIn(f"segment-00000000.m4s?{query}", playlist)

        status, headers, body = self.request(
            f"/api/tape/transcode/{session.session_id}/init.mp4?{query}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Type"], "video/mp4")
        self.assertEqual(body, b"private-init")

        status, headers, body = self.request(
            f"/api/tape/transcode/{session.session_id}/segment-00000000.m4s?{query}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Type"], "video/iso.segment")
        self.assertEqual(body, b"private-fragment")

    def test_stale_fmp4_assets_are_accepted_and_removed_safely(self) -> None:
        name = "web-" + "a" * 32
        directory = self.root / name
        directory.mkdir(mode=0o700)
        for filename in (
            "index.m3u8",
            "init.mp4",
            "segment-00000000.m4s",
            "segment-00000001.m4s.tmp",
            "ffmpeg.log",
        ):
            (directory / filename).write_bytes(b"asset")
        root_fd = os.open(self.root, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            tape_monitor._remove_stale_web_transcode_directory(root_fd, name)
        finally:
            os.close(root_fd)
        self.assertFalse(directory.exists())


if __name__ == "__main__":
    unittest.main()
