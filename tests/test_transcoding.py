"""LAN remux, private HLS assets, and GPU compatibility fallback."""
from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
import json
import os
import tempfile
import threading
import unittest
from unittest import mock

import tape_monitor

class LanRemuxModeTests(unittest.TestCase):
    def test_lan_h264_and_hevc_without_subtitles_use_remux(self) -> None:
        for codec in ("h264", "hevc"):
            with self.subTest(codec=codec):
                self.assertEqual(
                    tape_monitor.web_transcode_delivery_mode(
                        "lan",
                        "Archive/movie.mkv",
                        codec,
                    ),
                    "lan-remux",
                )

    def test_public_iso_unsupported_video_and_bitmap_subtitle_keep_gpu(self) -> None:
        cases = (
            ("public-transcode", "movie.mkv", "hevc", -1, ""),
            ("lan", "movie.iso", "hevc", -1, ""),
            ("lan", "movie.mkv", "vp9", -1, ""),
            ("lan", "movie.mkv", "hevc", 0, "hdmv_pgs_subtitle"),
        )
        for scope, relative, video_codec, subtitle_track, subtitle_codec in cases:
            with self.subTest(
                scope=scope,
                relative=relative,
                video_codec=video_codec,
                subtitle_track=subtitle_track,
            ):
                self.assertEqual(
                    tape_monitor.web_transcode_delivery_mode(
                        scope,
                        relative,
                        video_codec,
                        subtitle_track=subtitle_track,
                        subtitle_codec=subtitle_codec,
                    ),
                    "gpu-transcode",
                )

    def test_lan_aac_remux_copies_video_and_audio(self) -> None:
        command = tape_monitor.build_web_transcode_command(
            "input.mkv",
            Path("/tmp/lan-remux"),
            "lan",
            audio_track=1,
            audio_codec="aac",
            delivery_mode="lan-remux",
            video_codec="hevc",
        )

        self.assertEqual(command[command.index("-c:v") + 1], "copy")
        self.assertEqual(command[command.index("-c:a") + 1], "copy")
        self.assertIn("0:a:1?", command)
        self.assertIn("fmp4", command)
        self.assertIn("init.mp4", command)
        self.assertIn("hvc1", command)
        self.assertIn("/tmp/lan-remux/segment-%08d.m4s", command)
        self.assertNotIn("mpegts", command)
        self.assertNotIn("-hwaccel", command)
        self.assertNotIn("-noautoscale", command)
        self.assertNotIn("h264_nvenc", command)
        self.assertNotIn("scale_cuda", " ".join(command))

    def test_lan_non_aac_audio_only_is_encoded_at_320_kbps(self) -> None:
        command = tape_monitor.build_web_transcode_command(
            "input.mkv",
            Path("/tmp/lan-remux"),
            "lan",
            audio_track=0,
            audio_codec="dts",
            delivery_mode="lan-remux",
            video_codec="h264",
        )

        self.assertEqual(command[command.index("-c:v") + 1], "copy")
        self.assertEqual(command[command.index("-c:a") + 1], "aac")
        self.assertEqual(
            command[command.index("-b:a") + 1],
            "320000",
        )
        self.assertEqual(command[command.index("-ac") + 1], "2")

    def test_public_profile_remains_gpu_encoded_and_bitrate_bounded(self) -> None:
        command = tape_monitor.build_web_transcode_command(
            "input.mkv",
            Path("/tmp/public-transcode"),
            "public-transcode",
            audio_track=0,
            audio_codec="aac",
            delivery_mode="gpu-transcode",
            video_codec="hevc",
        )

        self.assertIn("-hwaccel", command)
        self.assertIn("-noautoscale", command)
        self.assertIn("h264_nvenc", command)
        self.assertIn("scale_cuda", " ".join(command))
        self.assertIn("mpegts", command)
        self.assertIn("/tmp/public-transcode/segment-%08d.ts", command)
        self.assertNotIn("fmp4", command)
        self.assertNotIn("copy", command)
        self.assertEqual(
            command[command.index("-b:v") + 1],
            str(tape_monitor.WEB_TRANSCODE_PUBLIC_VIDEO_BITRATE),
        )
        self.assertEqual(
            command[command.index("-b:a") + 1],
            str(tape_monitor.WEB_TRANSCODE_PUBLIC_AUDIO_BITRATE),
        )
        self.assertLess(
            tape_monitor.WEB_TRANSCODE_PUBLIC_ESTIMATED_TOTAL_BITRATE,
            tape_monitor.WEB_TRANSCODE_PUBLIC_TOTAL_LIMIT,
        )

    def test_probe_reports_primary_video_codec(self) -> None:
        completed = mock.Mock(
            returncode=0,
            stderr="",
            stdout=json.dumps({
                "format": {"duration": "42.5"},
                "streams": [
                    {"index": 0, "codec_type": "video", "codec_name": "hevc"},
                    {
                        "index": 1,
                        "codec_type": "audio",
                        "codec_name": "aac",
                        "channels": 2,
                        "channel_layout": "stereo",
                    },
                ],
            }),
        )
        fake_probe = Path("/tmp/fake-ffprobe")
        fake_info = mock.Mock(st_mode=0o100755, st_uid=0)

        with (
            mock.patch.object(tape_monitor, "WEB_TRANSCODE_FFPROBE", fake_probe),
            mock.patch.object(Path, "resolve", return_value=fake_probe),
            mock.patch.object(Path, "stat", return_value=fake_info),
            mock.patch.object(tape_monitor.os, "access", return_value=True),
            mock.patch.object(tape_monitor.subprocess, "run", return_value=completed),
        ):
            media = tape_monitor.probe_web_transcode_media(
                "input.mkv",
                "Archive/movie.mkv",
            )

        self.assertEqual(media["video_codec"], "hevc")
        self.assertEqual(media["audio_tracks"][0]["codec"], "aac")

    def test_session_snapshot_exposes_delivery_mode(self) -> None:
        session = tape_monitor.WebTranscodeSession(
            "Archive/movie.mkv",
            "127.0.0.1",
            "lan",
        )
        session.status = "selecting"
        session.media_probe_ready = True
        session.video_codec = "hevc"
        session.audio_tracks = [{"track": 0, "codec": "aac"}]
        session.subtitle_tracks = []

        snapshot = session.configure_tracks(0, -1)

        self.assertEqual(snapshot["delivery_mode"], "lan-remux")
        self.assertEqual(session.selected_audio_codec, "aac")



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



class ForceGpuSessionTests(unittest.TestCase):
    def test_force_gpu_switch_keeps_source_lease_and_replaces_generation(self) -> None:
        session = tape_monitor.WebTranscodeSession(
            "Archive/movie.mkv",
            "192.168.1.50",
            "lan",
        )
        session.status = "ready"
        session.delivery_mode = "lan-remux"
        session.generation = 3
        session.source_playback_token = "source-token"
        session.source_release_token = "release-token"
        session.source_cache_name = "cache-name"
        session.process = mock.Mock()
        session.process.poll.return_value = None

        snapshot = session.force_gpu_delivery()

        self.assertTrue(session.force_gpu)
        self.assertEqual(session.delivery_mode, "gpu-transcode")
        self.assertEqual(session.generation, 4)
        self.assertEqual(session.status, "switching")
        self.assertTrue(session._switch_event.is_set())
        self.assertEqual(session.source_playback_token, "source-token")
        self.assertEqual(session.source_release_token, "release-token")
        self.assertEqual(session.source_cache_name, "cache-name")
        self.assertTrue(snapshot["force_gpu"])
        self.assertEqual(snapshot["delivery_mode"], "gpu-transcode")
        session.process.terminate.assert_called_once_with()

    def test_force_gpu_is_idempotent_and_public_is_always_forced(self) -> None:
        lan = tape_monitor.WebTranscodeSession(
            "Archive/movie.mkv",
            "192.168.1.50",
            "lan",
            force_gpu=True,
        )
        lan.status = "ready"
        lan.generation = 2
        snapshot = lan.force_gpu_delivery()
        self.assertEqual(lan.generation, 2)
        self.assertTrue(snapshot["force_gpu"])

        public = tape_monitor.WebTranscodeSession(
            "Archive/movie.mkv",
            "203.0.113.50",
            "public-transcode",
        )
        self.assertTrue(public.force_gpu)
        self.assertEqual(public.delivery_mode, "gpu-transcode")

    def test_start_upgrades_matching_session_in_place(self) -> None:
        current = mock.Mock()
        current.is_alive.return_value = True
        current.matches.return_value = True
        current.force_gpu_delivery.return_value = {
            "force_gpu": True,
            "delivery_mode": "gpu-transcode",
        }
        with (
            mock.patch.object(
                tape_monitor,
                "safe_tape_relative_path",
                return_value=("Archive/movie.mkv", Path("/tmp/movie.mkv")),
            ),
            mock.patch.object(tape_monitor, "WEB_TRANSCODE_CURRENT", current),
        ):
            result = tape_monitor.start_web_transcode(
                "Archive/movie.mkv",
                "192.168.1.50",
                "lan",
                force_gpu=True,
            )

        self.assertTrue(result["force_gpu"])
        current.force_gpu_delivery.assert_called_once_with()

    def test_force_gpu_flag_rejects_non_boolean_values(self) -> None:
        with self.assertRaisesRegex(ValueError, "强制 GPU"):
            tape_monitor.WebTranscodeSession(
                "Archive/movie.mkv",
                "192.168.1.50",
                "lan",
                force_gpu=1,
            )
        with self.assertRaisesRegex(ValueError, "强制 GPU"):
            tape_monitor.start_web_transcode(
                "Archive/movie.mkv",
                "192.168.1.50",
                "lan",
                force_gpu="true",
            )



class ForceGpuHttpTests(unittest.TestCase):
    def setUp(self) -> None:
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), tape_monitor.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def request(self, body: dict) -> tuple[int, dict]:
        origin = f"http://127.0.0.1:{self.server.server_port}"
        connection = HTTPConnection("127.0.0.1", self.server.server_port, timeout=3)
        connection.request(
            "POST",
            "/api/tape/transcode-start",
            body=json.dumps(body).encode(),
            headers={"Content-Type": "application/json", "Origin": origin},
        )
        response = connection.getresponse()
        payload = json.loads(response.read())
        connection.close()
        return response.status, payload

    def test_endpoint_accepts_true_and_passes_exact_boolean(self) -> None:
        with mock.patch.object(
            tape_monitor,
            "start_web_transcode",
            return_value={"force_gpu": True, "delivery_mode": "gpu-transcode"},
        ) as starter:
            status, payload = self.request({"path": "movie.mkv", "force_gpu": True})

        self.assertEqual(status, 202)
        self.assertTrue(payload["transcode"]["force_gpu"])
        starter.assert_called_once_with(
            "movie.mkv",
            "127.0.0.1",
            "lan",
            force_gpu=True,
        )

    def test_endpoint_rejects_truthy_non_boolean(self) -> None:
        with mock.patch.object(tape_monitor, "start_web_transcode") as starter:
            status, payload = self.request({"path": "movie.mkv", "force_gpu": 1})

        self.assertEqual(status, 400)
        self.assertIn("未知字段", payload["error"])
        starter.assert_not_called()



if __name__ == "__main__":
    unittest.main()
