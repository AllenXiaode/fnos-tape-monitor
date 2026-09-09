#!/usr/bin/env python3
"""Focused command/profile tests for LAN HLS remux delivery."""

from __future__ import annotations

import json
from pathlib import Path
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


if __name__ == "__main__":
    unittest.main()
