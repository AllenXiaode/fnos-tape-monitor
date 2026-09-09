#!/usr/bin/env python3
from __future__ import annotations

from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import io
import json
from pathlib import Path
import shutil
import socket
import stat
import tempfile
import threading
import time
import unittest
from unittest import mock

import tape_monitor


@contextmanager
def available_start_lock():
    yield object()


class _Connection:
    def __init__(self, address: str) -> None:
        self.address = address

    def getsockname(self) -> tuple[str, int]:
        return self.address, 19092


def handler_for(
    host: str,
    *,
    origin: str | None = None,
    client: str = "127.0.0.1",
) -> tape_monitor.Handler:
    handler = object.__new__(tape_monitor.Handler)
    handler.headers = {"Host": host}
    if origin is not None:
        handler.headers["Origin"] = origin
    handler.client_address = (client, 54321)
    handler.connection = _Connection(client)
    return handler


class PlaybackRangeTests(unittest.TestCase):
    def test_range_parser_supports_browser_forms(self) -> None:
        self.assertEqual(tape_monitor.parse_http_byte_range(None, 10), (0, 9, False))
        self.assertEqual(tape_monitor.parse_http_byte_range("bytes=2-5", 10), (2, 5, True))
        self.assertEqual(tape_monitor.parse_http_byte_range("bytes=7-", 10), (7, 9, True))
        self.assertEqual(tape_monitor.parse_http_byte_range("bytes=-3", 10), (7, 9, True))

    def test_range_parser_rejects_multipart_and_unsatisfiable_ranges(self) -> None:
        for value in ("bytes=0-1,4-5", "bytes=10-", "bytes=7-3", "items=0-1"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                tape_monitor.parse_http_byte_range(value, 10)


class PlaybackAccessTests(unittest.TestCase):
    def test_direct_lan_host_is_allowed(self) -> None:
        handler = handler_for(
            "192.168.1.10:19092",
            origin="http://192.168.1.10:19092",
            client="192.168.1.50",
        )
        self.assertEqual(handler.local_playback_client_ip(), "192.168.1.50")
        self.assertEqual(handler.playback_post_client_ip(), "192.168.1.50")

    def test_public_hostname_is_denied_even_behind_loopback_proxy(self) -> None:
        handler = handler_for(
            "tape.example.com",
            origin="https://tape.example.com",
        )
        handler.headers["X-Forwarded-For"] = "192.168.1.50"
        self.assertIsNone(handler.local_playback_client_ip())
        self.assertIsNone(handler.playback_post_client_ip())

    def test_public_forwarded_client_is_denied(self) -> None:
        handler = handler_for(
            "fnos.local",
            origin="https://fnos.local",
        )
        handler.headers["X-Forwarded-For"] = "8.8.8.8"
        self.assertIsNone(handler.local_playback_client_ip())

        handler.headers["X-Forwarded-For"] = "203.0.113.8"
        self.assertIsNone(handler.local_playback_client_ip())

    def test_cross_origin_token_request_is_denied(self) -> None:
        handler = handler_for(
            "192.168.1.10:19092",
            origin="https://evil.example",
            client="192.168.1.50",
        )
        self.assertIsNone(handler.playback_post_client_ip())

    def test_trusted_public_proxy_is_transcode_only(self) -> None:
        handler = handler_for(
            "tape.example.com",
            origin="https://tape.example.com",
        )
        handler.headers.update({
            "X-Forwarded-Proto": "https",
            "X-Forwarded-For": "203.0.113.25",
            "X-Real-IP": "203.0.113.25",
            "Sec-Fetch-Site": "same-origin",
        })
        origins = frozenset({("https", "tape.example.com", 443)})
        with mock.patch.object(tape_monitor, "TRUSTED_REGISTER_ORIGINS", origins):
            self.assertIsNone(handler.local_playback_client_ip())
            self.assertEqual(
                handler.trusted_public_playback_client_ip(),
                "203.0.113.25",
            )
            self.assertEqual(handler.web_playback_context(), {
                "client_ip": "203.0.113.25",
                "scope": "public-transcode",
            })
            self.assertEqual(handler.web_transcode_post_context(), {
                "client_ip": "203.0.113.25",
                "scope": "public-transcode",
            })

    def test_public_proxy_rejects_disagreeing_forwarded_identity(self) -> None:
        handler = handler_for("tape.example.com")
        handler.headers.update({
            "X-Forwarded-Proto": "https",
            "X-Forwarded-For": "203.0.113.25",
            "X-Real-IP": "203.0.113.26",
        })
        origins = frozenset({("https", "tape.example.com", 443)})
        with mock.patch.object(tape_monitor, "TRUSTED_REGISTER_ORIGINS", origins):
            self.assertIsNone(handler.trusted_public_playback_client_ip())


class WebTranscodeProfileTests(unittest.TestCase):
    def test_public_gpu_profile_stays_below_eight_mbps(self) -> None:
        command = tape_monitor.build_web_transcode_command(
            "input.mkv",
            Path("/tmp/transcode-test"),
            "public-transcode",
        )
        self.assertIn("h264_nvenc", command)
        self.assertIn("cuda", command)
        self.assertIn("scale_cuda", " ".join(command))
        self.assertEqual(
            command[command.index("-b:v") + 1],
            "6200000",
        )
        self.assertEqual(
            command[command.index("-b:a") + 1],
            "320000",
        )
        self.assertLess(
            tape_monitor.WEB_TRANSCODE_PUBLIC_ESTIMATED_TOTAL_BITRATE,
            8_000_000,
        )

    def test_lan_profile_also_uses_gpu_hls(self) -> None:
        command = tape_monitor.build_web_transcode_command(
            "input.m2ts",
            Path("/tmp/transcode-test"),
            "lan",
        )
        self.assertEqual(
            command[command.index("-b:v") + 1],
            str(tape_monitor.WEB_TRANSCODE_LAN_VIDEO_BITRATE),
        )
        self.assertIn("mpegts", command)

    def test_selected_audio_and_pgs_subtitle_stay_on_gpu(self) -> None:
        command = tape_monitor.build_web_transcode_command(
            "input.m2ts",
            Path("/tmp/transcode-test"),
            "lan",
            audio_track=1,
            subtitle_track=1,
            subtitle_codec="hdmv_pgs_subtitle",
        )
        joined = " ".join(command)
        self.assertIn("0:a:1?", command)
        self.assertIn("[0:s:1]", joined)
        self.assertIn("format=yuva420p,hwupload_cuda", joined)
        self.assertIn("overlay_cuda=eof_action=pass:repeatlast=1", joined)
        self.assertIn("[v]", command)

    def test_seeked_transcode_places_input_seek_before_source(self) -> None:
        command = tape_monitor.build_web_transcode_command(
            "input.m2ts",
            Path("/tmp/transcode-test"),
            "lan",
            start_position_seconds=3723.5,
        )
        self.assertEqual(command[command.index("-ss") + 1], "3723.500")
        self.assertLess(command.index("-ss"), command.index("-i"))

    def test_simplified_pgs_default_for_bilingual_bluray_name(self) -> None:
        tracks = [
            {"track": 0, "bitmap": True, "selectable": True, "language": "", "title": "", "label": "字幕 1 · PGS"},
            {"track": 1, "bitmap": True, "selectable": True, "language": "", "title": "", "label": "字幕 2 · PGS"},
            {"track": 2, "bitmap": True, "selectable": True, "language": "", "title": "", "label": "字幕 3 · PGS"},
        ]
        self.assertEqual(
            tape_monitor._default_subtitle_track("电影.DIY繁简中字.iso", tracks),
            1,
        )

    def test_track_selection_is_validated_before_transcode(self) -> None:
        session = tape_monitor.WebTranscodeSession("电影.iso", "127.0.0.1", "lan")
        session.status = "selecting"
        session.media_probe_ready = True
        session.audio_tracks = [{"track": 0}, {"track": 1}]
        session.subtitle_tracks = [
            {"track": 0, "codec": "hdmv_pgs_subtitle", "selectable": True},
        ]
        snapshot = session.configure_tracks(1, 0)
        self.assertTrue(snapshot["track_selection_confirmed"])
        self.assertEqual(snapshot["selected_audio_track"], 1)
        self.assertEqual(snapshot["selected_subtitle_track"], 0)
        self.assertTrue(session._selection_event.is_set())

    def test_tracks_can_switch_at_current_movie_position_without_releasing_source(self) -> None:
        session = tape_monitor.WebTranscodeSession("电影.iso", "127.0.0.1", "lan")
        session.status = "ready"
        session.media_probe_ready = True
        session._selection_confirmed = True
        session.duration_seconds = 7200.0
        session.audio_tracks = [{"track": 0}, {"track": 1}]
        session.subtitle_tracks = [
            {"track": 0, "codec": "hdmv_pgs_subtitle", "selectable": True},
        ]
        session.source_playback_token = "source-token"
        session.source_release_token = "source-release"
        snapshot = session.configure_tracks(1, 0, 1234.5)
        self.assertEqual(snapshot["status"], "switching")
        self.assertEqual(snapshot["generation"], 1)
        self.assertEqual(snapshot["timeline_offset_seconds"], 1234.5)
        self.assertEqual(snapshot["generated_duration_seconds"], 1234.5)
        self.assertFalse(snapshot["playlist_ready"])
        self.assertTrue(session._switch_event.is_set())
        self.assertEqual(session.source_playback_token, "source-token")
        self.assertEqual(session.source_release_token, "source-release")

    def test_transcode_assets_are_generation_bound_and_safely_reset(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            session = tape_monitor.WebTranscodeSession(
                "电影.mkv", "127.0.0.1", "lan"
            )
            session.output_dir = Path(temporary) / session.output_name
            session.output_dir.mkdir(mode=0o700)
            playlist = session.output_dir / "index.m3u8"
            segment = session.output_dir / "segment-00000000.ts"
            log = session.output_dir / "ffmpeg.log"
            playlist.write_text("#EXTM3U\n", encoding="utf-8")
            segment.write_bytes(b"segment")
            log.write_bytes(b"log")
            session.assets_generation = 0
            self.assertEqual(
                session.validated_asset("segment-00000000.ts", 0), segment
            )
            with self.assertRaisesRegex(ValueError, "新的播放位置或轨道"):
                session.validated_asset("segment-00000000.ts", 1)
            session._reset_transcode_assets()
            self.assertEqual(list(session.output_dir.iterdir()), [])
            self.assertEqual(session.assets_generation, -1)

    def test_completed_cache_is_selected_again_immediately_before_ffmpeg(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache_path = Path(temporary) / "playback-cache.cache"
            cache_path.write_bytes(b"complete")
            cache_path.chmod(0o600)
            cache = mock.Mock()
            cache.cache_path = cache_path
            cache.size = len(b"complete")
            cache.snapshot.side_effect = [
                {"status": "caching", "cached_percent": 75.0},
                {"status": "complete", "cached_percent": 100.0},
            ]
            session = tape_monitor.WebTranscodeSession(
                "电影.mkv", "127.0.0.1", "lan"
            )

            self.assertEqual(session._completed_cache_input_source(cache), "")
            self.assertEqual(
                session._completed_cache_input_source(cache),
                str(cache_path),
            )
            self.assertEqual(session.source_cache_percent, 100.0)

    def test_ffmpeg_log_tail_is_bounded_and_redacts_playback_token(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            log_path = Path(temporary) / "ffmpeg.log"
            log_path.write_text(
                "x" * (tape_monitor.WEB_TRANSCODE_LOG_TAIL_CHARS + 100)
                + " decoder failed http://127.0.0.1/play?token=top-secret&generation=4\n",
                encoding="utf-8",
            )
            log_path.chmod(0o600)

            detail = tape_monitor._read_web_transcode_log_tail(log_path)

            self.assertLessEqual(
                len(detail), tape_monitor.WEB_TRANSCODE_LOG_TAIL_CHARS
            )
            self.assertNotIn("top-secret", detail)
            self.assertIn("token=[REDACTED]", detail)
            self.assertIn("decoder failed", detail)

    def test_ffmpeg_log_summary_omits_pixel_format_enumeration(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            log_path = Path(temporary) / "ffmpeg.log"
            formats = " ".join(["yuv420p10le"] * 5000)
            log_path.write_text(
                "[vf#0:0] Reconfiguring filter graph because hwaccel changed\n"
                + f"src: {formats}\n"
                + f"dst: {formats}\n"
                + "[vf#0:0] Error reinitializing filters!\n"
                + "[vf#0:0] Task finished with error code: -38 "
                + "(Function not implemented)\n",
                encoding="utf-8",
            )
            log_path.chmod(0o600)

            detail = tape_monitor._read_web_transcode_log_tail(log_path)

            self.assertIn("Error reinitializing filters", detail)
            self.assertIn("error code: -38", detail)
            self.assertNotIn("src:", detail)
            self.assertNotIn("dst:", detail)
            self.assertLessEqual(
                len(detail), tape_monitor.WEB_TRANSCODE_LOG_TAIL_CHARS
            )

    def test_http_failure_retries_local_cache_only_once_and_keeps_safe_error(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            cache_path = root / "playback-cache.cache"
            cache_path.write_bytes(b"complete")
            cache_path.chmod(0o600)
            session = tape_monitor.WebTranscodeSession(
                "电影.mkv", "127.0.0.1", "lan"
            )
            session.output_dir = root / session.output_name

            class CompleteAfterFirstStart:
                def __init__(self, path: Path) -> None:
                    self.cache_path = path
                    self.size = len(b"complete")
                    self.snapshots = 0

                def snapshot(self) -> dict:
                    self.snapshots += 1
                    return {
                        "status": "caching" if self.snapshots == 1 else "complete",
                        "cached_percent": 80.0 if self.snapshots == 1 else 100.0,
                    }

                def touch(self) -> None:
                    pass

            cache = CompleteAfterFirstStart(cache_path)
            sources: list[str] = []
            process_count = 0

            class ExitedProcess:
                def poll(self) -> int:
                    return 218

            def prepare_output() -> None:
                session.output_dir.mkdir(mode=0o700)

            def command(source: str, *_args, **_kwargs) -> list[str]:
                sources.append(source)
                return ["ffmpeg"]

            def popen(*_args, **kwargs):
                nonlocal process_count
                process_count += 1
                kwargs["stderr"].write(
                    f"input failed token=secret-{process_count}\n".encode()
                )
                kwargs["stderr"].flush()
                return ExitedProcess()

            media = {
                "duration_seconds": 120.0,
                "audio_tracks": [],
                "subtitle_tracks": [],
                "default_audio_track": -1,
                "default_subtitle_track": -1,
            }
            output = io.StringIO()
            with (
                mock.patch.object(session, "_prepare_output_directory", prepare_output),
                mock.patch.object(session, "_source_disk_cache", return_value=cache),
                mock.patch.object(session, "_wait_for_track_selection"),
                mock.patch.object(session, "_cleanup_iso_mount"),
                mock.patch.object(session, "_cleanup_output_directory"),
                mock.patch.object(
                    tape_monitor, "probe_web_transcode_media", return_value=media
                ),
                mock.patch.object(
                    tape_monitor, "build_web_transcode_command", side_effect=command
                ),
                mock.patch.object(tape_monitor.subprocess, "Popen", side_effect=popen),
                mock.patch("sys.stdout", output),
            ):
                session._worker()

            self.assertEqual(process_count, 2)
            self.assertIn("/api/tape/play?token=", sources[0])
            self.assertEqual(sources[1], str(cache_path))
            self.assertEqual(session.status, "failed")
            self.assertIn("代码 218", session.error)
            self.assertIn("token=[REDACTED]", session.error)
            self.assertNotIn("secret-1", output.getvalue())
            self.assertNotIn("secret-2", output.getvalue())
            self.assertEqual(output.getvalue().count("retrying once"), 1)


class PlaybackHttpTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.media = self.root / "电影.mp4"
        self.media.write_bytes(b"0123456789")
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), tape_monitor.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.stack = ExitStack()
        self.stack.enter_context(mock.patch.object(tape_monitor, "TAPE_MOUNT_DIR", self.root))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_HTML_PATH", Path(__file__).with_name("play.html")))
        self.stack.enter_context(mock.patch.object(tape_monitor, "tape_start_lock", available_start_lock))
        self.stack.enter_context(mock.patch.object(tape_monitor, "tape_playback_lock", available_start_lock))
        self.stack.enter_context(mock.patch.object(tape_monitor, "_ensure_no_conflicting_tape_job"))
        self.stack.enter_context(mock.patch.object(
            tape_monitor,
            "mounted_media_identity",
            return_value={"media_serial": "TAPE001"},
        ))
        self.stack.enter_context(mock.patch.object(
            tape_monitor,
            "_read_playback_direct_bytes",
            side_effect=self.read_playback_direct_for_test,
        ))
        self.stack.enter_context(mock.patch.object(
            tape_monitor,
            "_prepare_infuse_disc_structure",
            return_value={
                "bdmv": False,
                "metadata_files": 0,
                "metadata_bytes": 0,
                "main_stream": "",
                "main_stream_size": 0,
                "main_head_bytes": 0,
                "main_tail_bytes": 0,
                "main_head_iso_offset": None,
                "main_tail_iso_offset": None,
            },
        ))
        tape_monitor.PLAYBACK_TOKENS.clear()
        tape_monitor.PLAYBACK_RELEASE_TOKENS.clear()
        with tape_monitor.PLAYBACK_PENDING_LOCK:
            tape_monitor.PLAYBACK_PENDING.clear()
        tape_monitor.clear_playback_memory_cache()
        tape_monitor.PLAYBACK_WAITING_STREAMS = 0
        tape_monitor.PLAYBACK_STREAM_ACTIVE = False
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.stack.close()
        tape_monitor.PLAYBACK_TOKENS.clear()
        tape_monitor.PLAYBACK_RELEASE_TOKENS.clear()
        with tape_monitor.PLAYBACK_PENDING_LOCK:
            tape_monitor.PLAYBACK_PENDING.clear()
        tape_monitor.clear_playback_memory_cache()
        self.temp.cleanup()

    def connection(self) -> HTTPConnection:
        return HTTPConnection("127.0.0.1", self.server.server_port, timeout=3)

    def read_playback_direct_for_test(
        self,
        relative: str,
        start: int,
        length: int,
        expected_identity: tuple[int, int, int, int, int, int],
        cancelled=None,
    ) -> bytes:
        with tape_monitor.open_regular_file_no_follow(self.root, relative) as opened:
            stream, info = opened
            self.assertEqual(
                tape_monitor._playback_file_identity(info), tuple(expected_identity)
            )
            return tape_monitor._read_playback_bytes(
                stream, start, length, cancelled
            )

    def token(self) -> str:
        return tape_monitor.create_playback_token("电影.mp4", "127.0.0.1")["token"]

    def test_token_is_returned_only_after_file_head_is_prepared(self) -> None:
        playback = tape_monitor.create_playback_token("电影.mp4", "127.0.0.1")
        self.assertIs(playback["prepared"], True)
        self.assertEqual(playback["prepared_bytes"], 10)
        self.assertTrue(playback["prepared_at"])

    def test_infuse_iso_waits_for_head_tail_and_final_ready_seek_in_memory_only(self) -> None:
        iso = self.root / "disc.iso"
        iso.write_bytes(bytes(range(100)))
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_HEAD_BYTES", 20),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_TAIL_BYTES", 10),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_READY_BYTES", 5),
        ):
            playback = tape_monitor.create_playback_token(
                "disc.iso", "127.0.0.1", "infuse"
            )
        self.assertEqual(playback["player"], "infuse")
        self.assertEqual(playback["preparation"], "iso-direct-memory")
        self.assertEqual(playback["prepared_bytes"], 35)
        self.assertEqual(playback["reused_memory_bytes"], 0)
        self.assertEqual(playback["prepared_ranges"], 3)
        self.assertEqual(playback["ready_offset"], 20)
        self.assertEqual(playback["ready_io_mode"], "o_direct")
        self.assertIs(playback["memory_only"], True)
        record = tape_monitor.resolve_playback_token(playback["token"], "127.0.0.1")
        self.assertEqual(
            tape_monitor.playback_memory_cache_get(record["etag"], 0, 24),
            bytes(range(25)),
        )
        self.assertEqual(
            tape_monitor.playback_memory_cache_get(record["etag"], 90, 99),
            bytes(range(90, 100)),
        )
        self.assertIsNone(tape_monitor.playback_memory_cache_get(record["etag"], 25, 30))
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_HEAD_BYTES", 20),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_TAIL_BYTES", 10),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_READY_BYTES", 5),
        ):
            repeated = tape_monitor.create_playback_token(
                "disc.iso", "127.0.0.1", "infuse"
            )
        self.assertEqual(repeated["prepared_bytes"], 5)
        self.assertEqual(repeated["reused_memory_bytes"], 30)

    def test_infuse_iso_prepared_range_is_served_without_a_second_tape_read(self) -> None:
        iso = self.root / "disc.iso"
        payload = bytes(range(100))
        iso.write_bytes(payload)
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_HEAD_BYTES", 20),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_TAIL_BYTES", 10),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_READY_BYTES", 5),
        ):
            token = tape_monitor.create_playback_token(
                "disc.iso", "127.0.0.1", "infuse"
            )["token"]
        connection = self.connection()
        with mock.patch.object(
            tape_monitor,
            "playback_stream_turn",
            side_effect=AssertionError("prepared ISO range must not reacquire the tape stream"),
        ):
            connection.request(
                "GET",
                f"/api/tape/play?token={token}",
                headers={"Range": "bytes=90-99"},
            )
            response = connection.getresponse()
            self.assertEqual(response.status, 206)
            self.assertEqual(response.read(), payload[90:100])
        connection.close()

    def test_infuse_bdmv_main_stream_windows_are_cached_before_token_returns(self) -> None:
        iso = self.root / "disc.iso"
        payload = bytes(range(100))
        iso.write_bytes(payload)
        disc_summary = {
            "bdmv": True,
            "metadata_files": 2,
            "metadata_bytes": 7,
            "main_stream": "00011.m2ts",
            "main_stream_size": 50,
            "main_head_bytes": 12,
            "main_tail_bytes": 20,
            "main_head_iso_offset": 30,
            "main_tail_iso_offset": 70,
        }
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_HEAD_BYTES", 20),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_TAIL_BYTES", 10),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_READY_BYTES", 5),
            mock.patch.object(
                tape_monitor,
                "_prepare_infuse_disc_structure",
                return_value=disc_summary,
            ),
        ):
            playback = tape_monitor.create_playback_token(
                "disc.iso", "127.0.0.1", "infuse"
            )

        self.assertEqual(playback["preparation"], "iso-udf-direct-memory")
        self.assertEqual(playback["prepared_bytes"], 74)
        self.assertEqual(playback["prepared_ranges"], 5)
        self.assertEqual(playback["ready_offset"], 42)
        self.assertEqual(playback["ready_io_mode"], "o_direct")
        self.assertEqual(playback["disc_main_head_iso_offset"], 30)
        self.assertEqual(playback["disc_main_tail_iso_offset"], 70)
        record = tape_monitor.resolve_playback_token(
            playback["token"], "127.0.0.1"
        )
        self.assertEqual(
            tape_monitor.playback_memory_cache_get(record["etag"], 30, 46),
            payload[30:47],
        )
        self.assertEqual(
            tape_monitor.playback_memory_cache_get(record["etag"], 70, 89),
            payload[70:90],
        )

    def test_infuse_open_range_receives_prepared_prefix_before_tape_continues(self) -> None:
        iso = self.root / "disc.iso"
        payload = bytes(range(100))
        iso.write_bytes(payload)
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_HEAD_BYTES", 20),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_TAIL_BYTES", 10),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_READY_BYTES", 5),
        ):
            token = tape_monitor.create_playback_token(
                "disc.iso", "127.0.0.1", "infuse"
            )["token"]

        physical_read_started = threading.Event()
        release_physical_read = threading.Event()
        open_count = 0

        class GatedStream(io.BytesIO):
            def read(self, size: int = -1) -> bytes:
                physical_read_started.set()
                if not release_physical_read.wait(timeout=3):
                    raise TimeoutError("physical continuation was not released")
                return super().read(size)

        @contextmanager
        def open_for_test(_root: Path, relative: str):
            nonlocal open_count
            self.assertEqual(relative, "disc.iso")
            open_count += 1
            stream = GatedStream(payload) if open_count >= 2 else io.BytesIO(payload)
            try:
                yield stream, iso.stat()
            finally:
                stream.close()

        connection = self.connection()
        with mock.patch.object(tape_monitor, "open_regular_file_no_follow", open_for_test):
            connection.request(
                "GET",
                f"/api/tape/play?token={token}",
                headers={"Range": "bytes=0-"},
            )
            response = connection.getresponse()
            self.assertEqual(response.status, 206)
            self.assertEqual(response.read(20), payload[:20])
            self.assertTrue(physical_read_started.wait(timeout=2))
            release_physical_read.set()
            self.assertEqual(response.read(), payload[20:])
        connection.close()

    def test_waiting_prefixed_range_reuses_remainder_filled_by_active_reader(self) -> None:
        iso = self.root / "disc.iso"
        payload = bytes(range(100))
        iso.write_bytes(payload)
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_HEAD_BYTES", 20),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_TAIL_BYTES", 10),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_READY_BYTES", 5),
        ):
            token = tape_monitor.create_playback_token(
                "disc.iso", "127.0.0.1", "infuse"
            )["token"]

        first_read_started = threading.Event()
        release_first_read = threading.Event()
        payload_read_count = 0
        counter_lock = threading.Lock()

        class TrackedStream(io.BytesIO):
            def read(self, size: int = -1) -> bytes:
                nonlocal payload_read_count
                with counter_lock:
                    payload_read_count += 1
                    current_read = payload_read_count
                if current_read == 1:
                    first_read_started.set()
                    if not release_first_read.wait(timeout=3):
                        raise TimeoutError("active reader was not released")
                return super().read(size)

        @contextmanager
        def open_for_test(_root: Path, relative: str):
            self.assertEqual(relative, "disc.iso")
            stream = TrackedStream(payload)
            try:
                yield stream, iso.stat()
            finally:
                stream.close()

        results: dict[str, object] = {}

        def request_range(name: str, value: str) -> None:
            connection = self.connection()
            try:
                connection.request(
                    "GET",
                    f"/api/tape/play?token={token}",
                    headers={"Range": value},
                )
                response = connection.getresponse()
                results[name + "_status"] = response.status
                results[name + "_body"] = response.read()
            except Exception as exc:
                results[name + "_error"] = repr(exc)
            finally:
                connection.close()

        with mock.patch.object(tape_monitor, "open_regular_file_no_follow", open_for_test):
            active = threading.Thread(
                target=request_range,
                args=("active", "bytes=20-99"),
                daemon=True,
            )
            active.start()
            self.assertTrue(first_read_started.wait(timeout=2))
            waiting = threading.Thread(
                target=request_range,
                args=("waiting", "bytes=0-99"),
                daemon=True,
            )
            waiting.start()
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                with tape_monitor.PLAYBACK_STREAM_STATE_LOCK:
                    if tape_monitor.PLAYBACK_WAITING_STREAMS:
                        break
                time.sleep(0.01)
            else:
                self.fail("prefixed request did not wait behind the active reader")
            release_first_read.set()
            active.join(timeout=5)
            waiting.join(timeout=5)

        self.assertFalse(active.is_alive())
        self.assertFalse(waiting.is_alive())
        self.assertEqual(results.get("active_status"), 206)
        self.assertEqual(results.get("active_body"), payload[20:100])
        self.assertEqual(results.get("waiting_status"), 206)
        self.assertEqual(results.get("waiting_body"), payload)
        self.assertNotIn("active_error", results)
        self.assertNotIn("waiting_error", results)
        self.assertEqual(payload_read_count, 1)

    def test_cached_iso_tail_replies_while_the_physical_stream_is_busy(self) -> None:
        iso = self.root / "disc.iso"
        payload = (b"0123456789abcdef" * (4 * 1024 * 1024 // 16))
        iso.write_bytes(payload)
        mebibyte = 1024 * 1024
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_HEAD_BYTES", mebibyte),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_TAIL_BYTES", mebibyte),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_READY_BYTES", 64 * 1024),
        ):
            token = tape_monitor.create_playback_token(
                "disc.iso", "127.0.0.1", "infuse"
            )["token"]

        first_read_started = threading.Event()
        release_first_read = threading.Event()
        info = iso.stat()
        open_lock = threading.Lock()
        open_count = 0

        class GatedStream(io.BytesIO):
            def read(self, size: int = -1) -> bytes:
                first_read_started.set()
                if not release_first_read.wait(timeout=4):
                    raise TimeoutError("cached request did not complete beside the tape stream")
                return super().read(size)

        @contextmanager
        def open_for_test(_root: Path, relative: str):
            nonlocal open_count
            self.assertEqual(relative, "disc.iso")
            with open_lock:
                open_count += 1
                current = open_count
            stream = GatedStream(payload) if current == 1 else iso.open("rb")
            try:
                yield stream, info
            finally:
                stream.close()

        results: dict[str, object] = {}

        def request_range(name: str, value: str) -> None:
            connection = self.connection()
            try:
                connection.request(
                    "GET",
                    f"/api/tape/play?token={token}",
                    headers={"Range": value},
                )
                response = connection.getresponse()
                results[name + "_status"] = response.status
                results[name + "_body"] = response.read()
            except Exception as exc:
                results[name + "_error"] = repr(exc)
            finally:
                connection.close()

        with mock.patch.object(tape_monitor, "open_regular_file_no_follow", open_for_test):
            long_request = threading.Thread(
                target=request_range,
                name="long-tape-range",
                args=("long", f"bytes={2 * mebibyte}-{3 * mebibyte - 1}"),
                daemon=True,
            )
            long_request.start()
            self.assertTrue(first_read_started.wait(timeout=2))
            cached_request = threading.Thread(
                target=request_range,
                name="cached-tail-range",
                args=("cached", f"bytes={3 * mebibyte}-{3 * mebibyte + 4095}"),
                daemon=True,
            )
            cached_request.start()
            cached_request.join(timeout=2)
            try:
                self.assertFalse(
                    cached_request.is_alive(),
                    "RAM-cached tail Range waited for the physical tape reader",
                )
                self.assertEqual(results.get("cached_status"), 206)
                self.assertEqual(
                    results.get("cached_body"),
                    payload[3 * mebibyte:3 * mebibyte + 4096],
                )
                self.assertNotIn("cached_error", results)
            finally:
                release_first_read.set()
                long_request.join(timeout=5)
            self.assertFalse(long_request.is_alive())
            self.assertEqual(results.get("long_status"), 206)
            self.assertNotIn("long_error", results)

    def test_range_stream_has_inline_headers(self) -> None:
        connection = self.connection()
        connection.request(
            "GET",
            f"/api/tape/play?token={self.token()}",
            headers={"Range": "bytes=2-5"},
        )
        response = connection.getresponse()
        self.assertEqual(response.status, 206)
        self.assertEqual(response.read(), b"2345")
        self.assertEqual(response.getheader("Accept-Ranges"), "bytes")
        self.assertEqual(response.getheader("Content-Range"), "bytes 2-5/10")
        self.assertTrue(response.getheader("Content-Disposition").startswith("inline;"))
        self.assertEqual(
            response.getheader("Cache-Control"),
            "private, max-age=172800, no-transform",
        )
        connection.close()

    def test_playback_token_lifetime_covers_private_client_cache(self) -> None:
        playback = tape_monitor.create_playback_token("电影.mp4", "127.0.0.1")
        self.assertEqual(
            playback["expires_in_seconds"],
            tape_monitor.PLAYBACK_TOKEN_TTL_SECONDS,
        )
        self.assertGreaterEqual(
            playback["expires_in_seconds"],
            tape_monitor.PLAYBACK_PRIVATE_CACHE_MAX_AGE_SECONDS,
        )

    def test_open_ended_range_is_returned_as_a_bounded_partial_window(self) -> None:
        token = self.token()
        connection = self.connection()
        with mock.patch.object(tape_monitor, "PLAYBACK_OPEN_RANGE_MAX_BYTES", 4):
            connection.request(
                "GET",
                f"/api/tape/play?token={token}",
                headers={"Range": "bytes=2-"},
            )
            response = connection.getresponse()
            self.assertEqual(response.status, 206)
            self.assertEqual(response.getheader("Content-Range"), "bytes 2-5/10")
            self.assertEqual(response.getheader("Content-Length"), "4")
            self.assertEqual(response.read(), b"2345")
        connection.close()

    def test_unsatisfiable_range_returns_416(self) -> None:
        connection = self.connection()
        connection.request(
            "GET",
            f"/api/tape/play?token={self.token()}",
            headers={"Range": "bytes=20-"},
        )
        response = connection.getresponse()
        self.assertEqual(response.status, 416)
        self.assertEqual(response.getheader("Content-Range"), "bytes */10")
        self.assertEqual(response.read(), b"")
        connection.close()

    def test_disk_cache_serves_range_without_reopening_the_tape(self) -> None:
        cache_root = self.root / "playback-cache"
        cache_root.mkdir(mode=0o700)
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_ENABLED", True),
            mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_REQUIRED", True),
            mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_DIR", cache_root),
            mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_MAX_BYTES", 1024 * 1024),
            mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_RESERVE_BYTES", 0),
            mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_CHUNK_BYTES", 4096),
            mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_IDLE_SECONDS", 10.0),
        ):
            tape_monitor.initialize_playback_disk_cache()
            playback = tape_monitor.create_playback_token(
                "电影.mp4", "127.0.0.1"
            )
            self.assertIs(playback["memory_only"], False)
            self.assertTrue(playback["disk_cache"]["enabled"])
            connection = self.connection()
            with mock.patch.object(
                tape_monitor,
                "open_regular_file_no_follow",
                side_effect=AssertionError("disk-cached Range must not reopen tape"),
            ):
                connection.request(
                    "GET",
                    f"/api/tape/play?token={playback['token']}",
                    headers={"Range": "bytes=2-5"},
                )
                response = connection.getresponse()
                self.assertEqual(response.status, 206)
                self.assertEqual(response.read(), b"2345")
            connection.close()
            self.assertEqual(
                playback["disk_cache"]["cached_bytes"], len(self.media.read_bytes())
            )
            real_sendfile = tape_monitor.os.sendfile
            sendfile_calls: list[tuple] = []

            def tracked_sendfile(*args, **kwargs):
                sendfile_calls.append(args)
                return real_sendfile(*args, **kwargs)

            connection = self.connection()
            with (
                mock.patch.object(tape_monitor, "PLAYBACK_OPEN_RANGE_MAX_BYTES", 4),
                mock.patch.object(
                    tape_monitor.os,
                    "sendfile",
                    side_effect=tracked_sendfile,
                ),
                mock.patch.object(
                    tape_monitor,
                    "open_regular_file_no_follow",
                    side_effect=AssertionError(
                        "complete disk-cache Range must not reopen tape"
                    ),
                ),
            ):
                connection.request(
                    "GET",
                    f"/api/tape/play?token={playback['token']}",
                    headers={"Range": "bytes=2-"},
                )
                response = connection.getresponse()
                self.assertEqual(response.status, 206)
                self.assertEqual(response.getheader("Content-Range"), "bytes 2-9/10")
                self.assertEqual(response.getheader("Content-Length"), "8")
                self.assertEqual(response.read(), b"23456789")
            connection.close()
            self.assertTrue(sendfile_calls)
            tape_monitor.stop_playback_disk_cache("test", timeout=3)
            self.assertEqual(list(cache_root.iterdir()), [])

    def test_token_is_bound_to_issuing_client(self) -> None:
        token = self.token()
        with self.assertRaises(ValueError):
            tape_monitor.resolve_playback_token(token, "192.168.1.50")

    def test_release_token_is_client_bound_and_single_use(self) -> None:
        playback = tape_monitor.create_playback_token("电影.mp4", "127.0.0.1")
        release_token = playback["release_token"]
        with self.assertRaises(ValueError):
            tape_monitor.consume_playback_release_token(
                release_token, "192.168.1.50"
            )
        released = tape_monitor.consume_playback_release_token(
            release_token, "127.0.0.1"
        )
        self.assertEqual(released["client_ip"], "127.0.0.1")
        with self.assertRaises(ValueError):
            tape_monitor.consume_playback_release_token(
                release_token, "127.0.0.1"
            )

    def test_release_endpoint_accepts_same_origin_callback_once(self) -> None:
        playback = tape_monitor.create_playback_token("电影.mp4", "127.0.0.1")
        origin = f"http://127.0.0.1:{self.server.server_port}"
        body = json.dumps({
            "release_token": playback["release_token"],
        }).encode()
        connection = self.connection()
        connection.request(
            "POST",
            "/api/tape/playback-release",
            body=body,
            headers={"Content-Type": "application/json", "Origin": origin},
        )
        response = connection.getresponse()
        payload = json.loads(response.read())
        self.assertEqual(response.status, 200)
        self.assertTrue(payload["ok"])
        self.assertTrue(payload["cache_released"])
        connection.close()

        connection = self.connection()
        connection.request(
            "POST",
            "/api/tape/playback-release",
            body=body,
            headers={"Content-Type": "application/json", "Origin": origin},
        )
        response = connection.getresponse()
        self.assertEqual(response.status, 400)
        self.assertIn("释放凭证", response.read().decode())
        connection.close()

    def test_session_endpoint_recovers_same_client_active_lease(self) -> None:
        playback = tape_monitor.create_playback_token("电影.mp4", "127.0.0.1")
        token = playback["token"]
        release_token = playback["release_token"]
        record = tape_monitor.PLAYBACK_TOKENS[token]
        release_record = tape_monitor.PLAYBACK_RELEASE_TOKENS[release_token]
        record["cache_name"] = "resume-cache"
        record["lease_id"] = "resume-lease"
        release_record["cache_name"] = "resume-cache"
        release_record["lease_id"] = "resume-lease"

        class ActiveCache:
            cache_name = "resume-cache"

            @staticmethod
            def is_alive() -> bool:
                return True

            @staticmethod
            def matches(candidate: dict) -> bool:
                return candidate.get("path") == "电影.mp4"

            @staticmethod
            def has_lease(lease_id: str) -> bool:
                return lease_id == "resume-lease"

            @staticmethod
            def snapshot() -> dict:
                return {
                    "enabled": True,
                    "active": True,
                    "status": "complete",
                    "filename": "电影.mp4",
                    "cached_percent": 100.0,
                }

        origin = f"http://127.0.0.1:{self.server.server_port}"
        body = json.dumps({
            "token": token,
            "release_token": release_token,
        }).encode()
        with mock.patch.object(
            tape_monitor, "PLAYBACK_DISK_CACHE_SESSION", ActiveCache()
        ):
            connection = self.connection()
            connection.request(
                "POST",
                "/api/tape/playback-session",
                body=body,
                headers={"Content-Type": "application/json", "Origin": origin},
            )
            response = connection.getresponse()
            payload = json.loads(response.read())
            connection.close()

            self.assertEqual(response.status, 200)
            self.assertTrue(payload["playback"]["active"])
            self.assertTrue(payload["playback"]["resumable"])
            self.assertEqual(payload["playback"]["token"], token)
            self.assertEqual(payload["playback"]["release_token"], release_token)
            self.assertEqual(payload["playback"]["disk_cache"]["cached_percent"], 100.0)

            other = tape_monitor.playback_session_for_client("192.168.1.50")
            self.assertTrue(other["active"])
            self.assertFalse(other["resumable"])

    def test_pending_preparation_is_visible_and_cancellable_after_page_change(self) -> None:
        pending = tape_monitor.begin_playback_preparation(
            "电影.mp4", "127.0.0.1", "infuse"
        )
        tape_monitor.update_playback_preparation(
            pending,
            phase="preparing",
            media_serial="TAPE001",
            size=10,
        )
        try:
            playback = tape_monitor.playback_session_for_client("127.0.0.1")
            self.assertTrue(playback["active"])
            self.assertTrue(playback["preparing"])
            self.assertTrue(playback["cancellable"])
            self.assertEqual(playback["path"], "电影.mp4")

            other = tape_monitor.playback_session_for_client("192.168.1.50")
            self.assertTrue(other["active"])
            self.assertTrue(other["preparing"])
            self.assertFalse(other["cancellable"])

            origin = f"http://127.0.0.1:{self.server.server_port}"
            connection = self.connection()
            connection.request(
                "POST",
                "/api/tape/playback-cancel",
                body=b"{}",
                headers={"Content-Type": "application/json", "Origin": origin},
            )
            response = connection.getresponse()
            payload = json.loads(response.read())
            connection.close()
            self.assertEqual(response.status, 202)
            self.assertTrue(payload["cancel_requested"])
            self.assertTrue(pending["cancel_event"].is_set())
        finally:
            tape_monitor.finish_playback_preparation(pending)

    def test_bounded_read_observes_pending_preparation_cancel(self) -> None:
        cancelled = threading.Event()

        class CancellingStream(io.BytesIO):
            def read(self, size: int = -1) -> bytes:
                payload = super().read(size)
                cancelled.set()
                return payload

        with self.assertRaisesRegex(RuntimeError, "播放准备已取消"):
            tape_monitor._read_playback_bytes(
                CancellingStream(b"0123456789"),
                0,
                10,
                cancelled.is_set,
            )

    def test_lan_token_post_and_public_page_prompt_contract(self) -> None:
        connection = self.connection()
        origin = f"http://127.0.0.1:{self.server.server_port}"
        body = json.dumps({"path": "电影.mp4"}).encode()
        connection.request(
            "POST",
            "/api/tape/playback-token",
            body=body,
            headers={"Content-Type": "application/json", "Origin": origin},
        )
        response = connection.getresponse()
        payload = json.loads(response.read())
        self.assertEqual(response.status, 200)
        self.assertTrue(payload["playback"]["token"])
        self.assertTrue(payload["playback"]["release_token"])
        self.assertIs(payload["playback"]["prepared"], True)
        self.assertEqual(payload["playback"]["prepared_bytes"], 10)
        connection.close()

        iso = self.root / "disc.iso"
        iso.write_bytes(bytes(range(100)))
        infuse_connection = self.connection()
        infuse_body = json.dumps({"path": "disc.iso", "player": "infuse"}).encode()
        with (
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_HEAD_BYTES", 20),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_TAIL_BYTES", 10),
            mock.patch.object(tape_monitor, "PLAYBACK_INFUSE_ISO_READY_BYTES", 5),
        ):
            infuse_connection.request(
                "POST",
                "/api/tape/playback-token",
                body=infuse_body,
                headers={"Content-Type": "application/json", "Origin": origin},
            )
            infuse_response = infuse_connection.getresponse()
            infuse_payload = json.loads(infuse_response.read())
        self.assertEqual(infuse_response.status, 200)
        self.assertEqual(infuse_payload["playback"]["player"], "infuse")
        self.assertEqual(infuse_payload["playback"]["preparation"], "iso-direct-memory")
        self.assertIs(infuse_payload["playback"]["memory_only"], True)
        infuse_connection.close()

        public_connection = self.connection()
        public_connection.request("GET", "/play", headers={"Host": "tape.example.com"})
        public_response = public_connection.getresponse()
        self.assertEqual(public_response.status, 200)
        self.assertIn("公网仅播放飞牛 GPU 压缩后的影片", public_response.read().decode())
        public_connection.close()

    def test_public_host_cannot_use_stream_even_with_valid_token(self) -> None:
        connection = self.connection()
        connection.request(
            "GET",
            f"/api/tape/play?token={self.token()}",
            headers={"Host": "tape.example.com"},
        )
        response = connection.getresponse()
        self.assertEqual(response.status, 403)
        self.assertIn("仅允许通过局域网访问", response.read().decode())
        connection.close()

    def test_trusted_public_access_exposes_transcode_but_not_direct_playback(self) -> None:
        headers = {
            "Host": "tape.example.com",
            "X-Forwarded-Proto": "https",
            "X-Forwarded-For": "203.0.113.25",
            "X-Real-IP": "203.0.113.25",
        }
        origins = frozenset({("https", "tape.example.com", 443)})
        with mock.patch.object(tape_monitor, "TRUSTED_REGISTER_ORIGINS", origins):
            connection = self.connection()
            connection.request("GET", "/api/tape/playback-access", headers=headers)
            response = connection.getresponse()
            payload = json.loads(response.read())
            connection.close()
            self.assertEqual(response.status, 200)
            self.assertTrue(payload["allowed"])
            self.assertFalse(payload["direct_allowed"])
            self.assertTrue(payload["transcode_allowed"])
            self.assertEqual(payload["scope"], "public-transcode")
            self.assertEqual(payload["public_audio_bitrate"], 320000)

            token = self.token()
            connection = self.connection()
            connection.request(
                "GET",
                f"/api/tape/play?token={token}",
                headers=headers,
            )
            response = connection.getresponse()
            self.assertEqual(response.status, 403)
            response.read()
            connection.close()

    def test_trusted_public_post_starts_only_transcode_scope(self) -> None:
        origin = "https://tape.example.com"
        headers = {
            "Host": "tape.example.com",
            "Origin": origin,
            "Content-Type": "application/json",
            "Sec-Fetch-Site": "same-origin",
            "X-Forwarded-Proto": "https",
            "X-Forwarded-For": "203.0.113.25",
            "X-Real-IP": "203.0.113.25",
        }
        origins = frozenset({("https", "tape.example.com", 443)})
        expected = {
            "active": True,
            "resumable": True,
            "session_id": "a" * 32,
            "token": "b" * 43,
            "status": "preparing",
        }
        with (
            mock.patch.object(tape_monitor, "TRUSTED_REGISTER_ORIGINS", origins),
            mock.patch.object(
                tape_monitor,
                "start_web_transcode",
                return_value=expected,
            ) as starter,
        ):
            connection = self.connection()
            connection.request(
                "POST",
                "/api/tape/transcode-start",
                body=json.dumps({"path": "电影.mp4"}).encode(),
                headers=headers,
            )
            response = connection.getresponse()
            payload = json.loads(response.read())
            connection.close()
        self.assertEqual(response.status, 202)
        self.assertEqual(payload["transcode"]["status"], "preparing")
        starter.assert_called_once_with(
            "电影.mp4",
            "203.0.113.25",
            "public-transcode",
        )

    def test_transcode_configure_accepts_runtime_position(self) -> None:
        origin = f"http://127.0.0.1:{self.server.server_port}"
        expected = {
            "active": True,
            "resumable": True,
            "status": "switching",
            "generation": 2,
            "timeline_offset_seconds": 321.5,
        }
        body = {
            "session_id": "a" * 32,
            "token": "b" * 43,
            "audio_track": 1,
            "subtitle_track": 2,
            "position_seconds": 321.5,
        }
        with mock.patch.object(
            tape_monitor,
            "configure_web_transcode",
            return_value=expected,
        ) as configure:
            connection = self.connection()
            connection.request(
                "POST",
                "/api/tape/transcode-configure",
                body=json.dumps(body).encode(),
                headers={"Content-Type": "application/json", "Origin": origin},
            )
            response = connection.getresponse()
            payload = json.loads(response.read())
            connection.close()
        self.assertEqual(response.status, 202)
        self.assertEqual(payload["transcode"]["status"], "switching")
        configure.assert_called_once_with(
            "a" * 32,
            "b" * 43,
            "127.0.0.1",
            "lan",
            1,
            2,
            321.5,
        )

    def test_transcode_configure_rejects_negative_position(self) -> None:
        origin = f"http://127.0.0.1:{self.server.server_port}"
        body = {
            "session_id": "a" * 32,
            "token": "b" * 43,
            "audio_track": 0,
            "subtitle_track": -1,
            "position_seconds": -1,
        }
        with mock.patch.object(tape_monitor, "configure_web_transcode") as configure:
            connection = self.connection()
            connection.request(
                "POST",
                "/api/tape/transcode-configure",
                body=json.dumps(body).encode(),
                headers={"Content-Type": "application/json", "Origin": origin},
            )
            response = connection.getresponse()
            payload = json.loads(response.read())
            connection.close()
        self.assertEqual(response.status, 400)
        self.assertIn("播放位置无效", payload["error"])
        configure.assert_not_called()

    def test_public_hls_playlist_rewrites_private_segment_tokens(self) -> None:
        origins = frozenset({("https", "tape.example.com", 443)})
        session = tape_monitor.WebTranscodeSession(
            "电影.mkv",
            "203.0.113.25",
            "public-transcode",
        )
        session.output_dir = self.root / session.output_name
        session.output_dir.mkdir(mode=0o700)
        (session.output_dir / "index.m3u8").write_text(
            "#EXTM3U\n#EXTINF:4,\n/hidden/path/segment-00000000.ts\n",
            encoding="utf-8",
        )
        segment = session.output_dir / "segment-00000000.ts"
        segment.write_bytes(b"private-hls-segment")
        session.status = "ready"
        session.assets_generation = session.generation
        tape_monitor.WEB_TRANSCODE_CURRENT = session
        headers = {
            "Host": "tape.example.com",
            "X-Forwarded-Proto": "https",
            "X-Forwarded-For": "203.0.113.25",
            "X-Real-IP": "203.0.113.25",
        }
        try:
            with mock.patch.object(
                tape_monitor,
                "TRUSTED_REGISTER_ORIGINS",
                origins,
            ):
                connection = self.connection()
                connection.request(
                    "GET",
                    f"/api/tape/transcode/{session.session_id}/index.m3u8"
                    f"?token={session.access_token}",
                    headers=headers,
                )
                response = connection.getresponse()
                body = response.read().decode()
                connection.close()
                self.assertEqual(response.status, 200)
                self.assertIn(
                    f"segment-00000000.ts?token={session.access_token}",
                    body,
                )
                self.assertIn("&generation=0", body)
                self.assertIn(
                    "#EXT-X-START:TIME-OFFSET=0,PRECISE=YES",
                    body,
                )
                self.assertNotIn("/hidden/path", body)

                connection = self.connection()
                connection.request(
                    "GET",
                    f"/api/tape/transcode/{session.session_id}/segment-00000000.ts"
                    f"?token={session.access_token}",
                    headers=headers,
                )
                response = connection.getresponse()
                body = response.read()
                connection.close()
                self.assertEqual(response.status, 200)
                self.assertEqual(body, b"private-hls-segment")
                self.assertEqual(
                    response.getheader("Cache-Control"),
                    "private, max-age=172800, no-transform",
                )
        finally:
            tape_monitor.WEB_TRANSCODE_CURRENT = None

    def test_parallel_range_is_queued_without_truncating_active_stream(self) -> None:
        large = self.root / "large.mp4"
        payload = b"0123456789" + b"x" * (2 * 1024 * 1024 - 10)
        large.write_bytes(payload)
        token = tape_monitor.create_playback_token("large.mp4", "127.0.0.1")["token"]
        info = large.stat()
        first_read_started = threading.Event()
        release_first_read = threading.Event()
        open_lock = threading.Lock()
        open_count = 0

        class GatedStream(io.BytesIO):
            def read(self, size: int = -1) -> bytes:
                first_read_started.set()
                if not release_first_read.wait(timeout=3):
                    raise TimeoutError("parallel request did not arrive")
                return super().read(size)

        @contextmanager
        def open_for_test(_root: Path, relative: str):
            nonlocal open_count
            self.assertEqual(relative, "large.mp4")
            with open_lock:
                open_count += 1
                current = open_count
            stream = GatedStream(payload) if current == 1 else large.open("rb")
            try:
                yield stream, info
            finally:
                stream.close()

        results: dict[str, object] = {}

        def request_range(name: str, range_value: str) -> None:
            connection = self.connection()
            try:
                connection.request(
                    "GET",
                    f"/api/tape/play?token={token}",
                    headers={"Range": range_value},
                )
                response = connection.getresponse()
                results[name + "_status"] = response.status
                try:
                    results[name + "_body"] = response.read()
                except Exception as exc:
                    results[name + "_read_error"] = type(exc).__name__
            except Exception as exc:
                results[name + "_error"] = repr(exc)
            finally:
                connection.close()

        with mock.patch.object(tape_monitor, "open_regular_file_no_follow", open_for_test):
            first = threading.Thread(
                target=request_range, args=("first", "bytes=0-"), daemon=True
            )
            first.start()
            self.assertTrue(first_read_started.wait(timeout=2))
            second = threading.Thread(
                target=request_range, args=("second", "bytes=5-9"), daemon=True
            )
            second.start()
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                with tape_monitor.PLAYBACK_STREAM_STATE_LOCK:
                    if tape_monitor.PLAYBACK_WAITING_STREAMS:
                        break
                time.sleep(0.01)
            else:
                self.fail("parallel Range request did not enter the playback queue")
            release_first_read.set()
            first.join(timeout=5)
            second.join(timeout=5)

        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(results.get("first_status"), 206)
        self.assertEqual(results.get("first_body"), payload)
        self.assertNotIn("first_read_error", results)
        self.assertEqual(results.get("second_status"), 206)
        self.assertEqual(results.get("second_body"), b"56789")
        self.assertNotIn("second_error", results)

    def test_disconnected_queued_range_never_starts_a_stale_tape_read(self) -> None:
        large = self.root / "large.mp4"
        payload = b"x" * (3 * 1024 * 1024)
        large.write_bytes(payload)
        token = tape_monitor.create_playback_token("large.mp4", "127.0.0.1")["token"]
        info = large.stat()
        first_read_started = threading.Event()
        release_first_read = threading.Event()
        open_count = 0
        open_lock = threading.Lock()

        class GatedStream(io.BytesIO):
            def read(self, size: int = -1) -> bytes:
                first_read_started.set()
                if not release_first_read.wait(timeout=3):
                    raise TimeoutError("first stream was not released")
                return super().read(size)

        @contextmanager
        def open_for_test(_root: Path, relative: str):
            nonlocal open_count
            self.assertEqual(relative, "large.mp4")
            with open_lock:
                open_count += 1
                current = open_count
            stream = GatedStream(payload) if current == 1 else large.open("rb")
            try:
                yield stream, info
            finally:
                stream.close()

        first_result: dict[str, object] = {}

        def first_request() -> None:
            connection = self.connection()
            try:
                connection.request(
                    "GET",
                    f"/api/tape/play?token={token}",
                    headers={"Range": "bytes=0-"},
                )
                response = connection.getresponse()
                first_result["status"] = response.status
                first_result["body"] = response.read()
            finally:
                connection.close()

        with mock.patch.object(tape_monitor, "open_regular_file_no_follow", open_for_test):
            first = threading.Thread(target=first_request, daemon=True)
            first.start()
            self.assertTrue(first_read_started.wait(timeout=2))

            stale = socket.create_connection(("127.0.0.1", self.server.server_port), timeout=2)
            stale.sendall(
                (
                    f"GET /api/tape/play?token={token} HTTP/1.1\r\n"
                    f"Host: 127.0.0.1:{self.server.server_port}\r\n"
                    "Range: bytes=1048576-\r\n"
                    "Connection: close\r\n\r\n"
                ).encode("ascii")
            )
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                with tape_monitor.PLAYBACK_STREAM_STATE_LOCK:
                    if tape_monitor.PLAYBACK_WAITING_STREAMS:
                        break
                time.sleep(0.01)
            else:
                self.fail("stale request did not enter the playback queue")
            stale.close()
            time.sleep(0.35)
            release_first_read.set()
            first.join(timeout=5)

        self.assertFalse(first.is_alive())
        self.assertEqual(first_result.get("status"), 206)
        self.assertEqual(first_result.get("body"), payload)
        self.assertEqual(open_count, 1)


class PlaybackDiskCacheTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.cache_root = self.root / "playback-cache"
        self.cache_root.mkdir(mode=0o700)
        self.media = self.root / "movie.mp4"
        self.payload = bytes(range(256)) * 4096
        self.media.write_bytes(self.payload)
        self.stack = ExitStack()
        self.stack.enter_context(mock.patch.object(tape_monitor, "TAPE_MOUNT_DIR", self.root))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_ENABLED", True))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_REQUIRED", True))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_DIR", self.cache_root))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_MAX_BYTES", 2 * 1024 * 1024))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_RESERVE_BYTES", 0))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_CHUNK_BYTES", 64 * 1024))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_SEEK_THRESHOLD_BYTES", 128 * 1024))
        self.stack.enter_context(mock.patch.object(tape_monitor, "PLAYBACK_DISK_CACHE_IDLE_SECONDS", 10.0))
        self.stack.enter_context(mock.patch.object(tape_monitor, "tape_playback_lock", available_start_lock))
        self.stack.enter_context(mock.patch.object(tape_monitor, "_ensure_no_conflicting_tape_job"))
        self.stack.enter_context(mock.patch.object(
            tape_monitor,
            "mounted_media_identity",
            return_value={"media_serial": "TAPE001"},
        ))
        tape_monitor.PLAYBACK_DISK_CACHE_SESSION = None
        tape_monitor.clear_playback_memory_cache()
        tape_monitor.initialize_playback_disk_cache()

    def tearDown(self) -> None:
        tape_monitor.stop_playback_disk_cache("test", timeout=3)
        self.stack.close()
        tape_monitor.PLAYBACK_DISK_CACHE_SESSION = None
        tape_monitor.clear_playback_memory_cache()
        self.temp.cleanup()

    def record(self, *, prefetch_offset: int = 0) -> dict:
        info = self.media.stat()
        return {
            "etag": '"disk-cache-test"',
            "media_serial": "TAPE001",
            "path": self.media.name,
            "filename": self.media.name,
            "identity": tape_monitor._playback_file_identity(info),
            "size": len(self.payload),
            "prefetch_offset": prefetch_offset,
        }

    def test_continuous_worker_caches_entire_file_and_reclaims_it(self) -> None:
        session = tape_monitor.ensure_playback_disk_cache(self.record())
        self.assertIsNotNone(session)
        self.assertEqual(stat.S_IMODE(session.cache_path.stat().st_mode), 0o600)
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if session.snapshot()["cached_bytes"] == len(self.payload):
                break
            time.sleep(0.01)
        self.assertEqual(session.snapshot()["cached_bytes"], len(self.payload))
        with session.reader(0, len(self.payload) - 1):
            recovered = bytearray()
            while len(recovered) < len(self.payload):
                recovered.extend(session.read_when_available(
                    len(recovered), 128 * 1024
                ))
        self.assertEqual(bytes(recovered), self.payload)
        tape_monitor.stop_playback_disk_cache("test-complete", timeout=3)
        self.assertEqual(list(self.cache_root.iterdir()), [])

    def test_startup_removes_valid_stale_hls_directory(self) -> None:
        stale = self.cache_root / ("transcode-" + "a" * 32)
        stale.mkdir(mode=0o700)
        (stale / "index.m3u8").write_text("#EXTM3U\n", encoding="utf-8")
        (stale / "segment-00000000.ts").write_bytes(b"segment")
        (stale / "ffmpeg.log").write_text("stale", encoding="utf-8")
        tape_monitor.initialize_playback_disk_cache()
        self.assertFalse(stale.exists())

    def test_startup_rejects_unknown_hls_directory_content(self) -> None:
        stale = self.cache_root / ("transcode-" + "b" * 32)
        stale.mkdir(mode=0o700)
        (stale / "unexpected.file").write_bytes(b"unsafe")
        with self.assertRaisesRegex(RuntimeError, "未知对象"):
            tape_monitor.initialize_playback_disk_cache()
        (stale / "unexpected.file").unlink()
        stale.rmdir()

    def test_release_waits_until_the_last_playback_lease(self) -> None:
        session = tape_monitor.ensure_playback_disk_cache(self.record())
        self.assertIsNotNone(session)
        session.add_lease("first-player")
        session.add_lease("second-player")
        first = tape_monitor.release_playback_disk_cache_lease({
            "cache_name": session.cache_name,
            "lease_id": "first-player",
        })
        self.assertTrue(first["lease_released"])
        self.assertFalse(first["cache_release_requested"])
        self.assertFalse(first["cache_released"])
        self.assertEqual(first["remaining_leases"], 1)
        self.assertTrue(session.is_alive())

        second = tape_monitor.release_playback_disk_cache_lease({
            "cache_name": session.cache_name,
            "lease_id": "second-player",
        })
        self.assertTrue(second["lease_released"])
        self.assertTrue(second["cache_release_requested"])
        self.assertTrue(second["cache_released"])
        self.assertEqual(second["remaining_leases"], 0)
        self.assertEqual(list(self.cache_root.iterdir()), [])

    def test_token_side_waits_until_first_sequential_cache_block_is_ready(self) -> None:
        first_read_started = threading.Event()
        release_first_read = threading.Event()
        info = self.media.stat()

        class GatedStream(io.BytesIO):
            def read(self, size: int = -1) -> bytes:
                if not first_read_started.is_set():
                    first_read_started.set()
                    if not release_first_read.wait(timeout=3):
                        raise TimeoutError("initial cache block was not released")
                return super().read(size)

        @contextmanager
        def open_for_test(_root: Path, relative: str):
            self.assertEqual(relative, self.media.name)
            stream = GatedStream(self.payload)
            try:
                yield stream, info
            finally:
                stream.close()

        result: dict[str, object] = {}

        def start_session() -> None:
            result["session"] = tape_monitor.ensure_playback_disk_cache(self.record())

        with mock.patch.object(
            tape_monitor, "open_regular_file_no_follow", open_for_test
        ):
            starter = threading.Thread(target=start_session, daemon=True)
            starter.start()
            self.assertTrue(first_read_started.wait(timeout=2))
            self.assertTrue(starter.is_alive())
            self.assertNotIn("session", result)
            release_first_read.set()
            starter.join(timeout=3)
            self.assertFalse(starter.is_alive())
            session = result.get("session")
            self.assertIsNotNone(session)
            self.assertGreaterEqual(
                session.snapshot()["cached_bytes"],
                tape_monitor.PLAYBACK_DISK_CACHE_CHUNK_BYTES,
            )
            tape_monitor.stop_playback_disk_cache("test-ready", timeout=3)

    def test_uncached_far_seek_repositions_worker_then_continues_caching(self) -> None:
        first_read_started = threading.Event()
        release_first_read = threading.Event()
        seek_offsets: list[int] = []
        read_count = 0
        info = self.media.stat()

        class TrackingStream(io.BytesIO):
            def seek(self, offset: int, whence: int = 0) -> int:
                if whence == 0:
                    seek_offsets.append(offset)
                return super().seek(offset, whence)

            def read(self, size: int = -1) -> bytes:
                nonlocal read_count
                read_count += 1
                if read_count == 2:
                    first_read_started.set()
                    if not release_first_read.wait(timeout=3):
                        raise TimeoutError("seek request was not released")
                return super().read(size)

        @contextmanager
        def open_for_test(_root: Path, relative: str):
            self.assertEqual(relative, self.media.name)
            stream = TrackingStream(self.payload)
            try:
                yield stream, info
            finally:
                stream.close()

        target = 768 * 1024
        result: dict[str, bytes] = {}
        with mock.patch.object(
            tape_monitor, "open_regular_file_no_follow", open_for_test
        ):
            session = tape_monitor.ensure_playback_disk_cache(self.record())
            self.assertIsNotNone(session)
            self.assertTrue(first_read_started.wait(timeout=2))

            def read_target() -> None:
                with session.reader(target, target + 4095):
                    result["payload"] = session.read_when_available(target, 4096)

            reader = threading.Thread(target=read_target, daemon=True)
            reader.start()
            time.sleep(0.05)
            release_first_read.set()
            reader.join(timeout=3)
            self.assertFalse(reader.is_alive())
            self.assertEqual(result.get("payload"), self.payload[target:target + 4096])
            self.assertIn(target, seek_offsets)
            tape_monitor.stop_playback_disk_cache("test-seek", timeout=3)

    def test_idle_session_automatically_removes_reserved_cache(self) -> None:
        with mock.patch.object(
            tape_monitor, "PLAYBACK_DISK_CACHE_IDLE_SECONDS", 0.15
        ):
            session = tape_monitor.ensure_playback_disk_cache(self.record())
            self.assertIsNotNone(session)
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline and session.is_alive():
                time.sleep(0.02)
            self.assertFalse(session.is_alive())
            self.assertEqual(session.snapshot()["cached_bytes"], 0)
            self.assertEqual(session.snapshot()["status"], "reclaimed")
            self.assertEqual(list(self.cache_root.iterdir()), [])


class PlaybackUiContractTests(unittest.TestCase):
    def test_ui_has_browser_infuse_and_public_notice_paths(self) -> None:
        page = Path(__file__).with_name("play.html").read_text(encoding="utf-8")
        script = Path(__file__).with_name("play.js").read_text(encoding="utf-8")
        index = Path(__file__).with_name("index.html").read_text(encoding="utf-8")
        artplayer = Path(__file__).with_name("artplayer.js").read_text(encoding="utf-8")
        artplayer_license = Path(__file__).with_name("artplayer.LICENSE.txt").read_text(
            encoding="utf-8"
        )
        self.assertIn('<div class="player-shell" id="playerShell"', page)
        self.assertNotIn('<video id="player"', page)
        self.assertIn('<script src="/artplayer.js"></script>', page)
        self.assertIn('<script src="/hls.min.js"></script>', page)
        self.assertIn('<script src="/play.js"></script>', page)
        self.assertNotIn('<script src="http://', page)
        self.assertNotIn('<script src="https://', page)
        self.assertLess(page.index('/artplayer.js'), page.index('/hls.min.js'))
        self.assertLess(page.index('/hls.min.js'), page.index('/play.js'))
        self.assertIn('const tapePlayer = new window.Artplayer({', script)
        self.assertIn('const infuseCallbackState = consumeInfuseCallbackFromUrl();', script)
        self.assertIn('window.Artplayer.CONTEXTMENU = false;', script)
        self.assertIn('<meta name="referrer" content="no-referrer">', page)
        self.assertLess(
            script.index('history.replaceState(null'),
            script.index('const tapePlayer = new window.Artplayer({'),
        )
        self.assertLess(
            script.index('window.Artplayer.CONTEXTMENU = false;'),
            script.index('const tapePlayer = new window.Artplayer({'),
        )
        self.assertIn('referrerpolicy="no-referrer"', page)
        self.assertIn("container: '#playerShell'", script)
        self.assertIn("video.id = 'player'", script)
        self.assertIn("tapePlayer.controls.remove('progress')", script)
        self.assertIn("tapePlayer.controls.remove('time')", script)
        self.assertIn('name: \'tapeTimeline\'', script)
        self.assertIn('name: \'tape-audio-track\'', script)
        self.assertIn('name: \'tape-subtitle-track\'', script)
        self.assertIn('tapePlayer.setting.update({', script)
        self.assertIn('5.4.0', artplayer)
        self.assertIn('MIT License', artplayer_license)
        self.assertIn("/api/tape/playback-access", script)
        self.assertIn("/api/tape/playback-token", script)
        self.assertIn("/api/tape/playback-session", script)
        self.assertIn("/api/tape/playback-cancel", script)
        self.assertIn("/api/tape/playback-release", script)
        self.assertIn("/api/tape/transcode-start", script)
        self.assertIn("/api/tape/transcode-session", script)
        self.assertIn("/api/tape/transcode-configure", script)
        self.assertIn("/api/tape/transcode-stop", script)
        self.assertIn("window.Hls.isSupported()", script)
        self.assertLess(
            script.index("window.Hls.isSupported()"),
            script.index("player.canPlayType('application/vnd.apple.mpegurl')"),
        )
        self.assertIn("startPosition: resumePosition", script)
        self.assertNotIn("liveMaxLatencyDurationCount:", script)
        self.assertIn("controller.attachMedia(player)", script)
        self.assertIn("forceReload: true", script)
        self.assertIn('id="audioTrack"', page)
        self.assertIn('id="subtitleTrack"', page)
        self.assertIn('id="timelineSeek" type="range"', page)
        self.assertEqual(page.count('type="range"'), 1)
        self.assertLess(page.index('id="tapeTimeline"'), page.index('id="timelineHint"'))
        self.assertNotIn('id="playerControls"', page)
        self.assertNotIn('id="togglePlayback"', page)
        self.assertNotIn('id="mutePlayback"', page)
        self.assertNotIn('id="settingsPlayback"', page)
        self.assertIn('--art-theme:#1890ff', page)
        self.assertNotIn('PLAYER_CONTROLS_HIDE_MS', script)
        self.assertNotIn('playerControlsHideTimer', script)
        self.assertIn('playbackRate: true', script)
        self.assertIn('pip: true', script)
        self.assertIn('fullscreen: true', script)
        self.assertIn("$('timelineSeek').addEventListener('pointercancel'", script)
        self.assertIn(
            "if (shouldAttemptDirectWebPlayback(selected))", script
        )
        self.assertIn('fallbackDirectPlaybackToTranscode', script)
        self.assertIn('await releasePlaybackCache(playback.releaseToken);', script)
        self.assertIn('directPlaybackIsUnsupported(error, player)', script)
        self.assertIn('自动切换兼容播放', script)
        self.assertIn('const HLS_MANIFEST_TIMEOUT_MS = 8000;', script)
        self.assertIn('failHlsPlayback(', script)
        self.assertIn('try { controller.destroy(); } catch {}', script)
        self.assertNotIn("setTimeout(() => reject(new Error('HLS 播放列表加载超时')), 30000)", script)
        self.assertIn(
            "if (!transcode?.trackSelectionReady || !transcode.trackSelectionConfigurable)",
            script,
        )
        self.assertNotIn('const selector = configurable', script)
        self.assertIn(
            "deliveryMode: String(data.delivery_mode || 'gpu-transcode')", script
        )
        self.assertIn("transcode?.deliveryMode === 'lan-remux'", script)
        self.assertIn('原码流封装（无视频转码）', script)
        self.assertIn("LEVEL_UPDATED", script)
        self.assertIn("player.currentTime = target", script)
        self.assertIn("position_seconds:", script)
        self.assertIn("switchTracksDuringPlayback", script)
        self.assertNotIn(
            "$('player').addEventListener('ended', () => finishPlayback());",
            script,
        )
        self.assertIn("navigator.clipboard", script)
        self.assertIn("document.execCommand('copy')", script)
        self.assertIn("浏览器阻止了自动复制，请手动复制播放链接", script)
        self.assertIn("sessionStorage.setItem(DIRECT_SESSION_KEY", script)
        self.assertIn("sessionStorage.setItem(TRANSCODE_SESSION_KEY", script)
        self.assertIn("已恢复当前播放会话", script)
        self.assertIn("showPreparingPlayback", script)
        self.assertIn("取消播放准备", script)
        self.assertIn("infuse://x-callback-url/play?url=", script)
        self.assertIn("encodeURIComponent(playback.stream)", script)
        self.assertIn("encodeURIComponent(playback.filename)", script)
        self.assertIn("request.player = 'infuse'", script)
        self.assertIn("x-success=", script)
        self.assertIn("x-error=", script)
        self.assertIn("结束播放并释放缓存", page)
        self.assertIn("公网仅播放飞牛 GPU 压缩后的影片", page)
        self.assertIn("AAC 音频 320 Kbps", page)
        self.assertIn("MKV、M2TS", page)
        self.assertIn("ISO 顺序缓存后使用 GPU 兼容播放", page)
        self.assertIn(
            "ArtPlayer 提供播放界面，不会让浏览器直接获得 MKV 解码能力", page
        )
        self.assertIn('<a href="/play">磁带播放</a>', index)
        self.assertIn('<nav class="nav" aria-label="主导航">', page)
        self.assertIn('class="active" href="/play" aria-current="page">磁带播放</a>', page)
        self.assertIn('href="/#archive">归档入口</a>', page)
        self.assertIn('href="/#verify">回读校验</a>', page)
        self.assertNotIn("← 返回归档中心", page)


class PlaybackDiscPreparationTests(unittest.TestCase):
    def test_disc_window_maps_each_filesystem_block_and_requires_contiguity(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "main.m2ts"
            source.write_bytes(b"0" * 8192)

            def fake_ioctl(
                _file_fd: int,
                request: int,
                buffer: object,
                _mutate: bool,
            ) -> int:
                if request == tape_monitor.PLAYBACK_FIGETBSZ_IOCTL:
                    buffer[0] = 2048
                elif request == tape_monitor.PLAYBACK_FIBMAP_IOCTL:
                    buffer[0] = 100 + int(buffer[0])
                return 0

            with mock.patch.object(tape_monitor.fcntl, "ioctl", side_effect=fake_ioctl):
                physical = tape_monitor._disc_contiguous_physical_window(
                    source, 1024, 4096
                )
            self.assertEqual(physical, 100 * 2048 + 1024)

    def test_read_only_disc_prepare_warms_metadata_and_largest_stream_edges(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "disc.iso"
            source.write_bytes(b"placeholder")
            calls: list[list[str]] = []

            def fake_command(argv: list[str], _timeout: float) -> str:
                calls.append(list(argv))
                if argv[0] == "losetup" and "--detach" not in argv:
                    return "/dev/loop7"
                if argv[0] == "mount":
                    mounted = Path(argv[-1])
                    (mounted / "BDMV" / "PLAYLIST").mkdir(parents=True)
                    (mounted / "BDMV" / "STREAM").mkdir()
                    (mounted / "BDMV" / "index.bdmv").write_bytes(b"idx")
                    (mounted / "BDMV" / "PLAYLIST" / "main.mpls").write_bytes(b"list")
                    (mounted / "BDMV" / "STREAM" / "small.m2ts").write_bytes(b"small")
                    (mounted / "BDMV" / "STREAM" / "main.m2ts").write_bytes(
                        b"0123456789"
                    )
                elif argv[0] == "umount":
                    mounted = Path(argv[-1])
                    for child in list(mounted.iterdir()):
                        if child.is_dir():
                            shutil.rmtree(child)
                        else:
                            child.unlink()
                return ""

            with (
                source.open("rb") as stream,
                mock.patch.object(tape_monitor, "PLAYBACK_DISC_RUNTIME_ROOT", root),
                mock.patch.object(tape_monitor, "PLAYBACK_LOSETUP", "losetup"),
                mock.patch.object(tape_monitor, "PLAYBACK_MOUNT", "mount"),
                mock.patch.object(tape_monitor, "PLAYBACK_UMOUNT", "umount"),
                mock.patch.object(tape_monitor, "PLAYBACK_DISC_MAIN_HEAD_BYTES", 3),
                mock.patch.object(tape_monitor, "PLAYBACK_DISC_MAIN_TAIL_BYTES", 4),
                mock.patch.object(tape_monitor, "PLAYBACK_OPEN_RANGE_MAX_BYTES", 0),
                mock.patch.object(
                    tape_monitor.tape_verify_worker,
                    "DIRECT_IO_ALIGNMENT",
                    1,
                ),
                mock.patch.object(
                    tape_monitor,
                    "_disc_contiguous_physical_window",
                    side_effect=[0, 6],
                ),
                mock.patch.object(
                    tape_monitor, "_run_playback_disc_command", side_effect=fake_command
                ),
            ):
                summary = tape_monitor._prepare_infuse_disc_structure(stream)

            self.assertIs(summary["bdmv"], True)
            self.assertEqual(summary["metadata_files"], 2)
            self.assertEqual(summary["metadata_bytes"], 7)
            self.assertEqual(summary["main_stream"], "main.m2ts")
            self.assertEqual(summary["main_stream_size"], 10)
            self.assertEqual(summary["main_head_bytes"], 3)
            self.assertEqual(summary["main_tail_bytes"], 4)
            self.assertEqual(summary["main_head_iso_offset"], 0)
            self.assertEqual(summary["main_tail_iso_offset"], 6)
            self.assertTrue(any(call[0] == "mount" for call in calls))
            self.assertTrue(any(call[0] == "umount" for call in calls))
            self.assertTrue(
                any(call[0] == "losetup" and "--detach" in call for call in calls)
            )
            self.assertEqual(list(root.iterdir()), [source])


if __name__ == "__main__":
    unittest.main()
