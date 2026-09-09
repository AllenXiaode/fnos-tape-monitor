#!/usr/bin/env python3
"""Focused tests for the one-way LAN remux to GPU compatibility fallback."""

from __future__ import annotations

from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import threading
import unittest
from unittest import mock

import tape_monitor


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


class ForceGpuFrontendContractTests(unittest.TestCase):
    def test_frontend_falls_back_for_hls_or_native_codec_rejection_once(self) -> None:
        script = Path(__file__).with_name("play.js").read_text(encoding="utf-8")
        self.assertIn("hlsFatalCodecUnsupported(data)", script)
        self.assertIn("if (!data?.fatal) return;", script)
        self.assertIn("lanRemuxGpuFallbackSessions.has(fallbackKey)", script)
        self.assertIn("force_gpu: true", script)
        self.assertIn("forceGpu: data.force_gpu === true", script)
        self.assertIn("activeLanRemuxPlaybackIsUnsupported(error, player)", script)
        self.assertIn(
            "await fallbackLanRemuxToGpu(error, {nativeUnsupported: true})",
            script,
        )
        native_error_handler = script.index(
            "$('player').addEventListener('error', event => {"
        )
        hls_early_return = script.index("if (hlsController) return;", native_error_handler)
        native_fallback = script.index(
            "fallbackLanRemuxToGpu(player.error, {nativeUnsupported: true})",
            native_error_handler,
        )
        self.assertLess(native_fallback, hls_early_return)
        self.assertIn("event.stopImmediatePropagation();", script[native_error_handler:])
        self.assertIn("}, {capture: true});", script[native_error_handler:])
        fallback_start = script.index("async function fallbackLanRemuxToGpu")
        fallback_end = script.index("\nfunction escapeArtplayerText", fallback_start)
        fallback_body = script[fallback_start:fallback_end]
        self.assertIn("destroyMediaSource();", fallback_body)
        self.assertIn("lanRemuxGpuFallbackSessions.delete(fallbackKey)", fallback_body)
        self.assertLess(
            fallback_body.index(
                "if (lanRemuxGpuFallbackPromise) return lanRemuxGpuFallbackPromise;"
            ),
            fallback_body.index("const session = currentTranscode;"),
        )
        self.assertIn("保留源影片缓存并切换飞牛 GPU 兼容播放", script)
        self.assertIn("tapePlayer.off('video:error')", script)

        attach_start = script.index("async function attachTranscodePlayback(")
        attach_end = script.index("\nfunction showTranscodeSession", attach_start)
        attach_body = script[attach_start:attach_end]
        self.assertIn("const attachWasLanRemux = isLanRemux(transcode);", attach_body)
        self.assertIn("await joinFallbackForThisAttach()", attach_body)
        self.assertIn("lanRemuxGpuFallbackSessions.has(attachSessionId)", attach_body)

        # Start the manifest before attaching a preload=none media element, then
        # explicitly activate it. MEDIA_ATTACHED + MANIFEST_PARSED are enough
        # to call play(); FRAG_BUFFERED is useful progress but not a gate.
        create_attempt = attach_body.index("const attempt = {")
        media_event = attach_body.index(
            "window.Hls.Events.MEDIA_ATTACHED", create_attempt
        )
        manifest_event = attach_body.index(
            "window.Hls.Events.MANIFEST_PARSED", create_attempt
        )
        load_source = attach_body.index(
            "controller.loadSource(playlist)", create_attempt
        )
        attach_media = attach_body.index(
            "controller.attachMedia(player)", create_attempt
        )
        player_load = attach_body.index("player.load()", attach_media)
        await_ready = attach_body.index("await attempt.promise", player_load)
        player_play = attach_body.index("await player.play()", await_ready)
        self.assertLess(media_event, load_source)
        self.assertLess(manifest_event, load_source)
        self.assertLess(load_source, attach_media)
        self.assertLess(attach_media, player_load)
        self.assertLess(player_load, await_ready)
        self.assertLess(await_ready, player_play)
        self.assertIn("window.Hls.Events.FRAG_BUFFERED", attach_body)
        self.assertNotIn("firstFragmentBuffered", attach_body)
        self.assertIn("hlsAttachAttempt.playlist === playlist", attach_body)
        self.assertIn("cancelHlsAttachAttempt();", script)

        error_handler_end = script.index("}, {capture: true});", native_error_handler)
        error_handler = script[native_error_handler:error_handler_end]
        in_flight = error_handler.index("if (lanRemuxGpuFallbackPromise)")
        active_check = error_handler.index("activeLanRemuxPlaybackIsUnsupported")
        hls_check = error_handler.index("if (hlsController) return")
        self.assertLess(in_flight, active_check)
        self.assertLess(in_flight, hls_check)


if __name__ == "__main__":
    unittest.main()
