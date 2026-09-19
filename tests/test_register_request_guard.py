#!/usr/bin/env python3
from __future__ import annotations

from support import APP_DIR, WEB_DIR, VENDOR_DIR

import contextlib
import unittest
from unittest import mock
import time

import tape_monitor


class _Connection:
    def __init__(self, address: str = "127.0.0.1") -> None:
        self.address = address

    def getsockname(self) -> tuple[str, int]:
        return self.address, 19092


def _handler(
    *,
    host: str,
    origin: str | None,
    client: str = "127.0.0.1",
    local: str = "127.0.0.1",
) -> tape_monitor.Handler:
    handler = object.__new__(tape_monitor.Handler)
    handler.headers = {"Host": host}
    if origin is not None:
        handler.headers["Origin"] = origin
    handler.client_address = (client, 54321)
    handler.connection = _Connection(local)
    return handler


class RegisterRequestGuardTests(unittest.TestCase):
    def setUp(self) -> None:
        tape_monitor.REGISTER_RATE_ATTEMPTS.clear()
        self.trusted = frozenset({("https", "tape.example.com", 443)})

    def guard(self, handler: tape_monitor.Handler):
        with mock.patch.object(tape_monitor, "TRUSTED_REGISTER_ORIGINS", self.trusted):
            return handler.register_request_guard()

    def cleanup_proxy(self, handler: tape_monitor.Handler) -> bool:
        with mock.patch.object(tape_monitor, "TRUSTED_REGISTER_ORIGINS", self.trusted):
            return handler.trusted_cleanup_proxy_request()

    def test_exact_https_origin_via_loopback_proxy_is_allowed(self) -> None:
        result = self.guard(
            _handler(host="tape.example.com", origin="https://tape.example.com")
        )
        self.assertIsNone(result)

    def test_explicit_default_https_port_is_allowed(self) -> None:
        result = self.guard(
            _handler(
                host="tape.example.com:443",
                origin="https://tape.example.com:443",
            )
        )
        self.assertIsNone(result)

    def test_public_host_is_rejected_when_no_origin_is_configured(self) -> None:
        handler = _handler(
            host="tape.example.com", origin="https://tape.example.com"
        )
        with mock.patch.object(tape_monitor, "TRUSTED_REGISTER_ORIGINS", frozenset()):
            result = handler.register_request_guard()
        self.assertEqual(result, (421, "登记请求 Host 不受信任"))

    def test_public_host_without_origin_is_rejected(self) -> None:
        result = self.guard(_handler(host="tape.example.com", origin=None))
        self.assertEqual(result, (421, "登记请求 Host 不受信任"))

    def test_public_origin_from_non_loopback_peer_is_rejected(self) -> None:
        result = self.guard(
            _handler(
                host="tape.example.com",
                origin="https://tape.example.com",
                client="192.168.1.50",
                local="192.168.1.10",
            )
        )
        self.assertEqual(result, (421, "登记请求 Host 不受信任"))

    def test_wrong_scheme_is_rejected(self) -> None:
        result = self.guard(
            _handler(host="tape.example.com", origin="http://tape.example.com")
        )
        self.assertEqual(result, (421, "登记请求 Host 不受信任"))

    def test_wrong_port_is_rejected(self) -> None:
        result = self.guard(
            _handler(
                host="tape.example.com:8443",
                origin="https://tape.example.com:8443",
            )
        )
        self.assertEqual(result, (421, "登记请求 Host 不受信任"))

    def test_lookalike_host_is_rejected(self) -> None:
        result = self.guard(
            _handler(
                host="tape.example.com.evil",
                origin="https://tape.example.com.evil",
            )
        )
        self.assertEqual(result, (421, "登记请求 Host 不受信任"))

    def test_cross_origin_request_is_rejected(self) -> None:
        result = self.guard(
            _handler(host="tape.example.com", origin="https://evil.example")
        )
        self.assertEqual(result, (403, "登记请求 Origin 不受信任"))

    def test_forwarded_headers_do_not_bypass_the_guard(self) -> None:
        handler = _handler(host="evil.example", origin="https://evil.example")
        handler.headers.update(
            {
                "X-Forwarded-Host": "tape.example.com",
                "X-Forwarded-Proto": "https",
                "X-Forwarded-For": "127.0.0.1",
            }
        )
        result = self.guard(handler)
        self.assertEqual(result, (421, "登记请求 Host 不受信任"))

    def test_host_userinfo_is_rejected(self) -> None:
        result = self.guard(
            _handler(
                host="attacker@tape.example.com",
                origin="https://tape.example.com",
            )
        )
        self.assertEqual(result, (421, "登记请求 Host 不受信任"))

    def test_existing_local_request_behavior_is_preserved(self) -> None:
        result = self.guard(
            _handler(
                host="192.168.1.10:19092",
                origin="http://192.168.1.10:19092",
                client="192.168.1.199",
                local="192.168.1.10",
            )
        )
        self.assertIsNone(result)

    def test_cleanup_proxy_accepts_exact_same_origin_loopback_request(self) -> None:
        handler = _handler(
            host="tape.example.com", origin="https://tape.example.com"
        )
        handler.headers["Sec-Fetch-Site"] = "same-origin"
        self.assertTrue(self.cleanup_proxy(handler))

    def test_cleanup_proxy_rejects_missing_origin(self) -> None:
        self.assertFalse(
            self.cleanup_proxy(_handler(host="tape.example.com", origin=None))
        )

    def test_cleanup_proxy_rejects_cross_site_fetch_metadata(self) -> None:
        handler = _handler(
            host="tape.example.com", origin="https://tape.example.com"
        )
        handler.headers["Sec-Fetch-Site"] = "cross-site"
        self.assertFalse(self.cleanup_proxy(handler))

    def test_cleanup_proxy_rejects_non_loopback_peer(self) -> None:
        self.assertFalse(
            self.cleanup_proxy(
                _handler(
                    host="tape.example.com",
                    origin="https://tape.example.com",
                    client="192.168.1.50",
                    local="192.168.1.10",
                )
            )
        )


class TrustedOriginParsingTests(unittest.TestCase):
    def test_parses_and_normalizes_exact_origins(self) -> None:
        result = tape_monitor._parse_trusted_register_origins(
            "HTTPS://tape.example.com, http://example.test:8080"
        )
        self.assertEqual(
            result,
            frozenset(
                {
                    ("https", "tape.example.com", 443),
                    ("http", "example.test", 8080),
                }
            ),
        )

    def test_rejects_origin_with_path(self) -> None:
        with self.assertRaises(ValueError):
            tape_monitor._parse_trusted_register_origins(
                "https://tape.example.com/not-an-origin"
            )


class CleanupProxySessionFallbackTests(unittest.TestCase):
    def setUp(self) -> None:
        tape_monitor.STAGING_CLEANUP_PREFLIGHTS.clear()

    def _record(self, token: str, *, allow_fallback: bool) -> None:
        tape_monitor.STAGING_CLEANUP_PREFLIGHTS[token] = {
            "session_id": "server-session",
            "allow_trusted_proxy_without_cookie": allow_fallback,
            "expires": time.monotonic() + 30,
        }

    def test_exact_trusted_proxy_can_continue_when_proxy_drops_cookie(self) -> None:
        token = "trusted-token"
        self._record(token, allow_fallback=True)
        with (
            mock.patch.object(
                tape_monitor, "tape_start_lock", return_value=contextlib.nullcontext()
            ),
            mock.patch.object(
                tape_monitor,
                "_ensure_no_conflicting_tape_job",
                side_effect=RuntimeError("accepted-session-fallback"),
            ),
            self.assertRaisesRegex(RuntimeError, "accepted-session-fallback"),
        ):
            tape_monitor.start_staging_cleanup_job(
                {
                    "confirm": True,
                    "preflight_token": token,
                    "confirmation": "确认删除",
                },
                None,
                trusted_proxy_without_cookie=True,
            )

    def test_sessionless_request_cannot_use_fallback_without_preflight_flag(self) -> None:
        token = "untrusted-token"
        self._record(token, allow_fallback=False)
        with (
            mock.patch.object(
                tape_monitor, "tape_start_lock", return_value=contextlib.nullcontext()
            ),
            self.assertRaisesRegex(ValueError, "当前客户端不匹配"),
        ):
            tape_monitor.start_staging_cleanup_job(
                {
                    "confirm": True,
                    "preflight_token": token,
                    "confirmation": "确认删除",
                },
                None,
                trusted_proxy_without_cookie=True,
            )


if __name__ == "__main__":
    unittest.main()

class DockerDirectOriginTests(unittest.TestCase):
    def test_exact_configured_origin_allows_nat_but_not_spoofed_hosts(self):
        tape_monitor.REGISTER_RATE_ATTEMPTS.clear()
        origin='http://192.168.1.10:19096'
        import ipaddress
        with mock.patch.object(tape_monitor,'DIRECT_REGISTER_ORIGINS',frozenset({('http','192.168.1.10',19096)})),mock.patch.object(tape_monitor,'ALLOWED_NETWORKS',(ipaddress.ip_network('192.168.1.0/24'),)):
            def guard(host,source=origin,client='192.168.1.50'):
                return _handler(host=host,origin=source,client=client,local='172.28.0.2').register_request_guard()
            self.assertIsNone(guard('192.168.1.10:19096'))
            self.assertIsNotNone(guard('192.168.1.10:19096','http://evil.example'))
            self.assertIsNotNone(guard('192.168.1.10:19096',client='203.0.113.4'))
            self.assertIsNotNone(guard('evil.example','http://evil.example'))
            self.assertIsNotNone(guard('192.168.1.10:19096',None))
