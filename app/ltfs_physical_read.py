#!/usr/bin/env python3
"""Fail-closed LTFS physical-read counter evidence.

IBM/OpenLTFS exposes SCSI LOG SENSE pages as virtual xattrs on the LTFS
mount root.  Log page 1Bh contains an exact host-byte counter and an exact
pre-decompression medium-byte counter.  This module captures that page with
one bounded xattr syscall and validates the before/after deltas produced by an
``O_DIRECT`` payload read.

The counters are global to the tape drive.  Callers must hold the tape
operation lock, capture ``before`` immediately before the payload read, and
capture ``after`` immediately afterwards.  Counter evidence complements, but
does not replace, the payload size/SHA-256 and file-identity checks.
"""

from __future__ import annotations

from dataclasses import dataclass
import ctypes
import errno
import hashlib
import os
import re
import sys
from typing import Callable


LOG_PAGE_CODE = 0x1B
LOG_SUBPAGE_CODE = 0x00
XATTR_NAME = b"user.ltfs.vendor.IBM.logPage.1b.00"
XATTR_BUFFER_BYTES = 64 * 1024
MEGABYTE = 1_000_000
SNAPSHOT_SCHEMA_VERSION = 1
EVIDENCE_SCHEMA_VERSION = 1
EVIDENCE_KEYS = frozenset({
    "schema_version",
    "read_io_mode",
    "counter_source",
    "xattr_name",
    "page_code",
    "subpage_code",
    "expected_size",
    "host_bytes_before",
    "host_bytes_after",
    "host_bytes_delta",
    "medium_bytes_before",
    "medium_bytes_after",
    "medium_bytes_delta",
    "before_page_sha256",
    "after_page_sha256",
})
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

_HOST_MEGABYTES = 0x0002
_HOST_BYTE_ADJUSTMENT = 0x0003
_MEDIUM_MEGABYTES = 0x0004
_MEDIUM_BYTE_ADJUSTMENT = 0x0005
_REQUIRED_PARAMETERS = frozenset({
    _HOST_MEGABYTES,
    _HOST_BYTE_ADJUSTMENT,
    _MEDIUM_MEGABYTES,
    _MEDIUM_BYTE_ADJUSTMENT,
})


class PhysicalReadEvidenceError(RuntimeError):
    """The hardware-counter evidence is unavailable, malformed, or unsafe."""


@dataclass(frozen=True)
class ReadCounterSnapshot:
    """One strictly parsed SCSI log-page 1Bh snapshot."""

    page_code: int
    subpage_code: int
    host_megabytes: int
    host_byte_adjustment: int
    host_bytes: int
    medium_megabytes: int
    medium_byte_adjustment: int
    medium_bytes: int
    page_sha256: str

    def as_dict(self) -> dict:
        return {
            "schema_version": SNAPSHOT_SCHEMA_VERSION,
            "page_code": self.page_code,
            "subpage_code": self.subpage_code,
            "host_megabytes": self.host_megabytes,
            "host_byte_adjustment": self.host_byte_adjustment,
            "host_bytes": self.host_bytes,
            "medium_megabytes": self.medium_megabytes,
            "medium_byte_adjustment": self.medium_byte_adjustment,
            "medium_bytes": self.medium_bytes,
            "page_sha256": self.page_sha256,
        }


def _validate_snapshot(value: object) -> ReadCounterSnapshot:
    if not isinstance(value, ReadCounterSnapshot):
        raise TypeError("counter snapshot must be a ReadCounterSnapshot value")
    integer_fields = (
        "page_code",
        "subpage_code",
        "host_megabytes",
        "host_byte_adjustment",
        "host_bytes",
        "medium_megabytes",
        "medium_byte_adjustment",
        "medium_bytes",
    )
    if any(type(getattr(value, key)) is not int for key in integer_fields):
        raise PhysicalReadEvidenceError("counter snapshot integer field is invalid")
    if value.page_code != LOG_PAGE_CODE or value.subpage_code != LOG_SUBPAGE_CODE:
        raise PhysicalReadEvidenceError("counter snapshot came from an unexpected log page")
    if not 0 <= value.host_megabytes <= 0xFFFFFFFF or not 0 <= value.medium_megabytes <= 0xFFFFFFFF:
        raise PhysicalReadEvidenceError("counter snapshot megabyte field is out of range")
    if not -500_000 <= value.host_byte_adjustment <= 500_000:
        raise PhysicalReadEvidenceError("counter snapshot host adjustment is out of range")
    if not -500_000 <= value.medium_byte_adjustment <= 500_000:
        raise PhysicalReadEvidenceError("counter snapshot medium adjustment is out of range")
    if (
        value.host_bytes != value.host_megabytes * MEGABYTE + value.host_byte_adjustment
        or value.medium_bytes != value.medium_megabytes * MEGABYTE + value.medium_byte_adjustment
        or value.host_bytes < 0
        or value.medium_bytes < 0
    ):
        raise PhysicalReadEvidenceError("counter snapshot reconstructed total is inconsistent")
    if type(value.page_sha256) is not str or not SHA256_RE.fullmatch(value.page_sha256):
        raise PhysicalReadEvidenceError("counter snapshot page digest is invalid")
    return value


def _load_linux_xattr_syscalls():
    if not sys.platform.startswith("linux"):
        return None, None
    libc = ctypes.CDLL(None, use_errno=True)
    getxattr = libc.getxattr
    getxattr.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_void_p, ctypes.c_size_t]
    getxattr.restype = ctypes.c_ssize_t
    fgetxattr = libc.fgetxattr
    fgetxattr.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_void_p, ctypes.c_size_t]
    fgetxattr.restype = ctypes.c_ssize_t
    return getxattr, fgetxattr


_GETXATTR, _FGETXATTR = _load_linux_xattr_syscalls()


def _one_xattr_call(
    mount_root: int | str | bytes | os.PathLike[str] | os.PathLike[bytes],
    *,
    getxattr_syscall: Callable | None = None,
    fgetxattr_syscall: Callable | None = None,
) -> bytes:
    """Read the virtual xattr with exactly one 64 KiB syscall.

    OpenLTFS 2.4.8.4 on the target host rejects Python's normal two-call
    ``os.getxattr`` size-probe pattern for raw log pages.  A single bounded
    libc call works and avoids an unbounded allocation.
    """

    buffer = ctypes.create_string_buffer(XATTR_BUFFER_BYTES)
    ctypes.set_errno(0)
    if type(mount_root) is int:
        if mount_root < 0:
            raise ValueError("LTFS mount-root fd is invalid")
        syscall = fgetxattr_syscall if fgetxattr_syscall is not None else _FGETXATTR
        if syscall is None:
            raise OSError(errno.ENOSYS, "fgetxattr is only supported on Linux")
        size = syscall(mount_root, XATTR_NAME, buffer, XATTR_BUFFER_BYTES)
    else:
        syscall = getxattr_syscall if getxattr_syscall is not None else _GETXATTR
        if syscall is None:
            raise OSError(errno.ENOSYS, "getxattr is only supported on Linux")
        path = os.fsencode(mount_root)
        if not path:
            raise ValueError("LTFS mount-root path is empty")
        size = syscall(path, XATTR_NAME, buffer, XATTR_BUFFER_BYTES)
    if type(size) is not int:
        # ctypes returns int; an injected test double must follow the same API.
        raise PhysicalReadEvidenceError("getxattr returned a non-integer length")
    if size < 0:
        error_number = ctypes.get_errno() or errno.EIO
        raise OSError(error_number, os.strerror(error_number), os.fsdecode(XATTR_NAME))
    if size == 0:
        raise PhysicalReadEvidenceError("LTFS log-page xattr is empty")
    if size > XATTR_BUFFER_BYTES:
        raise PhysicalReadEvidenceError("LTFS log-page xattr exceeded the fixed buffer")
    return bytes(buffer.raw[:size])


def _parse_parameters(raw: bytes) -> dict[int, bytes]:
    parameters: dict[int, bytes] = {}
    offset = 4
    while offset < len(raw):
        if len(raw) - offset < 4:
            raise PhysicalReadEvidenceError("SCSI log-page parameter header is truncated")
        code = int.from_bytes(raw[offset:offset + 2], "big")
        length = raw[offset + 3]
        value_start = offset + 4
        value_end = value_start + length
        if value_end > len(raw):
            raise PhysicalReadEvidenceError("SCSI log-page parameter value is truncated")
        if code in parameters:
            raise PhysicalReadEvidenceError(f"duplicate SCSI log-page parameter 0x{code:04x}")
        parameters[code] = raw[value_start:value_end]
        offset = value_end
    if offset != len(raw):  # defensive; the loop normally makes this unreachable
        raise PhysicalReadEvidenceError("SCSI log-page parameter boundary is invalid")
    return parameters


def parse_log_page_1b(raw: bytes | bytearray | memoryview) -> ReadCounterSnapshot:
    """Strictly parse one complete LP1Bh/subpage-00 response."""

    if not isinstance(raw, (bytes, bytearray, memoryview)):
        raise TypeError("SCSI log page must be bytes-like")
    payload = bytes(raw)
    if not 4 <= len(payload) <= XATTR_BUFFER_BYTES:
        raise PhysicalReadEvidenceError("SCSI log-page length is outside the allowed range")
    if payload[0] != LOG_PAGE_CODE or payload[1] != LOG_SUBPAGE_CODE:
        raise PhysicalReadEvidenceError("unexpected SCSI log page or subpage")
    reported_length = int.from_bytes(payload[2:4], "big")
    if reported_length != len(payload) - 4:
        raise PhysicalReadEvidenceError("SCSI log-page reported length does not match the xattr")

    parameters = _parse_parameters(payload)
    missing = _REQUIRED_PARAMETERS - parameters.keys()
    if missing:
        text = ", ".join(f"0x{code:04x}" for code in sorted(missing))
        raise PhysicalReadEvidenceError(f"SCSI log page lacks required parameters: {text}")
    for code in _REQUIRED_PARAMETERS:
        if len(parameters[code]) != 4:
            raise PhysicalReadEvidenceError(
                f"SCSI log-page parameter 0x{code:04x} has an invalid length"
            )

    host_megabytes = int.from_bytes(parameters[_HOST_MEGABYTES], "big")
    host_adjustment = int.from_bytes(parameters[_HOST_BYTE_ADJUSTMENT], "big", signed=True)
    medium_megabytes = int.from_bytes(parameters[_MEDIUM_MEGABYTES], "big")
    medium_adjustment = int.from_bytes(parameters[_MEDIUM_BYTE_ADJUSTMENT], "big", signed=True)
    # The first value is rounded to the nearest 10^6 bytes; the second is the
    # signed correction to the exact total (IBM LTO SCSI Reference, LP 1Bh).
    for label, adjustment in (
        ("host", host_adjustment),
        ("medium", medium_adjustment),
    ):
        if not -500_000 <= adjustment <= 500_000:
            raise PhysicalReadEvidenceError(f"{label} byte adjustment is outside rounding bounds")
    host_bytes = host_megabytes * MEGABYTE + host_adjustment
    medium_bytes = medium_megabytes * MEGABYTE + medium_adjustment
    if host_bytes < 0 or medium_bytes < 0:
        raise PhysicalReadEvidenceError("SCSI log-page reconstructed counter is negative")

    return ReadCounterSnapshot(
        page_code=LOG_PAGE_CODE,
        subpage_code=LOG_SUBPAGE_CODE,
        host_megabytes=host_megabytes,
        host_byte_adjustment=host_adjustment,
        host_bytes=host_bytes,
        medium_megabytes=medium_megabytes,
        medium_byte_adjustment=medium_adjustment,
        medium_bytes=medium_bytes,
        page_sha256=hashlib.sha256(payload).hexdigest(),
    )


def capture_read_counter_snapshot(
    mount_root: int | str | bytes | os.PathLike[str] | os.PathLike[bytes],
    *,
    getxattr_syscall: Callable | None = None,
    fgetxattr_syscall: Callable | None = None,
) -> ReadCounterSnapshot:
    """Capture and parse LP1Bh from an LTFS mount-root path or open root fd.

    Passing the already-attested mount-root fd is preferred.  The target-file
    fd is neither needed nor accepted.
    """

    raw = _one_xattr_call(
        mount_root,
        getxattr_syscall=getxattr_syscall,
        fgetxattr_syscall=fgetxattr_syscall,
    )
    return parse_log_page_1b(raw)


def make_physical_read_evidence(
    before: ReadCounterSnapshot,
    after: ReadCounterSnapshot,
    expected_size: int,
    *,
    direct_io_confirmed: bool,
) -> dict:
    """Validate pre/post counters and build the strict v3-proof evidence.

    Zero-length payloads are deliberately not authorized: no payload byte can
    be proven to have come from the medium.
    """

    if type(direct_io_confirmed) is not bool or direct_io_confirmed is not True:
        raise PhysicalReadEvidenceError("O_DIRECT was not confirmed on the verification fd")
    if type(expected_size) is not int or expected_size <= 0:
        raise PhysicalReadEvidenceError("physical-read proof requires a non-empty payload")
    before = _validate_snapshot(before)
    after = _validate_snapshot(after)
    if after.host_bytes < before.host_bytes or after.medium_bytes < before.medium_bytes:
        raise PhysicalReadEvidenceError("LTFS read counter reset or regressed during verification")

    host_delta = after.host_bytes - before.host_bytes
    medium_delta = after.medium_bytes - before.medium_bytes
    if host_delta != expected_size:
        raise PhysicalReadEvidenceError(
            f"host read-byte delta {host_delta} does not equal expected payload size {expected_size}"
        )
    if medium_delta <= 0:
        raise PhysicalReadEvidenceError("medium read-byte counter did not advance")

    evidence = {
        "schema_version": EVIDENCE_SCHEMA_VERSION,
        "read_io_mode": "o_direct",
        "counter_source": "scsi-log-sense-via-ltfs-xattr",
        "xattr_name": os.fsdecode(XATTR_NAME),
        "page_code": LOG_PAGE_CODE,
        "subpage_code": LOG_SUBPAGE_CODE,
        "expected_size": expected_size,
        "host_bytes_before": before.host_bytes,
        "host_bytes_after": after.host_bytes,
        "host_bytes_delta": host_delta,
        "medium_bytes_before": before.medium_bytes,
        "medium_bytes_after": after.medium_bytes,
        "medium_bytes_delta": medium_delta,
        "before_page_sha256": before.page_sha256,
        "after_page_sha256": after.page_sha256,
    }
    return validate_physical_read_evidence(evidence, expected_size=expected_size)


def validate_physical_read_evidence(value: object, *, expected_size: int) -> dict:
    """Strictly validate a serialized evidence object at a proof boundary."""

    if type(expected_size) is not int or expected_size <= 0:
        raise PhysicalReadEvidenceError("physical-read proof requires a non-empty payload")
    if type(value) is not dict or set(value) != EVIDENCE_KEYS:
        raise PhysicalReadEvidenceError("physical-read evidence schema is invalid")
    if (
        type(value.get("schema_version")) is not int
        or value["schema_version"] != EVIDENCE_SCHEMA_VERSION
        or value.get("read_io_mode") != "o_direct"
        or value.get("counter_source") != "scsi-log-sense-via-ltfs-xattr"
        or value.get("xattr_name") != os.fsdecode(XATTR_NAME)
        or type(value.get("page_code")) is not int
        or value["page_code"] != LOG_PAGE_CODE
        or type(value.get("subpage_code")) is not int
        or value["subpage_code"] != LOG_SUBPAGE_CODE
        or type(value.get("expected_size")) is not int
        or value["expected_size"] != expected_size
    ):
        raise PhysicalReadEvidenceError("physical-read evidence identity is invalid")
    integer_fields = (
        "host_bytes_before",
        "host_bytes_after",
        "host_bytes_delta",
        "medium_bytes_before",
        "medium_bytes_after",
        "medium_bytes_delta",
    )
    if any(type(value.get(key)) is not int or value[key] < 0 for key in integer_fields):
        raise PhysicalReadEvidenceError("physical-read evidence counters are invalid")
    if any(
        type(value.get(key)) is not str or not SHA256_RE.fullmatch(value[key])
        for key in ("before_page_sha256", "after_page_sha256")
    ):
        raise PhysicalReadEvidenceError("physical-read evidence page digest is invalid")
    if (
        value["host_bytes_after"] < value["host_bytes_before"]
        or value["medium_bytes_after"] < value["medium_bytes_before"]
    ):
        raise PhysicalReadEvidenceError("physical-read evidence counter reset is invalid")
    if value["host_bytes_delta"] != value["host_bytes_after"] - value["host_bytes_before"]:
        raise PhysicalReadEvidenceError("physical-read host delta is inconsistent")
    if value["medium_bytes_delta"] != value["medium_bytes_after"] - value["medium_bytes_before"]:
        raise PhysicalReadEvidenceError("physical-read medium delta is inconsistent")
    if value["host_bytes_delta"] != expected_size:
        raise PhysicalReadEvidenceError("physical-read host delta does not equal payload size")
    if value["medium_bytes_delta"] <= 0:
        raise PhysicalReadEvidenceError("physical-read medium delta is not positive")
    return dict(value)


__all__ = [
    "EVIDENCE_KEYS",
    "LOG_PAGE_CODE",
    "LOG_SUBPAGE_CODE",
    "PhysicalReadEvidenceError",
    "ReadCounterSnapshot",
    "XATTR_BUFFER_BYTES",
    "XATTR_NAME",
    "capture_read_counter_snapshot",
    "make_physical_read_evidence",
    "parse_log_page_1b",
    "validate_physical_read_evidence",
]
