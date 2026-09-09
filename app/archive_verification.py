#!/usr/bin/env python3
"""Pure post-write verification helpers for LTFS archive jobs.

Quick verification checks committed LTFS metadata only. Full verification performs
an end-to-end sequential readback and SHA-256 comparison.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import stat
from typing import Callable

CHUNK = 4 * 1024 * 1024
VALID_VERIFICATION_MODES = frozenset({"quick", "full"})


def normalize_verification_mode(value: object, *, default: str = "quick") -> str:
    """Return a validated mode without silently accepting unknown values."""
    mode = default if value is None else value
    if not isinstance(mode, str) or mode not in VALID_VERIFICATION_MODES:
        raise ValueError("invalid verification mode; expected 'quick' or 'full'")
    return mode


def sha256_file(path: Path, progress: Callable[[int], None] | None = None) -> tuple[str, int]:
    digest = hashlib.sha256()
    total = 0
    with path.open("rb", buffering=0) as stream:
        try:
            os.posix_fadvise(stream.fileno(), 0, 0, os.POSIX_FADV_SEQUENTIAL)
        except (AttributeError, OSError):
            pass
        while True:
            chunk = stream.read(CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            total += len(chunk)
            if progress is not None:
                progress(total)
    return digest.hexdigest(), total


def verify_written_file(
    destination: Path,
    expected_size: int,
    expected_hash: str,
    mode: object,
    *,
    progress: Callable[[int], None] | None = None,
) -> dict:
    """Verify one closed LTFS destination according to the requested mode.

    ``quick`` proves only that the committed directory entry is a regular file of
    the expected size. It deliberately does not claim end-to-end media integrity.
    ``full`` additionally reads every logical byte and compares SHA-256.
    """
    verification_mode = normalize_verification_mode(mode)
    info = destination.stat()
    if not stat.S_ISREG(info.st_mode):
        raise RuntimeError(f"destination is not a regular file: {destination.name}")
    if info.st_size != expected_size:
        raise RuntimeError(
            f"LTFS size mismatch: {destination.name}: expected {expected_size}, got {info.st_size}"
        )

    result = {
        "verification_mode": verification_mode,
        "quick_verified": True,
        "full_readback_verified": False,
        "verified": False,
        "readback_sha256": None,
        "stat_size": info.st_size,
        "stat_mtime_ns": info.st_mtime_ns,
    }
    if verification_mode == "quick":
        return result

    read_hash, read_size = sha256_file(destination, progress=progress)
    if read_size != expected_size or read_hash != expected_hash:
        raise RuntimeError(f"LTFS readback verification mismatch: {destination.name}")
    result.update({
        "full_readback_verified": True,
        "verified": True,
        "readback_sha256": read_hash,
    })
    return result
