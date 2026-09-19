"""Explicit per-instance Linux tape nodes; never fall back when partly configured."""
from __future__ import annotations

import os
import re
from collections.abc import Mapping


READ_ONLY_REASON = "当前实例为只读磁带机，禁止写入、格式化和移除磁带内容"


def read_only_mode(env: Mapping[str, str] | None = None) -> bool:
    env = os.environ if env is None else env
    value = env.get("TAPE_MONITOR_READ_ONLY", "0").strip().lower()
    if value not in {"0", "1", "false", "true", "no", "yes", "off", "on"}:
        raise ValueError("TAPE_MONITOR_READ_ONLY must be 0 or 1")
    return value in {"1", "true", "yes", "on"}


def require_write_mode() -> None:
    if read_only_mode():
        raise RuntimeError(READ_ONLY_REASON)


def configured_devices(env: Mapping[str, str] | None = None) -> tuple[str, str, str] | None:
    env = os.environ if env is None else env
    names = ("TAPE_MONITOR_ST_DEVICE", "TAPE_MONITOR_NST_DEVICE", "TAPE_MONITOR_SG_DEVICE")
    values = tuple(env.get(name, "").strip() for name in names)
    if not any(values):
        return None  # Preserve the legacy native deployment.
    if not all(values):
        raise ValueError("ST_DEVICE, NST_DEVICE and SG_DEVICE must all be configured")
    for value, pattern in zip(values, (r"/dev/st\d+", r"/dev/nst\d+", r"/dev/sg\d+")):
        if not re.fullmatch(pattern, value):
            raise ValueError(f"Invalid tape device path: {value!r}")
    if values[0].removeprefix("/dev/st") != values[1].removeprefix("/dev/nst"):
        raise ValueError("ST_DEVICE and NST_DEVICE must refer to the same drive")
    return values
