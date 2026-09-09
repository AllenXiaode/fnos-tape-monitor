#!/usr/bin/env python3
"""One-shot, capability-free LTFS Archive root initializer."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sys

import archive_root


MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_MOUNT_DIR", "/mnt/tape-ltfs"))


def require_confinement(status_path: Path = Path("/proc/self/status")) -> None:
    required = {"CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb", "NoNewPrivs"}
    fields: dict[str, str] = {}
    with status_path.open("r", encoding="utf-8") as stream:
        for line in stream:
            key, separator, value = line.partition(":")
            if separator and key in required:
                parts = value.strip().split()
                fields[key] = parts[0] if parts else ""
    for key in ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb"):
        if not re.fullmatch(r"0+", fields.get(key, "")):
            raise RuntimeError("Archive 根目录 helper 未清空 Linux capabilities")
    if fields.get("NoNewPrivs") != "1":
        raise RuntimeError("Archive 根目录 helper 缺少 no-new-privileges")


def main() -> int:
    try:
        require_confinement()
        result = archive_root.ensure_archive_root(MOUNT_DIR)
    except Exception as exc:
        print(f"LTFS Archive 根目录初始化失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
