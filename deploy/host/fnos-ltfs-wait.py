#!/usr/bin/env python3
"""Wait until an LTFS mount is visible in the host mount namespace."""
from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import sys
import time

mountpoint = Path(sys.argv[1] if len(sys.argv) > 1 else "/mnt/tape-ltfs")
timeout = int(sys.argv[2] if len(sys.argv) > 2 else "300")
main_pid = int(sys.argv[3]) if len(sys.argv) > 3 and sys.argv[3].isdigit() else 0
state_file = Path("/var/lib/fnos-tape-ltfs/mount.json")
deadline = time.monotonic() + timeout
last_error = ""
failure_status = "timeout"
while time.monotonic() < deadline:
    if main_pid and not Path(f"/proc/{main_pid}").exists():
        failure_status = "ltfs-process-exited-before-mount"
        break
    try:
        if mountpoint.is_mount():
            stats = os.statvfs(mountpoint)
            data = {
                "status": "mounted",
                "at": dt.datetime.now().astimezone().isoformat(),
                "mountpoint": str(mountpoint),
                "block_size": stats.f_frsize,
                "blocks": stats.f_blocks,
                "blocks_available": stats.f_bavail,
            }
            state_file.parent.mkdir(parents=True, exist_ok=True)
            state_file.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
            print(json.dumps(data, ensure_ascii=False), flush=True)
            raise SystemExit(0)
    except OSError as exc:
        last_error = str(exc)
    time.sleep(1)
data = {
    "status": failure_status,
    "at": dt.datetime.now().astimezone().isoformat(),
    "mountpoint": str(mountpoint),
    "timeout_seconds": timeout,
    "last_error": last_error,
}
state_file.parent.mkdir(parents=True, exist_ok=True)
state_file.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
print(json.dumps(data, ensure_ascii=False), file=sys.stderr, flush=True)
raise SystemExit(1)
