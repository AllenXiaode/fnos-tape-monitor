#!/usr/bin/env python3
"""Resolve the expected tape drive by serial, then exec LTFS in foreground."""
from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import re
import subprocess
import sys

LTFS = "/usr/local/bin/ltfs"
EXPECTED_DRIVE_SERIAL = "REPLACE_WITH_DRIVE_SERIAL"
MOUNTPOINT = "/mnt/tape-ltfs"
WORK_DIRECTORY = "/var/lib/fnos-tape-ltfs/work"
STATE_FILE = Path("/var/lib/fnos-tape-ltfs/device.json")


def fail(message: str, output: str = "") -> None:
    data = {
        "status": "failed",
        "at": dt.datetime.now().astimezone().isoformat(),
        "error": message,
        "device_list_output": output[-12000:],
    }
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    print(message, file=sys.stderr, flush=True)
    if output:
        print(output, file=sys.stderr, flush=True)
    raise SystemExit(1)


Path(MOUNTPOINT).mkdir(parents=True, exist_ok=True)
Path(WORK_DIRECTORY).mkdir(parents=True, exist_ok=True)
proc = subprocess.run(
    [LTFS, "-o", "device_list"],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    text=True,
    errors="replace",
    timeout=30,
    check=False,
)
# OpenLTFS 2.4.8.4 intentionally returns 1 after printing the device list.
if proc.returncode not in {0, 1}:
    fail(f"LTFS device enumeration returned {proc.returncode}", proc.stdout)
pattern = re.compile(r"Device Name\s*=\s*(/dev/sg\d+).*?Serial Number\s*=\s*([^,\s]+)")
matches = pattern.findall(proc.stdout)
selected = [device for device, serial in matches if serial == EXPECTED_DRIVE_SERIAL]
if len(selected) != 1:
    fail(f"Expected exactly one drive serial {EXPECTED_DRIVE_SERIAL}, found {matches}", proc.stdout)
device = selected[0]
state = {
    "status": "starting",
    "at": dt.datetime.now().astimezone().isoformat(),
    "drive_serial": EXPECTED_DRIVE_SERIAL,
    "device": device,
    "mountpoint": MOUNTPOINT,
    "work_directory": WORK_DIRECTORY,
    "device_list_returncode": proc.returncode,
}
STATE_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n")
args = [
    LTFS,
    MOUNTPOINT,
    "-f",
    "-o", f"devname={device}",
    "-o", f"work_directory={WORK_DIRECTORY}",
    "-o", "sync_type=close",
    "-o", "umask=022",
    "-o", "uid=0",
    "-o", "gid=0",
]
print("Executing:", " ".join(args), flush=True)
os.execv(LTFS, args)
