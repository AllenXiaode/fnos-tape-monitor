#!/usr/bin/python3
"""Recheck identity immediately before mounting the explicitly selected drive."""
import os
import re
import subprocess
import sys

sys.path.insert(0, "/srv/tape/app")
from tape_devices import configured_devices, read_only_mode

devices = configured_devices()
if devices is None:
    raise SystemExit("Explicit tape device configuration is required")
expected = os.environ["TAPE_MONITOR_EXPECTED_DRIVE_SERIAL"]
result = subprocess.run(["sg_inq", "--page=0x80", devices[2]], capture_output=True,
                        text=True, timeout=15, check=True)
serial = re.search(r"Unit serial number:\s*(\S+)", result.stdout)
if not serial or serial.group(1) != expected:
    raise SystemExit("Drive serial mismatch; refusing LTFS mount")
args = ["/usr/local/bin/ltfs", "/mnt/tape-ltfs", "-f", "-o", "devname=" + devices[2],
        "-o", "work_directory=/var/lib/fnos-tape-ltfs/work", "-o", "sync_type=close",
        "-o", "umask=022", "-o", "uid=0", "-o", "gid=0"]
if read_only_mode():
    volume = subprocess.run(["sg_logs", "-p", "0x17", devices[2]], capture_output=True,
                            text=True, timeout=15, check=True)
    if not re.search(r"^\s*Write protect:\s*1\s*$", volume.stdout, re.M):
        raise SystemExit("只读模式要求磁带物理写保护：请安全退带，拨到锁定位置后重新插入")
    # FUSE ro alone does not prevent pre-mount index recovery in upstream LTFS.
    # The bundled patch only skips IP repair after a validated newer DP index,
    # with physical write protection and coherent MAM; all other checks remain.
    os.environ["TAPE_MONITOR_LTFS_PROTECTED_READ"] = "1"
    args += ["-o", "ro", "-o", "noatime"]
else:
    os.environ.pop("TAPE_MONITOR_LTFS_PROTECTED_READ", None)
os.execv(args[0], args)
