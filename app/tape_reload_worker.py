#!/usr/bin/env python3
"""One explicit LOAD, then read-only readiness checks; never eject or retry LOAD."""
from __future__ import annotations

from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time

import tape_catalog
from tape_eject_worker import atomic_json, now, parse_field, run_command, validate_device

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
STATE_FILE = JOBS_DIR / "tape-reload.json"
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
STAGING_LOCK = Path(os.environ.get("TAPE_MONITOR_STAGING_OPERATION_LOCK", "/run/fnos-tape-staging.lock"))
MAINTENANCE_FLAG = Path(os.environ.get("TAPE_MONITOR_MAINTENANCE_FLAG", "/run/fnos-tape-monitor.maintenance"))
MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_LTFS_MOUNT", "/mnt/tape-ltfs"))
LTFS_SERVICE = os.environ.get("TAPE_MONITOR_LTFS_SERVICE", "fnos-tape-ltfs.service")
READY_TIMEOUT_SECONDS = 300


def reloadable_ready_result(result: dict) -> bool:
    text = str(result.get("output") or "").lower()
    return bool(
        result.get("returncode") == 2 and not result.get("ok")
        and not result.get("timed_out")
        and "initializing command required" in text
        and not any(word in text for word in (
            "medium not present", "no medium", "becoming ready", "manual intervention",
        ))
    )


def require_unmounted() -> None:
    if MOUNT_DIR.is_mount() or MAINTENANCE_FLAG.exists():
        raise RuntimeError("LTFS 已挂载或设备正在维护，不能重新装载")
    result = run_command(["systemctl", "is-active", LTFS_SERVICE], 10)
    if result.get("timed_out") or result["output"].strip() not in {"inactive", "failed"}:
        raise RuntimeError("LTFS 正在运行或切换状态，不能重新装载")


def require_drive(sg_device: str, serial: str) -> None:
    result = run_command(["sg_inq", sg_device], 15)
    if (not result["ok"] or parse_field(result["output"], "Unit serial number") != serial
            or parse_field(result["output"], "Vendor identification") != "IBM"
            or parse_field(result["output"], "Product identification") != "ULTRIUM-HH6"):
        raise RuntimeError("磁带机型号或序列号不匹配，未发送装载命令")


def main(raw_spec_path: str, expected_hash: str) -> int:
    path = Path(raw_spec_path)
    if path.parent.resolve() != JOBS_DIR.resolve() or path.is_symlink():
        raise ValueError("重新装载任务路径无效")
    payload = path.read_bytes()
    if len(payload) > 16384 or hashlib.sha256(payload).hexdigest() != expected_hash:
        raise ValueError("重新装载任务内容已变化")
    spec = json.loads(payload)
    job_id = spec["job_id"]
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id) or path.name != job_id + ".reload.json":
        raise ValueError("重新装载任务标识无效")
    if set(spec) != {"job_id", "unit", "created_at", "drive_serial", "sg_device"}:
        raise ValueError("重新装载任务字段无效")
    if spec["unit"] != f"fnos-tape-reload-{job_id.lower()}.service":
        raise ValueError("重新装载服务标识无效")
    sg_device = validate_device(spec["sg_device"], "sg")
    if not re.fullmatch(r"[A-Za-z0-9._-]{3,64}", spec["drive_serial"]):
        raise ValueError("磁带机序列号无效")
    history = JOBS_DIR / f"{job_id}.reload.state.json"
    state = {**spec, "status": "queued", "phase": "waiting-for-operation-lock", "load_attempted": False}

    def require_owner() -> None:
        current = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        if current.get("job_id") != job_id or current.get("unit") != spec["unit"]:
            raise RuntimeError("重新装载任务已被替换")

    def publish(status: str, phase: str, **extra) -> None:
        require_owner()
        state.update(status=status, phase=phase, updated_at=now(), **extra)
        atomic_json(history, state)
        atomic_json(STATE_FILE, state)

    # Even if the process is mistakenly relaunched, a persisted attempt cannot
    # issue a second LOAD. Check again under the operation lock below.
    require_owner()
    previous = json.loads(history.read_text(encoding="utf-8"))
    if previous.get("load_attempted") or previous.get("status") not in {"queued", "running"}:
        raise RuntimeError("该任务已经执行过；不会重复发送装载命令")
    with ExitStack() as stack:
        leases = []
        try:
            for lock_path in (OPERATION_LOCK, STAGING_LOCK):
                lease = stack.enter_context(tape_catalog.FileLockLease(lock_path, mode=0o660))
                deadline = time.monotonic() + 30
                while True:
                    try:
                        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise RuntimeError("其他磁带或暂存任务占用设备，未发送装载命令")
                        time.sleep(0.2)
                leases.append(lease)

            def live() -> None:
                require_owner()
                for lease in leases:
                    lease.require_live()

            live()
            previous = json.loads(history.read_text(encoding="utf-8"))
            if previous.get("load_attempted") or previous.get("status") not in {"queued", "running"}:
                return 2
            require_unmounted()
            require_drive(sg_device, spec["drive_serial"])
            ready = run_command(["sg_turs", "-v", sg_device], 15)
            if not reloadable_ready_result(ready):
                raise RuntimeError("磁带已取走、已就绪或状态已变化，未发送装载命令")
            live()
            # Persist before issuing the irreversible mechanical attempt.
            publish("running", "loading", load_attempted=True, message="正在重新装载磁带，请稍候")
            loaded = run_command([
                "sg_raw", "--timeout=120", sg_device, "1b", "01", "00", "00", "01", "00",
            ], 130)
            state["commands"] = {"load": loaded}
            if not loaded["ok"]:
                raise RuntimeError("装载命令未成功，未自动重试：" + loaded["output"][-800:])
            deadline = time.monotonic() + READY_TIMEOUT_SECONDS
            while True:
                live()
                ready = run_command(["sg_turs", "-v", sg_device], 15)
                state["commands"]["ready"] = ready
                if ready["ok"]:
                    publish("passed", "completed", completed_at=now(), message="磁带已重新装载并就绪；已知磁带将自动挂载")
                    return 0
                text = ready["output"].lower()
                if "medium not present" in text or "no medium" in text:
                    raise RuntimeError("未检测到磁带，请到设备旁重新插入")
                if time.monotonic() >= deadline:
                    raise RuntimeError("装载等待超时，未重复发送命令；请检查磁带位置和面板状态")
                publish("running", "waiting-ready", message="装载命令已接受，正在等待磁带就绪")
                time.sleep(2)
        except Exception as exc:
            publish("failed", "failed", failed_at=now(), error=str(exc))
            return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
