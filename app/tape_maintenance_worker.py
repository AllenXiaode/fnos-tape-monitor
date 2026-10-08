#!/usr/bin/env python3
"""Run one serialized physical tape exercise operation.

The IBM LTO SCSI ``retension`` bit is not a reliable proof of transport
motion on the target drive.  LTFS partitions use different wraps but share the
same longitudinal BOT and EOT, so one complete partition travel moves the
whole reel along its length without reading the other partition block by block.
This worker checks both partition boundaries, chooses the larger partition
(normally the data partition), and records the selected leg: partition select
-> BOT -> EOD -> BOT.
"""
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
import tape_maintenance
from tape_eject_worker import atomic_json, now, parse_field, run_command, validate_device


APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
STATE_FILE = Path(os.environ.get("TAPE_MONITOR_MAINTENANCE_STATE", str(JOBS_DIR / "tape-maintenance.json")))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
STAGING_LOCK = Path(os.environ.get("TAPE_MONITOR_STAGING_OPERATION_LOCK", "/run/fnos-tape-staging.lock"))
MAINTENANCE_FLAG = Path(os.environ.get("TAPE_MONITOR_MAINTENANCE_FLAG", "/run/fnos-tape-monitor.maintenance"))
MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_LTFS_MOUNT", "/mnt/tape-ltfs"))
LTFS_SERVICE = os.environ.get("TAPE_MONITOR_LTFS_SERVICE", "fnos-tape-ltfs.service")
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
RETENSION_TIMEOUT_SECONDS = max(
    600,
    int(os.environ.get("TAPE_MONITOR_RETENSION_TIMEOUT_SECONDS", str(48 * 60 * 60))),
)
PARTITION_COUNT = 2


def _status_partition(output: str) -> int | None:
    """Extract the Linux st partition number from ``mt status`` output."""
    match = re.search(r"\bpartition(?:\s+number)?\s*[=:]\s*(\d+)\b", output, re.I)
    return int(match.group(1)) if match else None


def _status_position(output: str) -> tuple[int | None, int | None]:
    """Return file/block counters when the st driver reports them."""
    match = re.search(
        r"\bFile\s+number\s*=\s*(-?\d+)\s*,\s*block\s+number\s*=\s*(-?\d+)",
        output,
        re.I,
    )
    if not match:
        return None, None
    return int(match.group(1)), int(match.group(2))


def _at_bot(output: str) -> bool:
    file_number, block_number = _status_position(output)
    return bool(
        re.search(r"\b(?:BOT|BOP)\b", output, re.I)
        or (file_number == 0 and block_number == 0)
    )


def _at_eod(output: str, before: str) -> bool:
    """Require explicit EOD/EOT or a forward position change.

    Some st versions omit an EOD token but retain file/block counters.  A
    changed, non-zero position is still useful evidence; an unchanged or
    unavailable position is treated as failure so the task cannot claim a
    full travel on a driver that did not report it.
    """
    if re.search(r"\b(?:EOD|EOM|EOT)\b", output, re.I):
        return True
    before_file, before_block = _status_position(before)
    after_file, after_block = _status_position(output)
    if after_file is None or after_block is None:
        return False
    if after_file < 0 or after_block < 0:
        return False
    if before_file is None or before_block is None:
        return after_file > 0 or after_block > 0
    return (after_file, after_block) != (before_file, before_block) and (
        after_file > 0 or after_block > 0
    )


def _partition_count(output: str) -> int | None:
    match = re.search(r"Number of partitions available\s*:\s*(\d+)", output, re.I)
    return int(match.group(1)) if match else None


def _partition_capacity_mib(output: str) -> int | None:
    """Extract the current partition's MAM capacity when the drive reports it."""
    match = re.search(
        r"Maximum capacity in partition\s*\[MiB\]\s*:\s*(\d+)",
        output,
        re.I,
    )
    return int(match.group(1)) if match else None


def _validated_job_id(value: object) -> str:
    job_id = str(value or "")
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{8}", job_id):
        raise ValueError("回带任务标识无效")
    return job_id


def _require_owner(state_file: Path, job_id: str, unit: str) -> None:
    current = json.loads(state_file.read_text(encoding="utf-8"))
    if current.get("job_id") != job_id or current.get("unit") != unit:
        raise RuntimeError("回带任务已被替换")


def main(raw_spec_path: str, expected_sha256: str) -> int:
    raw_path = Path(raw_spec_path)
    if raw_path.is_symlink():
        raise ValueError("回带任务路径不可信")
    spec_path = raw_path.resolve()
    jobs_root = JOBS_DIR.resolve()
    if spec_path.parent != jobs_root or not spec_path.name.endswith(".maintenance.json"):
        raise ValueError("回带任务路径无效")
    payload = spec_path.read_bytes()
    if len(payload) > 64 * 1024 or hashlib.sha256(payload).hexdigest() != expected_sha256:
        raise ValueError("回带任务 spec 已变化")
    spec = json.loads(payload)
    required = {"job_id", "unit", "created_at", "drive_serial", "nst_device", "sg_device", "media_serial", "state_file"}
    if not isinstance(spec, dict) or set(spec) != required:
        raise ValueError("回带任务字段无效")
    job_id = _validated_job_id(spec["job_id"])
    if spec["unit"] != f"fnos-tape-maintenance-{job_id.lower()}.service":
        raise ValueError("回带任务服务标识无效")
    if not re.fullmatch(r"[A-Za-z0-9._-]{3,64}", str(spec["drive_serial"])):
        raise ValueError("磁带机序列号无效")
    media_serial = tape_catalog.safe_media_serial(str(spec["media_serial"]))
    nst_device = validate_device(str(spec["nst_device"]), "nst")
    sg_device = validate_device(str(spec["sg_device"]), "sg")
    state_file = Path(str(spec["state_file"])).resolve()
    if state_file.parent != jobs_root or state_file.name != "tape-maintenance.json" or Path(str(spec["state_file"])).is_symlink():
        raise ValueError("回带状态路径无效")
    history = jobs_root / f"{job_id}.maintenance.state.json"
    if not history.exists():
        atomic_json(history, {**spec, "status": "queued", "phase": "queued"})
    state = {
        **spec,
        "status": "queued",
        "phase": "waiting-for-operation-lock",
        "created_at": str(spec["created_at"]),
        "updated_at": now(),
        "media_serial": media_serial,
        "commands": {},
    }
    started_at = now()

    def publish(status: str, phase: str, **extra: object) -> None:
        _require_owner(state_file, job_id, str(spec["unit"]))
        state.update({"status": status, "phase": phase, "updated_at": now(), **extra})
        atomic_json(history, state)
        atomic_json(state_file, state)

    def record(name: str, args: list[str], timeout: int) -> dict:
        result = run_command(args, timeout)
        state.setdefault("commands", {})[name] = result
        return result

    _require_owner(state_file, job_id, str(spec["unit"]))
    previous = json.loads(history.read_text(encoding="utf-8"))
    if previous.get("status") not in {"queued", "running"} or previous.get("travel_attempted") or previous.get("retension_attempted"):
        raise RuntimeError("该回带任务已经执行过；不会重复运行物理回带")

    with ExitStack() as stack:
        leases = []
        created_flag = False
        travel_started = False
        returned_to_bot = False
        position_status: dict[str, dict] = {}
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
                            raise RuntimeError("其他磁带或暂存任务占用设备，未执行回带")
                        time.sleep(0.2)
                leases.append(lease)

            for lease in leases:
                lease.require_live()
            if MOUNT_DIR.is_mount():
                raise RuntimeError("LTFS 仍已挂载，请先从 Web 卸载后再回带")
            service = record("ltfs_service", ["systemctl", "is-active", LTFS_SERVICE], 10)
            if service.get("timed_out") or service.get("output", "").strip() not in {"inactive", "failed"}:
                raise RuntimeError("LTFS 正在运行或切换状态，未执行回带")

            inquiry = record("drive_inquiry", ["sg_inq", sg_device], 30)
            if not inquiry["ok"] or parse_field(inquiry["output"], "Unit serial number") != str(spec["drive_serial"]):
                raise RuntimeError("磁带机身份不匹配，未执行回带")
            ready = record("ready_before_travel", ["sg_turs", "-v", sg_device], 30)
            if not ready["ok"]:
                raise RuntimeError("磁带尚未 Ready，未执行回带")
            mam = record("mam_identity", ["sg_read_attr", sg_device], 30)
            if not mam["ok"] or parse_field(mam["output"], "Medium serial number") != media_serial:
                raise RuntimeError("物理介质序列号不匹配，未执行回带")
            options = record(
                "enable_partition_support",
                ["mt", "-f", nst_device, "stsetoptions", "can-partitions"],
                60,
            )
            if not options["ok"]:
                raise RuntimeError("磁带驱动未启用分区支持，未执行回带")
            option_status = record(
                "partition_support_status",
                ["mt", "-f", nst_device, "stoptions"],
                60,
            )
            if not option_status["ok"] or not re.search(r"\bcan-partitions\b", option_status.get("output", ""), re.I):
                raise RuntimeError("无法核验磁带驱动的分区支持，未执行回带")
            partitions = record("partition_list", ["sg_read_attr", "-s", "pl", sg_device], 60)
            if not partitions["ok"] or _partition_count(partitions.get("output", "")) != PARTITION_COUNT:
                raise RuntimeError("未能确认 LTFS 双分区，未执行回带")

            partition_capacities_mib: dict[int, int] = {}
            for partition in range(PARTITION_COUNT):
                selected = record(
                    f"partition_{partition}_select_probe",
                    ["mt", "-f", nst_device, "setpart", str(partition)],
                    120,
                )
                if not selected["ok"]:
                    raise RuntimeError(f"无法选择磁带分区 {partition} 读取容量")
                attrs = record(
                    f"partition_{partition}_capacity",
                    ["sg_read_attr", sg_device],
                    60,
                )
                capacity = _partition_capacity_mib(attrs.get("output", ""))
                if not attrs["ok"] or capacity is None or capacity <= 0:
                    raise RuntimeError(f"无法读取磁带分区 {partition} 的容量")
                partition_capacities_mib[partition] = capacity
            travel_partition = max(partition_capacities_mib, key=partition_capacities_mib.get)

            if MAINTENANCE_FLAG.exists():
                raise RuntimeError("设备已处于维护模式，未执行回带")
            atomic_json(MAINTENANCE_FLAG, {
                "operation": "web tape exercise",
                "job_id": job_id,
                "media_serial": media_serial,
                "started_at": started_at,
            })
            created_flag = True
            travel_started = True
            publish(
                "running",
                "traveling",
                travel_attempted=True,
                retension_attempted=True,
                selected_partition=travel_partition,
                partition_capacities_mib=partition_capacities_mib,
                started_at=started_at,
                message=f"正在执行回带：选择分区 {travel_partition} 从带头运行到逻辑末端，再回到带头；请保持设备供电",
            )
            for partition in (travel_partition,):
                returned_to_bot = False
                prefix = f"partition_{partition}"
                selected = record(
                    f"{prefix}_select",
                    ["mt", "-f", nst_device, "setpart", str(partition)],
                    120,
                )
                if not selected["ok"]:
                    raise RuntimeError(f"切换到磁带分区 {partition} 失败：" + (selected.get("output") or f"rc={selected.get('returncode')}"))
                rewind_before = record(
                    f"{prefix}_rewind_before",
                    ["mt", "-f", nst_device, "rewind"],
                    RETENSION_TIMEOUT_SECONDS,
                )
                if not rewind_before["ok"]:
                    raise RuntimeError(f"磁带分区 {partition} 回到带头失败：" + (rewind_before.get("output") or f"rc={rewind_before.get('returncode')}"))
                status_before = record(
                    f"{prefix}_status_at_bot",
                    ["mt", "-f", nst_device, "status"],
                    60,
                )
                position_status[f"partition_{partition}_bot_before"] = status_before
                if not status_before["ok"] or _status_partition(status_before.get("output", "")) != partition or not _at_bot(status_before.get("output", "")):
                    raise RuntimeError(f"磁带分区 {partition} 未能证明位于带头")
                eom = record(
                    f"{prefix}_eom",
                    ["mt", "-f", nst_device, "eom"],
                    RETENSION_TIMEOUT_SECONDS,
                )
                if not eom["ok"]:
                    raise RuntimeError(f"磁带分区 {partition} 运行到末端失败：" + (eom.get("output") or f"rc={eom.get('returncode')}"))
                status_eod = record(
                    f"{prefix}_status_at_eod",
                    ["mt", "-f", nst_device, "status"],
                    60,
                )
                position_status[f"partition_{partition}_eod"] = status_eod
                if not status_eod["ok"] or _status_partition(status_eod.get("output", "")) != partition or not _at_eod(status_eod.get("output", ""), status_before.get("output", "")):
                    raise RuntimeError(f"磁带分区 {partition} 未能证明已运行到分区末端")
                rewind_after = record(
                    f"{prefix}_rewind_after",
                    ["mt", "-f", nst_device, "rewind"],
                    RETENSION_TIMEOUT_SECONDS,
                )
                if not rewind_after["ok"]:
                    raise RuntimeError(f"磁带分区 {partition} 回到带头失败：" + (rewind_after.get("output") or f"rc={rewind_after.get('returncode')}"))
                status_after = record(
                    f"{prefix}_status_at_bot_after",
                    ["mt", "-f", nst_device, "status"],
                    60,
                )
                position_status[f"partition_{partition}_bot_after"] = status_after
                if not status_after["ok"] or _status_partition(status_after.get("output", "")) != partition or not _at_bot(status_after.get("output", "")):
                    raise RuntimeError(f"磁带分区 {partition} 回带后未能证明回到带头")
                returned_to_bot = True

            ready_after = record("ready_after_travel", ["sg_turs", "-v", sg_device], 30)
            if not ready_after["ok"]:
                raise RuntimeError("回带命令完成后设备未保持 Ready")
            mam_after = record("mam_after_travel", ["sg_read_attr", sg_device], 30)
            if not mam_after["ok"] or parse_field(mam_after["output"], "Medium serial number") != media_serial:
                raise RuntimeError("回带完成后物理介质身份不一致")
            completed = now()
            tape_maintenance.record_result(
                media_serial,
                job_id=job_id,
                status="passed",
                at=completed,
                root=CHECKSUM_DIR,
            )
            publish("passed", "completed", completed_at=completed,
                    message="回带完成，磁带已回到带头；下次回带日期已更新",
                    selected_partition=travel_partition,
                    partition_capacities_mib=partition_capacities_mib,
                    position_status=position_status,
                    requires_manual_review=False)
            return 0
        except Exception as exc:
            recovery_error = None
            if travel_started and not returned_to_bot:
                recovery = record(
                    "recovery_rewind",
                    ["mt", "-f", nst_device, "rewind"],
                    RETENSION_TIMEOUT_SECONDS,
                )
                recovery_status = record(
                    "recovery_status_at_bot",
                    ["mt", "-f", nst_device, "status"],
                    60,
                )
                position_status["recovery_rewind"] = recovery
                position_status["recovery_status_at_bot"] = recovery_status
                returned_to_bot = bool(
                    recovery["ok"]
                    and recovery_status["ok"]
                    and _at_bot(recovery_status.get("output", ""))
                )
                if not returned_to_bot:
                    recovery_error = "失败后未能证明磁带已回到带头，需要人工复核"
            try:
                tape_maintenance.record_result(
                    media_serial,
                    job_id=job_id,
                    status="failed",
                    error=str(exc),
                    root=CHECKSUM_DIR,
                )
            except Exception as record_exc:
                state["maintenance_record_error"] = type(record_exc).__name__
            error = str(exc)
            if recovery_error:
                error += "；" + recovery_error
            publish(
                "failed",
                "failed",
                failed_at=now(),
                error=error,
                position_status=position_status,
                # Keep the ordinary failed-task flow usable.  The error text
                # explicitly says when the recovery rewind was not proven;
                # the next physical operation still starts with its own
                # validated partition-select/rewind sequence.
                requires_manual_review=False,
            )
            return 1
        finally:
            try:
                if created_flag and json.loads(MAINTENANCE_FLAG.read_text(encoding="utf-8")).get("job_id") == job_id:
                    MAINTENANCE_FLAG.unlink(missing_ok=True)
            except OSError:
                pass
            except (ValueError, json.JSONDecodeError):
                pass


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1], sys.argv[2]))
    except Exception as exc:
        print(f"tape maintenance worker validation failed: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        raise
