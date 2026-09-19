#!/usr/bin/env python3
"""Minimal serialized LTFS format worker for the fixed FnOS LTO-6 drive."""
from __future__ import annotations

import datetime as dt
import fcntl
import json
import os
from tape_devices import require_write_mode
from pathlib import Path
import re
import subprocess
import sys
import time

import tape_catalog
from tape_devices import configured_devices

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
FORMAT_STATE_FILE = Path(os.environ.get("TAPE_MONITOR_FORMAT_STATE", str(JOBS_DIR / "tape-format.json")))
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))
MAINTENANCE_FLAG = Path(os.environ.get("TAPE_MONITOR_MAINTENANCE_FLAG", "/run/fnos-tape-monitor.maintenance"))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
EXPECTED_DRIVE_SERIAL = os.environ.get("TAPE_MONITOR_EXPECTED_DRIVE_SERIAL", "REPLACE_WITH_DRIVE_SERIAL")
LTFS_SERVICE = os.environ.get("TAPE_MONITOR_LTFS_SERVICE", "fnos-tape-ltfs.service")
MOUNT_DIR = Path(os.environ.get("TAPE_MONITOR_LTFS_MOUNT", "/mnt/tape-ltfs"))
ARCHIVE_ROOT_WORKER = Path(os.environ.get("TAPE_MONITOR_ARCHIVE_ROOT_WORKER", str(APP_DIR / "tape_archive_root_worker.py")))
_DEVICES = configured_devices() or ("/dev/st0", "/dev/nst0", "/dev/sg4")
SG_DEVICE = _DEVICES[2]
NST_DEVICE = _DEVICES[1]
MKLTFS = "/usr/local/bin/mkltfs"
FORMAT_TIMEOUT_SECONDS = 1800


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def atomic_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o750)
    temp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(temp, 0o640)
    os.replace(temp, path)


def run(args: list[str], timeout: int) -> dict:
    started = time.monotonic()
    try:
        proc = subprocess.run(
            args,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            timeout=timeout,
            check=False,
        )
        return {
            "ok": proc.returncode == 0,
            "returncode": proc.returncode,
            "timed_out": False,
            "duration_ms": round((time.monotonic() - started) * 1000),
            "output": proc.stdout.strip()[-50000:],
        }
    except subprocess.TimeoutExpired as exc:
        output = exc.stdout or ""
        if isinstance(output, bytes):
            output = output.decode(errors="replace")
        return {
            "ok": False,
            "returncode": 124,
            "timed_out": True,
            "duration_ms": round((time.monotonic() - started) * 1000),
            "output": (output.strip() + "\n命令超时").strip()[-50000:],
        }
    except FileNotFoundError:
        return {"ok": False, "returncode": 127, "timed_out": False, "duration_ms": 0, "output": f"命令不存在：{args[0]}"}


def parse_field(text: str, label: str) -> str:
    match = re.search(rf"^\s*{re.escape(label)}\s*:\s*(.+?)\s*$", text, re.M | re.I)
    return match.group(1).strip() if match else ""


def active_tapealerts(text: str) -> list[str]:
    active = []
    for line in text.splitlines():
        match = re.match(r"^\s*([^:]+):\s*(-?\d+)\s*$", line)
        if match and int(match.group(2)) and not match.group(1).strip().lower().startswith("reserved"):
            active.append(line.strip())
    return active


def load_spec(raw_path: str) -> tuple[Path, dict]:
    path = Path(raw_path)
    if path.is_symlink() or not path.is_file():
        raise ValueError("format spec 必须是普通文件")
    resolved = path.resolve()
    if resolved.parent != JOBS_DIR.resolve() or not re.fullmatch(r"[0-9T-]+[a-f0-9]{8}\.format\.json", resolved.name):
        raise ValueError("format spec 路径无效")
    data = json.loads(resolved.read_text(encoding="utf-8"))
    required = {"job_id", "unit", "created_at", "media_serial", "drive_serial", "tape_serial", "volume_name", "state_file"}
    if not isinstance(data, dict) or not required.issubset(data):
        raise ValueError("format spec 字段缺失")
    if Path(str(data["state_file"])).resolve() != FORMAT_STATE_FILE.resolve():
        raise ValueError("format state 路径无效")
    if data["drive_serial"] != EXPECTED_DRIVE_SERIAL:
        raise ValueError("驱动器序列号配置不匹配")
    if not re.fullmatch(r"[A-Za-z0-9._-]{6,64}", str(data["media_serial"])):
        raise ValueError("介质序列号无效")
    if not re.fullmatch(r"[A-Z0-9]{6}", str(data["tape_serial"])):
        raise ValueError("LTFS tape serial 无效")
    if not re.fullmatch(r"[A-Z0-9._-]{1,64}", str(data["volume_name"])):
        raise ValueError("LTFS volume name 无效")
    return resolved, data


def remove_maintenance_if_owned(job_id: str) -> None:
    try:
        marker = json.loads(MAINTENANCE_FLAG.read_text(encoding="utf-8"))
        if marker.get("job_id") == job_id:
            MAINTENANCE_FLAG.unlink(missing_ok=True)
    except (OSError, ValueError, json.JSONDecodeError):
        pass


def auto_initialize_archive_root() -> dict:
    unit = "fnos-tape-prepare-root-format-" + os.urandom(6).hex()
    command = [
        "systemd-run", "--unit=" + unit, "--collect", "--wait", "--pipe",
        "--property=Type=exec", "--property=After=" + LTFS_SERVICE,
        "--property=Requires=" + LTFS_SERVICE,
        "--property=NoNewPrivileges=yes", "--property=CapabilityBoundingSet=",
        "--property=PrivateDevices=yes", "--property=PrivateNetwork=yes",
        "--property=PrivateTmp=yes", "--property=ProtectHome=yes",
        "--property=ProtectSystem=strict",
        "--property=ReadWritePaths=" + str(MOUNT_DIR),
        "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
        "--property=ProtectKernelLogs=yes", "--property=ProtectControlGroups=yes",
        "--property=RestrictSUIDSGID=yes", "--property=LockPersonality=yes",
        "--property=MemoryDenyWriteExecute=yes", "--property=RestrictRealtime=yes",
        "--property=UMask=0022", "--property=RuntimeMaxSec=300",
        "/usr/bin/mkdir", "-p", str(MOUNT_DIR / "Archive"),
    ]
    return run(command, 330)


def main(raw_spec_path: str) -> int:
    _spec_path, spec = load_spec(raw_spec_path)
    state = {
        **spec,
        "status": "running",
        "phase": "waiting-for-operation-lock",
        "updated_at": now(),
        "format_started": False,
        "format_succeeded": False,
        "requires_manual_review": False,
        "diagnostics": {},
    }
    atomic_json(FORMAT_STATE_FILE, state)

    def publish(**updates) -> None:
        state.update(updates)
        state["updated_at"] = now()
        atomic_json(FORMAT_STATE_FILE, state)

    def checked(name: str, args: list[str], timeout: int = 30) -> dict:
        result = run(args, timeout)
        state["diagnostics"][name] = result
        publish()
        return result

    OPERATION_LOCK.parent.mkdir(parents=True, exist_ok=True)
    lock_fd = os.open(OPERATION_LOCK, os.O_RDWR | os.O_CREAT, 0o660)
    medium_locked = False
    try:
        require_write_mode()
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        publish(phase="verifying-drive", message="正在重新核对驱动器和当前介质")

        mounted = checked("mountpoint", ["mountpoint", "-q", str(MOUNT_DIR)], 10)
        if mounted["returncode"] == 0:
            raise RuntimeError("LTFS 仍已挂载")
        service = checked("ltfs_service", ["systemctl", "is-active", LTFS_SERVICE], 10)
        if (service["output"] or "").strip().lower() in {"active", "activating", "reloading", "deactivating"}:
            raise RuntimeError("LTFS 服务仍在运行")
        ready = checked("ready", ["sg_turs", "-v", SG_DEVICE], 15)
        if not ready["ok"]:
            raise RuntimeError("磁带未 Ready：" + ready["output"])
        for device, key in ((SG_DEVICE, "inquiry_sg"), (NST_DEVICE, "inquiry_nst")):
            inquiry = checked(key, ["sg_inq", device], 15)
            actual = parse_field(inquiry["output"], "Unit serial number") if inquiry["ok"] else ""
            if actual != EXPECTED_DRIVE_SERIAL:
                raise RuntimeError(f"驱动器身份不一致：{device} {actual or 'unknown'}")

        mam = checked("mam_before", ["sg_read_attr", SG_DEVICE], 30)
        actual_media = parse_field(mam["output"], "Medium serial number") if mam["ok"] else ""
        if actual_media != spec["media_serial"]:
            raise RuntimeError(f"介质已更换：预检 {spec['media_serial']}，当前 {actual_media or 'unknown'}")
        volume = checked("volume_before", ["sg_logs", "-p", "0x17", SG_DEVICE], 30)
        if not volume["ok"] or parse_field(volume["output"], "Write protect") != "0" or parse_field(volume["output"], "WORM") != "0":
            raise RuntimeError("介质写保护/WORM 状态不允许格式化")
        alerts = checked("tapealert_before", ["sg_logs", "-p", "0x2e", SG_DEVICE], 30)
        if not alerts["ok"] or active_tapealerts(alerts["output"]):
            raise RuntimeError("TapeAlert 状态不允许格式化")
        locked = checked("medium_lock", ["mt", "-f", NST_DEVICE, "lock"], 30)
        if not locked["ok"]:
            raise RuntimeError("无法锁定介质防止换带：" + locked["output"])
        medium_locked = True

        publish(
            phase="formatting-medium",
            format_started=True,
            requires_manual_review=True,
            message="mkltfs 正在格式化；此阶段中断后禁止直接重试",
        )
        formatted = checked(
            "mkltfs",
            [MKLTFS, "--device=" + SG_DEVICE, "--force", "--tape-serial=" + spec["tape_serial"], "--volume-name=" + spec["volume_name"]],
            FORMAT_TIMEOUT_SECONDS,
        )
        if not formatted["ok"] or "Medium formatted successfully." not in formatted["output"]:
            raise RuntimeError("mkltfs 未返回明确成功标记：" + (formatted["output"] or f"rc={formatted['returncode']}"))

        publish(phase="verifying-result", message="正在核对格式化后的 LTFS MAM")
        post_mam = checked("mam_after", ["sg_read_attr", SG_DEVICE], 60)
        if not post_mam["ok"]:
            raise RuntimeError("格式化后无法读取 MAM")
        if parse_field(post_mam["output"], "Medium serial number") != spec["media_serial"]:
            raise RuntimeError("格式化后介质序列号不一致")
        if parse_field(post_mam["output"], "Application name").upper() != "LTFS":
            raise RuntimeError("格式化后未检测到 LTFS 应用标记")
        post_alerts = checked("tapealert_after", ["sg_logs", "-p", "0x2e", SG_DEVICE], 30)
        if not post_alerts["ok"] or active_tapealerts(post_alerts["output"]):
            raise RuntimeError("格式化后 TapeAlert 异常")

        uuid_match = re.search(r"Volume UUID is:\s*([0-9a-f-]+)", formatted["output"], re.I)
        media = {
            "media_serial": spec["media_serial"],
            "tape_serial": spec["tape_serial"],
            "volume_name": spec["volume_name"],
            "volume_uuid": uuid_match.group(1) if uuid_match else "",
            "barcode": parse_field(post_mam["output"], "Barcode"),
            "application_name": parse_field(post_mam["output"], "Application name"),
            "application_version": parse_field(post_mam["output"], "Application version"),
            "drive_serial": EXPECTED_DRIVE_SERIAL,
            "sg_device": SG_DEVICE,
            "present": True,
            "mounted": False,
            # The format worker starts LTFS directly after mkltfs succeeds.
            # Clear any proof belonging to the previous LTFS generation so
            # the monitor can adopt the new InvocationID on first access.
            "mount_session_id": None,
            "mount_session_guard": None,
            "mount_session_source": None,
            "mount_session_guard_migrated_at": None,
            "mount_requested_at": None,
            "unmount_requested_at": None,
            "formatted_at": now(),
        }
        tape_catalog.set_current_media(media, CHECKSUM_DIR)

        publish(
            status="passed",
            phase="completed",
            format_succeeded=True,
            requires_manual_review=False,
            completed_at=now(),
            message="LTFS 格式化成功；请点击“挂载 LTFS”使用磁带",
        )
        remove_maintenance_if_owned(str(spec["job_id"]))
        return 0
    except Exception as exc:
        publish(
            status="failed",
            phase="failed",
            failed_at=now(),
            error=str(exc),
            requires_manual_review=bool(state.get("format_started")),
            message=("格式化结果需要人工确认，已禁止重试" if state.get("format_started") else "格式化前检查失败，介质未被格式化"),
        )
        if not state.get("format_started"):
            remove_maintenance_if_owned(str(spec["job_id"]))
        return 1
    finally:
        if medium_locked:
            unlock = run(["mt", "-f", NST_DEVICE, "unlock"], 30)
            state["diagnostics"]["medium_unlock"] = unlock
            if not unlock["ok"]:
                state["warning"] = "格式化任务结束，但介质 unlock 失败：" + unlock["output"]
            elif state.get("status") == "passed":
                publish(phase="auto-mounting", message="格式化成功，正在自动挂载 LTFS")
                auto_mount = run(["systemctl", "start", "--no-block", LTFS_SERVICE], 20)
                state["diagnostics"]["auto_mount"] = auto_mount
                if auto_mount["ok"]:
                    publish(phase="auto-mount-started", message="LTFS 格式化成功，自动挂载已启动")
                    archive_root = auto_initialize_archive_root()
                    state["diagnostics"]["archive_root_initializer"] = archive_root
                    if archive_root["ok"]:
                        publish(phase="auto-mount-started", message="LTFS 已自动挂载，Archive 默认文件夹已创建")
                    else:
                        state["warning"] = "LTFS 已自动挂载，但 Archive 默认文件夹初始化失败：" + archive_root["output"]
                        publish(phase="auto-mount-started", message="LTFS 已自动挂载，但 Archive 默认文件夹初始化失败")
                else:
                    state["warning"] = "格式化成功，但自动挂载启动失败：" + auto_mount["output"]
                    publish(phase="auto-mount-failed", message="LTFS 格式化成功，但自动挂载启动失败")
            state["updated_at"] = now()
            atomic_json(FORMAT_STATE_FILE, state)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: tape_format_worker.py SPEC", file=sys.stderr)
        raise SystemExit(2)
    raise SystemExit(main(sys.argv[1]))
