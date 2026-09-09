#!/usr/bin/env python3
"""Serialized safe LTFS unmount, medium unlock, and physical tape eject worker."""
from __future__ import annotations

import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import traceback

import tape_catalog

APP_DIR = Path(os.environ.get("TAPE_MONITOR_APP_DIR", "/vol2/1000/APP/tape-monitor"))
JOBS_DIR = Path(os.environ.get("TAPE_MONITOR_JOBS_DIR", str(APP_DIR / "jobs")))
STATE_FILE = Path(os.environ.get("TAPE_MONITOR_EJECT_STATE", str(JOBS_DIR / "tape-eject.json")))
OPERATION_LOCK = Path(os.environ.get("TAPE_MONITOR_OPERATION_LOCK", "/run/fnos-tape-operation.lock"))
DEFAULT_MAINTENANCE_FLAG = Path(os.environ.get("TAPE_MONITOR_MAINTENANCE_FLAG", "/run/fnos-tape-monitor.maintenance"))
CHECKSUM_DIR = Path(os.environ.get("TAPE_MONITOR_CHECKSUM_DIR", str(APP_DIR / "checksums")))


def now() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def atomic_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o750)
    temp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.chmod(temp, 0o640)
    os.replace(temp, path)


def run_command(args: list[str], timeout: int) -> dict:
    started = time.monotonic()
    try:
        proc = subprocess.run(
            args,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            check=False,
            timeout=timeout,
        )
        return {
            "ok": proc.returncode == 0,
            "returncode": proc.returncode,
            "timed_out": False,
            "duration_ms": round((time.monotonic() - started) * 1000),
            "output": proc.stdout.strip()[-12000:],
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
            "output": (output.strip() + "\ncommand timed out").strip()[-12000:],
        }
    except FileNotFoundError:
        return {
            "ok": False,
            "returncode": 127,
            "timed_out": False,
            "duration_ms": round((time.monotonic() - started) * 1000),
            "output": f"command not found: {args[0]}",
        }


def is_medium_absent(result: dict) -> bool:
    text = str(result.get("output", "")).lower()
    return result.get("returncode") == 2 and (
        "medium not present" in text or "no medium" in text
    )


def is_drive_open(result: dict | None) -> bool:
    if not isinstance(result, dict) or not result.get("ok"):
        return False
    return re.search(r"\bDR_OPEN\b", str(result.get("output", ""))) is not None


def eject_completion_evidence(
    ready: dict,
    mt_status: dict | None,
    *,
    sg_device_exists: bool,
) -> str:
    """Return precise post-offline evidence that the physical unload completed.

    This is intentionally separate from is_medium_absent(): before issuing the
    unload command, only an explicit no-medium sense is safe.  After a successful
    ``mt offline``, this IBM drive can instead report ASC/ASCQ 04/02 while the
    cartridge is already out, or briefly remove its sg node during re-enumeration.
    """
    if is_medium_absent(ready):
        return "sg-turs-medium-absent"
    if is_drive_open(mt_status):
        return "mt-status-drive-open"

    text = str(ready.get("output", "")).lower()
    if (
        ready.get("returncode") == 2
        and "sense key: not ready" in text
        and "logical unit not ready, initializing command required" in text
    ):
        return "sg-turs-initializing-command-required"
    if (
        not sg_device_exists
        and "error opening file" in text
        and "no such file or directory" in text
    ):
        return "sg-device-node-disappeared"
    return ""


def parse_field(text: str, label: str) -> str:
    match = re.search(rf"^\s*{re.escape(label)}:\s*(.*?)\s*$", text, re.I | re.M)
    return match.group(1).strip() if match else ""


def validate_device(path: str, kind: str) -> str:
    pattern = r"/dev/(?:nst\d+|IBMtape\d+n)" if kind == "nst" else r"/dev/sg\d+"
    if not re.fullmatch(pattern, path):
        raise ValueError(f"invalid {kind} device: {path!r}")
    return path


def main(raw_spec_path: str) -> int:
    spec_path = Path(raw_spec_path).resolve()
    if not spec_path.name.endswith(".eject.json"):
        raise ValueError("eject spec path is outside the jobs directory")
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    state_file = Path(str(spec.get("state_file", ""))).resolve()
    latest_state_file = Path(str(spec.get("latest_state_file", STATE_FILE))).resolve()
    if (
        not state_file.name.endswith(".eject.state.json")
        or latest_state_file.name != "tape-eject.json"
        or spec_path.parent != state_file.parent
        or state_file.parent != latest_state_file.parent
    ):
        raise ValueError("eject spec/state paths do not share the validated jobs directory")
    job_id = str(spec["job_id"])
    media = spec.get("media")
    if not isinstance(media, dict):
        raise ValueError("eject spec is missing physical medium identity")
    media_serial = tape_catalog.safe_media_serial(str(media.get("media_serial") or ""))
    expected_serial = str(spec["drive_serial"])
    if not re.fullmatch(r"[A-Za-z0-9._-]{3,64}", expected_serial):
        raise ValueError("invalid expected drive serial")
    nst_device = validate_device(str(spec["nst_device"]), "nst")
    sg_device = validate_device(str(spec["sg_device"]), "sg")
    ltfs_service = str(spec.get("ltfs_service", "fnos-tape-ltfs.service"))
    if not re.fullmatch(r"[A-Za-z0-9_.@-]+\.service", ltfs_service):
        raise ValueError("invalid LTFS service name")
    mountpoint = Path(str(spec.get("mountpoint", "/mnt/tape-ltfs")))
    maintenance_flag = Path(str(spec.get("maintenance_flag", DEFAULT_MAINTENANCE_FLAG)))
    if maintenance_flag != DEFAULT_MAINTENANCE_FLAG:
        raise ValueError("invalid maintenance flag path")
    was_mounted = bool(spec.get("was_mounted"))
    created_at = str(spec.get("created_at", now()))
    commands: dict[str, dict] = {}
    started_at = now()

    def publish(status: str, phase: str, **extra) -> None:
        state = {
            "job_id": job_id,
            "unit": spec.get("unit"),
            "status": status,
            "phase": phase,
            "created_at": created_at,
            "started_at": started_at,
            "updated_at": now(),
            "drive_serial": expected_serial,
            "media_serial": media_serial,
            "was_mounted": was_mounted,
            "commands": commands,
        }
        state.update(extra)
        atomic_json(state_file, state)
        atomic_json(latest_state_file, state)
        if status in {"passed", "failed"}:
            print(json.dumps({
                "job_id": job_id,
                "status": status,
                "phase": phase,
                "error": state.get("error"),
                "command_returncodes": {key: value.get("returncode") for key, value in commands.items()},
            }, ensure_ascii=False), flush=True)

    def record(name: str, args: list[str], timeout: int) -> dict:
        result = run_command(args, timeout)
        commands[name] = result
        return result

    publish("queued", "waiting-for-operation-lock")
    OPERATION_LOCK.parent.mkdir(parents=True, exist_ok=True)
    with OPERATION_LOCK.open("w") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            publish("failed", "operation-lock-busy", failed_at=now(), error="another tape operation holds the exclusive lock")
            return 2

        maintenance = {
            "operation": "safe web tape eject",
            "job_id": job_id,
            "started_at": started_at,
        }
        atomic_json(maintenance_flag, maintenance)
        try:
            catalog_snapshot = None
            ltfs_stopped = False
            if was_mounted:
                publish("running", "syncing-catalog")
                catalog_snapshot = tape_catalog.sync_media_tree(media, mountpoint, CHECKSUM_DIR)
            publish("running", "stopping-ltfs")
            stopped = record("stop_ltfs", ["systemctl", "stop", ltfs_service], 600)
            if not stopped["ok"]:
                raise RuntimeError("failed to stop LTFS safely: " + (stopped["output"] or f"rc={stopped['returncode']}"))
            deadline = time.monotonic() + 60
            while mountpoint.is_mount() and time.monotonic() < deadline:
                time.sleep(1)
            if mountpoint.is_mount():
                raise RuntimeError("LTFS mountpoint remained mounted after service stop")
            ltfs_stopped = True

            publish("running", "verifying-drive")
            inquiry = record("inquiry", ["sg_inq", sg_device], 30)
            if not inquiry["ok"]:
                raise RuntimeError("drive inquiry failed: " + inquiry["output"])
            serial_match = re.search(r"Unit serial number:\s*(\S+)", inquiry["output"], re.I)
            actual_serial = serial_match.group(1) if serial_match else ""
            if actual_serial != expected_serial:
                raise RuntimeError(f"drive serial mismatch: expected {expected_serial}, got {actual_serial or 'unknown'}")
            tape_node_inquiry = record("tape_node_inquiry", ["sg_inq", nst_device], 30)
            if not tape_node_inquiry["ok"]:
                raise RuntimeError("tape node inquiry failed: " + tape_node_inquiry["output"])
            tape_serial_match = re.search(r"Unit serial number:\s*(\S+)", tape_node_inquiry["output"], re.I)
            tape_serial = tape_serial_match.group(1) if tape_serial_match else ""
            if tape_serial != expected_serial:
                raise RuntimeError(
                    f"tape/sg device mismatch: expected {expected_serial}, tape node returned {tape_serial or 'unknown'}"
                )

            mam = record("mam_identity", ["sg_read_attr", sg_device], 30)
            if not mam["ok"]:
                raise RuntimeError("failed to read physical medium identity before eject: " + mam["output"])
            actual_media_serial = parse_field(mam["output"], "Medium serial number")
            if actual_media_serial != media_serial:
                raise RuntimeError(
                    f"physical medium serial mismatch: expected {media_serial}, got {actual_media_serial or 'unknown'}"
                )

            ready_deadline = time.monotonic() + 300
            while True:
                ready = record("ready_before_unlock", ["sg_turs", "-v", sg_device], 30)
                if is_medium_absent(ready):
                    tape_catalog.mark_media_ejected(media_serial, CHECKSUM_DIR)
                    publish(
                        "passed",
                        "medium-already-absent",
                        completed_at=now(),
                        message="磁带已经退出",
                        medium_absent=True,
                        already_absent=True,
                        catalog_sync=catalog_snapshot,
                    )
                    return 0
                if ready["ok"]:
                    break
                if time.monotonic() >= ready_deadline:
                    raise RuntimeError("media did not become ready for safe eject: " + ready["output"])
                publish("running", "waiting-for-drive-ready")
                time.sleep(2)

            publish("running", "unlocking-medium")
            unlocked = record("unlock", ["mt", "-f", nst_device, "unlock"], 60)
            if not unlocked["ok"]:
                raise RuntimeError("failed to clear Prevent Medium Removal: " + unlocked["output"])

            publish("running", "mechanical-eject")
            ejected = record("offline", ["mt", "-f", nst_device, "offline"], 900)
            if not ejected["ok"]:
                raise RuntimeError("physical tape eject failed: " + (ejected["output"] or f"rc={ejected['returncode']}"))

            publish("running", "verifying-medium-absent")
            deadline = time.monotonic() + 90
            final_ready = None
            final_mt_status = None
            completion_evidence = ""
            while time.monotonic() < deadline:
                final_ready = record("ready_after_eject", ["sg_turs", "-v", sg_device], 30)
                final_mt_status = record("mt_status_after_eject", ["mt", "-f", nst_device, "status"], 30)
                completion_evidence = eject_completion_evidence(
                    final_ready,
                    final_mt_status,
                    sg_device_exists=Path(sg_device).exists(),
                )
                if completion_evidence:
                    break
                time.sleep(2)
            if not completion_evidence:
                detail = str((final_ready or {}).get("output") or "no post-eject response")
                raise RuntimeError("eject command completed but physical unload could not be verified: " + detail)
            tape_catalog.mark_media_ejected(media_serial, CHECKSUM_DIR)
            publish(
                "passed",
                "completed",
                completed_at=now(),
                message="LTFS 已安全卸载，校验目录已同步，介质锁已解除，磁带已退出",
                medium_absent=True,
                already_absent=False,
                eject_completion_evidence=completion_evidence,
                catalog_sync=catalog_snapshot,
            )
            return 0
        except Exception as exc:
            remount_requested = False
            try:
                # Never send direct SCSI probes while LTFS is still mounted.
                if ltfs_stopped and not mountpoint.is_mount():
                    ready_after_failure = record("ready_after_failure", ["sg_turs", "-v", sg_device], 30)
                    if was_mounted and ready_after_failure["ok"]:
                        remount = record("remount_after_failure", ["systemctl", "start", "--no-block", ltfs_service], 30)
                        remount_requested = remount["ok"]
            except Exception:
                pass
            publish(
                "failed",
                "failed",
                failed_at=now(),
                error=str(exc),
                traceback=traceback.format_exc(),
                remount_requested=remount_requested,
            )
            return 1
        finally:
            try:
                maintenance_flag.unlink(missing_ok=True)
            except OSError:
                pass


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1]))
    except Exception as exc:
        # Startup validation can fail before publish() is available.
        try:
            atomic_json(STATE_FILE, {
                "status": "failed",
                "phase": "startup-validation",
                "failed_at": now(),
                "error": str(exc),
                "traceback": traceback.format_exc(),
            })
        except Exception:
            pass
        raise
