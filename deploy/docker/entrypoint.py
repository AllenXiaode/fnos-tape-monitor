#!/usr/bin/python3
"""Bootstrap only the container's namespaces and fail closed on device mismatch."""
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

sys.path.insert(0, "/srv/tape/app")
from tape_devices import configured_devices, read_only_mode
from tape_settings import validate_base_url, validate_limit, validate_site_name


def container_environment(source):
    """Keep container paths consistent with unit sandboxes and bind mounts."""
    fixed = {
        "TAPE_MONITOR_APP_DIR": "/srv/tape/app",
        "TAPE_MONITOR_HOST": "0.0.0.0",
        "TAPE_MONITOR_PORT": "19092",
        "TAPE_MONITOR_LTFS_MOUNT": "/mnt/tape-ltfs",
        "TAPE_MONITOR_MOUNT_DIR": "/mnt/tape-ltfs",
        "TAPE_MONITOR_STAGING_DIR": "/srv/tape/app/staging",
        "TAPE_MONITOR_JOBS_DIR": "/srv/tape/app/jobs",
        "TAPE_MONITOR_CHECKSUM_DIR": "/srv/tape/app/checksums",
        "TAPE_MONITOR_FAULT_STATE": "/srv/tape/app/diagnostics/current-fault.json",
        "TAPE_MONITOR_PROOF_HIDDEN_ROOT": "/srv",
        "TAPE_MONITOR_PLAYBACK_CACHE_DIR": "/srv/tape/app/playback-cache",
    }
    defaults = {
        **fixed,
        "TAPE_MONITOR_IMPORT_ROOTS": "/import",
        "TAPE_MONITOR_READ_ONLY": "0",
        "TAPE_MONITOR_AUTO_MOUNT_KNOWN_MEDIA": "0",
        "TAPE_MONITOR_WEB_TRANSCODE": "0",
        "TAPE_MONITOR_PLAYBACK_DISK_CACHE": "1",
        "TAPE_MONITOR_PLAYBACK_CACHE_MAX_BYTES": str(2 * 1024**3),
        "TAPE_MONITOR_PLAYBACK_CACHE_RESERVE_BYTES": str(5 * 1024**3),
    }
    env = {**defaults, **{k: v for k, v in source.items() if k.startswith("TAPE_MONITOR_")}}
    for key, value in fixed.items():
        if env[key] != value:
            raise ValueError(f"{key} is fixed inside this image; change the host bind path or published port instead")
    read_only_mode(env)  # Reject typos rather than silently enabling writes.
    if "TAPE_MONITOR_SITE_NAME" in env:
        validate_site_name(env["TAPE_MONITOR_SITE_NAME"])
    if "TAPE_MONITOR_PUBLIC_BASE_URL" in env:
        validate_base_url(env["TAPE_MONITOR_PUBLIC_BASE_URL"])
    if "TAPE_MONITOR_MAX_FILE_BYTES" in env:
        validate_limit(int(env["TAPE_MONITOR_MAX_FILE_BYTES"]))
    return env


def systemd_environment_line(env):
    def quote(value):
        if any(c in value for c in "\r\n\x00"):
            raise ValueError("Multiline environment values are not supported")
        # systemd expands percent specifiers in DefaultEnvironment.
        return '"' + value.replace("%", "%%").replace("\\", "\\\\").replace('"', '\\"') + '"'
    return "[Manager]\nDefaultEnvironment=" + " ".join(quote(k + "=" + v) for k, v in sorted(env.items())) + "\n"


def prepare_state_directory(directory, *, private=False):
    mode = 0o700 if private else 0o750
    directory.mkdir(mode=mode, parents=True, exist_ok=True)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o7000:
        raise RuntimeError(f"Untrusted persistent directory: {directory}")
    needs_mode = bool(info.st_mode & 0o007) or (private and stat.S_IMODE(info.st_mode) != mode)
    if needs_mode:
        if any(directory.iterdir()):
            raise RuntimeError(f"Non-empty persistent directory has unsafe permissions: {directory}")
        directory.chmod(mode)  # Docker creates fresh bind directories as 0755/0750.


def is_mountpoint(path):
    # Unlike os.path.ismount(), mountinfo also detects same-filesystem bind mounts.
    escaped = str(path).replace("\\", "\\134").replace(" ", "\\040").replace("\t", "\\011").replace("\n", "\\012")
    return any(line.split()[4] == escaped for line in Path("/proc/self/mountinfo").read_text().splitlines())


def prepare_storage(home=Path("/srv/tape/home"), app=Path("/srv/tape/app"),
                    ltfs=Path("/var/lib/fnos-tape-ltfs"), imports=Path("/import")):
    """Expose two persistent Docker binds through the workers' existing paths.

    Bind aliases preserve directory identity and O_NOFOLLOW checks. Symlinks
    would break those checks; relocating worker paths would invalidate saved
    job specifications. All aliases stay in this container's mount namespace.
    """
    staging = app / "staging"
    for path in (home, staging):
        if not is_mountpoint(path):
            raise RuntimeError(f"Required Docker data mapping is missing: {path}")
        prepare_state_directory(path)
    if home.samefile(staging):
        raise RuntimeError("Home and staging must be different directories")
    mounts = [(home / name, app / name, name == "playback-cache", False)
              for name in ("jobs", "checksums", "diagnostics", "playback-cache")]
    mounts += [(home / "ltfs", ltfs, False, False), (home / "import", imports, False, True)]
    # Validate every source and destination before changing any mount.
    for source, target, private, _readonly in mounts:
        prepare_state_directory(source, private=private)
        if source.samefile(staging):
            raise RuntimeError(f"Staging overlaps application state: {source}")
        target.mkdir(parents=True, exist_ok=True, mode=0o750)
        if target.is_symlink() or not target.is_dir():
            raise RuntimeError(f"Unsafe internal data path: {target}")
        if is_mountpoint(target):
            if not source.samefile(target):
                raise RuntimeError(f"Conflicting data mapping: {target}")
        elif any(target.iterdir()):
            raise RuntimeError(f"Refusing to hide existing container data: {target}")
    for source, target, _private, readonly in mounts:
        if not is_mountpoint(target):
            subprocess.run(["mount", "--bind", str(source), str(target)], check=True)
        if readonly:
            subprocess.run(["mount", "-o", "remount,bind,ro", str(target)], check=True)
    (ltfs / "work").mkdir(parents=True, exist_ok=True)


def main():
    env = container_environment(os.environ)
    environment_config = systemd_environment_line(env)
    devices = configured_devices()
    if devices is None:
        raise RuntimeError("Explicit ST/NST/SG devices are required in Docker")
    serial = os.environ.get("TAPE_MONITOR_EXPECTED_DRIVE_SERIAL", "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{4,64}", serial) or serial.startswith("REPLACE_"):
        raise RuntimeError("A real expected drive serial is required")
    parents = []
    for device in devices:
        info = os.stat(device)
        if not stat.S_ISCHR(info.st_mode):
            raise RuntimeError(f"Not a character device: {device}")
        parents.append((Path(f"/sys/dev/char/{os.major(info.st_rdev)}:{os.minor(info.st_rdev)}") / "device").resolve(strict=True))
    if len(set(parents)) != 1:
        raise RuntimeError("ST/NST/SG nodes are not the same physical device")
    inquiry = subprocess.run(["sg_inq", "--page=0x80", devices[2]], capture_output=True,
                             text=True, timeout=15, check=True)
    match = re.search(r"Unit serial number:\s*(\S+)", inquiry.stdout)
    if not match or match.group(1) != serial:
        raise RuntimeError("Drive serial does not match; refusing to start")

    # A cgroup namespace rooted at this container's delegated subtree is mandatory.
    # Never bind the host cgroup filesystem or its systemd/D-Bus sockets here.
    if Path("/proc/self/cgroup").read_text().strip() != "0::/":
        raise RuntimeError("A private cgroup v2 namespace is required")
    if any((Path("/sys/fs/cgroup") / name).exists() for name in ("system.slice", "user.slice", "init.scope")):
        raise RuntimeError("Refusing a pre-existing/host cgroup hierarchy")
    subprocess.run(["mount", "-o", "remount,rw", "/sys/fs/cgroup"], check=True)
    subprocess.run(["mount", "--make-rshared", "/"], check=True)

    prepare_storage()
    Path("/mnt/tape-ltfs").mkdir(parents=True, exist_ok=True)

    # DefaultEnvironment reaches transient systemd-run workers as well as the UI.
    config = Path("/etc/systemd/system.conf.d/10-tape-environment.conf")
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(environment_config)
    print(f"Verified drive {serial}: {devices}; starting container-local systemd", flush=True)
    os.execv("/sbin/init", ["/sbin/init"])


if __name__ == "__main__":
    main()
