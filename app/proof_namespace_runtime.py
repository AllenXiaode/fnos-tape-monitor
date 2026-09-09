#!/usr/bin/env python3
"""Live attestation for workers bound to one restricted proof namespace."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import select
import stat
import subprocess
import sys
import threading

import staging_cleanup

KEEPER_PROPERTIES = (
    "LoadState", "ActiveState", "SubState", "MainPID", "InvocationID",
    "ControlGroup", "ExecStart", "NoNewPrivileges", "PrivateTmp",
    "PrivateDevices", "ProtectHome", "ProtectSystem", "ReadOnlyPaths",
    "ReadWritePaths", "BindReadOnlyPaths", "TemporaryFileSystem",
    "ProtectKernelTunables", "ProtectKernelModules",
    "ProtectControlGroups", "RestrictSUIDSGID", "LockPersonality",
    "MemoryDenyWriteExecute", "RestrictAddressFamilies", "CapabilityBoundingSet",
    "AmbientCapabilities", "BindsTo", "After",
)
LTFS_PROPERTIES = ("LoadState", "ActiveState", "SubState", "MainPID", "InvocationID")


def _canonical_absolute(path: Path, *, label: str) -> str:
    raw = os.fspath(path)
    canonical = os.path.abspath(raw)
    if not os.path.isabs(raw) or raw != canonical:
        raise RuntimeError(f"{label} path is not canonical and absolute")
    return canonical


def _paths_overlap(left: str, right: str) -> bool:
    try:
        common = os.path.commonpath((left, right))
    except ValueError:
        return False
    return common == left or common == right


def require_disjoint_tape_writable_paths(
    mount_dir: Path,
    writable_paths: tuple[Path, ...],
) -> tuple[str, tuple[str, ...]]:
    mount_path = _canonical_absolute(mount_dir, label="tape mount")
    writable = tuple(
        _canonical_absolute(path, label="keeper writable")
        for path in writable_paths
    )
    if len(set(writable)) != len(writable):
        raise RuntimeError("keeper writable allowlist contains duplicate paths")
    if any(_paths_overlap(mount_path, candidate) for candidate in writable):
        raise RuntimeError("keeper writable path overlaps the tape mount tree")
    return mount_path, writable


def require_hidden_volume_layout(
    app_dir: Path,
    hidden_root: Path,
    mount_path: str,
    writable_paths: tuple[str, ...],
) -> tuple[str, str]:
    app_path = _canonical_absolute(app_dir, label="application")
    hidden_path = _canonical_absolute(hidden_root, label="hidden volume root")
    if hidden_path == "/" or any(character.isspace() for character in app_path + hidden_path):
        raise RuntimeError("hidden volume layout is unsafe")
    try:
        common = os.path.commonpath((app_path, hidden_path))
    except ValueError as exc:
        raise RuntimeError("application is outside the hidden volume root") from exc
    if common != hidden_path or app_path == hidden_path:
        raise RuntimeError("application is outside the hidden volume root")
    if _paths_overlap(hidden_path, mount_path):
        raise RuntimeError("hidden volume root overlaps the tape mount tree")
    for candidate in writable_paths:
        if _paths_overlap(hidden_path, candidate):
            try:
                writable_common = os.path.commonpath((app_path, candidate))
            except ValueError as exc:
                raise RuntimeError("hidden-volume writable path is outside the application tree") from exc
            if writable_common != app_path:
                raise RuntimeError("hidden-volume writable path is outside the application tree")
    return app_path, hidden_path


_PATH_OPEN_FLAGS = (
    os.O_RDONLY
    | getattr(os, "O_CLOEXEC", 0)
    | getattr(os, "O_NOFOLLOW", 0)
    | getattr(os, "O_NONBLOCK", 0)
)
_DIRECTORY_OPEN_FLAGS = _PATH_OPEN_FLAGS | os.O_DIRECTORY


def _identity(info: os.stat_result) -> tuple[int, int, int]:
    return (int(info.st_dev), int(info.st_ino), stat.S_IFMT(info.st_mode))


def _open_path_binding(path: Path) -> tuple[int, tuple[tuple[int, int, int], ...]]:
    canonical = _canonical_absolute(path, label="authority")
    current = os.open("/", _DIRECTORY_OPEN_FLAGS)
    binding = [_identity(os.fstat(current))]
    try:
        components = tuple(part for part in canonical.split("/") if part)
        for index, component in enumerate(components):
            flags = _PATH_OPEN_FLAGS if index == len(components) - 1 else _DIRECTORY_OPEN_FLAGS
            child = os.open(component, flags, dir_fd=current)
            os.close(current)
            current = child
            binding.append(_identity(os.fstat(current)))
        return current, tuple(binding)
    except BaseException:
        os.close(current)
        raise


def _directory_authority_stat(path: Path) -> os.stat_result:
    descriptor, _binding = _open_path_binding(path)
    try:
        return os.fstat(descriptor)
    finally:
        os.close(descriptor)


def require_proof_namespace_writable_ownership(
    app_dir: Path,
    staging_dir: Path,
    privileged_dirs: tuple[Path, ...],
    *,
    effective_uid: int | None = None,
    effective_gid: int | None = None,
) -> None:
    """Validate the split FnOS ownership model without trusting writable peers.

    FnOS owns both APP_DIR and its staging subtree as the appliance user, while
    the root monitor owns jobs/checksums.  Matching the staging owner to the
    already trusted application owner preserves that deployment boundary;
    In the controlled split-owner deployment, APP remains 0750 while STAGING
    is 0770 for the root-group, capability-restricted verify/cleanup workers.
    """
    expected_euid = os.geteuid() if effective_uid is None else effective_uid
    expected_egid = os.getegid() if effective_gid is None else effective_gid
    if (
        type(expected_euid) is not int or expected_euid < 0
        or type(expected_egid) is not int or expected_egid < 0
    ):
        raise RuntimeError("proof namespace effective identity is invalid")
    app_info = _directory_authority_stat(app_dir)
    staging_info = _directory_authority_stat(staging_dir)
    group_write = stat.S_IWGRP
    world_access = stat.S_IRWXO
    if (
        not stat.S_ISDIR(app_info.st_mode)
        or not stat.S_ISDIR(staging_info.st_mode)
        or app_info.st_mode & (group_write | world_access)
        or staging_info.st_mode & world_access
        or staging_info.st_uid != app_info.st_uid
    ):
        raise RuntimeError("proof namespace staging directory ownership is unsafe")
    if app_info.st_uid != expected_euid:
        required_app_group_access = stat.S_IRGRP | stat.S_IXGRP
        required_staging_group_access = stat.S_IRGRP | stat.S_IWGRP | stat.S_IXGRP
        if (
            app_info.st_gid != expected_egid
            or staging_info.st_gid != expected_egid
            or app_info.st_mode & required_app_group_access != required_app_group_access
            or staging_info.st_mode & required_staging_group_access != required_staging_group_access
        ):
            raise RuntimeError("proof namespace staging directory access is unsafe")
    elif staging_info.st_mode & group_write:
        raise RuntimeError("proof namespace staging directory ownership is unsafe")
    for directory in privileged_dirs:
        info = _directory_authority_stat(directory)
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != expected_euid
            or info.st_mode & (group_write | stat.S_IWOTH)
        ):
            raise RuntimeError("proof namespace privileged directory ownership is unsafe")


class PathBindingLease:
    """Hold an authority object and detect no-follow parent/path replacement."""

    def __init__(self, path: Path) -> None:
        self.path = Path(_canonical_absolute(path, label="authority"))
        self._fd, self.binding = _open_path_binding(self.path)
        self._closed = False

    def payload(self) -> dict:
        return {
            "path": os.fspath(self.path),
            "chain": [list(part) for part in self.binding],
        }

    def fileno(self) -> int:
        if self._closed:
            raise RuntimeError("path binding lease is closed")
        return self._fd

    def require_live(self) -> None:
        if self._closed:
            raise RuntimeError("path binding lease is closed")
        current_fd = None
        try:
            current_fd, current = _open_path_binding(self.path)
            if current != self.binding or _identity(os.fstat(self._fd)) != self.binding[-1]:
                raise RuntimeError("proof namespace path binding changed")
        except (FileNotFoundError, NotADirectoryError, OSError) as exc:
            raise RuntimeError("proof namespace path binding is unavailable") from exc
        finally:
            if current_fd is not None:
                os.close(current_fd)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            os.close(self._fd)

    def __enter__(self) -> "PathBindingLease":
        return self

    def __exit__(self, _exc_type, _exc, _traceback) -> None:
        try:
            self.require_live()
        finally:
            self.close()


def require_physically_disjoint(
    mount_lease: PathBindingLease,
    writable_leases: tuple[PathBindingLease, ...],
) -> None:
    mount_chain = mount_lease.binding
    mount_device = mount_chain[-1][0]
    seen_final: set[tuple[int, int, int]] = set()
    for lease in writable_leases:
        chain = lease.binding
        if (
            chain[: len(mount_chain)] == mount_chain
            or mount_chain[: len(chain)] == chain
            or mount_chain[-1] in chain
            or chain[-1] in mount_chain
        ):
            raise RuntimeError("keeper writable path physically overlaps the tape mount tree")
        if chain[-1][0] == mount_device:
            raise RuntimeError("keeper writable path aliases the tape filesystem")
        if chain[-1] in seen_final:
            raise RuntimeError("keeper writable paths contain a physical alias")
        seen_final.add(chain[-1])


def path_bindings_payload(leases: tuple[PathBindingLease, ...]) -> list[dict]:
    return [lease.payload() for lease in leases]


def strict_path_bindings_payload(value: object, paths: tuple[Path, ...]) -> list[dict]:
    expected_paths = tuple(_canonical_absolute(path, label="authority") for path in paths)
    if type(value) is not list or len(value) != len(expected_paths):
        raise RuntimeError("proof namespace path-binding payload is invalid")
    normalized = []
    for raw, expected_path in zip(value, expected_paths, strict=True):
        if type(raw) is not dict or set(raw) != {"path", "chain"} or raw.get("path") != expected_path:
            raise RuntimeError("proof namespace path-binding payload is invalid")
        chain = raw.get("chain")
        if type(chain) is not list or len(chain) < 2:
            raise RuntimeError("proof namespace path-binding chain is invalid")
        normalized_chain = []
        for index, identity in enumerate(chain):
            if (
                type(identity) is not list
                or len(identity) != 3
                or any(type(part) is not int for part in identity)
                or identity[0] < 0
                or identity[1] <= 0
                or identity[2] not in {stat.S_IFDIR, stat.S_IFREG}
                or (index < len(chain) - 1 and identity[2] != stat.S_IFDIR)
            ):
                raise RuntimeError("proof namespace path-binding identity is invalid")
            normalized_chain.append(list(identity))
        normalized.append({"path": expected_path, "chain": normalized_chain})
    return normalized


def path_bindings_payload_sha256(payload: list[dict]) -> str:
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def path_bindings_sha256(leases: tuple[PathBindingLease, ...]) -> str:
    return path_bindings_payload_sha256(path_bindings_payload(leases))


def _show(unit: str, properties: tuple[str, ...]) -> dict:
    command = ["/usr/bin/systemctl", "show", unit]
    for name in properties:
        command.extend(("-p", name))
    command.append("--no-pager")
    result = subprocess.run(
        command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="strict",
        timeout=5,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError("systemd proof namespace query failed")
    fields: dict[str, str] = {}
    output = result.stdout.removesuffix("\n")
    for line in output.split("\n") if output else ():
        if not line or "=" not in line:
            raise RuntimeError("systemd proof namespace output is malformed")
        key, value = line.split("=", 1)
        if key not in properties or key in fields:
            raise RuntimeError("systemd proof namespace output is ambiguous")
        fields[key] = value.strip()
    if set(fields) != set(properties):
        raise RuntimeError("systemd proof namespace output is incomplete")
    return fields


def _proc_start_time(pid: int) -> int:
    payload = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    fields = payload.rsplit(")", 1)
    if len(fields) != 2:
        raise RuntimeError("keeper process state is malformed")
    parts = fields[1].strip().split()
    if len(parts) < 20 or not parts[19].isdigit():
        raise RuntimeError("keeper process start identity is invalid")
    return int(parts[19])


def _process_snapshot(pid: int, unit: str) -> dict:
    command_line = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
    if command_line[:2] != [b"/usr/bin/sleep", b"infinity"] or any(command_line[2:]):
        raise RuntimeError("keeper process command identity is invalid")
    namespace = os.stat(f"/proc/{pid}/ns/mnt", follow_symlinks=True)
    cgroups = Path(f"/proc/{pid}/cgroup").read_text(encoding="utf-8").splitlines()
    if not any(line.rsplit(":", 1)[-1].rstrip("/").endswith("/" + unit) for line in cgroups):
        raise RuntimeError("keeper process cgroup identity is invalid")
    return {
        "pid_start_time": _proc_start_time(pid),
        "mount_namespace_dev": int(namespace.st_dev),
        "mount_namespace_ino": int(namespace.st_ino),
    }


def policy_payload(
    fields: dict,
    mount_dir: Path,
    writable_paths: tuple[Path, ...],
    ltfs_unit: str,
    app_dir: Path,
    hidden_root: Path,
) -> dict:
    required_yes = {
        "NoNewPrivileges", "PrivateTmp", "PrivateDevices", "ProtectKernelTunables",
        "ProtectKernelModules", "ProtectControlGroups", "RestrictSUIDSGID",
        "LockPersonality", "MemoryDenyWriteExecute",
    }
    if any(fields.get(name) != "yes" for name in required_yes):
        raise RuntimeError("keeper security properties are incomplete")
    if fields.get("ProtectHome") != "yes" or fields.get("ProtectSystem") != "strict":
        raise RuntimeError("keeper filesystem policy is invalid")
    if set(fields.get("RestrictAddressFamilies", "").split()) != {"AF_UNIX"}:
        raise RuntimeError("keeper address-family policy is invalid")
    if fields.get("CapabilityBoundingSet") or fields.get("AmbientCapabilities"):
        raise RuntimeError("keeper retains capabilities")
    mount_path, writable = require_disjoint_tape_writable_paths(mount_dir, writable_paths)
    app_path, hidden_path = require_hidden_volume_layout(
        app_dir, hidden_root, mount_path, writable
    )
    expected_read_only = {
        "/run",
        mount_path,
    }
    expected_read_write = set(writable)
    expected_bind_read_only = f"{app_path}:{app_path}:rbind"
    expected_temporary_file_system = f"{hidden_path}:ro,size=1M,mode=0711"
    if set(fields.get("ReadOnlyPaths", "").split()) != expected_read_only:
        raise RuntimeError("keeper tape path is not read-only")
    if set(fields.get("ReadWritePaths", "").split()) != expected_read_write:
        raise RuntimeError("keeper writable allowlist is invalid")
    if fields.get("BindReadOnlyPaths") != expected_bind_read_only:
        raise RuntimeError("keeper application bind allowlist is invalid")
    if fields.get("TemporaryFileSystem") != expected_temporary_file_system:
        raise RuntimeError("keeper hidden-volume filesystem policy is invalid")
    if "path=/usr/bin/sleep ; argv[]=/usr/bin/sleep infinity ;" not in fields.get("ExecStart", ""):
        raise RuntimeError("keeper command policy is invalid")
    binds_to = sorted(fields.get("BindsTo", "").split())
    after = sorted(fields.get("After", "").split())
    if ltfs_unit not in binds_to or ltfs_unit not in after:
        raise RuntimeError("keeper is not bound to the LTFS service")
    return {
        "exec_start": ["/usr/bin/sleep", "infinity"],
        "protect_system": "strict",
        "protect_home": "yes",
        "required_yes": sorted(required_yes),
        "restrict_address_families": ["AF_UNIX"],
        "read_only_paths": sorted(expected_read_only),
        "read_write_paths": sorted(expected_read_write),
        "bind_read_only_paths": [app_path],
        "temporary_file_systems": [expected_temporary_file_system],
        "capability_bounding_set": [],
        "ambient_capabilities": [],
        "binds_to": binds_to,
        "after": after,
    }


def policy_sha256(
    fields: dict,
    mount_dir: Path,
    writable_paths: tuple[Path, ...],
    ltfs_unit: str,
    app_dir: Path,
    hidden_root: Path,
) -> str:
    payload = policy_payload(
        fields, mount_dir, writable_paths, ltfs_unit, app_dir, hidden_root
    )
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


class KeeperGuard:
    """Keep a pidfd lease and re-attest systemd policy at commit boundaries."""

    def __init__(
        self,
        expected: dict,
        *,
        mount_session_id: str,
        mount_dir: Path,
        writable_paths: tuple[Path, ...],
        ltfs_unit: str,
        app_dir: Path,
        hidden_root: Path,
    ) -> None:
        self.expected = staging_cleanup.strict_proof_namespace(expected, mount_session_id)
        if self.expected["ltfs_unit"] != ltfs_unit:
            raise RuntimeError("keeper LTFS unit does not match worker configuration")
        if not hasattr(os, "pidfd_open"):
            raise RuntimeError("pidfd support is required")
        self.mount_dir = mount_dir
        self.writable_paths = writable_paths
        self.ltfs_unit = ltfs_unit
        self.app_dir = app_dir
        self.hidden_root = hidden_root
        self._pidfd = None
        self._path_leases: tuple[PathBindingLease, ...] = ()
        self._revoked = threading.Event()
        self._closed = False
        try:
            mount_lease = PathBindingLease(mount_dir)
            writable_leases = tuple(PathBindingLease(path) for path in writable_paths)
            self._path_leases = (mount_lease,) + writable_leases
            require_physically_disjoint(mount_lease, writable_leases)
            if path_bindings_sha256(self._path_leases) != self.expected["path_bindings_sha256"]:
                raise RuntimeError("proof namespace path bindings do not match the frozen descriptor")
            self._pidfd = os.pidfd_open(self.expected["keeper_main_pid"], 0)
            self._watcher = threading.Thread(target=self._watch, name="proof-namespace-pidfd", daemon=True)
            self._watcher.start()
            self.require_live()
        except BaseException:
            self.close()
            raise

    def _watch(self) -> None:
        poller = select.poll()
        poller.register(self._pidfd, select.POLLIN | select.POLLHUP | select.POLLERR)
        if poller.poll():
            self._revoked.set()

    def _pidfd_is_ready(self) -> bool:
        poller = select.poll()
        poller.register(self._pidfd, select.POLLIN | select.POLLHUP | select.POLLERR)
        return bool(poller.poll(0))

    def require_live(self) -> None:
        for lease in self._path_leases:
            lease.require_live()
        if self._closed or self._revoked.is_set() or self._pidfd_is_ready():
            self._revoked.set()
            raise RuntimeError("proof namespace keeper lease has been revoked")
        current_boot = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip().lower()
        if current_boot != self.expected["boot_id"]:
            raise RuntimeError("proof namespace boot identity changed")
        namespace_dev, namespace_ino = staging_cleanup.linux_mount_namespace_identity()
        if (
            namespace_dev != self.expected["mount_namespace_dev"]
            or namespace_ino != self.expected["mount_namespace_ino"]
        ):
            raise RuntimeError("worker is outside the frozen proof namespace")
        process = _process_snapshot(self.expected["keeper_main_pid"], self.expected["unit"])
        if (
            process["pid_start_time"] != self.expected["keeper_pid_start_time_ticks"]
            or process["mount_namespace_dev"] != self.expected["mount_namespace_dev"]
            or process["mount_namespace_ino"] != self.expected["mount_namespace_ino"]
        ):
            raise RuntimeError("proof namespace keeper process identity changed")
        keeper = _show(self.expected["unit"], KEEPER_PROPERTIES)
        if (
            keeper.get("LoadState") != "loaded"
            or keeper.get("ActiveState") != "active"
            or keeper.get("SubState") != "running"
            or keeper.get("MainPID") != str(self.expected["keeper_main_pid"])
            or keeper.get("InvocationID") != self.expected["keeper_invocation_id"]
            or not keeper.get("ControlGroup", "").rstrip("/").endswith("/" + self.expected["unit"])
        ):
            raise RuntimeError("proof namespace keeper systemd identity changed")
        if policy_sha256(
            keeper,
            self.mount_dir,
            self.writable_paths,
            self.ltfs_unit,
            self.app_dir,
            self.hidden_root,
        ) != self.expected["policy_sha256"]:
            raise RuntimeError("proof namespace keeper policy changed")
        ltfs = _show(self.ltfs_unit, LTFS_PROPERTIES)
        if (
            ltfs.get("LoadState") != "loaded"
            or ltfs.get("ActiveState") != "active"
            or ltfs.get("SubState") != "running"
            or ltfs.get("InvocationID") != self.expected["ltfs_invocation_id"]
        ):
            raise RuntimeError("LTFS service lease changed")
        if self._revoked.is_set() or self._pidfd_is_ready():
            self._revoked.set()
            raise RuntimeError("proof namespace keeper exited during validation")
        for lease in self._path_leases:
            lease.require_live()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._pidfd is not None:
                os.close(self._pidfd)
                self._pidfd = None
            for lease in self._path_leases:
                lease.close()

    def __enter__(self) -> "KeeperGuard":
        return self

    def __exit__(self, _exc_type, _exc, _tb) -> None:
        self.close()


def _path_binding_probe(arguments: list[str]) -> int:
    if len(arguments) < 2 or len(arguments) > 16:
        raise RuntimeError("path-binding probe requires a bounded authority list")
    paths = tuple(Path(argument) for argument in arguments)
    leases: list[PathBindingLease] = []
    try:
        for path in paths:
            leases.append(PathBindingLease(path))
        frozen = tuple(leases)
        require_physically_disjoint(frozen[0], frozen[1:])
        for lease in frozen:
            lease.require_live()
        payload = path_bindings_payload(frozen)
        print(json.dumps({
            "bindings": payload,
            "sha256": path_bindings_payload_sha256(payload),
        }, sort_keys=True, separators=(",", ":")))
        return 0
    finally:
        for lease in leases:
            lease.close()


def main(arguments: list[str] | None = None) -> int:
    values = list(sys.argv[1:] if arguments is None else arguments)
    if not values or values[0] != "--path-bindings":
        raise RuntimeError("unsupported proof namespace runtime command")
    return _path_binding_probe(values[1:])


if __name__ == "__main__":
    raise SystemExit(main())
