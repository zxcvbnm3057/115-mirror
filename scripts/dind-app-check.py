"""Target-host acceptance probe: runs only in the nested application image."""

import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
from uuid import uuid4

from app.config import load_settings


CONFIG = Path("/config/config.toml")
DATA = Path("/config/data")
RESTORE = Path("/restore")
ZFS = "/usr/local/sbin/zfs"
DATASET_RE = re.compile(r"[A-Za-z][A-Za-z0-9_.:-]*(/[A-Za-z0-9_.:-]+)+\Z")


def require(condition, error):
    if not condition:
        raise RuntimeError(error)


def zfs(*args):
    command = subprocess.run([ZFS, *args], capture_output=True, timeout=60)
    if command.returncode:
        message = command.stderr.decode(errors="replace").strip()
        raise RuntimeError(f"zfs {' '.join(args)} failed: {message}")
    return command


def prop(dataset, name):
    return zfs("get", "-Hpo", "value", name, dataset).stdout.decode().strip()


def mount(path, *, dataset_root=False):
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, right = line.split(" - ", 1)
        fields = left.split()
        target = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), fields[4])
        if target == str(path):
            fstype, source, _ = right.split()
            if dataset_root:
                require(fields[3] == "/", f"expected filesystem root at {path}, not a subdirectory")
            return fstype, source, set(fields[5].split(","))
    raise RuntimeError(f"expected exact bind mount is missing: {path}")


def verify_identity():
    require(os.getuid() == 0 and os.getgid() == 0, "inner ID must be namespace root")
    require(os.readlink("/proc/self/ns/user") != os.environ["NASB_OUTER_USERNS"],
            "application shares the outer user namespace")
    for kind in ("uid", "gid"):
        entries = [tuple(map(int, line.split())) for line in
                   Path(f"/proc/self/{kind}_map").read_text().splitlines()]
        host_id = int(os.environ[f"NASB_HOST_{kind.upper()}"])
        require(entries[0] == (0, host_id, 1), f"inner {kind} does not map to the selected host ID")
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    require(int(status["CapEff"], 16) == ((1 << 3) | (1 << 21)),
            "unexpected inner effective capabilities; expected FOWNER and SYS_ADMIN only")
    require(int(status["NoNewPrivs"]) == 1, "no-new-privileges is not in effect")
    require(stat.S_ISCHR(Path("/dev/zfs").stat().st_mode), "/dev/zfs is not a character device")
    fd = os.open("/dev/zfs", os.O_RDWR | os.O_CLOEXEC)
    os.close(fd)


def verify_dataset(dataset, directory):
    require(DATASET_RE.fullmatch(dataset), "invalid source dataset name")
    require(prop(dataset, "zoned_uid") == os.environ["NASB_HOST_UID"],
            f"{dataset} is not zoned to the selected UID")
    require(prop(dataset, "mountpoint") == str(directory),
            f"{dataset} mountpoint does not match its configured bind")
    require(prop(dataset, "snapdir") in {"hidden", "visible"}, f"{dataset} snapdir is disabled")
    fstype, fsname, options = mount(directory, dataset_root=True)
    require(fstype == "zfs" and fsname == dataset and "ro" in options,
            f"{directory} is not the expected read-only ZFS dataset bind")


def read_snapshot_root(directory, dataset, name):
    snap_dir = directory / ".zfs" / "snapshot" / name
    # Enumerating the root triggers actual lookup and a read even on an empty
    # dataset; stat alone can succeed on an unmounted virtual directory.
    with os.scandir(snap_dir) as items:
        next(items, None)
    fstype, fsname, options = mount(snap_dir, dataset_root=True)
    require(fstype == "zfs" and fsname == f"{dataset}@{name}" and "ro" in options,
            f"{snap_dir} is not the expected read-only snapshot mount")


def verify_snapshot_lifecycle(dataset, directory):
    prefix = "nasbackup-dind-probe-" + uuid4().hex
    first, second = prefix + "-1", prefix + "-2"
    hold_tag = "nasbackup-dind-probe"
    created = {}
    held = set()
    try:
        for name in (first, second):
            full = f"{dataset}@{name}"
            zfs("snapshot", full)
            # Never destroy if identity could not be recorded after creation.
            created[full] = None
            guid = prop(full, "guid")
            require(guid.isascii() and guid.isdecimal() and int(guid) > 0,
                    f"invalid GUID for {full}")
            created[full] = guid
        first_full = f"{dataset}@{first}"
        require(prop(first_full, "guid") == created[first_full],
                f"snapshot GUID changed before hold: {first_full}")
        zfs("hold", hold_tag, first_full)
        held.add(first_full)
        zfs("holds", "-H", first_full)
        read_snapshot_root(directory, dataset, first)
        zfs("diff", "-FH", *created)
    finally:
        errors = []
        for full in reversed(created):
            try:
                require(created[full] is not None and prop(full, "guid") == created[full],
                        f"snapshot GUID unknown or changed; preserved {full}")
                if full in held:
                    zfs("release", hold_tag, full)
                require(prop(full, "guid") == created[full],
                        f"snapshot GUID changed; preserved {full}")
                zfs("destroy", full)
            except (RuntimeError, subprocess.TimeoutExpired) as exc:
                errors.append(str(exc))
        require(not errors, f"startup snapshot cleanup incomplete: {'; '.join(errors)}")


def main():
    verify_identity()
    settings = load_settings(CONFIG)
    source = os.environ["NASB_ZFS_DATASET"]
    source_dir = Path(os.environ["NASB_SOURCE_DIR"])
    require(settings.zfs.enabled and not settings.zfs.mock and settings.zfs.dataset == source,
            "ZFS configuration is not real and enabled on the selected dataset")
    require(settings.zfs.binary == ZFS and settings.zfs.mount_root in {None, source_dir},
            "ZFS utility or mount_root does not match the deployment")
    require(settings.web.restore_root == RESTORE, "restore_root must be /restore")
    require(settings.paths.data_dir.resolve() == DATA, "data_dir must resolve to /config/data")
    for attr in ("database_dir", "log_dir", "temp_dir", "state_dir", "secret_dir"):
        path = getattr(settings.paths, attr).resolve()
        require(path.is_relative_to(DATA), f"{attr} must be below /config/data")
    for path in (DATA, RESTORE):
        require("rw" in mount(path)[2], f"{path} must be a writable bind mount")
        with tempfile.TemporaryFile(dir=path) as out:
            out.write(b"nasbackup-dind\n")
    zfs("version")
    verify_dataset(source, source_dir)
    verify_snapshot_lifecycle(source, source_dir)
    print("Nested ZFS acceptance passed: source identity, snapshot read, diff and cleanup.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        sys.exit(f"Nested ZFS acceptance failed: {exc}")
