"""Command line entry points for deployment and real-machine verification."""

from __future__ import annotations

import argparse
import contextlib
import getpass
import hashlib
import json
import os
import secrets
import sys
import time
import uuid
from dataclasses import replace
from pathlib import Path

from app import __version__
from app.config import Settings, ensure_runtime_directories, load_settings
from app.errors import AppError, ValidationError


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="nasbackup",
        description="TrueNAS -> 115 encrypted backup service modules",
    )
    parser.add_argument("--config", default=None, help="path to config.toml")
    parser.add_argument("--version", action="version", version=__version__)
    sub = parser.add_subparsers(dest="command", required=True)

    init = sub.add_parser("init", help="create runtime directories and print next steps")
    init.add_argument("--admin-user", default="", help="create/reset an admin user")
    init.add_argument("--password-stdin", action="store_true")

    serve = sub.add_parser("serve", help="run the Web management console")
    serve.add_argument("--host", default=None)
    serve.add_argument("--port", type=int, default=None)
    serve.add_argument("--reload", action="store_true")

    admin = sub.add_parser("admin", help="administrator account maintenance")
    admin_sub = admin.add_subparsers(dest="admin_command", required=True)
    password = admin_sub.add_parser("set-password", help="create or reset the single admin")
    password.add_argument("--username", default=None)
    password.add_argument("--password-stdin", action="store_true")

    hash_cmd = sub.add_parser("hash", help="compute SHA1/BLAKE3 fingerprint of a file")
    hash_cmd.add_argument("path")
    hash_cmd.add_argument("--json", action="store_true")

    zfs = sub.add_parser("zfs", help="ZFS adapter checks")
    zfs_sub = zfs.add_subparsers(dest="zfs_command", required=True)
    zfs_check = zfs_sub.add_parser("check", help="check CLI/device/dataset/snapshot path")
    zfs_check.add_argument("--dataset", default=None)

    cloud = sub.add_parser("115", help="115 Open API operations")
    cloud_sub = cloud.add_subparsers(dest="cloud_command", required=True)
    import_token = cloud_sub.add_parser(
        "import-token", help="import AccessToken/RefreshToken from token.yaml"
    )
    import_token.add_argument("--file", default="token.yaml")
    authorize = cloud_sub.add_parser("authorize", help="print the OAuth authorization URL")
    authorize.add_argument("--state", default=None)
    exchange = cloud_sub.add_parser("exchange", help="exchange an authorization code")
    exchange.add_argument("--code", required=True)
    exchange.add_argument("--state", default=None)
    exchange.add_argument("--expected-state", default=None)
    status = cloud_sub.add_parser("status", help="show token/account status")
    status.add_argument("--user-info", action="store_true")
    cloud_sub.add_parser("refresh", help="force a serialized token refresh")
    selftest = cloud_sub.add_parser(
        "selftest", help="upload/download/delete a test file in a temporary 115 folder"
    )
    selftest.add_argument("--root-id", default="0")
    selftest.add_argument("--size", type=int, default=300_000)
    selftest.add_argument("--multipart", action="store_true")
    selftest.add_argument("--keep", action="store_true")

    keys = sub.add_parser("keys", help="recovery pack export/import")
    keys_sub = keys.add_subparsers(dest="keys_command", required=True)
    keys_export = keys_sub.add_parser("export")
    keys_export.add_argument("--repo", required=True)
    keys_export.add_argument("--out", required=True)
    keys_export.add_argument("--passphrase-stdin", action="store_true")
    keys_import = keys_sub.add_parser("import")
    keys_import.add_argument("--repo", required=True)
    keys_import.add_argument("--file", required=True)
    keys_import.add_argument("--passphrase-stdin", action="store_true")

    backup = sub.add_parser("backup", help="execute a backup task")
    backup_sub = backup.add_subparsers(dest="backup_command", required=True)
    backup_run = backup_sub.add_parser("run")
    backup_run.add_argument("--repo", required=True)

    restore = sub.add_parser("restore", help="restore files from a snapshot")
    restore_sub = restore.add_subparsers(dest="restore_command", required=True)
    restore_run = restore_sub.add_parser("run")
    restore_run.add_argument("--repo", required=True)
    restore_run.add_argument("--snapshot", default=None)
    restore_run.add_argument("--target", required=True)
    restore_run.add_argument("--path", default="/", help="subtree prefix to restore")
    restore_run.add_argument("--overwrite", action="store_true")
    restore_run.add_argument("--apply-owner", action="store_true")
    restore_run.add_argument("--root-mode", action="store_true")

    repo = sub.add_parser("repo", help="repository registry")
    repo_sub = repo.add_subparsers(dest="repo_command", required=True)
    repo_sub.add_parser("list", help="list repositories")

    remote = sub.add_parser("remote", help="remote snapshot maintenance")
    remote_sub = remote.add_subparsers(dest="remote_command", required=True)
    for name in ("status", "compact", "gc", "verify", "reconcile", "cleanup-history"):
        item = remote_sub.add_parser(name)
        item.add_argument("--repo", required=True)
        if name == "compact":
            item.add_argument("--max", type=int, default=None)
    pin = remote_sub.add_parser("pin", help="pin a catalog generation for restore")
    pin.add_argument("--repo", required=True)
    pin.add_argument("--generation", type=int, required=True)
    pin.add_argument("--reason", default="")
    unpin = remote_sub.add_parser("unpin", help="release a restore pin")
    unpin.add_argument("--repo", required=True)
    unpin.add_argument("--pin-id", required=True)

    args = parser.parse_args(args=argv)
    try:
        settings = load_settings(args.config)
        ensure_runtime_directories(settings)
        _configure_logging(settings)
        return _dispatch(args, settings)
    except AppError as exc:
        print(f"error: {exc.message}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130


def _dispatch(args: argparse.Namespace, settings: Settings) -> int:
    if args.command == "init":
        return _cmd_init(args, settings)
    if args.command == "serve":
        return _cmd_serve(args, settings)
    if args.command == "admin":
        return _cmd_admin(args, settings)
    if args.command == "hash":
        return _cmd_hash(args)
    if args.command == "zfs":
        return _cmd_zfs(args, settings)
    if args.command == "115":
        return _cmd_115(args, settings)
    if args.command == "keys":
        return _cmd_keys(args, settings)
    if args.command == "backup":
        return _cmd_backup(args, settings)
    if args.command == "restore":
        return _cmd_restore(args, settings)
    if args.command == "repo":
        return _cmd_repo(args, settings)
    if args.command == "remote":
        return _cmd_remote(args, settings)
    raise ValidationError(f"unknown command {args.command}")


def _cmd_init(args: argparse.Namespace, settings: Settings) -> int:
    settings.paths.ensure()
    print(f"data directory: {settings.paths.data_dir}")
    print(f"database directory: {settings.paths.database_dir}")
    print(f"config file: {settings.source_path or settings.base_dir / 'config/config.toml'}")
    if args.admin_user:
        _admin_password(args.admin_user, args.password_stdin, settings)
    print("Next: configure config/config.toml, then run `nasbackup serve`.")
    print("For first-run Web setup an admin is created in the browser if none exists.")
    return 0


def _cmd_serve(args: argparse.Namespace, settings: Settings) -> int:
    import uvicorn

    from app.web.app import create_app

    app = create_app(settings=settings)
    uvicorn.run(
        app,
        host=args.host or settings.web.host,
        port=int(args.port or settings.web.port),
        log_level=settings.logging.level.lower(),
        access_log=False,
    )
    return 0


def _cmd_admin(args: argparse.Namespace, settings: Settings) -> int:
    if args.admin_command == "set-password":
        _admin_password(args.username, args.password_stdin, settings)
        return 0
    return 2


def _admin_password(
    username: str | None, password_stdin: bool, settings: Settings
) -> None:
    from app.web.auth import AuthStore

    store = AuthStore(settings.paths.state_dir / "auth.sqlite")
    if store.has_admin():
        target = store.admin_username() or ""
        if username and username != target:
            raise ValidationError(
                f"single administrator is {target!r}; refusing to create another"
            )
        if not password_stdin:
            raise ValidationError(
                "administrator already exists; use --password-stdin for a CLI reset"
            )
        password = _read_password(password_stdin)
        store.set_admin_password(target, password)
        print("administrator password reset")
        return
    name = username or input("admin username: ").strip()
    password = _read_password(password_stdin)
    store.create_admin(name, password)
    print(f"administrator {name!r} created")


def _read_password(stdin: bool) -> str:
    if stdin:
        value = sys.stdin.readline().rstrip("\n")
    else:
        value = getpass.getpass("password: ")
        confirm = getpass.getpass("confirm password: ")
        if value != confirm:
            raise ValidationError("passwords do not match")
    if len(value) < 8:
        raise ValidationError("password must be at least 8 characters")
    return value


def _cmd_hash(args: argparse.Namespace) -> int:
    from app.hasher import Fingerprinter

    fingerprint = Fingerprinter().hash_file(args.path)
    if args.json:
        print(
            json.dumps(
                {
                    "size": fingerprint.size,
                    "sha1": fingerprint.sha1,
                    "blake3": fingerprint.blake3,
                    "prefix_sha1": fingerprint.prefix_sha1,
                    "prefix_size": fingerprint.prefix_size,
                },
                indent=2,
            )
        )
    else:
        print(f"size      {fingerprint.size}")
        print(f"sha1      {fingerprint.sha1}")
        print(f"blake3    {fingerprint.blake3}")
        print(f"preid     {fingerprint.prefix_sha1} ({fingerprint.prefix_size} bytes)")
    return 0


def _cmd_zfs(args: argparse.Namespace, settings: Settings) -> int:
    from app.snapshot.zfs import ZfsAdapter

    dataset = args.dataset or settings.zfs.dataset
    zfs_settings = replace(settings.zfs, dataset=dataset)
    environment = ZfsAdapter(zfs_settings).check_environment()
    print(f"ok: {environment.ok}")
    print(f"zfs version: {environment.zfs_version or '-'}")
    print(f"/dev/zfs present: {environment.device_present}")
    print(f"dataset guid: {environment.dataset_guid or '-'}")
    print(f"mountpoint: {environment.mountpoint or '-'}")
    print(f"snapdir: {environment.snapdir or '-'}")
    print(f"snapshot dir readable: {environment.snapshot_dir_readable}")
    for problem in environment.problems:
        print(f"problem: {problem}")
    return 0 if environment.ok else 1


def _cmd_115(args: argparse.Namespace, settings: Settings) -> int:
    from app.web.runtime import RuntimeStore

    effective = RuntimeStore(settings.paths.state_dir / "runtime.json").apply(settings)
    cloud = effective.cloud115
    command = args.cloud_command
    if command == "import-token":
        return _import_token(settings, args.file)
    if command == "status":
        return _cloud_status(settings, args.user_info)
    from app.cloud115.token import TokenManager

    manager = TokenManager(cloud)
    try:
        if command == "authorize":
            url, state = manager.authorization_url(state=args.state)
            print(url)
            print(f"state: {state}")
            return 0
        if command == "exchange":
            tokens = manager.exchange_code(
                args.code, state=args.state, expected_state=args.expected_state
            )
            print(f"authorized; access token expires in {int(tokens.expires_in)}s")
            return 0
        if command == "refresh":
            tokens = manager.refresh(force=True)
            print(f"refreshed; expires in {int(tokens.expires_in)}s")
            return 0
        if command == "selftest":
            return _cloud_selftest(effective, args)
    finally:
        manager.close()
    return 2


def _import_token(settings: Settings, source: str) -> int:
    from app.cloud115.token import TokenSet, TokenStore

    path = Path(source)
    if not path.exists():
        raise ValidationError(f"token file not found: {path}")
    values: dict[str, str] = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = (part.strip() for part in line.split("=", 1))
        values[key] = value
    if "AccessToken" not in values or "RefreshToken" not in values:
        raise ValidationError("token file must contain AccessToken and RefreshToken")
    try:
        expires_in = float(values.get("ExpiresIn", "7200"))
    except ValueError:
        expires_in = 7200.0
    now = time.time()
    store = TokenStore(settings.cloud115.token_file)
    store.save(
        TokenSet(
            access_token=values["AccessToken"],
            refresh_token=values["RefreshToken"],
            expires_at=now + max(60.0, expires_in - 60),
            obtained_at=now,
            last_refresh_at=now - 120,
        )
    )
    os.chmod(settings.cloud115.token_file, 0o600)
    print(f"tokens imported to {settings.cloud115.token_file} (mode 0600)")
    return 0


def _cloud_status(settings: Settings, user_info: bool) -> int:
    from app.cloud115.token import TokenManager, TokenStore

    store = TokenStore(settings.cloud115.token_file)
    tokens = store.load()
    if tokens is None:
        print("no tokens stored")
        return 1
    print(f"authorized: {not tokens.auth_required}")
    print(f"expires at: {time.strftime('%Y-%m-%d %H:%M:%SZ', time.gmtime(tokens.expires_at))}")
    if tokens.last_error:
        print(f"last error: {tokens.last_error}")
    if user_info:
        from app.cloud115.api import Open115Client

        tokens_manager = TokenManager(settings.cloud115)
        client = Open115Client(settings.cloud115, tokens=tokens_manager)
        try:
            info = client.user_info()
            print(f"user: {info.user_name} ({info.user_id})")
            print(f"vip: {info.vip_level}")
            print(
                f"space: {info.used_bytes} used / {info.total_bytes} total "
                f"({info.remain_bytes} remaining)"
            )
        finally:
            client.close()
            tokens_manager.close()
    return 0


def _cloud_selftest(settings: Settings, args: argparse.Namespace) -> int:
    from app.cloud115.api import Open115Client
    from app.cloud115.download import DownloadManager
    from app.cloud115.storage import Cloud115ObjectStorage
    from app.cloud115.token import TokenManager
    from app.cloud115.upload import UploadManager, UploadRequest
    from app.utils.streams import BytesPayloadSource


    cloud = settings.cloud115
    if args.multipart:
        cloud = replace(
            cloud,
            multipart_threshold_bytes=1024 * 1024,
            multipart_part_size_bytes=1024 * 1024,
        )
        size = max(args.size, 2 * 1024 * 1024 + 12345)
    else:
        size = max(1, args.size)
    data = os.urandom(size)
    sha1 = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    tokens = TokenManager(cloud)
    client = Open115Client(cloud, tokens=tokens)
    uploader = UploadManager(client, settings=cloud)
    downloader = DownloadManager(client, settings=cloud)
    storage = Cloud115ObjectStorage(client, uploader, downloader)
    folder = None
    file_id = None
    try:
        info = client.user_info()
        print(f"user: {info.user_name} ({info.user_id}), vip {info.vip_level}")
        folder = client.folder_add(args.root_id, f"nasbackup-selftest-{secrets.token_hex(4)}")
        print(f"test folder: {folder.name} ({folder.file_id})")
        result = uploader.upload(
            UploadRequest(
                "selftest.bin", folder.file_id, BytesPayloadSource(data), sha1
            )
        )
        file_id = result.file_id
        print(f"uploaded: {result.method} file_id={file_id} size={result.size}")
        downloaded = storage.download_bytes(
            file_id, expected_size=size, expected_sha1=sha1
        )
        if downloaded != data:
            raise ValidationError("download content mismatch")
        print("download + SHA1 verification: ok")
        print("delete request accepted; verifying")
        client.delete_files(folder.file_id, [file_id])
        file_id = None
    finally:
        if file_id and folder is not None:
            with contextlib.suppress(Exception):
                client.delete_files(folder.file_id, [file_id])
        if folder is not None and not args.keep:
            with contextlib.suppress(Exception):
                client.delete_files("0", [folder.file_id])
        client.close()
        uploader.close()
        downloader.close()
        tokens.close()
    print("selftest: ok")
    return 0


def _cmd_repo(args: argparse.Namespace, settings: Settings) -> int:
    from app.web.registry import RepositoryRegistry

    registry = RepositoryRegistry(settings.paths.state_dir / "repositories.json")
    if args.repo_command == "list":
        records = registry.list()
        if not records:
            print("no repositories")
            return 0
        for record in records:
            print(
                f"{record.repo_id}  {record.status:9}  {record.dataset:30}  "
                f"max={record.max_remote_snapshots or 'all'}  {record.name}"
            )
        return 0
    return 2


def _cmd_remote(args: argparse.Namespace, settings: Settings) -> int:
    from app.database.index import IndexStore
    from app.database.ledger import LedgerStore
    from app.database.manager import Database
    from app.snapshot.catalog import CatalogCodec
    from app.snapshot.layout import RemoteLayout
    from app.snapshot.remote import RemoteSnapshotService
    from app.snapshot.stream import derive_repo_key
    from app.web.registry import RepositoryRegistry
    from app.web.runtime import RuntimeStore

    effective = RuntimeStore(settings.paths.state_dir / "runtime.json").apply(settings)
    registry = RepositoryRegistry(effective.paths.state_dir / "repositories.json")
    record = registry.get(args.repo)
    database = Database(record.db_path, create=False)
    index = IndexStore(database, record.repo_id)
    ledger_path = Path(record.db_path).with_name(
        f"{Path(record.db_path).stem}.ledger{Path(record.db_path).suffix}"
    )
    ledger_db = Database(ledger_path, create=False)
    ledger = LedgerStore(ledger_db, record.repo_id)
    if args.remote_command == "status":
        _print_repo_status(record, index, ledger)
        return 0
    if args.remote_command == "unpin":
        released = ledger.release_pin(args.pin_id)
        ledger.set_config(f"pin_generation:{args.pin_id}", None)
        print(f"released: {released}")
        return 0
    if args.remote_command == "pin":
        pin_id = f"cli-{uuid.uuid4().hex[:10]}"
        ledger.create_pin(
            pin_id=pin_id,
            reason=args.reason or f"catalog generation {args.generation}",
        )
        ledger.set_config(f"pin_generation:{pin_id}", int(args.generation))
        print(pin_id)
        return 0

    from app.cloud115.api import Open115Client
    from app.cloud115.download import DownloadManager
    from app.cloud115.storage import Cloud115ObjectStorage
    from app.cloud115.token import TokenManager
    from app.cloud115.upload import UploadManager

    tokens = TokenManager(effective.cloud115)
    client = Open115Client(effective.cloud115, tokens=tokens)
    uploader = UploadManager(client, settings=effective.cloud115)
    downloader = DownloadManager(client, settings=effective.cloud115)
    storage = Cloud115ObjectStorage(client, uploader, downloader)
    try:
        layout = RemoteLayout.load(ledger) or RemoteLayout.ensure(
            storage=storage,
            ledger=ledger,
            repo_id=record.repo_id,
            root_id=record.remote_root_id,
        )
        master_key = RuntimeStore(
            effective.paths.state_dir / "runtime.json"
        ).repo_key()
        repo_key = (
            derive_repo_key(master_key, record.repo_id) if master_key else None
        )
        service = RemoteSnapshotService(
            repo_id=record.repo_id,
            storage=storage,
            ledger=ledger,
            index=index,
            layout=layout,
            work_dir=effective.paths.temp_dir / "remote" / record.repo_id,
            retention=effective.retention,
            codec=CatalogCodec(repo_key, allow_plaintext=True),
        )
        if args.remote_command == "compact":
            result = service.set_max_remote_snapshots(args.max)
            print(json.dumps(result.__dict__ if result else {"performed": False}, default=list))
        elif args.remote_command == "gc":
            report = service.collect_garbage()
            print(json.dumps(report.__dict__, default=list))
        elif args.remote_command == "verify":
            print(json.dumps(service.scan_integrity(), indent=2, default=list))
        elif args.remote_command == "cleanup-history":
            result = service.cleanup_incomplete_history()
            if result.get("performed") or result.get("invalid_catalogs"):
                for _ in range(8):
                    report = service.collect_garbage()
                    if report.blocked or (report.waiting == 0 and report.deleted == 0):
                        break
            print(json.dumps(result, indent=2, default=list))
        elif args.remote_command == "reconcile":
            print(json.dumps(service.recover_commits(), indent=2, default=list))
        return 0
    finally:
        client.close()
        uploader.close()
        downloader.close()
        tokens.close()


def _print_repo_status(record, index, ledger) -> None:
    from app.utils.time import ns_to_iso

    meta = index.meta()
    stats = index.stats()
    print(f"repository: {record.name} ({record.repo_id})")
    print(f"dataset: {record.dataset} guid={record.source_dataset_guid}")
    print(f"status: {record.status}")
    print(f"index generation: {meta.generation} commit={meta.commit_id}")
    print(f"snapshots: {stats.snapshot_count} paths={stats.path_count} objects={stats.object_count}")
    print(f"latest commit: {ledger.commit_by_generation(meta.generation or 0)}")
    for snapshot in index.list_snapshots():
        print(
            f"  #{snapshot.commit_order} {snapshot.snapshot_id} "
            f"{snapshot.snapshot_type} {ns_to_iso(snapshot.source_created_at_ns)}"
        )



def _open_repo_cli(settings: Settings, repo_id: str):
    from app.database.index import IndexStore
    from app.database.ledger import LedgerStore
    from app.database.manager import Database
    from app.web.registry import RepositoryRegistry
    from app.web.runtime import RuntimeStore

    effective = RuntimeStore(settings.paths.state_dir / "runtime.json").apply(settings)
    registry = RepositoryRegistry(effective.paths.state_dir / "repositories.json")
    record = registry.get(repo_id)
    database = Database(record.db_path, create=False)
    index = IndexStore(database, repo_id)
    ledger_path = Path(record.db_path).with_name(
        f"{Path(record.db_path).stem}.ledger{Path(record.db_path).suffix}"
    )
    ledger_db = Database(ledger_path, create=False)
    ledger = LedgerStore(ledger_db, repo_id)
    return effective, record, database, index, ledger, registry


def _cloud_bundle(effective: Settings):
    from app.cloud115.api import Open115Client
    from app.cloud115.download import DownloadManager
    from app.cloud115.storage import Cloud115ObjectStorage
    from app.cloud115.token import TokenManager
    from app.cloud115.upload import UploadManager

    cloud = effective.cloud115
    tokens = TokenManager(cloud)
    client = Open115Client(cloud, tokens=tokens)
    uploader = UploadManager(client, settings=cloud)
    downloader = DownloadManager(client, settings=cloud)
    storage = Cloud115ObjectStorage(client, uploader, downloader)
    return tokens, client, uploader, downloader, storage


def _repo_key_for(effective: Settings, repo_id: str) -> bytes | None:
    from app.snapshot.stream import derive_repo_key
    from app.web.runtime import RuntimeStore

    master = RuntimeStore(effective.paths.state_dir / "runtime.json").repo_key()
    return derive_repo_key(master, repo_id) if master else None


def _read_passphrase(from_stdin: bool, prompt: str) -> str:
    value = (
        sys.stdin.readline().rstrip("\n")
        if from_stdin
        else getpass.getpass(prompt)
    )
    if len(value) < 12:
        raise ValidationError("recovery passphrase must be at least 12 characters")
    return value


def _cmd_keys(args: argparse.Namespace, settings: Settings) -> int:
    from app.crypto.keys import (
        create_recovery_pack,
        extract_master_key,
        key_payload,
        open_recovery_pack,
    )
    from app.web.runtime import RuntimeStore

    effective, record, database, index, ledger, registry = _open_repo_cli(
        settings, args.repo
    )
    runtime = RuntimeStore(effective.paths.state_dir / "runtime.json")
    try:
        if args.keys_command == "export":
            master = runtime.repo_key()
            if master is None:
                raise ValidationError("repository key is not configured")
            catalogs = [
                {
                    "generation": commit.generation,
                    "commit_id": commit.commit_id,
                    "digest": commit.catalog_digest,
                }
                for commit in ledger.list_commits(16)
            ]
            passphrase = _read_passphrase(
                args.passphrase_stdin, "Recovery passphrase: "
            )
            data = create_recovery_pack(
                passphrase,
                key_payload(
                    repo_id=record.repo_id,
                    remote_root_id=record.remote_root_id,
                    master_key=master,
                    catalogs=catalogs,
                ),
            )
            target = Path(args.out)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            os.chmod(target, 0o600)
            print(f"wrote recovery pack: {target}")
            return 0
        passphrase = _read_passphrase(args.passphrase_stdin, "Recovery passphrase: ")
        payload = open_recovery_pack(
            passphrase, Path(args.file).read_bytes()
        )
        if str(payload.get("remote_root_id")) != record.remote_root_id:
            raise ValidationError("recovery pack remote root does not match repository")
        master = extract_master_key(payload, record.repo_id)
        runtime.save_repo_key(master.hex())
        print("recovery pack imported; repository key updated")
        return 0
    finally:
        ledger.close() if hasattr(ledger, "close") else None
        database.close()


def _cmd_backup(args: argparse.Namespace, settings: Settings) -> int:
    from app.backup.engine import BackupExecutor
    from app.snapshot.layout import RemoteLayout
    from app.snapshot.zfs import ZfsAdapter

    effective, record, database, index, ledger, registry = _open_repo_cli(
        settings, args.repo
    )
    tokens = client = uploader = downloader = storage = None
    try:
        tokens, client, uploader, downloader, storage = _cloud_bundle(effective)
        layout = RemoteLayout.load(ledger) or RemoteLayout.ensure(
            storage=storage, ledger=ledger, repo_id=record.repo_id,
            root_id=record.remote_root_id,
        )
        key = _repo_key_for(effective, record.repo_id)

        def progress(phase: str, done: int, total: int, message: str) -> None:
            print(f"[{phase}] {done}/{total} {message}", flush=True)

        outcome = BackupExecutor(
            repo_id=record.repo_id,
            dataset=record.dataset,
            source_subdir=record.source_subdir,
            database=database,
            index=index,
            ledger=ledger,
            layout=layout,
            storage=storage,
            zfs=ZfsAdapter(replace(effective.zfs, dataset=record.dataset)),
            settings=effective,
            repo_key=key,
            work_dir=effective.paths.temp_dir / "backup" / record.repo_id,
            progress=progress,
            full_hash_interval_days=record.full_hash_interval_days,
            expected_dataset_guid=record.source_dataset_guid,
        ).run()
        registry.record_backup_result(record.repo_id, status="COMPLETED")
        message = (
            f"backup committed: generation={outcome.generation} "
            f"task={outcome.task_id} files={outcome.files} "
            f"uploaded={outcome.uploaded_objects} bytes={outcome.bytes_uploaded}"
        )
        print(message)
        with contextlib.suppress(Exception):
            from app.web.alerts import AlertService

            AlertService(
                effective.paths.log_dir / "alerts.jsonl",
                settings=effective.alerts,
            ).emit(
                "BACKUP_COMPLETED",
                severity="INFO",
                repo_id=record.repo_id,
                message=message,
                sync=True,
            )
        return 0
    except BaseException as exc:
        with contextlib.suppress(Exception):
            registry.record_backup_result(
                args.repo, status="FAILED", error=getattr(exc, "message", str(exc))
            )
            from app.web.alerts import AlertService

            AlertService(
                effective.paths.log_dir / "alerts.jsonl",
                settings=effective.alerts,
            ).emit(
                "BACKUP_FAILED",
                severity="ERROR",
                repo_id=record.repo_id,
                message=getattr(exc, "message", f"{type(exc).__name__}: {exc}"),
                sync=True,
            )
        raise
    finally:
        for item in (storage, downloader, uploader, client, tokens):
            if item is not None:
                with contextlib.suppress(Exception):
                    item.close()


def _cmd_restore(args: argparse.Namespace, settings: Settings) -> int:
    from app.restore.engine import RestoreExecutor

    effective, record, database, index, ledger, registry = _open_repo_cli(
        settings, args.repo
    )
    tokens = client = uploader = downloader = storage = None
    try:
        tokens, client, uploader, downloader, storage = _cloud_bundle(effective)
        key = _repo_key_for(effective, record.repo_id)
        snapshot_id = args.snapshot or index.latest_snapshot().snapshot_id  # type: ignore[union-attr]
        prefix = args.path.encode("utf-8", "surrogateescape")
        report = RestoreExecutor(
            index=index,
            storage=storage,
            repository_key=key,
            target_root=args.target,
            overwrite=args.overwrite,
            apply_owner=args.apply_owner,
            root_mode=args.root_mode,
        ).restore(snapshot_id, prefix=prefix)
        print(
            f"restored files={report.restored_files} dirs={report.restored_directories} "
            f"symlinks={report.restored_symlinks}"
        )
        for skipped in report.skipped:
            print("skipped:", skipped)
        for failure in report.failures:
            print("failure:", failure, file=sys.stderr)
        return 0 if not report.failures else 1
    finally:
        for item in (storage, downloader, uploader, client, tokens):
            if item is not None:
                with contextlib.suppress(Exception):
                    item.close()


def _configure_logging(settings: Settings) -> None:
    import logging
    from logging.handlers import RotatingFileHandler

    level = getattr(logging, settings.logging.level, logging.INFO)
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # Third-party request logs include signed download URLs and query strings;
    # keep them out of the normal log stream.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    handler = RotatingFileHandler(
        settings.paths.log_dir / settings.logging.file_name,
        maxBytes=settings.logging.max_bytes,
        backupCount=settings.logging.backups,
        encoding="utf-8",
    )
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.getLogger().addHandler(handler)


if __name__ == "__main__":
    raise SystemExit(main())
