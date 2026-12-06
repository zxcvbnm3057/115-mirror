"""ZFS snapshot adapter, remote catalogs and merge/GC.

The package owns host ZFS interaction (requirement 2.2) and the remote
snapshot/catalog/retention layer (requirements 4 and 8).  The CLI never uses a
shell; all ZFS commands are fixed argument arrays.
"""

from __future__ import annotations

from app.errors import ZfsHoldError
from app.snapshot.catalog import (
    Catalog,
    CatalogCodec,
    CatalogSnapshot,
    ManifestEntry,
    ManifestReader,
    ManifestWriter,
    ObjectRef,
)
from app.snapshot.layout import RemoteLayout
from app.snapshot.mock import MockZfsRunner, escape_zfs_path
from app.snapshot.remote import (
    RemoteSnapshotService,
    RetentionPlan,
)
from app.snapshot.zfs import (
    SnapshotInfo,
    ZfsAdapter,
    ZfsDiffEntry,
    ZfsDiffParseError,
    ZfsDiffType,
    ZfsEnvironment,
    ZfsPathError,
    parse_zfs_diff,
    parse_zfs_holds,
    snapshot_name,
    unescape_zfs_path,
    validate_dataset,
    validate_hold_tag,
    validate_snapshot_component,
    validate_snapshot_full_name,
)
from app.snapshot.zfs_command import CommandResult, CommandRunner, ZfsCommand, ZfsCommandError

__all__ = [
    "CommandResult",
    "CommandRunner",
    "Catalog",
    "CatalogCodec",
    "CatalogSnapshot",
    "ManifestEntry",
    "ManifestReader",
    "ManifestWriter",
    "MockZfsRunner",
    "ObjectRef",
    "RemoteLayout",
    "RemoteSnapshotService",
    "RetentionPlan",
    "SnapshotInfo",
    "ZfsAdapter",
    "ZfsCommand",
    "ZfsCommandError",
    "ZfsDiffEntry",
    "ZfsDiffParseError",
    "ZfsDiffType",
    "ZfsEnvironment",
    "ZfsHoldError",
    "ZfsPathError",
    "escape_zfs_path",
    "parse_zfs_diff",
    "parse_zfs_holds",
    "snapshot_name",
    "unescape_zfs_path",
    "validate_dataset",
    "validate_hold_tag",
    "validate_snapshot_component",
    "validate_snapshot_full_name",
]
