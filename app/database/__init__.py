"""SQLite persistence for the backup service.

The package exposes three layers:

* :mod:`app.database.schema` -- DDL, migrations and enum-like constants.
* :mod:`app.database.manager` -- connection pragmas, backups, atomic index
  switching and the single-writer :class:`WriteQueue`.
* :mod:`app.database.index` / :mod:`app.database.ledger` -- typed data access
  for the formal index and the independent runtime ledger.

Writes are expected to be serialised by the caller through a ``WriteQueue`` (or
an exclusive maintenance phase); every write API additionally accepts a
``conn`` argument so an entire operation can participate in one transaction.
"""

from app.database.index import (
    DIFF_CLASSES,
    ContentSegment,
    DiffClass,
    DiffItem,
    EntryVersion,
    FileContent,
    IndexMeta,
    IndexStats,
    IndexStore,
    ObjectRecord,
    SnapshotDiffResult,
    SnapshotEntryRow,
    SnapshotRecord,
    ViewEntry,
    normalize_relative_path,
    prefix_bounds,
)
from app.database.ledger import (
    CatalogCommit,
    GcCandidate,
    LedgerStore,
    ObjectFault,
    RemoteOperation,
    RestoreEntry,
    RestorePin,
    TaskRecord,
)
from app.database.manager import (
    BackupResult,
    Database,
    WriteQueue,
    prepare_candidate_index,
)
from app.database.schema import (
    DB_FORMAT_VERSION,
    DDL,
    MIGRATIONS,
    SCHEMA_VERSION,
    AclType,
    EntryType,
    GcState,
    Migration,
    ObjectKind,
    Op,
    OperationOutcome,
    OperationType,
    PublishState,
    SnapshotType,
    SwitchState,
    TaskPhase,
    TaskStatus,
    apply_migrations,
    create_scan_current,
    current_schema_version,
    drop_scan_current,
)

__all__ = [
    "AclType",
    "BackupResult",
    "CatalogCommit",
    "ContentSegment",
    "DB_FORMAT_VERSION",
    "DDL",
    "DIFF_CLASSES",
    "Database",
    "DiffClass",
    "DiffItem",
    "EntryType",
    "EntryVersion",
    "FileContent",
    "GcCandidate",
    "GcState",
    "IndexMeta",
    "IndexStats",
    "IndexStore",
    "LedgerStore",
    "MIGRATIONS",
    "Migration",
    "ObjectFault",
    "ObjectKind",
    "ObjectRecord",
    "Op",
    "OperationOutcome",
    "OperationType",
    "PublishState",
    "RemoteOperation",
    "RestoreEntry",
    "RestorePin",
    "SCHEMA_VERSION",
    "SnapshotDiffResult",
    "SnapshotEntryRow",
    "SnapshotRecord",
    "SnapshotType",
    "SwitchState",
    "TaskPhase",
    "TaskRecord",
    "TaskStatus",
    "ViewEntry",
    "WriteQueue",
    "apply_migrations",
    "create_scan_current",
    "current_schema_version",
    "drop_scan_current",
    "normalize_relative_path",
    "prepare_candidate_index",
    "prefix_bounds",
]
