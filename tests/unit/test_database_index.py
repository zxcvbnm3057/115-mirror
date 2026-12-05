"""Index store tests: paths, snapshots, logical views, diffs and reachability."""

from __future__ import annotations

from pathlib import Path

import pytest

from app.database.index import (
    ContentSegment,
    EntryVersion,
    FileContent,
    IndexStore,
    ObjectRecord,
    SnapshotRecord,
    normalize_relative_path,
    prefix_bounds,
)
from app.database.manager import Database, WriteQueue
from app.database.schema import AclType, EntryType, ObjectKind, Op, SnapshotType
from app.errors import (
    ConflictError,
    NotFoundError,
    ValidationError,
)
from app.errors import (
    IntegrityError as AppIntegrityError,
)


@pytest.fixture()
def store(tmp_path: Path):
    database = Database(tmp_path / "index.db")
    database.ensure_schema()
    index = IndexStore(database, "repo-1")
    index.initialize(generation=1, source_dataset_guid="tank/ds")
    try:
        yield index
    finally:
        database.close()


def _version(
    entry_version_id: str,
    path_id: int,
    *,
    entry_type: str = EntryType.FILE,
    content_id: str | None = None,
    link_target: bytes | None = None,
    mode: int = 0o644,
    uid: int = 1000,
    gid: int = 1000,
    acl_type: str = AclType.NONE,
    acl_blob: bytes | None = None,
    mtime_ns: int | None = None,
    inode: int | None = None,
    nlink: int | None = None,
) -> EntryVersion:
    return EntryVersion(
        entry_version_id=entry_version_id,
        path_id=path_id,
        entry_type=str(entry_type),
        content_id=content_id,
        link_target=link_target,
        mode=mode,
        uid=uid,
        gid=gid,
        acl_type=str(acl_type),
        acl_blob=acl_blob,
        mtime_ns=mtime_ns,
        inode=inode,
        nlink=nlink,
    )


def _insert_version(
    store: IndexStore, entry_version_id: str, path: bytes, **kwargs
) -> EntryVersion:
    path_id = store.get_or_create_path(path)
    version = _version(entry_version_id, path_id, **kwargs)
    store.insert_entry_versions([version])
    return version


def _snapshot(
    store: IndexStore,
    snapshot_id: str,
    commit_order: int,
    entries: list[tuple[bytes, str, str | None]],
    *,
    parent: str | None = None,
    snapshot_type: str = SnapshotType.INCREMENTAL,
    manifest: str | None = None,
) -> SnapshotRecord:
    record = SnapshotRecord(
        snapshot_id=snapshot_id,
        commit_order=commit_order,
        source_snapshot_guid=f"guid-{snapshot_id}",
        source_created_at_ns=commit_order * 1_000_000,
        parent_snapshot_id=parent,
        snapshot_type=str(snapshot_type),
        manifest_root_object_id=manifest,
    )
    store.insert_snapshot(record, entries)
    return record


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (b"/", b"/"),
        (b"//", b"/"),
        (b"/a", b"/a"),
        (b"/a/", b"/a"),
        (b"/a//b/./c/../d/", b"/a/b/d"),
        (b"/../../x", b"/x"),
        (b"/a/..", b"/"),
        (b"/\xff\xfe", b"/\xff\xfe"),
        (b"/a b/c%20d", b"/a b/c%20d"),
    ],
)
def test_normalize_relative_path(raw: bytes, expected: bytes):
    assert normalize_relative_path(raw) == expected


def test_normalize_rejects_invalid_paths():
    with pytest.raises(ValidationError):
        normalize_relative_path(b"relative/path")
    with pytest.raises(ValidationError):
        normalize_relative_path(b"")
    with pytest.raises(ValidationError):
        normalize_relative_path(b"/bad\x00path")
    with pytest.raises(ValidationError):
        normalize_relative_path("/a")  # type: ignore[arg-type]


def test_prefix_bounds():
    assert prefix_bounds(b"/") == (b"/", None)
    assert prefix_bounds(b"") == (b"/", None)
    assert prefix_bounds(b"/a/") == (b"/a/", b"/a0")
    assert prefix_bounds(b"/a") == (b"/a", b"/b")
    assert prefix_bounds(b"/a\xff") == (b"/a\xff", b"/b")
    assert prefix_bounds(b"/\xff") == (b"/\xff", b"0")


def test_paths_are_deduplicated_and_batched(store: IndexStore):
    mapping = store.get_or_create_paths(
        [b"/a", b"/a/", b"//a", b"/b", b"/b/c"]
    )
    assert mapping == {b"/a": 1, b"/b": 2, b"/b/c": 3}
    again = store.get_or_create_paths([b"/a", b"/c"])
    assert again[b"/a"] == mapping[b"/a"]
    assert again[b"/c"] == 4
    assert store.path_id(b"/c") == 4
    assert store.path_id(b"/a") == 1
    assert store.path_bytes(1) == b"/a"
    assert store.path_id(b"/missing") is None
    assert store.path_bytes(999) is None


def test_meta_and_update_meta(store: IndexStore):
    meta = store.meta()
    assert meta.repo_id == "repo-1"
    assert meta.generation == 1
    assert meta.source_dataset_guid == "tank/ds"
    updated = store.update_meta(
        generation=2, commit_id="commit-2", baseline_snapshot_id="snap-1"
    )
    assert updated.generation == 2
    assert updated.commit_id == "commit-2"
    assert store.meta().baseline_snapshot_id == "snap-1"
    with pytest.raises(ValidationError):
        store.update_meta(unknown_field=1)
    with pytest.raises(NotFoundError):
        IndexStore(store.db, "other-repo").meta()


def test_entry_version_and_content_crud(store: IndexStore):
    path_id = store.get_or_create_path(b"/file")
    version = _version(
        "ev-1",
        path_id,
        content_id="content-1",
        acl_type=AclType.POSIX,
        acl_blob=b"acl-bytes",
        inode=42,
        nlink=2,
    )
    assert store.insert_entry_versions([version]) == 1
    loaded = store.get_entry_version("ev-1")
    assert loaded == version
    assert store.get_entry_version("missing") is None

    content = FileContent("content-1", 10, "sha1", "blake3", 20, 1, b"header")
    assert store.upsert_file_contents([content]) == 1
    assert store.get_content("content-1") == content
    assert store.get_content("missing") is None
    store.upsert_file_contents([FileContent("content-1", 11, "sha1b", "b3b", 21, 1)])
    assert store.get_content("content-1").plaintext_size == 11

    obj1 = ObjectRecord(
        object_id="object-1",
        object_kind=ObjectKind.DATA,
        layout_version=1,
        remote_file_id="remote-1",
        remote_name="one.bin",
        ciphertext_size=100,
        ciphertext_sha1="csha1",
    )
    obj2 = ObjectRecord(
        object_id="object-2",
        object_kind=ObjectKind.MANIFEST,
        layout_version=1,
        ciphertext_size=50,
        ciphertext_sha1="csha2",
    )
    store.upsert_objects([obj1, obj2])
    assert store.get_object("object-1") == obj1
    assert store.object_by_remote_file_id("remote-1") == obj1
    assert store.object_by_remote_file_id("missing") is None
    assert [item.object_id for item in store.list_objects(limit=10)] == [
        "object-1",
        "object-2",
    ]
    assert [item.object_id for item in store.list_objects(after_id="object-1")] == [
        "object-2"
    ]
    assert store.count_objects() == 2
    assert store.sum_object_bytes() == 150

    segments = [
        ContentSegment("content-1", 0, "object-1", 0, 0, 60),
        ContentSegment("content-1", 1, "object-2", 60, 0, 40),
    ]
    assert store.insert_content_segments(segments) == 2
    loaded_segments = store.segments_for_content("content-1")
    assert loaded_segments == segments
    assert store.content_location("content-1") == segments
    with pytest.raises(ValidationError):
        store.insert_content_segments(
            [ContentSegment("content-1", 2, "object-1", 0, 0, 0)]
        )


def test_entry_versions_for_path_history(store: IndexStore):
    path_id = store.get_or_create_path(b"/history")
    store.insert_entry_versions(
        [
            _version("ev-1", path_id, mode=0o644),
            _version("ev-2", path_id, mode=0o600),
        ]
    )
    history = store.entry_versions_for_path_history(b"/history")
    assert [item.entry_version_id for item in history] == ["ev-1", "ev-2"]
    assert [item.mode for item in history] == [0o644, 0o600]
    assert store.entry_versions_for_path_history(b"/none") == []


def test_snapshot_chain_view_and_duplicate_detection(store: IndexStore):
    for path in (b"/a", b"/b", b"/c", b"/dir"):
        store.get_or_create_path(path)
    store.insert_entry_versions(
        [
            _version("a1", store.path_id(b"/a"), content_id="ca1"),
            _version("b1", store.path_id(b"/b"), content_id="cb1"),
            _version("c1", store.path_id(b"/c"), content_id="cc1"),
            _version(
                "d1", store.path_id(b"/dir"), entry_type=EntryType.DIRECTORY
            ),
        ]
    )
    base = _snapshot(
        store,
        "base",
        1,
        [
            (b"/a", Op.UPSERT, "a1"),
            (b"/b", Op.UPSERT, "b1"),
            (b"/c", Op.UPSERT, "c1"),
            (b"/dir", Op.UPSERT, "d1"),
        ],
        snapshot_type=SnapshotType.BASE,
    )
    assert base.snapshot_type == SnapshotType.BASE

    store.get_or_create_paths([b"/a", b"/d"])
    store.insert_entry_versions(
        [
            _version("a2", store.path_id(b"/a"), content_id="ca2", mode=0o600),
            _version("d2", store.path_id(b"/d"), content_id="cd1"),
        ]
    )
    _snapshot(
        store,
        "inc1",
        2,
        [
            (b"/a", Op.UPSERT, "a2"),
            (b"/b", Op.DELETE, None),
            (b"/d", Op.UPSERT, "d2"),
        ],
        parent="base",
    )

    store.get_or_create_paths([b"/a", b"/b", b"/c"])
    store.insert_entry_versions(
        [
            _version("b2", store.path_id(b"/b"), content_id="cb2"),
            _version("c2", store.path_id(b"/c"), content_id="cc2", mode=0o600),
        ]
    )
    _snapshot(
        store,
        "inc2",
        3,
        [
            (b"/b", Op.UPSERT, "b2"),
            (b"/a", Op.DELETE, None),
            (b"/c", Op.UPSERT, "c2"),
        ],
        parent="inc1",
    )

    def view(snapshot_id: str, **kwargs) -> dict[bytes, str]:
        return {
            entry.path: entry.version.entry_version_id
            for entry in store.view_entries(snapshot_id, **kwargs)
        }

    assert view("base") == {
        b"/a": "a1",
        b"/b": "b1",
        b"/c": "c1",
        b"/dir": "d1",
    }
    assert view("inc1") == {
        b"/a": "a2",
        b"/c": "c1",
        b"/d": "d2",
        b"/dir": "d1",
    }
    assert view("inc2") == {
        b"/b": "b2",
        b"/c": "c2",
        b"/d": "d2",
        b"/dir": "d1",
    }
    assert store.view_count("inc2") == 4
    assert store.view_count("base") == 4

    assert store.view_get("inc2", b"/a") is None
    assert store.view_get("inc2", b"/b").version.entry_version_id == "b2"
    assert store.view_get("inc2", b"/b/") is not None
    with pytest.raises(NotFoundError):
        store.view_count("missing")

    with pytest.raises(ConflictError):
        _snapshot(store, "inc2", 4, [])
    with pytest.raises(ConflictError):
        _snapshot(store, "base", 5, [])
    assert store.count_snapshots() == 3
    assert [item.snapshot_id for item in store.list_snapshots()] == [
        "base",
        "inc1",
        "inc2",
    ]
    assert store.latest_snapshot().snapshot_id == "inc2"
    assert store.snapshot_by_commit_order(2).snapshot_id == "inc1"
    assert store.snapshot_by_commit_order(99) is None

    with pytest.raises(ValidationError):
        store.insert_snapshot(
            SnapshotRecord("bad", 9, "g", 0, None, SnapshotType.BASE),
            [(b"/x", Op.UPSERT, None)],
        )
    with pytest.raises(ValidationError):
        store.insert_snapshot(
            SnapshotRecord("bad2", 10, "g", 0, None, SnapshotType.BASE),
            [(b"/x", Op.DELETE, "some-version")],
        )
    with pytest.raises(AppIntegrityError):
        store.insert_snapshot(
            SnapshotRecord("bad3", 11, "g", 0, None, SnapshotType.BASE),
            [(b"/x", Op.UPSERT, "no-such-version")],
        )
    with pytest.raises(AppIntegrityError):
        # An entry version must belong to the same path as the snapshot entry.
        store.insert_snapshot(
            SnapshotRecord("bad4", 12, "g", 0, None, SnapshotType.BASE),
            [(b"/y", Op.UPSERT, "a1")],
        )


def test_view_chain_must_start_with_base(store: IndexStore):
    _snapshot(store, "orphan", 1, [], parent="does-not-exist")
    with pytest.raises(AppIntegrityError):
        store.view_count("orphan")

    _snapshot(store, "base", 2, [], snapshot_type=SnapshotType.BASE)
    # An incremental may not point at a snapshot with a larger commit_order.
    _snapshot(store, "out-of-order", 0, [], parent="base")
    with pytest.raises(AppIntegrityError):
        store.view_count("out-of-order")
    with pytest.raises(NotFoundError):
        store.materialize_view("not-a-snapshot")


def test_view_pagination_prefix_and_search(store: IndexStore):
    paths = [b"/a/1", b"/a/2", b"/a/3", b"/a/100%", b"/a/under_score", b"/b/1"]
    store.get_or_create_paths(paths)
    versions = [
        _version(f"ev-{index}", store.path_id(path))
        for index, path in enumerate(paths)
    ]
    store.insert_entry_versions(versions)
    _snapshot(
        store,
        "base",
        1,
        [(path, Op.UPSERT, f"ev-{index}") for index, path in enumerate(paths)],
        snapshot_type=SnapshotType.BASE,
    )

    page = list(store.view_entries("base", limit=2, offset=1))
    assert [entry.path for entry in page] == [b"/a/100%", b"/a/2"]
    assert [entry.version.entry_version_id for entry in page] == ["ev-3", "ev-1"]
    prefix_entries = [entry.path for entry in store.view_entries("base", prefix=b"/a/")]
    assert prefix_entries == [
        b"/a/1",
        b"/a/100%",
        b"/a/2",
        b"/a/3",
        b"/a/under_score",
    ]
    assert [entry.path for entry in store.view_entries("base", prefix=b"/")] == sorted(
        paths
    )
    assert [entry.path for entry in store.browse_view("base", b"/a/")] == prefix_entries

    assert [entry.path for entry in store.search_view("base", b"under")] == [
        b"/a/under_score"
    ]
    # LIKE metacharacters are matched literally.
    assert [entry.path for entry in store.search_view("base", b"100%")] == [
        b"/a/100%"
    ]
    assert [entry.path for entry in store.search_view("base", b"_")] == [
        b"/a/under_score"
    ]
    assert store.search_view("base", b"does-not-exist") == []
    assert [
        entry.path for entry in store.search_view("base", b"/a/", limit=1, offset=2)
    ] == [b"/a/2"]


def test_prefix_directory_semantics(store: IndexStore):
    paths = [b"/a", b"/a/1", b"/a.txt", b"/ab"]
    store.get_or_create_paths(paths)
    store.insert_entry_versions(
        [
            _version(
                f"ev-{index}",
                store.path_id(path),
                entry_type=(
                    EntryType.DIRECTORY if path in (b"/a", b"/ab") else EntryType.FILE
                ),
            )
            for index, path in enumerate(paths)
        ]
    )
    _snapshot(
        store,
        "base",
        1,
        [(path, Op.UPSERT, f"ev-{index}") for index, path in enumerate(paths)],
        snapshot_type=SnapshotType.BASE,
    )

    # A trailing slash means the subtree below /a, not /a itself and not
    # sibling names that merely start with the same characters.
    assert [entry.path for entry in store.view_entries("base", prefix=b"/a/")] == [
        b"/a/1"
    ]
    # A raw prefix without a slash is a pure byte-range scan.
    assert [entry.path for entry in store.view_entries("base", prefix=b"/a")] == [
        b"/a",
        b"/a.txt",
        b"/a/1",
        b"/ab",
    ]
    assert [entry.path for entry in store.view_entries("base", prefix=b"/")] == sorted(
        paths
    )


def test_compare_snapshots_classification(store: IndexStore):
    left_paths = [b"/removed", b"/same", b"/content", b"/props", b"/type", b"/link"]
    store.get_or_create_paths(left_paths)
    store.insert_entry_versions(
        [
            _version("removed-ev", store.path_id(b"/removed"), content_id="c-r"),
            _version("same-ev", store.path_id(b"/same"), content_id="c-s"),
            _version("content-l", store.path_id(b"/content"), content_id="c-1"),
            _version("props-l", store.path_id(b"/props"), content_id="c-p", mode=0o644),
            _version("type-l", store.path_id(b"/type"), content_id="c-t"),
            _version(
                "link-l",
                store.path_id(b"/link"),
                entry_type=EntryType.SYMLINK,
                link_target=b"/target-1",
            ),
        ]
    )
    left_entries = [
        (b"/removed", Op.UPSERT, "removed-ev"),
        (b"/same", Op.UPSERT, "same-ev"),
        (b"/content", Op.UPSERT, "content-l"),
        (b"/props", Op.UPSERT, "props-l"),
        (b"/type", Op.UPSERT, "type-l"),
        (b"/link", Op.UPSERT, "link-l"),
    ]
    _snapshot(
        store, "left", 1, left_entries, snapshot_type=SnapshotType.BASE
    )

    store.get_or_create_paths([b"/added", b"/content", b"/props", b"/type", b"/link"])
    store.insert_entry_versions(
        [
            _version("added-ev", store.path_id(b"/added"), content_id="c-a"),
            _version("content-r", store.path_id(b"/content"), content_id="c-2"),
            _version("props-r", store.path_id(b"/props"), content_id="c-p", mode=0o600),
            _version(
                "type-r",
                store.path_id(b"/type"),
                entry_type=EntryType.DIRECTORY,
            ),
            _version(
                "link-r",
                store.path_id(b"/link"),
                entry_type=EntryType.SYMLINK,
                link_target=b"/target-2",
            ),
        ]
    )
    right_entries = [
        (b"/removed", Op.DELETE, None),
        (b"/same", Op.UPSERT, "same-ev"),
        (b"/content", Op.UPSERT, "content-r"),
        (b"/props", Op.UPSERT, "props-r"),
        (b"/type", Op.UPSERT, "type-r"),
        (b"/link", Op.UPSERT, "link-r"),
        (b"/added", Op.UPSERT, "added-ev"),
    ]
    _snapshot(store, "right", 2, right_entries, parent="left")

    result = store.compare_snapshots("left", "right")
    assert result.left_snapshot_id == "left"
    assert result.right_snapshot_id == "right"
    assert result.total == 7
    assert result.counts == {
        "ADDED": 1,
        "REMOVED": 1,
        "TYPE_CHANGED": 1,
        "CONTENT_CHANGED": 2,
        "PROPS_CHANGED": 1,
        "UNCHANGED": 1,
    }
    assert len(result.items) == 7
    by_path = {item.path: item for item in result.items}
    assert by_path[b"/added"].classification == "ADDED"
    assert by_path[b"/added"].left is None
    assert by_path[b"/added"].right.entry_version_id == "added-ev"
    assert by_path[b"/removed"].classification == "REMOVED"
    assert by_path[b"/removed"].right is None
    assert by_path[b"/content"].classification == "CONTENT_CHANGED"
    assert by_path[b"/link"].classification == "CONTENT_CHANGED"
    assert by_path[b"/props"].classification == "PROPS_CHANGED"
    assert by_path[b"/type"].classification == "TYPE_CHANGED"
    assert by_path[b"/same"].classification == "UNCHANGED"
    assert by_path[b"/same"].left == by_path[b"/same"].right
    assert list(by_path) == sorted(by_path)

    page = store.compare_snapshots("left", "right", limit=2, offset=1)
    assert len(page.items) == 2
    assert page.total == 7
    assert page.counts == result.counts
    assert [item.path for item in page.items] == [b"/content", b"/link"]
    prefix_page = store.compare_snapshots("left", "right", prefix=b"/props")
    assert [item.path for item in prefix_page.items] == [b"/props"]
    assert prefix_page.total == 1

    # The hand-written LEFT JOIN UNION fallback used by SQLite < 3.39 must
    # produce exactly the same classification counts.
    conn = store.db.connection
    left_view = store.materialize_view("left", conn=conn)
    right_view = store.materialize_view("right", conn=conn)
    try:
        fallback_sql, fallback_params = store._diff_sql(
            left_view, right_view, None, full_join=False
        )
        fallback_counts = {
            str(row[0]): int(row[1])
            for row in conn.execute(
                "SELECT classification, COUNT(*) FROM "
                f"({fallback_sql}) GROUP BY classification",
                fallback_params,
            )
        }
    finally:
        store.drop_view(right_view, conn=conn)
        store.drop_view(left_view, conn=conn)
    assert fallback_counts == result.counts


def test_reachability_and_manifests(store: IndexStore):
    store.upsert_objects(
        [
            ObjectRecord(f"obj-{index}", ObjectKind.DATA, 1, ciphertext_size=10)
            for index in range(1, 4)
        ]
    )
    store.upsert_file_contents(
        [
            FileContent(f"c{index}", 1, f"sha{index}", f"b3-{index}", 2, 1)
            for index in range(1, 4)
        ]
    )
    store.insert_content_segments(
        [
            ContentSegment("c1", 0, "obj-1", 0, 0, 2),
            ContentSegment("c2", 0, "obj-2", 0, 0, 2),
            ContentSegment("c3", 0, "obj-3", 0, 0, 2),
        ]
    )
    store.get_or_create_paths([b"/one", b"/two"])
    store.insert_entry_versions(
        [
            _version("one-1", store.path_id(b"/one"), content_id="c1"),
            _version("two-1", store.path_id(b"/two"), content_id="c2"),
        ]
    )
    _snapshot(
        store,
        "base",
        1,
        [(b"/one", Op.UPSERT, "one-1"), (b"/two", Op.UPSERT, "two-1")],
        snapshot_type=SnapshotType.BASE,
        manifest="manifest-1",
    )
    store.get_or_create_paths([b"/one", b"/two"])
    store.insert_entry_versions(
        [_version("two-2", store.path_id(b"/two"), content_id="c3")]
    )
    _snapshot(
        store,
        "inc",
        2,
        [(b"/one", Op.DELETE, None), (b"/two", Op.UPSERT, "two-2")],
        parent="base",
        manifest="manifest-2",
    )

    assert store.object_ids_for_snapshot("base") == {
        "obj-1",
        "obj-2",
        "manifest-1",
    }
    assert store.object_ids_for_snapshot("inc") == {"obj-3", "manifest-2"}
    assert store.object_ids_for_snapshots(["base", "inc"]) == {
        "obj-1",
        "obj-2",
        "obj-3",
        "manifest-1",
        "manifest-2",
    }
    # Conservative union over snapshot history: obj-1/obj-2 remain referenced by
    # the base snapshot even though inc deleted /one and replaced /two.
    assert store.all_referenced_object_ids() == {
        "obj-1",
        "obj-2",
        "obj-3",
        "manifest-1",
        "manifest-2",
    }
    assert store.object_ids_for_snapshots([]) == set()


def test_delete_snapshots_cascades_and_preserves_history(store: IndexStore):
    path_id = store.get_or_create_path(b"/a")
    store.insert_entry_versions([_version("ev-1", path_id, content_id="c1")])
    _snapshot(
        store,
        "base",
        1,
        [(b"/a", Op.UPSERT, "ev-1")],
        snapshot_type=SnapshotType.BASE,
    )
    _snapshot(store, "inc", 2, [(b"/a", Op.DELETE, None)], parent="base")

    entries_before = store.db.query_one("SELECT COUNT(*) FROM snapshot_entries")[0]
    assert entries_before == 2
    assert store.delete_snapshots(["inc"]) == 1
    assert store.get_snapshot("inc") is None
    assert store.db.query_one(
        "SELECT COUNT(*) FROM snapshot_entries WHERE snapshot_id = 'inc'"
    )[0] == 0
    assert store.db.query_one(
        "SELECT COUNT(*) FROM snapshot_entries WHERE snapshot_id = 'base'"
    )[0] == 1
    assert store.delete_snapshots([]) == 0
    assert store.delete_snapshots(["missing"]) == 0
    # History rows survive snapshot deletion.
    assert store.get_entry_version("ev-1") is not None
    assert store.path_id(b"/a") == path_id


def test_stats_inode_paths_and_hardlinks(store: IndexStore):
    store.get_or_create_paths([b"/one", b"/two", b"/dir"])
    store.insert_entry_versions(
        [
            _version("one", store.path_id(b"/one"), content_id="c1", inode=77, nlink=2),
            _version("two", store.path_id(b"/two"), content_id="c1", inode=77, nlink=2),
            _version(
                "dir",
                store.path_id(b"/dir"),
                entry_type=EntryType.DIRECTORY,
                inode=88,
            ),
        ]
    )
    _snapshot(
        store,
        "base",
        1,
        [
            (b"/one", Op.UPSERT, "one"),
            (b"/two", Op.UPSERT, "two"),
            (b"/dir", Op.UPSERT, "dir"),
        ],
        snapshot_type=SnapshotType.BASE,
    )
    store.db.execute(
        "INSERT INTO files(path_id, entry_version_id) VALUES(?, ?)",
        (store.path_id(b"/one"), "one"),
    )
    stats = store.stats()
    assert stats.snapshot_count == 1
    assert stats.path_count == 3
    assert stats.entry_version_count == 3
    assert stats.object_count == 0
    assert stats.object_bytes == 0
    assert stats.current_file_count == 1
    assert store.inode_paths("base", 77) == [b"/one", b"/two"]
    assert store.inode_paths("base", 88) == [b"/dir"]
    assert store.inode_paths("base", 999) == []


def test_batch_insert_of_three_thousand_entries_uses_few_transactions(
    store: IndexStore,
):
    count = 3000
    paths = [f"/bulk/{index:04d}".encode() for index in range(count)]
    path_map = store.get_or_create_paths(paths)
    versions = [
        _version(f"bulk-{index}", path_map[path], content_id=f"content-{index}")
        for index, path in enumerate(paths)
    ]
    store.insert_entry_versions(versions, batch_size=500)

    traces: list[str] = []
    store.db.connection.set_trace_callback(traces.append)
    try:
        _snapshot(
            store,
            "bulk",
            1,
            [(path, Op.UPSERT, f"bulk-{index}") for index, path in enumerate(paths)],
            snapshot_type=SnapshotType.BASE,
        )
    finally:
        store.db.connection.set_trace_callback(None)

    begins = [sql for sql in traces if sql.strip().upper().startswith("BEGIN")]
    commits = [sql for sql in traces if sql.strip().upper().startswith("COMMIT")]
    assert len(begins) <= 1
    assert len(commits) <= 1
    assert store.db.query_one("SELECT COUNT(*) FROM snapshot_entries")[0] == count
    assert store.view_count("bulk") == count
    assert store.db.query_one("SELECT COUNT(*) FROM paths")[0] == count
    assert store.db.query_one("SELECT COUNT(*) FROM entry_versions")[0] == count


def test_index_writes_can_run_through_the_write_queue(store: IndexStore):
    """The optional ``conn`` argument must let a whole operation share the
    single writer's transaction instead of opening a nested one."""

    queue = WriteQueue(store.db, max_pending=4)
    try:
        path_id = queue.submit(
            lambda conn: store.get_or_create_path(b"/queued", conn=conn)
        ).result(timeout=5)
        assert path_id > 0
        queue.submit(
            lambda conn: store.insert_entry_versions(
                [_version("queued-ev", path_id, content_id="queued-content")],
                conn=conn,
            )
        ).result(timeout=5)
        inserted = queue.submit(
            lambda conn: store.insert_snapshot(
                SnapshotRecord(
                    snapshot_id="queued-snap",
                    commit_order=1,
                    source_snapshot_guid="guid",
                    source_created_at_ns=1,
                    parent_snapshot_id=None,
                    snapshot_type=SnapshotType.BASE,
                ),
                [(b"/queued", Op.UPSERT, "queued-ev")],
                conn=conn,
            )
        ).result(timeout=5)
        assert inserted == 1
    finally:
        queue.close()
    assert store.view_get("queued-snap", b"/queued").version.entry_version_id == (
        "queued-ev"
    )
    assert store.get_entry_version("queued-ev") is not None


def test_materialize_view_in_readonly_connection(store: IndexStore):
    path_id = store.get_or_create_path(b"/a")
    store.insert_entry_versions([_version("ev", path_id)])
    _snapshot(store, "base", 1, [(b"/a", Op.UPSERT, "ev")], snapshot_type="BASE")
    store.db.close()
    readonly = Database(store.db.path, readonly=True)
    try:
        read_store = IndexStore(readonly, "repo-1")
        assert read_store.view_count("base") == 1
        assert read_store.view_get("base", b"/a").version.entry_version_id == "ev"
    finally:
        readonly.close()
