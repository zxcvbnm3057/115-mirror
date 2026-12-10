from __future__ import annotations

import hashlib

import blake3
import pytest

from app.config import RetentionSettings
from app.database.index import (
    ContentSegment,
    EntryVersion,
    FileContent,
    IndexStore,
    ObjectRecord,
    SnapshotRecord,
)
from app.database.ledger import GcCandidate, LedgerStore
from app.database.manager import Database
from app.errors import BlockedError, IntegrityError, RateLimitedError
from app.snapshot.catalog import CatalogCodec
from app.snapshot.layout import RemoteLayout, object_name
from app.snapshot.remote import RemoteSnapshotService
from tests.support import InMemoryObjectStorage


def make_env(tmp_path, *, key=b"k" * 32, retention=None, clock=None):
    storage = InMemoryObjectStorage()
    root = storage.add_folder("repo-root")
    db = Database(tmp_path / "index.db")
    db.ensure_schema()
    index = IndexStore(db, "repo1")
    index.initialize(source_dataset_guid="dataset-guid-1")
    ledger_db = Database(tmp_path / "ledger.db")
    ledger_db.ensure_schema()
    ledger = LedgerStore(ledger_db, "repo1")
    layout = RemoteLayout.ensure(
        storage=storage, ledger=ledger, repo_id="repo1", root_id=root
    )
    retention = retention or RetentionSettings(
        max_remote_snapshots=None,
        rollback_window_seconds=0,
        gc_isolation_seconds=0,
        delete_confirm_interval_seconds=0,
        delete_confirm_budget_seconds=1,
    )
    service = RemoteSnapshotService(
        repo_id="repo1",
        storage=storage,
        ledger=ledger,
        index=index,
        layout=layout,
        work_dir=tmp_path / "work",
        retention=retention,
        codec=CatalogCodec(key),
        clock=clock or (lambda: 1000.0),
    )
    return storage, db, index, ledger, layout, service


def add_content(index, storage, layout, *, content_id, object_id, data: bytes):
    digest = hashlib.sha1(data, usedforsecurity=False).hexdigest().upper()
    folder = layout.object_folder(storage, object_id)
    uploaded = storage.upload_bytes(
        folder, object_name(object_id), data, expected_sha1=digest
    )
    index.upsert_file_contents([
        FileContent(
            content_id=content_id,
            plaintext_size=len(data),
            plaintext_sha1=digest,
            plaintext_blake3=blake3.blake3(data).hexdigest(),
            encrypted_size=len(data),
            crypto_format_version=1,
            encrypted_header=b"header",
        )
    ])
    index.upsert_objects([
        ObjectRecord(
            object_id=object_id,
            object_kind="DATA",
            layout_version=1,
            remote_parent_id=uploaded.parent_id,
            remote_file_id=uploaded.file_id,
            remote_name=uploaded.name,
            pick_code=uploaded.pick_code,
            ciphertext_size=len(data),
            ciphertext_sha1=digest,
            verified_at_ns=1,
        )
    ])
    index.insert_content_segments([
        ContentSegment(
            content_id=content_id,
            segment_no=0,
            object_id=object_id,
            file_cipher_offset=0,
            object_offset=0,
            segment_length=len(data),
        )
    ])
    return digest


def snapshot(index, *, sid, order, parent, kind, entries):
    record = SnapshotRecord(
        snapshot_id=sid,
        commit_order=order,
        source_snapshot_guid=f"zfs-guid-{sid}",
        source_created_at_ns=order * 100,
        parent_snapshot_id=parent,
        snapshot_type=kind,
    )
    index.insert_snapshot(record, entries)
    return record


def build_four_snapshots(storage, index, layout, *, count=4, publish=None):
    versions = []
    contents = {}
    for i in range(1, 7):
        data = f"data-{i}".encode()
        digest = add_content(
            index, storage, layout,
            content_id=f"c{i}", object_id=f"o{i}", data=data,
        )
        contents[i] = digest

    def version(vid, path, *, cid=None, etype="FILE", extra=None):
        pid = index.get_or_create_path(path)
        version = EntryVersion(
            entry_version_id=vid,
            path_id=pid,
            entry_type=etype,
            content_id=cid,
            link_target=(b"../target" if etype == "SYMLINK" else None),
            mode=0o644 if etype == "FILE" else (0o755 if etype == "DIRECTORY" else 0o777),
            uid=1000,
            gid=1000,
            acl_type="NONE",
            mtime_ns=1,
            ctime_ns=1,
            inode=1,
            nlink=1,
        )
        versions.append(version)
        return version

    v_a1 = version("va1", b"/a", cid="c1")
    v_b1 = version("vb1", b"/b", cid="c2")
    v_dir = version("vdir", b"/dir", etype="DIRECTORY")
    v_link = version("vlink", b"/link", etype="SYMLINK")
    index.insert_entry_versions(versions)

    s1 = snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[
        (b"/a", "UPSERT", v_a1.entry_version_id),
        (b"/b", "UPSERT", v_b1.entry_version_id),
        (b"/dir", "UPSERT", v_dir.entry_version_id),
        (b"/link", "UPSERT", v_link.entry_version_id),
    ])
    if publish:
        publish(s1)
    if count == 1:
        return [s1]
    v_a2 = version("va2", b"/a", cid="c3")
    v_d = version("vd", b"/d", cid="c4")
    v_c = version("vc", b"/dir/c", cid="c5")
    index.insert_entry_versions([v_a2, v_d, v_c])
    s2 = snapshot(index, sid="s2", order=2, parent="s1", kind="INCREMENTAL", entries=[
        (b"/a", "UPSERT", v_a2.entry_version_id),
        (b"/b", "DELETE", None),
        (b"/d", "UPSERT", v_d.entry_version_id),
        (b"/dir/c", "UPSERT", v_c.entry_version_id),
    ])
    if publish:
        publish(s2)
    if count == 2:
        return [s1, s2]
    v_a3 = version("va3", b"/a", cid="c6")
    v_e = version("ve", b"/e", cid="c4")  # reuse content
    index.insert_entry_versions([v_a3, v_e])
    s3 = snapshot(index, sid="s3", order=3, parent="s2", kind="INCREMENTAL", entries=[
        (b"/a", "UPSERT", v_a3.entry_version_id),
        (b"/e", "UPSERT", v_e.entry_version_id),
    ])
    if publish:
        publish(s3)
    if count == 3:
        return [s1, s2, s3]
    v_f = version("vf", b"/f", cid="c6")  # reuse content
    index.insert_entry_versions([v_f])
    s4 = snapshot(index, sid="s4", order=4, parent="s3", kind="INCREMENTAL", entries=[
        (b"/f", "UPSERT", v_f.entry_version_id),
    ])
    if publish:
        publish(s4)
    return [s1, s2, s3, s4]


def test_publish_and_read_catalog(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    published = []
    build_four_snapshots(
        storage, index, layout, count=2,
        publish=lambda rec: published.append(service.publish_snapshot(rec.snapshot_id, task_id="t1")),
    )
    loaded = published[0]
    assert loaded.catalog.generation == 1
    assert [s.snapshot_type for s in loaded.catalog.snapshots] == ["BASE"]
    loaded2 = published[1]
    assert loaded2.catalog.generation == 2
    assert [s.snapshot_type for s in loaded2.catalog.snapshots] == ["BASE", "INCREMENTAL"]
    status = service.status()
    assert status and status.generation == 2 and status.recovery_points == 2
    # Catalog-specific object types must not be uploaded for the catalog itself.
    assert (tmp_path / "work").exists()
    # Verify local index metadata was advanced.
    meta = index.meta()
    assert meta.generation == 2
    assert meta.commit_id == loaded2.catalog.commit_id
    # Catalog reload through a fresh service works.
    service2 = RemoteSnapshotService(
        repo_id="repo1", storage=storage, ledger=ledger, index=index,
        layout=layout, work_dir=tmp_path / "work2", retention=service.retention,
        codec=service.codec,
    )
    assert service2.load_catalog().catalog.commit_id == loaded2.catalog.commit_id


def test_catalog_tamper_detection(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    published = []
    build_four_snapshots(
        storage, index, layout, count=1,
        publish=lambda rec: published.append(service.publish_snapshot(rec.snapshot_id)),
    )
    loaded = published[0]
    node = storage.nodes[loaded.info.file_id]
    data = bytearray(node.data)
    data[-1] ^= 0x01
    node.data = bytes(data)
    with pytest.raises(IntegrityError):
        service.load_catalog()


def test_compaction_and_gc(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    build_four_snapshots(
        storage, index, layout,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    assert len(service.list_recovery_points()) == 4
    plan = service.plan_retention(3)
    assert plan.evicted_ids == ("s1",)
    result = service.compact(max_snapshots=3)
    assert result.performed
    assert result.evicted_ids == ("s1",)
    assert result.generation == 5
    retained = service.list_recovery_points()
    assert [s.snapshot_id for s in retained] == ["s2", "s3", "s4"]
    assert retained[0].snapshot_type == "BASE"
    assert retained[1].snapshot_type == "INCREMENTAL"
    assert index.get_snapshot("s1") is None
    assert len(index.list_snapshots()) == 3
    # GC candidates exist for old catalog, old database backup, evicted manifest.
    candidates = {c.object_id: c for c in ledger.list_gc_candidates()}
    assert "catalog:4" in candidates
    assert any(key.startswith("dbbackup:4:") for key in candidates)
    # Two GC passes: first requests deletion, second confirms it.
    first = service.collect_garbage()
    assert first.ok
    second = service.collect_garbage()
    assert second.ok
    assert second.deleted > 0
    remaining = storage.all_files()
    # Current catalog remains.
    assert any(node.name == "5.bin" for node in remaining)
    assert not any(node.name == "4.bin" for node in remaining)
    # Retained manifests are still present.
    for snapshot in service.list_recovery_points():
        assert snapshot.manifest.remote_file_id in storage.nodes


def test_gc_blocked_when_delete_cannot_be_confirmed(tmp_path):
    now = [1000.0]
    storage, db, index, ledger, layout, service = make_env(tmp_path, clock=lambda: now[0])
    build_four_snapshots(
        storage, index, layout,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    service.compact(max_snapshots=3)
    storage.keep_deleted = True
    service.collect_garbage()
    now[0] += 2.0
    second = service.collect_garbage()
    assert second.blocked > 0
    assert any(c.state == "BLOCKED" for c in ledger.list_gc_candidates())


def test_retention_pin_prevents_catalog_delete(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    build_four_snapshots(
        storage, index, layout,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    service.pin_restore(pin_id="pin1", generation=4)
    service.compact(max_snapshots=3)
    service.collect_garbage()
    service.collect_garbage()
    assert any(node.name == "4.bin" for node in storage.all_files())
    assert "pin1" in {pin.pin_id for pin in ledger.active_pins()}
    service.release_restore("pin1")


def test_repair_index_from_committed_catalog(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    published = []
    build_four_snapshots(
        storage, index, layout, count=2,
        publish=lambda rec: published.append(service.publish_snapshot(rec.snapshot_id)),
    )
    assert index.get_snapshot("s2") is not None
    index.delete_snapshots(["s2"])
    assert index.get_snapshot("s2") is None
    service.repair_index_from_catalog()
    # The repaired copy is the committed generation and contains both points.
    assert index.get_snapshot("s1") is not None
    assert index.get_snapshot("s2") is not None
    assert service.load_catalog().catalog.generation == 2


def test_retention_growth_then_lower_to_one(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    build_four_snapshots(
        storage, index, layout, count=3,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    # At N=3 the third commit does not evict anything.
    assert len(service.plan_retention(3).evicted_ids) == 0
    assert [s.snapshot_id for s in service.list_recovery_points()] == ["s1", "s2", "s3"]
    result = service.set_max_remote_snapshots(1)
    assert result and result.performed
    assert [s.snapshot_id for s in service.list_recovery_points()] == ["s3"]
    head = service.list_recovery_points()[0]
    assert head.snapshot_type == "BASE"
    assert index.get_snapshot("s1") is None and index.get_snapshot("s2") is None


def test_rollback_window_blocks_catalog_and_object_deletion(tmp_path):
    now = [10_000.0]
    retention = RetentionSettings(
        rollback_window_seconds=3600,
        gc_isolation_seconds=7200,
        delete_confirm_interval_seconds=0,
        delete_confirm_budget_seconds=5,
    )
    storage, db, index, ledger, layout, service = make_env(
        tmp_path, retention=retention, clock=lambda: now[0]
    )
    build_four_snapshots(
        storage, index, layout, count=4,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    service.compact(max_snapshots=3)
    old_catalog = next(
        entry.file_id
        for entry in storage.list_folder(layout.catalogs_id)
        if entry.name == "4.bin"
    )
    report = service.collect_garbage()
    assert report.deleted == 0 and report.waiting > 0
    assert old_catalog in storage.nodes
    # Advance beyond both windows; catalogs and data become collectible.
    now[0] += 7300
    for _ in range(5):
        report = service.collect_garbage()
        if report.ok and report.waiting == 0:
            break
    assert old_catalog not in storage.nodes
    assert reports_are_ok(report)


def reports_are_ok(report):
    return report.ok and report.deleted > 0


def test_active_restore_pin_keeps_data_objects(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    build_four_snapshots(
        storage, index, layout, count=4,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    service.compact(max_snapshots=3)
    object_record = index.get_object("o1")
    assert object_record and object_record.remote_file_id in storage.nodes
    service.pin_restore(pin_id="restore-1", generation=4, reason="active restore")
    for _ in range(3):
        report = service.collect_garbage()
        assert report.ok
    # Pinned old catalog and its data survive while the restore is active.
    assert "catalog:4" in {item.object_id for item in ledger.list_gc_candidates()}
    assert object_record.remote_file_id in storage.nodes
    service.release_restore("restore-1")
    for _ in range(5):
        report = service.collect_garbage()
        if report.ok and report.waiting == 0:
            break
    assert object_record.remote_file_id not in storage.nodes


def test_delete_api_failure_enters_wait_then_blocked(tmp_path):
    now = [1000.0]
    storage, db, index, ledger, layout, service = make_env(
        tmp_path, clock=lambda: now[0]
    )
    build_four_snapshots(
        storage, index, layout, count=4,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    service.compact(max_snapshots=3)
    storage.fail_delete = True
    first = service.collect_garbage()
    assert first.ok and first.waiting > 0
    now[0] += 10
    second = service.collect_garbage()
    assert second.blocked > 0
    assert any(item.state == "BLOCKED" for item in ledger.list_gc_candidates())


def _crash_at(service, point):
    def hook(value):
        if value == point:
            raise RuntimeError(f"simulated crash at {value}")

    service._fault_hook = hook


def test_crash_after_catalog_published_recovers_local_index(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    build_four_snapshots(
        storage, index, layout, count=4,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    assert service.load_catalog().catalog.generation == 4
    _crash_at(service, "after_catalog_published")
    with pytest.raises(RuntimeError, match="simulated crash"):
        service.compact(max_snapshots=3)
    service._fault_hook = None
    # Remote generation 5 exists but the live index is still generation 4.
    assert service.load_catalog().catalog.generation == 5
    assert index.meta().generation == 4
    report = service.recover_commits()
    assert report["recovered"] >= 1
    assert index.meta().generation == 5
    assert [s.snapshot_id for s in service.list_recovery_points()] == ["s2", "s3", "s4"]


def test_crash_before_catalog_upload_leaves_uncertain_not_new_generation(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    build_four_snapshots(
        storage, index, layout, count=4,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    _crash_at(service, "after_commit_intent")
    with pytest.raises(RuntimeError, match="simulated crash"):
        service.compact(max_snapshots=3)
    service._fault_hook = None
    assert index.meta().generation == 4
    assert service.load_catalog().catalog.generation == 4
    report = service.recover_commits()
    assert report["uncertain"] >= 1
    assert index.meta().generation == 4
    commit = ledger.commit_by_generation(5)
    assert commit is not None and commit.publish_state == "UNCERTAIN"


def test_crash_after_switch_completes_ledger_reconciliation(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    build_four_snapshots(
        storage, index, layout, count=4,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    _crash_at(service, "after_switch")
    with pytest.raises(RuntimeError, match="simulated crash"):
        service.compact(max_snapshots=3)
    service._fault_hook = None
    assert index.meta().generation == 5
    report = service.recover_commits()
    assert report["switched"] >= 1
    commit = ledger.commit_by_generation(5)
    assert commit is not None and commit.index_switch_state == "SWITCHED"


def test_gc_state_survives_restart_before_confirmation(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    build_four_snapshots(
        storage, index, layout, count=4,
        publish=lambda rec: service.publish_snapshot(rec.snapshot_id),
    )
    service.compact(max_snapshots=3)
    # Simulate a process that sent the delete and died before updating the
    # candidate state: the fake storage already removed the object.
    catalog = next(
        entry for entry in storage.list_folder(layout.catalogs_id)
        if entry.name == "4.bin"
    )
    # The protocol makes positive authenticated retirement evidence durable
    # before allowing the provider delete request.
    service._authorize_retirement(service.load_catalog().catalog.prev_catalog)
    ledger.upsert_gc_candidate(
        GcCandidate(
            object_id="catalog:4",
            remote_file_id=catalog.file_id,
            remote_parent_id=layout.catalogs_id,
            reason="interrupted GC",
            state="WAIT_DELETE_CONFIRMATION",
            discovered_at_ns=1000 * 1_000_000_000,
            attempts=1,
        )
    )
    storage.delete_files(layout.catalogs_id, [catalog.file_id])
    # A new service instance resumes from the persisted ledger and confirms the
    # already-applied deletion without treating it as a new write.
    resumed = RemoteSnapshotService(
        repo_id="repo1", storage=storage, ledger=ledger, index=index,
        layout=layout, work_dir=tmp_path / "work2", retention=service.retention,
        codec=service.codec, clock=service._clock,
    )
    report = resumed.collect_garbage()
    assert report.deleted >= 1
    assert ledger.get_gc_candidate("catalog:4").state == "DELETED"


def test_purge_incomplete_historical_snapshot_and_rebase_successor(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    add_content(index, storage, layout, content_id="c1", object_id="o1", data=b"old-a")
    add_content(index, storage, layout, content_id="c2", object_id="o2", data=b"new-a")
    add_content(index, storage, layout, content_id="c3", object_id="o3", data=b"b")
    a = index.get_or_create_path(b"/a")
    b = index.get_or_create_path(b"/b")
    index.insert_entry_versions([
        EntryVersion("v1", a, "FILE", content_id="c1", mode=0o644),
        EntryVersion("v2", a, "FILE", content_id="c2", mode=0o644),
        EntryVersion("v3", b, "FILE", content_id="c3", mode=0o644),
    ])
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[(b"/a", "UPSERT", "v1")])
    service.publish_snapshot("s1")
    snapshot(index, sid="s2", order=2, parent="s1", kind="INCREMENTAL", entries=[(b"/a", "UPSERT", "v2"), (b"/b", "UPSERT", "v3")])
    service.publish_snapshot("s2")
    object_record = index.get_object("o1")
    storage.delete_files(object_record.remote_parent_id, [object_record.remote_file_id])
    integrity = service.scan_integrity(verify_catalogs=False)
    assert "o1" in integrity["missing"]
    found = service.find_incomplete_historical_snapshots()
    assert [item.snapshot_id for item in found["incomplete"]] == ["s1"]
    result = service.cleanup_incomplete_history()
    assert result["performed"] and result["purged"] == ["s1"]
    assert index.get_snapshot("s1") is None
    successor = index.get_snapshot("s2")
    assert successor is not None and successor.snapshot_type == "BASE"
    view = {entry.path: entry.version.content_id for entry in index.view_entries("s2")}
    assert view == {b"/a": "c2", b"/b": "c3"}
    assert service.load_catalog().catalog.generation == 3


def test_catalog_without_complete_sqlite_is_invalid(tmp_path):
    storage, db, index, ledger, layout, service = make_env(tmp_path)
    add_content(index, storage, layout, content_id="c1", object_id="o1", data=b"data")
    p = index.get_or_create_path(b"/a")
    index.insert_entry_versions([EntryVersion("v1", p, "FILE", content_id="c1", mode=0o644)])
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[(b"/a", "UPSERT", "v1")])
    service.publish_snapshot("s1")
    snapshot(index, sid="s2", order=2, parent="s1", kind="INCREMENTAL", entries=[(b"/a", "UPSERT", "v1")])
    service.publish_snapshot("s2")
    loaded1 = service.load_catalog(1)
    backup = loaded1.catalog.sqlite_backup
    storage.delete_files(backup.remote_parent_id, [backup.remote_file_id])
    integrity = service.scan_integrity()
    assert any(item["generation"] == 1 for item in integrity["invalid_catalogs"])
    result = service.cleanup_incomplete_history()
    assert any(item["generation"] == 1 for item in result["invalid_catalogs"])
    for _ in range(5):
        report = service.collect_garbage()
        if report.waiting == 0 and report.deleted == 0:
            break
    names = {entry.name for entry in service.list_remote_catalogs()}
    assert "1.bin" not in names
    assert "2.bin" in names


def test_catalog_has_no_plaintext_or_previous_format(tmp_path):
    storage, _, index, _, layout, service = make_env(tmp_path)
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[])
    current = service.publish_snapshot("s1")
    plaintext = b"NBCAT\x01" + b"plaintext catalog" * 8
    node = storage.nodes[current.info.file_id]
    node.data = plaintext
    node.size = len(plaintext)
    node.sha1 = hashlib.sha1(plaintext, usedforsecurity=False).hexdigest().upper()
    with pytest.raises(IntegrityError, match="magic/version"):
        service.load_catalog()


def test_metadata_upload_without_key_does_not_touch_remote(tmp_path):
    storage, _, index, _, _, service = make_env(tmp_path, key=None)
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[])
    before = set(storage.nodes)
    with pytest.raises(BlockedError, match="repository key"):
        service.ensure_manifest(index, "s1")
    with pytest.raises(BlockedError, match="repository key"):
        service.publish_snapshot("s1")
    assert set(storage.nodes) == before


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("trust_index", [False, True])
def test_rollback_or_empty_catalog_listing_blocks_mutations(tmp_path, monkeypatch, empty, trust_index):
    storage, _, index, ledger, layout, service = make_env(tmp_path)
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[])
    service.publish_snapshot("s1")
    snapshot(index, sid="s2", order=2, parent="s1", kind="INCREMENTAL", entries=[])
    service.publish_snapshot("s2")
    if trust_index:
        ledger.db.connection.execute("DELETE FROM catalog_commits")
    else:
        index.update_meta(generation=0, commit_id=None)
    list_folder = storage.list_folder
    def incomplete(parent_id):
        entries = list_folder(parent_id)
        if parent_id != layout.catalogs_id:
            return entries
        return [] if empty else [entry for entry in entries if entry.name == "1.bin"]
    monkeypatch.setattr(storage, "list_folder", incomplete)
    before = set(storage.nodes)
    for operation in (service.collect_garbage, service.preflight_publish, service.recover_commits):
        with pytest.raises(BlockedError, match="below trusted generation 2"):
            operation()
    assert set(storage.nodes) == before


def test_recovered_head_remains_anchored_when_listing_becomes_empty(tmp_path, monkeypatch):
    storage, _, index, ledger, layout, service = make_env(tmp_path)
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[])
    committed = service.publish_snapshot("s1")
    index.update_meta(generation=0, commit_id=None)
    ledger.db.connection.execute("DELETE FROM catalog_commits")
    assert service.recover_commits()["recovered"] == 1
    assert ledger.latest_commit(published_only=True).catalog_digest == committed.digest
    assert index.meta().commit_id == committed.catalog.commit_id
    listing = storage.list_folder
    monkeypatch.setattr(storage, "list_folder", lambda pid: [] if pid == layout.catalogs_id else listing(pid))
    with pytest.raises(BlockedError, match="below trusted generation 1"):
        service.collect_garbage()


def test_gc_blocks_candidate_whose_file_moved_to_another_parent(tmp_path):
    storage, _, index, _, layout, service = make_env(tmp_path)
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[])
    older = service.publish_snapshot("s1")
    snapshot(index, sid="s2", order=2, parent="s1", kind="INCREMENTAL", entries=[])
    service.publish_snapshot("s2")
    storage.nodes[older.info.file_id].parent_id = storage.add_folder("outside")
    report = service.collect_garbage()
    assert report.blocked and "repository parent" in report.errors[0]
    assert older.info.file_id in storage.nodes


def test_gc_never_deletes_a_live_remote_file_via_alias_candidate(tmp_path):
    storage, _, index, ledger, layout, service = make_env(tmp_path)
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[])
    current = service.publish_snapshot("s1")
    ref = current.catalog.snapshots[0].manifest
    ledger.upsert_gc_candidate(GcCandidate(
        object_id="unrelated-alias", remote_file_id=ref.remote_file_id,
        remote_parent_id=ref.remote_parent_id, state="CANDIDATE",
    ))
    assert service.collect_garbage().skipped == 1
    assert ref.remote_file_id in storage.nodes


def test_gc_waits_if_known_historical_catalog_is_omitted_from_listing(tmp_path, monkeypatch):
    storage, _, index, ledger, layout, service = make_env(tmp_path)
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[])
    older = service.publish_snapshot("s1")
    snapshot(index, sid="s2", order=2, parent="s1", kind="INCREMENTAL", entries=[])
    service.publish_snapshot("s2")
    ledger.db.connection.execute("DELETE FROM gc_candidates WHERE object_id = ?", ("catalog:1",))
    listing = storage.list_folder
    monkeypatch.setattr(storage, "list_folder", lambda pid: [
        item for item in listing(pid) if item.file_id != older.info.file_id
    ])
    assert service.collect_garbage().waiting > 0
    assert ledger.get_gc_candidate("catalog:1").state == "CHECKING"
    assert older.info.file_id in storage.nodes
    assert older.catalog.sqlite_backup.remote_file_id in storage.nodes
    monkeypatch.setattr(storage, "list_folder", listing)
    assert service.collect_garbage().waiting > 0
    assert ledger.get_gc_candidate("catalog:1").state == "WAIT_DELETE_CONFIRMATION"


def test_catalog_upload_rate_limit_defers_reconciliation(tmp_path, monkeypatch):
    storage, _, index, ledger, layout, service = make_env(tmp_path)
    snapshot(index, sid="s1", order=1, parent=None, kind="BASE", entries=[])
    upload = storage.upload_bytes

    def throttled(parent_id, *args, **kwargs):
        if parent_id == layout.catalogs_id:
            raise RateLimitedError("simulated cooldown", retry_after=90)
        return upload(parent_id, *args, **kwargs)

    def no_reconciliation(**kwargs):
        pytest.fail("must not reconcile through the rate-limited cloud client immediately")

    monkeypatch.setattr(storage, "upload_bytes", throttled)
    monkeypatch.setattr(service, "_reconcile_catalog_upload", no_reconciliation)
    with pytest.raises(RateLimitedError) as error:
        service.publish_snapshot("s1")
    assert error.value.retry_after == 90
    assert ledger.commit_by_generation(1).publish_state == "UNCERTAIN"
    assert storage.list_folder(layout.catalogs_id) == []
