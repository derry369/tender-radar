import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app import storage


def record(source="Find a Tender", ocid="process-1", title="Cleaning services", **updates):
    value = {"source": source, "id": "release-1", "ocid": ocid, "title": title,
             "buyer": "Camden Council", "published": "2026-12-10", "deadline": "2027-01-10",
             "value": 10000, "currency": "GBP", "url": "https://example.gov/notice/1",
             "cpvs": ["90910000"]}
    value.update(updates)
    return value


def test_storage_persists_across_connections_and_reports_source_counts(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    assert storage.store_records([record(), record("Contracts Finder", "cf-process")], db) == 2
    stats = storage.storage_stats(db)
    assert stats["stored_records"] == 2
    assert stats["records_by_source"] == {"Contracts Finder": 1, "Find a Tender": 1}
    assert stats["last_seen_at"]
    with storage._connect(db) as connection:
        rows = connection.execute("SELECT normalized_json FROM tender_records ORDER BY source").fetchall()
    assert json.loads(rows[0]["normalized_json"])["cpvs"] == ["90910000"]


def test_upsert_keeps_first_seen_and_updates_latest_notice_state(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    storage.store_records([record()], db)
    with storage._connect(db) as connection:
        first_seen = connection.execute("SELECT first_seen FROM tender_records").fetchone()[0]
    storage.store_records([record(title="Cleaning services revised", deadline="2027-02-10", value=12000)], db)
    with storage._connect(db) as connection:
        row = connection.execute("SELECT * FROM tender_records").fetchone()
    assert row["first_seen"] == first_seen
    assert row["title"] == "Cleaning services revised"
    assert row["deadline"] == "2027-02-10"
    assert row["value"] == "12000"
    assert json.loads(row["normalized_json"])["title"] == "Cleaning services revised"


def test_same_ocid_from_two_sources_is_stored_separately(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    storage.store_records([record("Find a Tender"), record("Contracts Finder")], db)
    assert storage.storage_stats(db)["stored_records"] == 2
    result = storage.reconcile_duplicates(db)
    assert result == {"records_examined": 2, "duplicate_groups": 1, "duplicate_records": 2}
    links = storage.duplicate_map(db)
    assert links["find a tender:process-1"]["canonical_id"] == "ocid:process-1"
    assert links["contracts finder:process-1"]["duplicate_match_method"] == "shared_ocid"
    assert {link["source"] for link in links["find a tender:process-1"]["source_links"]} == {"Find a Tender", "Contracts Finder"}
    assert storage.storage_stats(db)["duplicate_groups"] == 1


def test_exact_fingerprint_groups_cross_source_without_ocid(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    common = {"ocid": "", "published": "2026-12-10"}
    storage.store_records([record("Find a Tender", **common),
                           record("Contracts Finder", **common)], db)
    result = storage.reconcile_duplicates(db)
    assert result["duplicate_groups"] == 1
    links = storage.duplicate_map(db)
    assert links["find a tender:release-1"]["duplicate_match_method"] == "exact_title_buyer_publication"
    assert links["find a tender:release-1"]["duplicate_match_strength"] == "strong"


def test_nonmatching_notice_fingerprints_remain_separate(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    storage.store_records([record("Find a Tender", "", published="2026-12-10"),
                           record("Contracts Finder", "", title="Cleaning services in another area", published="2026-12-10")], db)
    result = storage.reconcile_duplicates(db)
    assert result["duplicate_groups"] == 0
    assert all(item["duplicate_match_strength"] == "unique" for item in storage.duplicate_map(db).values())


def test_ambiguous_same_source_fingerprint_does_not_merge(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    storage.store_records([record("Find a Tender", "process-a"),
                           record("Find a Tender", "process-b"),
                           record("Contracts Finder", "process-c")], db)
    result = storage.reconcile_duplicates(db)
    assert result["duplicate_groups"] == 0


def test_empty_upsert_does_not_create_rows(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    assert storage.store_records([], db) == 0
    assert storage.storage_stats(db)["stored_records"] == 0


def test_ingest_run_history_persists_status_counts_and_errors(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    started = "2026-12-11T10:00:00+00:00"
    run_id = storage.record_ingest_run(started_at=started, status="partial", fts_count=4,
                                       contracts_finder_count=0, records_processed=4,
                                       errors={"find_a_tender": None, "contracts_finder": "timeout"}, path=db)
    latest = storage.latest_ingest_run(db)
    assert latest["id"] == run_id
    assert latest["status"] == "partial"
    assert latest["find_a_tender_count"] == 4
    assert latest["contracts_finder_count"] == 0
    assert latest["records_processed"] == 4
    assert latest["changes_detected"] == 0
    assert latest["errors"]["contracts_finder"] == "timeout"


def test_detects_deadline_extension_and_contract_value_change(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    baseline = record()
    storage.store_records([baseline], db)
    revised = record(deadline="2027-02-10", value=15000)
    storage.store_records([revised], db)
    changes = storage.list_changes(path=db)
    assert {event["change_type"] for event in changes} == {"deadline_extended", "contract_value_changed"}
    deadline_event = next(event for event in changes if event["change_type"] == "deadline_extended")
    assert deadline_event["old_value"] == "2027-01-10"
    assert deadline_event["new_value"] == "2027-02-10"
    value_event = next(event for event in changes if event["change_type"] == "contract_value_changed")
    assert value_event["old_value"] == {"amount": 10000, "currency": "GBP"}
    assert value_event["new_value"] == {"amount": 15000, "currency": "GBP"}
    assert storage.storage_stats(db)["change_events"] == 2


def test_detects_deadline_shortening_cancellation_and_status_change(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    storage.store_records([record()], db)
    shortened = record(deadline="2027-01-05", status="active")
    storage.store_records([shortened], db)
    cancelled = record(deadline="2027-01-05", status="cancelled", is_cancelled=True)
    storage.store_records([cancelled], db)
    assert {event["change_type"] for event in storage.list_changes(path=db)} == {"deadline_changed", "status_changed", "cancelled"}


def test_first_seen_cancellation_is_logged_once(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    cancelled = record(status="cancelled", is_cancelled=True)
    storage.store_records([cancelled], db)
    storage.store_records([cancelled], db)
    changes = storage.list_changes(path=db)
    assert len(changes) == 1
    assert changes[0]["change_type"] == "cancelled"


def test_unchanged_snapshot_does_not_create_repeated_change_events(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    baseline = record()
    storage.store_records([baseline], db)
    updated = record(deadline="2027-02-10", value=15000)
    storage.store_records([updated], db)
    storage.store_records([updated], db)
    assert storage.storage_stats(db)["change_events"] == 2


def test_batch_keeps_latest_snapshot_before_change_comparison(tmp_path):
    db = tmp_path / "tenders.sqlite3"
    storage.store_records([record()], db)
    later = record(published="2026-12-12", deadline="2027-03-10")
    stale = record(published="2026-12-11", deadline="2027-02-10")
    storage.store_records([later, stale], db)
    changes = storage.list_changes(path=db)
    assert len(changes) == 1
    assert changes[0]["change_type"] == "deadline_extended"
    assert changes[0]["new_value"] == "2027-03-10"
