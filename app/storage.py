"""Persistent normalized tender storage for monitoring milestones."""
from __future__ import annotations

import json
import hashlib
from decimal import Decimal, InvalidOperation
import os
import re
import sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

DB_PATH = Path(os.getenv("TENDER_RADAR_DB_PATH", "data/tender_radar.sqlite3"))


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _connect(path: str | Path | None = None) -> sqlite3.Connection:
    target = Path(path) if path is not None else DB_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(target, timeout=10)
    connection.row_factory = sqlite3.Row
    return connection


def init_db(path: str | Path | None = None) -> None:
    with _connect(path) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id TEXT PRIMARY KEY,
                email TEXT NOT NULL UNIQUE COLLATE NOCASE,
                password_hash TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS auth_sessions (
                token_hash TEXT PRIMARY KEY,
                user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                expires_at TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS idx_auth_sessions_expiry ON auth_sessions(expires_at)")
        db.execute("""
            CREATE TABLE IF NOT EXISTS app_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS tender_records (
                record_key TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                source_record_id TEXT NOT NULL,
                ocid TEXT,
                title TEXT NOT NULL,
                buyer TEXT NOT NULL,
                published TEXT,
                deadline TEXT,
                value TEXT,
                currency TEXT,
                source_url TEXT NOT NULL,
                normalized_json TEXT NOT NULL,
                first_seen TEXT NOT NULL,
                last_seen TEXT NOT NULL,
                stored_at TEXT NOT NULL
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS idx_tender_records_source ON tender_records(source)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_tender_records_ocid ON tender_records(ocid)")
        db.execute("""
            CREATE TABLE IF NOT EXISTS ingest_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at TEXT NOT NULL,
                finished_at TEXT NOT NULL,
                status TEXT NOT NULL,
                find_a_tender_count INTEGER NOT NULL DEFAULT 0,
                contracts_finder_count INTEGER NOT NULL DEFAULT 0,
                records_processed INTEGER NOT NULL DEFAULT 0,
                changes_detected INTEGER NOT NULL DEFAULT 0,
                errors_json TEXT NOT NULL DEFAULT '{}'
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS duplicate_links (
                record_key TEXT PRIMARY KEY,
                canonical_id TEXT NOT NULL,
                match_method TEXT NOT NULL,
                match_strength TEXT NOT NULL,
                duplicate_sources_json TEXT NOT NULL,
                reconciled_at TEXT NOT NULL
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS idx_duplicate_links_canonical ON duplicate_links(canonical_id)")
        db.execute("""
            CREATE TABLE IF NOT EXISTS change_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                record_key TEXT NOT NULL,
                change_type TEXT NOT NULL,
                old_value_json TEXT,
                new_value_json TEXT,
                detected_at TEXT NOT NULL
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS idx_change_events_record ON change_events(record_key, detected_at)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_change_events_type ON change_events(change_type, detected_at)")
        db.execute("""
            CREATE TABLE IF NOT EXISTS alert_deliveries (
                record_key TEXT NOT NULL,
                recipient TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (record_key, recipient)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS search_profiles (
                id TEXT PRIMARY KEY,
                owner_id TEXT REFERENCES users(id) ON DELETE CASCADE,
                name TEXT NOT NULL,
                profile_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        profile_columns = {row["name"] for row in db.execute("PRAGMA table_info(search_profiles)")}
        if "owner_id" not in profile_columns:
            db.execute("ALTER TABLE search_profiles ADD COLUMN owner_id TEXT REFERENCES users(id) ON DELETE CASCADE")
        ingest_columns = {row["name"] for row in db.execute("PRAGMA table_info(ingest_runs)")}
        if "changes_detected" not in ingest_columns:
            db.execute("ALTER TABLE ingest_runs ADD COLUMN changes_detected INTEGER NOT NULL DEFAULT 0")


def _record_key(record: dict[str, Any]) -> str:
    source = str(record.get("source") or "unknown").strip().lower()
    ocid = str(record.get("ocid") or "").strip()
    identifier = ocid or str(record.get("id") or record.get("url") or record.get("title") or "unknown")
    return f"{source}:{identifier}"


def record_key(record: dict[str, Any]) -> str:
    return _record_key(record)


def store_records(records: list[dict[str, Any]], path: str | Path | None = None,
                  newly_inserted: list[dict[str, Any]] | None = None) -> int:
    """Upsert the latest normalized state per source/process, preserving first_seen."""
    if not records:
        return 0
    latest_by_key: dict[str, dict[str, Any]] = {}
    for record in records:
        key = _record_key(record)
        current = latest_by_key.get(key)
        if current is None or str(record.get("published") or "") >= str(current.get("published") or ""):
            latest_by_key[key] = record
    records = list(latest_by_key.values())
    init_db(path)
    now = _now()
    rows = []
    for record in records:
        source = str(record.get("source") or "unknown")
        rows.append((
            _record_key(record), source, str(record.get("id") or ""),
            str(record.get("ocid") or "") or None, str(record.get("title") or "Untitled opportunity"),
            str(record.get("buyer") or "Buyer not stated"), record.get("published"), record.get("deadline"),
            str(record.get("value")) if record.get("value") is not None else None,
            str(record.get("currency") or "GBP"), str(record.get("url") or ""),
            json.dumps(record, ensure_ascii=False, sort_keys=True, default=str), now, now, now,
        ))
    with _connect(path) as db:
        for row, record in zip(rows, records):
            key = row[0]
            previous = db.execute("SELECT normalized_json FROM tender_records WHERE record_key=?", (key,)).fetchone()
            if previous is None and newly_inserted is not None:
                newly_inserted.append(record)
            if previous:
                before = json.loads(previous["normalized_json"])
                for change_type, old_value, new_value in _detect_changes(before, record):
                    db.execute("""
                        INSERT INTO change_events (record_key, change_type, old_value_json, new_value_json, detected_at)
                        VALUES (?, ?, ?, ?, ?)
                    """, (key, change_type, json.dumps(old_value, sort_keys=True, default=str),
                          json.dumps(new_value, sort_keys=True, default=str), now))
            elif record.get("is_cancelled"):
                db.execute("""
                    INSERT INTO change_events (record_key, change_type, old_value_json, new_value_json, detected_at)
                    VALUES (?, ?, ?, ?, ?)
                """, (key, "cancelled", None, json.dumps(record.get("status"), default=str), now))
            db.execute("""
            INSERT INTO tender_records (
                record_key, source, source_record_id, ocid, title, buyer, published, deadline,
                value, currency, source_url, normalized_json, first_seen, last_seen, stored_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(record_key) DO UPDATE SET
                source_record_id=excluded.source_record_id,
                title=excluded.title, buyer=excluded.buyer, published=excluded.published,
                deadline=excluded.deadline, value=excluded.value, currency=excluded.currency,
                source_url=excluded.source_url, normalized_json=excluded.normalized_json,
                last_seen=excluded.last_seen, stored_at=excluded.stored_at
            """, row)
    return len(rows)


def claim_alert(record: dict[str, Any], recipient: str, path: str | Path | None = None) -> bool:
    """Atomically reserve a send; failed or stale in-progress sends can retry."""
    init_db(path)
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat()
    stale_before = (now_dt - timedelta(minutes=10)).isoformat()
    key = _record_key(record)
    with _connect(path) as db:
        cursor = db.execute("""
            INSERT INTO alert_deliveries (record_key, recipient, status, attempts, created_at, updated_at)
            VALUES (?, ?, 'sending', 1, ?, ?)
            ON CONFLICT(record_key, recipient) DO UPDATE SET status='sending', attempts=attempts+1,
                last_error=NULL, updated_at=excluded.updated_at
            WHERE alert_deliveries.status='failed'
               OR (alert_deliveries.status='sending' AND alert_deliveries.updated_at < ?)
        """, (key, recipient, now, now, stale_before))
    return cursor.rowcount == 1


def finish_alert(record: dict[str, Any], recipient: str, *, error: str | None = None,
                 path: str | Path | None = None) -> None:
    init_db(path)
    with _connect(path) as db:
        db.execute("UPDATE alert_deliveries SET status=?, last_error=?, updated_at=? WHERE record_key=? AND recipient=?",
                   ("failed" if error else "sent", error, _now(), _record_key(record), recipient))


def alert_stats(path: str | Path | None = None) -> dict[str, int]:
    init_db(path)
    with _connect(path) as db:
        return {row["status"]: row["total"] for row in db.execute(
            "SELECT status, COUNT(*) AS total FROM alert_deliveries GROUP BY status")}


def create_user(user_id: str, email: str, password_hash: str,
                path: str | Path | None = None) -> dict[str, Any]:
    """Create an account; the first account adopts pre-auth local profiles."""
    init_db(path)
    now = _now()
    with _connect(path) as db:
        db.execute("BEGIN IMMEDIATE")
        existing_users = db.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        db.execute("INSERT INTO users (id, email, password_hash, created_at) VALUES (?, ?, ?, ?)",
                   (user_id, email.strip().lower(), password_hash, now))
        if existing_users == 0:
            db.execute("UPDATE search_profiles SET owner_id=? WHERE owner_id IS NULL", (user_id,))
        return {"id": user_id, "email": email.strip().lower(), "created_at": now}


def user_count(path: str | Path | None = None) -> int:
    init_db(path)
    with _connect(path) as db:
        return int(db.execute("SELECT COUNT(*) FROM users").fetchone()[0])


def get_user_by_email(email: str, path: str | Path | None = None) -> dict[str, Any] | None:
    init_db(path)
    with _connect(path) as db:
        row = db.execute("SELECT * FROM users WHERE email=? COLLATE NOCASE", (email.strip(),)).fetchone()
    return dict(row) if row else None


def create_session(token_hash: str, user_id: str, expires_at: str,
                   path: str | Path | None = None) -> None:
    init_db(path)
    with _connect(path) as db:
        db.execute("INSERT INTO auth_sessions (token_hash, user_id, expires_at, created_at) VALUES (?, ?, ?, ?)",
                   (token_hash, user_id, expires_at, _now()))


def get_session_user(token_hash: str, path: str | Path | None = None) -> dict[str, Any] | None:
    init_db(path)
    with _connect(path) as db:
        row = db.execute("""
            SELECT u.id, u.email FROM auth_sessions s JOIN users u ON u.id=s.user_id
            WHERE s.token_hash=? AND s.expires_at>?
        """, (token_hash, _now())).fetchone()
    return dict(row) if row else None


def delete_session(token_hash: str, path: str | Path | None = None) -> None:
    init_db(path)
    with _connect(path) as db:
        db.execute("DELETE FROM auth_sessions WHERE token_hash=?", (token_hash,))


def purge_expired_sessions(path: str | Path | None = None) -> int:
    init_db(path)
    with _connect(path) as db:
        cursor = db.execute("DELETE FROM auth_sessions WHERE expires_at<=?", (_now(),))
        return cursor.rowcount


def failed_alert_deliveries(path: str | Path | None = None) -> list[dict[str, Any]]:
    """Return each failed notice/recipient pair for targeted scheduler retry."""
    init_db(path)
    with _connect(path) as db:
        rows = db.execute("""
            SELECT DISTINCT r.normalized_json, a.recipient
            FROM alert_deliveries a JOIN tender_records r USING(record_key)
            WHERE a.status='failed'
            ORDER BY r.title
        """).fetchall()
    return [{"record": json.loads(row["normalized_json"]), "recipient": row["recipient"]}
            for row in rows]


def get_state(key: str, path: str | Path | None = None) -> str | None:
    init_db(path)
    with _connect(path) as db:
        row = db.execute("SELECT value FROM app_state WHERE key=?", (key,)).fetchone()
    return row["value"] if row else None


def set_state(key: str, value: str, path: str | Path | None = None) -> None:
    init_db(path)
    with _connect(path) as db:
        db.execute("""
            INSERT INTO app_state (key, value, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at
        """, (key, value, _now()))


def list_profiles(path: str | Path | None = None, owner_id: str | None = None) -> list[dict[str, Any]]:
    init_db(path)
    with _connect(path) as db:
        if owner_id is None:
            rows = db.execute("SELECT profile_json FROM search_profiles ORDER BY name COLLATE NOCASE").fetchall()
        else:
            rows = db.execute("SELECT profile_json FROM search_profiles WHERE owner_id=? ORDER BY name COLLATE NOCASE",
                              (owner_id,)).fetchall()
    return [json.loads(row["profile_json"]) for row in rows]


def get_profile(profile_id: str, path: str | Path | None = None,
                owner_id: str | None = None) -> dict[str, Any] | None:
    init_db(path)
    with _connect(path) as db:
        if owner_id is None:
            row = db.execute("SELECT profile_json FROM search_profiles WHERE id=?", (profile_id,)).fetchone()
        else:
            row = db.execute("SELECT profile_json FROM search_profiles WHERE id=? AND owner_id=?",
                             (profile_id, owner_id)).fetchone()
    return json.loads(row["profile_json"]) if row else None


def save_profile(profile: dict[str, Any], path: str | Path | None = None,
                 owner_id: str | None = None) -> dict[str, Any]:
    init_db(path)
    now = _now()
    with _connect(path) as db:
        existing = db.execute("SELECT created_at FROM search_profiles WHERE id=?", (profile["id"],)).fetchone()
        profile["created_at"] = existing["created_at"] if existing else now
        profile["updated_at"] = now
        db.execute("""
            INSERT INTO search_profiles (id, owner_id, name, profile_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET owner_id=excluded.owner_id, name=excluded.name, profile_json=excluded.profile_json,
                updated_at=excluded.updated_at
        """, (profile["id"], owner_id, profile["name"], json.dumps(profile, ensure_ascii=False, sort_keys=True),
              profile["created_at"], profile["updated_at"]))
    return profile


def delete_profile(profile_id: str, path: str | Path | None = None,
                   owner_id: str | None = None) -> bool:
    init_db(path)
    with _connect(path) as db:
        if owner_id is None:
            cursor = db.execute("DELETE FROM search_profiles WHERE id=?", (profile_id,))
        else:
            cursor = db.execute("DELETE FROM search_profiles WHERE id=? AND owner_id=?", (profile_id, owner_id))
    return cursor.rowcount > 0


def _amount(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        return Decimal(str(value)).normalize()
    except (InvalidOperation, ValueError):
        return None


def _date_value(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


def _detect_changes(before: dict[str, Any], after: dict[str, Any]) -> list[tuple[str, Any, Any]]:
    changes = []
    was_cancelled, is_cancelled = bool(before.get("is_cancelled")), bool(after.get("is_cancelled"))
    if is_cancelled and not was_cancelled:
        changes.append(("cancelled", before.get("status"), after.get("status")))
    elif was_cancelled != is_cancelled:
        changes.append(("cancellation_status_changed", before.get("status"), after.get("status")))
    elif before.get("status") != after.get("status"):
        changes.append(("status_changed", before.get("status"), after.get("status")))

    old_deadline, new_deadline = before.get("deadline"), after.get("deadline")
    if old_deadline != new_deadline:
        old_dt, new_dt = _date_value(old_deadline), _date_value(new_deadline)
        if old_dt and new_dt:
            event = "deadline_extended" if new_dt > old_dt else "deadline_changed"
        elif new_dt:
            event = "deadline_added"
        elif old_dt:
            event = "deadline_removed"
        else:
            event = "deadline_changed"
        changes.append((event, old_deadline, new_deadline))

    old_value, new_value = _amount(before.get("value")), _amount(after.get("value"))
    old_currency, new_currency = before.get("currency"), after.get("currency")
    if old_value != new_value or old_currency != new_currency:
        old_money = {"amount": before.get("value"), "currency": old_currency}
        new_money = {"amount": after.get("value"), "currency": new_currency}
        if old_value is None and new_value is not None:
            event = "contract_value_added"
        elif old_value is not None and new_value is None:
            event = "contract_value_removed"
        else:
            event = "contract_value_changed"
        changes.append((event, old_money, new_money))
    return changes


def storage_stats(path: str | Path | None = None) -> dict[str, Any]:
    init_db(path)
    with _connect(path) as db:
        total = db.execute("SELECT COUNT(*) FROM tender_records").fetchone()[0]
        by_source = {row["source"]: row["total"] for row in db.execute(
            "SELECT source, COUNT(*) AS total FROM tender_records GROUP BY source ORDER BY source")}
        latest = db.execute("SELECT MAX(last_seen) FROM tender_records").fetchone()[0]
        duplicates = db.execute("SELECT COUNT(*) FROM (SELECT canonical_id FROM duplicate_links GROUP BY canonical_id HAVING COUNT(*) > 1)").fetchone()[0]
        change_events = db.execute("SELECT COUNT(*) FROM change_events").fetchone()[0]
    return {"stored_records": total, "records_by_source": by_source, "duplicate_groups": duplicates,
            "change_events": change_events, "last_seen_at": latest}


def list_changes(limit: int = 100, path: str | Path | None = None) -> list[dict[str, Any]]:
    init_db(path)
    limit = max(1, min(int(limit), 500))
    with _connect(path) as db:
        rows = db.execute("""
            SELECT c.id, c.record_key, c.change_type, c.old_value_json, c.new_value_json,
                   c.detected_at, r.source, r.title, r.source_url, r.ocid,
                   d.canonical_id
            FROM change_events c JOIN tender_records r USING(record_key)
            LEFT JOIN duplicate_links d USING(record_key)
            ORDER BY c.id DESC LIMIT ?
        """, (limit,)).fetchall()
    output = []
    for row in rows:
        event = dict(row)
        event["old_value"] = json.loads(event.pop("old_value_json")) if event["old_value_json"] else None
        event["new_value"] = json.loads(event.pop("new_value_json")) if event["new_value_json"] else None
        output.append(event)
    return output


def _fingerprint(row: sqlite3.Row) -> tuple[str, str, str] | None:
    title = re.sub(r"\W+", " ", row["title"].lower()).strip()
    buyer = re.sub(r"\W+", " ", row["buyer"].lower()).strip()
    published = row["published"] or ""
    if len(title) < 12 or buyer in {"", "buyer not stated"} or not published:
        return None
    return title, buyer, published


def reconcile_duplicates(path: str | Path | None = None) -> dict[str, int]:
    """Rebuild cross-provider canonical links using conservative, explainable rules."""
    init_db(path)
    with _connect(path) as db:
        rows = db.execute("SELECT record_key, source, ocid, title, buyer, published, source_url, normalized_json FROM tender_records ORDER BY record_key").fetchall()
        clusters: list[tuple[list[sqlite3.Row], str, str, str]] = []
        assigned: set[str] = set()

        by_ocid: dict[str, list[sqlite3.Row]] = {}
        for row in rows:
            if row["ocid"]:
                by_ocid.setdefault(row["ocid"].strip().lower(), []).append(row)
        for ocid, group in by_ocid.items():
            sources = {row["source"] for row in group}
            if len(sources) > 1:
                clusters.append((group, f"ocid:{ocid}", "shared_ocid", "confirmed"))
                assigned.update(row["record_key"] for row in group)

        by_fingerprint: dict[tuple[str, str, str], list[sqlite3.Row]] = {}
        for row in rows:
            if row["record_key"] in assigned:
                continue
            fingerprint = _fingerprint(row)
            if fingerprint:
                by_fingerprint.setdefault(fingerprint, []).append(row)
        for fingerprint, group in by_fingerprint.items():
            source_counts: dict[str, int] = {}
            for row in group:
                source_counts[row["source"]] = source_counts.get(row["source"], 0) + 1
            if len(source_counts) > 1 and all(count == 1 for count in source_counts.values()):
                digest = hashlib.sha256("|".join(fingerprint).encode()).hexdigest()[:20]
                clusters.append((group, f"fingerprint:{digest}", "exact_title_buyer_publication", "strong"))
                assigned.update(row["record_key"] for row in group)

        now = _now()
        links: list[tuple[str, str, str, str, str, str]] = []
        for row in rows:
            if row["record_key"] not in assigned:
                links.append((row["record_key"], row["record_key"], "single_source_record", "unique", "[]", now))
        for group, canonical_id, method, strength in clusters:
            sources_json = json.dumps(sorted({row["source"] for row in group}))
            for row in group:
                links.append((row["record_key"], canonical_id, method, strength, sources_json, now))
        db.execute("DELETE FROM duplicate_links")
        db.executemany("""
            INSERT INTO duplicate_links (record_key, canonical_id, match_method, match_strength,
                duplicate_sources_json, reconciled_at) VALUES (?, ?, ?, ?, ?, ?)
        """, links)
    return {"records_examined": len(rows), "duplicate_groups": len(clusters),
            "duplicate_records": sum(len(group) for group, *_ in clusters)}


def duplicate_map(path: str | Path | None = None) -> dict[str, dict[str, Any]]:
    init_db(path)
    with _connect(path) as db:
        rows = db.execute("""
            SELECT d.*, r.source, r.source_record_id, r.source_url, r.title
            FROM duplicate_links d JOIN tender_records r USING(record_key)
            ORDER BY d.canonical_id, r.source
        """).fetchall()
    groups: dict[str, list[sqlite3.Row]] = {}
    for row in rows:
        groups.setdefault(row["canonical_id"], []).append(row)
    result = {}
    for canonical_id, members in groups.items():
        first = members[0]
        links = [{"source": member["source"], "url": member["source_url"],
                  "record_id": member["source_record_id"], "title": member["title"]}
                 for member in members]
        for member in members:
            result[member["record_key"]] = {
                "canonical_id": canonical_id,
                "duplicate_match_method": member["match_method"],
                "duplicate_match_strength": member["match_strength"],
                "duplicate_sources": json.loads(member["duplicate_sources_json"]),
                "source_links": links,
            }
    return result


def duplicate_groups(path: str | Path | None = None) -> list[dict[str, Any]]:
    init_db(path)
    with _connect(path) as db:
        group_rows = db.execute("""
            SELECT canonical_id, MIN(match_method) AS match_method, MIN(match_strength) AS match_strength
            FROM duplicate_links GROUP BY canonical_id HAVING COUNT(*) > 1 ORDER BY canonical_id
        """).fetchall()
        groups = []
        for group in group_rows:
            members = db.execute("""
                SELECT r.source, r.source_record_id, r.ocid, r.title, r.buyer, r.published,
                       r.source_url, r.first_seen, r.last_seen
                FROM duplicate_links d JOIN tender_records r USING(record_key)
                WHERE d.canonical_id=? ORDER BY r.source
            """, (group["canonical_id"],)).fetchall()
            groups.append({"canonical_id": group["canonical_id"], "match_method": group["match_method"],
                           "match_strength": group["match_strength"], "records": [dict(row) for row in members]})
    return groups


def record_ingest_run(*, started_at: str, status: str, fts_count: int = 0,
                      contracts_finder_count: int = 0, records_processed: int = 0,
                      changes_detected: int = 0,
                      errors: dict[str, str | None] | None = None,
                      path: str | Path | None = None) -> int:
    init_db(path)
    finished_at = _now()
    with _connect(path) as db:
        cursor = db.execute("""
            INSERT INTO ingest_runs (started_at, finished_at, status, find_a_tender_count,
                contracts_finder_count, records_processed, changes_detected, errors_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (started_at, finished_at, status, fts_count, contracts_finder_count,
              records_processed, changes_detected, json.dumps(errors or {}, sort_keys=True)))
        return int(cursor.lastrowid)


def latest_ingest_run(path: str | Path | None = None) -> dict[str, Any] | None:
    init_db(path)
    with _connect(path) as db:
        row = db.execute("SELECT * FROM ingest_runs ORDER BY id DESC LIMIT 1").fetchone()
    if row is None:
        return None
    result = dict(row)
    result["errors"] = json.loads(result.pop("errors_json"))
    return result
