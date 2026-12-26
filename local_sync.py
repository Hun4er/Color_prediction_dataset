"""Offline SQLite gap inspection, authorized CSV import, and MongoDB sync."""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import sqlite3
from pathlib import Path

from pymongo import UpdateOne
from database import ensure_indexes, make_client, outcomes, record_doc


def _records_match(existing: dict, incoming: dict) -> bool:
    """Archive import times may differ across machines; all other fields must match."""
    ignored = set()
    if existing.get("source") == incoming.get("source") == "github_archive_unverified_provenance":
        ignored = {"observed_at", "observed_at_utc"}
    return all(existing.get(key) == value for key, value in incoming.items()
               if key not in ignored)


def gap_report(db: sqlite3.Connection) -> dict:
    periods = [row[0] for row in db.execute("SELECT DISTINCT ordinal FROM draws ORDER BY ordinal")]
    ranges = []
    for left, right in zip(periods, periods[1:]):
        if right - left > 1:
            ranges.append({"after_ordinal": left, "before_ordinal": right,
                           "missing": right - left - 1})
    return {"unique_periods": len(periods), "missing_periods": sum(g["missing"] for g in ranges),
            "gaps": ranges}


def import_csv(db: sqlite3.Connection, path: str | Path, fallback_source: str | None = None) -> int:
    """Import a user-authorized historical CSV; preserves supplied provenance."""
    from wingo_research_collector import normalize

    added = 0
    with Path(path).open(newline="", encoding="utf-8-sig") as file:
        for row in csv.DictReader(file):
            issue, number, color, premium, total, ordinal = normalize(row)
            source = (row.get("source") or fallback_source or "").strip()
            if not source:
                raise ValueError("CSV needs a source column or --source label")
            observed = (row.get("observed_at_utc") or row.get("observed_at") or
                        dt.datetime.now(dt.timezone.utc).isoformat())
            existing = db.execute("SELECT number,color FROM draws WHERE issue=?", (issue,)).fetchall()
            if any((old_number, old_color) != (number, color) for old_number, old_color in existing):
                raise ValueError(f"Conflicting outcomes for {issue}; import rolled back")
            cursor = db.execute("""INSERT OR IGNORE INTO draws
                (source,issue,number,color,premium,total,ordinal,observed_at)
                VALUES (?,?,?,?,?,?,?,?)""",
                (source, issue, number, color, premium, total, ordinal, observed))
            added += cursor.rowcount
    db.commit()
    return added


def sync_to_mongo(sqlite_path: str | Path, client=None) -> dict:
    """Incrementally sync unsent rows; markers advance only after Atlas verification."""
    own_client = client is None
    client = client or make_client()
    db = sqlite3.connect(sqlite_path)
    db.row_factory = sqlite3.Row
    db.execute("CREATE TABLE IF NOT EXISTS mongo_sync (source TEXT NOT NULL, issue TEXT NOT NULL, PRIMARY KEY(source, issue))")
    db.commit()
    collection = outcomes(client)
    try:
        client.admin.command("ping")
        ensure_indexes(collection)
        rows = db.execute("""SELECT d.source,d.issue,d.number,d.color,d.premium,d.total,d.ordinal,d.observed_at
            FROM draws d LEFT JOIN mongo_sync s ON s.source=d.source AND s.issue=d.issue
            WHERE s.issue IS NULL ORDER BY d.ordinal,d.source""").fetchall()
        synced = 0
        for start in range(0, len(rows), 500):
            batch = [record_doc({"source": row["source"], "issue": row["issue"],
                "number": row["number"], "color": row["color"], "premium": row["premium"],
                "total": row["total"], "ordinal": row["ordinal"],
                "observed_at": row["observed_at"]}) for row in rows[start:start + 500]]
            issues = [doc["issueNumber"] for doc in batch]
            stored = list(collection.find({"issueNumber": {"$in": issues}}))
            by_key = {(doc["source"], doc["issueNumber"]): doc for doc in stored}
            by_issue = {}
            for old in stored:
                earlier = by_issue.setdefault(old["issueNumber"], old)
                if (earlier["number"], earlier["color"]) != (old["number"], old["color"]):
                    raise ValueError(f"Conflicting Atlas outcomes for {old['issueNumber']}")
            operations, pending = [], []
            for doc in batch:
                old = by_issue.get(doc["issueNumber"])
                if old and (old["number"], old["color"]) != (doc["number"], doc["color"]):
                    raise ValueError(f"Conflicting outcomes for {doc['issueNumber']}")
                existing = by_key.get((doc["source"], doc["issueNumber"]))
                if existing and not _records_match(existing, doc):
                    raise ValueError(f"Existing Atlas record differs for {doc['source']} / {doc['issueNumber']}")
                query = {"source": doc["source"], "issueNumber": doc["issueNumber"]}
                operations.append(UpdateOne(query, {"$setOnInsert": doc}, upsert=True))
                pending.append((query, doc))
            try:
                collection.bulk_write(operations, ordered=False)
            except TypeError:  # mongomock version compatibility
                for query, doc in pending:
                    collection.update_one(query, {"$setOnInsert": doc}, upsert=True)
            verified = {(doc["source"], doc["issueNumber"]): doc for doc in collection.find(
                {"issueNumber": {"$in": issues}})}
            for doc in batch:
                persisted = verified.get((doc["source"], doc["issueNumber"]))
                if not persisted or not _records_match(persisted, doc):
                    raise RuntimeError(f"MongoDB sync verification failed for {doc['issueNumber']}")
            with db:
                db.executemany("INSERT OR IGNORE INTO mongo_sync(source,issue) VALUES (?,?)",
                               [(doc["source"], doc["issueNumber"]) for doc in batch])
            synced += len(batch)
        return {"synced_this_run": synced, "local_source_records": db.execute("select count(*) from draws").fetchone()[0],
                "atlas_source_records": collection.count_documents({}), "verified": True}
    finally:
        db.close()
        if own_client:
            client.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite", default="research_data/research.sqlite3")
    parser.add_argument("--gaps", action="store_true", help="report missing ordinals without network access")
    parser.add_argument("--sync-mongo", action="store_true", help="idempotently sync SQLite to Atlas")
    parser.add_argument("--import-csv", metavar="PATH", help="import an authorized historical CSV into SQLite")
    parser.add_argument("--source", help="fallback provenance label for imported rows lacking source")
    args = parser.parse_args()
    if not (args.gaps or args.sync_mongo or args.import_csv):
        parser.error("choose --gaps, --sync-mongo, or --import-csv")
    db = sqlite3.connect(args.sqlite)
    try:
        if args.import_csv:
            print(json.dumps({"imported_source_records": import_csv(db, args.import_csv, args.source)}))
        if args.gaps:
            print(json.dumps(gap_report(db), sort_keys=True))
    finally:
        db.close()
    if args.sync_mongo:
        # Database errors exit non-zero; SQLite remains untouched and can be synced later.
        print(json.dumps(sync_to_mongo(args.sqlite), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
