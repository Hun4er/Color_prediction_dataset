"""Idempotently copy the immutable local SQLite ledger into MongoDB Atlas."""
from __future__ import annotations

import argparse
import json
import sqlite3
from collections import Counter
from pathlib import Path

from pymongo import UpdateOne
from pymongo.errors import PyMongoError
from database import ensure_indexes, make_client, outcomes, record_doc


def migrate(sqlite_path: str | Path, collection) -> dict:
    db = sqlite3.connect(f"file:{Path(sqlite_path).resolve().as_posix()}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    rows = db.execute("SELECT source, issue, number, color, premium, total, ordinal, observed_at FROM draws ORDER BY ordinal, source")
    expected, before = [], Counter()
    try:
        for row in rows:
            doc = record_doc({"source": row["source"], "issueNumber": row["issue"],
                "number": row["number"], "color": row["color"], "premium": row["premium"],
                "total": row["total"], "ordinal": row["ordinal"], "observed_at": row["observed_at"]})
            expected.append(doc)
            before[doc["source"]] += 1
    finally:
        db.close()
    if not expected:
        raise ValueError("SQLite source contains no records; refusing empty migration")
    outcomes_by_issue = {}
    for doc in expected:
        prior = outcomes_by_issue.setdefault(doc["issueNumber"], (doc["number"], doc["color"]))
        if prior != (doc["number"], doc["color"]):
            raise ValueError(f"Conflicting SQLite outcomes for {doc['issueNumber']}")
    ensure_indexes(collection)
    start_count = collection.count_documents({})
    for offset in range(0, len(expected), 500):
        batch = expected[offset:offset + 500]
        issues = [doc["issueNumber"] for doc in batch]
        stored = list(collection.find({"issueNumber": {"$in": issues}}))
        by_key = {(doc["source"], doc["issueNumber"]): doc for doc in stored}
        by_issue = {}
        for doc in stored:
            old = by_issue.setdefault(doc["issueNumber"], doc)
            if (old["number"], old["color"]) != (doc["number"], doc["color"]):
                raise ValueError(f"Conflicting Atlas outcomes for {doc['issueNumber']}")
        operations = []
        pending = []
        for doc in batch:
            old = by_issue.get(doc["issueNumber"])
            if old and (old["number"], old["color"]) != (doc["number"], doc["color"]):
                raise ValueError(f"Conflicting outcomes for {doc['issueNumber']}")
            existing = by_key.get((doc["source"], doc["issueNumber"]))
            if existing:
                if any(existing.get(key) != value for key, value in doc.items()):
                    raise RuntimeError(f"Existing Atlas record differs for {doc['source']} / {doc['issueNumber']}")
            else:
                query = {"source": doc["source"], "issueNumber": doc["issueNumber"]}
                update = {"$setOnInsert": doc}
                pending.append((query, update))
                operations.append(UpdateOne(query, update, upsert=True))
        if operations:
            try:
                collection.bulk_write(operations, ordered=False)
            except TypeError:  # mongomock lacks PyMongo's newer bulk update signature.
                collection.insert_many([update["$setOnInsert"] for _, update in pending],
                                       ordered=False)
    # Verify every source-period identity and preserved business/provenance field.
    after = Counter()
    for source in before:
        after[source] = collection.count_documents({"source": source})
    for offset in range(0, len(expected), 500):
        batch = expected[offset:offset + 500]
        stored = {(doc["source"], doc["issueNumber"]): doc for doc in collection.find(
            {"issueNumber": {"$in": [row["issueNumber"] for row in batch]}})}
        for doc in batch:
            persisted = stored.get((doc["source"], doc["issueNumber"]))
            if not persisted or any(persisted.get(key) != value for key, value in doc.items()):
                raise RuntimeError(f"Migration verification failed for {doc['source']} / {doc['issueNumber']}")
    if before != after:
        raise RuntimeError(f"Source counts differ after migration: before={dict(before)}, after={dict(after)}")
    return {"sqlite_source_records": sum(before.values()), "sqlite_unique_periods": len({x["issueNumber"] for x in expected}),
            "atlas_before_records": start_count, "atlas_after_records": collection.count_documents({}),
            "source_counts": dict(before), "verified": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite", default="research_data/research.sqlite3")
    args = parser.parse_args()
    try:
        client = make_client()
    except RuntimeError as exc:
        parser.error(str(exc))
    try:
        client.admin.command("ping")
        result = migrate(args.sqlite, outcomes(client))
        print(json.dumps(result, indent=2, sort_keys=True))
    except PyMongoError:
        parser.error("MongoDB connection or migration failed. Check MONGODB_URI, Atlas network access, and database-user permissions; credentials are not shown.")
    finally:
        client.close()


if __name__ == "__main__":
    main()
