"""MongoDB persistence and archival migration helpers."""
from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError

DB_NAME = "wingo_research"
COLLECTION_NAME = "outcomes"
PROJECT_ROOT = Path(__file__).resolve().parent


def load_project_environment(env_file: str | Path | None = None) -> None:
    """Load root .env independently of cwd without overriding platform env vars."""
    load_dotenv(dotenv_path=Path(env_file) if env_file else PROJECT_ROOT / ".env",
                override=False)


load_project_environment()


def make_client(uri: str | None = None) -> MongoClient:
    uri = uri or os.getenv("MONGODB_URI")
    if not uri or not uri.strip():
        raise RuntimeError(
            "MONGODB_URI is not configured. Add it to the project-root .env file "
            "for local use, or set MONGODB_URI in the Render service environment."
        )
    return MongoClient(uri, serverSelectionTimeoutMS=8000, connectTimeoutMS=8000,
                       appname="wingo-offline-research")


def outcomes(client: MongoClient):
    return client[DB_NAME][COLLECTION_NAME]


def ensure_indexes(collection) -> None:
    collection.create_index([("source", ASCENDING), ("issueNumber", ASCENDING)],
                            unique=True, name="source_period_unique")
    collection.create_index([("ordinal", ASCENDING)], name="period_ordinal")
    collection.create_index([("issueNumber", ASCENDING)], name="period_lookup")
    collection.create_index([("source", ASCENDING), ("ordinal", ASCENDING)],
                            name="source_period_scan")


def record_doc(row: dict[str, Any]) -> dict[str, Any]:
    """Return the full existing data model without replacing provenance."""
    issue = str(row.get("issueNumber", row.get("issue")))
    total = str(row.get("sum", row.get("total", "")))
    observed = str(row.get("observed_at_utc", row.get("observed_at")))
    return {
        "issueNumber": issue, "issue": issue, "number": int(row["number"]),
        "color": str(row["color"]), "premium": str(row["premium"]),
        "sum": total, "total": total,
        "ordinal": int(row["ordinal"]), "source": str(row["source"]),
        "observed_at_utc": observed, "observed_at": observed,
    }


def check_conflict(collection, doc: dict[str, Any]) -> None:
    prior = collection.find_one({"issueNumber": doc["issueNumber"]},
                                {"number": 1, "color": 1})
    if prior and (prior["number"], prior["color"]) != (doc["number"], doc["color"]):
        raise ValueError(f"Conflicting outcomes for {doc['issueNumber']}")


def insert_outcomes(collection, docs: list[dict[str, Any]]) -> int:
    if not docs:
        raise ValueError("Empty result batch")
    added = 0
    # Sequential writes ensure conflicts are checked before adding each record.
    for doc in docs:
        check_conflict(collection, doc)
        result = collection.update_one(
            {"source": doc["source"], "issueNumber": doc["issueNumber"]},
            {"$setOnInsert": doc}, upsert=True)
        added += int(result.upserted_id is not None)
    return added


def acquire_lease(collection, owner: str, now: datetime, seconds: int = 1800) -> bool:
    """Acquire/renew one distributed collector lease in a dedicated collection."""
    try:
        collection.find_one_and_update(
            {"_id": "collector", "$or": [{"owner": owner}, {"expires_at": {"$lte": now}},
                                             {"expires_at": {"$exists": False}}]},
            {"$set": {"owner": owner, "expires_at": now.replace(microsecond=0) +
                      __import__("datetime").timedelta(seconds=seconds)}},
            upsert=True, return_document=ReturnDocument.AFTER)
        return True
    except DuplicateKeyError:
        return False


def release_lease(collection, owner: str) -> None:
    collection.delete_one({"_id": "collector", "owner": owner})


def renew_lease(collection, owner: str, now: datetime, seconds: int = 1800) -> bool:
    result = collection.update_one({"_id": "collector", "owner": owner},
        {"$set": {"expires_at": now + __import__("datetime").timedelta(seconds=seconds)}})
    return result.matched_count == 1


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()
