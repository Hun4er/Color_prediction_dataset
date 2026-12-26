import csv
import sqlite3
import urllib.error

import mongomock
import pytest
from pymongo.errors import ConnectionFailure

from database import record_doc
from local_sync import gap_report, import_csv, sync_to_mongo
from wingo_research_collector import ARCHIVE, COLORS, init


def make_csv(path, start, stop):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=["issueNumber", "number", "color", "premium", "sum",
            "source", "observed_at_utc"])
        writer.writeheader()
        for seq in range(start, stop + 1):
            digit = seq % 10
            writer.writerow({"issueNumber": f"2026122410005{seq:04}", "number": digit,
                "color": COLORS[digit], "premium": digit, "sum": 0, "source": ARCHIVE,
                "observed_at_utc": "2026-12-24T01:02:03+00:00"})


class FakeClient:
    def __init__(self, database, failure=False):
        self.database = database
        self.admin = self
        self.failure = failure
    def command(self, _):
        if self.failure:
            raise ConnectionFailure("synthetic database outage")
    def __getitem__(self, _):
        return self.database
    def close(self):
        pass


@pytest.fixture
def sync_record(tmp_path, monkeypatch):
    # Fail closed if a regression tries to create a real MongoDB client.
    def unexpected_client():
        pytest.fail("Offline sync tests must use the fake client")
    monkeypatch.setattr("local_sync.make_client", unexpected_client)
    path = tmp_path / "local.sqlite3"
    csv_file = tmp_path / "archive.csv"
    make_csv(csv_file, 1, 1)
    db = init(path)
    import_csv(db, csv_file)
    db.row_factory = sqlite3.Row
    doc = record_doc(dict(db.execute("SELECT * FROM draws").fetchone()))
    db.close()
    mongo = mongomock.MongoClient().wingo_research
    return path, FakeClient(mongo), mongo.outcomes, doc


def sync_markers(path):
    with sqlite3.connect(path) as db:
        return db.execute("SELECT source,issue FROM mongo_sync ORDER BY source,issue").fetchall()


@pytest.mark.parametrize("timestamps", [
    ("observed_at",), ("observed_at_utc",), ("observed_at", "observed_at_utc"),
])
def test_archive_timestamp_differences_preserve_records_and_incremental_sync(sync_record, tmp_path, timestamps):
    path, client, collection, doc = sync_record
    stored = dict(doc)
    for field in timestamps:
        stored[field] = "2026-12-25T10:11:12+00:00"
    collection.insert_one(stored)
    before = collection.find_one()

    assert sync_to_mongo(path, client)["synced_this_run"] == 1
    assert collection.find_one() == before
    assert sync_markers(path) == [(ARCHIVE, doc["issueNumber"])]
    assert sync_to_mongo(path, client)["synced_this_run"] == 0

    csv_file = tmp_path / "incremental.csv"
    make_csv(csv_file, 1, 2)
    db = init(path)
    assert import_csv(db, csv_file) == 1
    db.close()
    assert sync_to_mongo(path, client)["synced_this_run"] == 1
    assert collection.count_documents({}) == 2
    assert collection.find_one({"issueNumber": doc["issueNumber"]}) == before
    assert len(sync_markers(path)) == 2
    assert sync_to_mongo(path, client)["synced_this_run"] == 0


@pytest.mark.parametrize("stage", ["pre_write", "post_write"])
@pytest.mark.parametrize("field,value", [
    ("number", 9), ("color", "red"), ("premium", "different"),
    ("sum", "different"), ("total", "different"), ("ordinal", -1),
    ("issue", "different"),
])
def test_archive_other_conflicts_rejected_in_both_validation_passes(sync_record, monkeypatch, stage, field, value):
    path, client, collection, doc = sync_record
    stored = dict(doc, observed_at="other import time", observed_at_utc="other import time")
    collection.insert_one(stored)
    before = collection.find_one()
    original_find = collection.find
    reads = 0

    def conflicting_read(*args, **kwargs):
        nonlocal reads
        reads += 1
        result = list(original_find(*args, **kwargs))
        if reads == (1 if stage == "pre_write" else 2):
            result[0][field] = value
        return iter(result)

    monkeypatch.setattr(collection, "find", conflicting_read)
    with pytest.raises(ValueError if stage == "pre_write" else RuntimeError):
        sync_to_mongo(path, client)
    assert sync_markers(path) == []
    assert collection.find_one() == before


@pytest.mark.parametrize("source", ["archive", "ar_lottery01_tiranga_observed_feed"])
@pytest.mark.parametrize("field", ["observed_at", "observed_at_utc"])
@pytest.mark.parametrize("stage", ["pre_write", "post_write"])
def test_other_sources_keep_strict_timestamp_validation(sync_record, monkeypatch, source, field, stage):
    path, client, collection, doc = sync_record
    with sqlite3.connect(path) as db:
        db.execute("UPDATE draws SET source=?", (source,))
    doc["source"] = source
    collection.insert_one(doc)
    before = collection.find_one()
    original_find = collection.find
    reads = 0

    def different_timestamp(*args, **kwargs):
        nonlocal reads
        reads += 1
        result = list(original_find(*args, **kwargs))
        if reads == (1 if stage == "pre_write" else 2):
            result[0][field] = "2026-12-25T10:11:12+00:00"
        return iter(result)

    monkeypatch.setattr(collection, "find", different_timestamp)
    with pytest.raises(ValueError if stage == "pre_write" else RuntimeError):
        sync_to_mongo(path, client)
    assert sync_markers(path) == []
    assert collection.find_one() == before


def test_archive_conflicting_outcome_from_other_source_is_rejected(sync_record):
    path, client, collection, doc = sync_record
    collection.insert_one(dict(doc, source="other_source", number=9))
    before = collection.find_one()
    with pytest.raises(ValueError, match="Conflicting outcomes"):
        sync_to_mongo(path, client)
    assert collection.find_one() == before
    assert collection.count_documents({}) == 1
    assert sync_markers(path) == []


def test_500_record_import_gap_detection_overlap_and_sync(tmp_path):
    db_path = tmp_path / "local.sqlite3"
    db = init(db_path)
    page1, page2 = tmp_path / "page1.csv", tmp_path / "page2.csv"
    make_csv(page1, 1, 300)
    make_csv(page2, 296, 500)
    assert import_csv(db, page1) == 300
    assert import_csv(db, page2) == 200  # five overlapping rows are ignored
    assert db.execute("select count(*) from draws").fetchone()[0] == 500
    assert gap_report(db)["missing_periods"] == 0
    db.close()

    mongo = mongomock.MongoClient().wingo_research
    client = FakeClient(mongo)
    first = sync_to_mongo(db_path, client)
    assert first["synced_this_run"] == 500 and first["verified"]
    assert mongo.outcomes.count_documents({}) == 500
    assert sync_to_mongo(db_path, client)["synced_this_run"] == 0
    assert mongo.outcomes.find_one({"source": ARCHIVE})["observed_at_utc"] == "2026-12-24T01:02:03+00:00"


def test_gap_detection_and_duplicate_import(tmp_path):
    db = init(tmp_path / "gaps.sqlite3")
    csv_file = tmp_path / "partial.csv"
    make_csv(csv_file, 1, 1)
    make_csv(tmp_path / "partial2.csv", 3, 3)
    assert import_csv(db, csv_file) == 1
    assert import_csv(db, csv_file) == 0
    assert import_csv(db, tmp_path / "partial2.csv") == 1
    report = gap_report(db)
    assert report["missing_periods"] == 1 and report["gaps"][0]["missing"] == 1
    db.close()


def test_database_failure_keeps_local_records_and_sync_markers(tmp_path):
    path = tmp_path / "failure.sqlite3"
    db = init(path)
    make_csv(tmp_path / "data.csv", 1, 1)
    import_csv(db, tmp_path / "data.csv")
    db.close()
    with pytest.raises(ConnectionFailure):
        sync_to_mongo(path, FakeClient(mongomock.MongoClient().wingo_research, failure=True))
    db = sqlite3.connect(path)
    assert db.execute("select count(*) from draws").fetchone()[0] == 1
    assert db.execute("select count(*) from mongo_sync").fetchone()[0] == 0
    db.close()


def test_http_403_stops_without_retry(monkeypatch):
    def denied(*args, **kwargs):
        raise urllib.error.HTTPError("url", 403, "forbidden", {}, None)
    monkeypatch.setattr("collector.urllib.request.build_opener",
        lambda *args: type("Opener", (), {"open": denied})())
    from collector import StopCollection, fetch
    with pytest.raises(StopCollection, match="HTTP 403"):
        fetch()


