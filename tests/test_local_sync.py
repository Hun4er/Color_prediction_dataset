import csv
import sqlite3
import urllib.error

import mongomock
import pytest
from pymongo.errors import ConnectionFailure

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


