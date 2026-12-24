import json
import io
import urllib.error
from email.message import Message

import mongomock
import pytest
from fastapi.testclient import TestClient

from collector import StopCollection, fetch, normalize, progress, sanitize_body_preview
from database import ensure_indexes, insert_outcomes
import main
from collector_lock import CollectorAlreadyRunning, ProcessLock


def row(seq=1, digit=7):
    from collector import COLORS
    return {"issueNumber": f"2026122410005{seq:04}", "number": str(digit),
            "color": COLORS[digit], "premium": str(digit), "sum": 0}


def test_normalize_and_game_validation():
    assert normalize(row())["issueNumber"] == "20261224100050001"
    bad = row(); bad["issueNumber"] = "20261224199990001"
    with pytest.raises(ValueError): normalize(bad)


@pytest.mark.parametrize("content_type", ["application/json", "application/octet-stream"])
def test_fetch_accepts_json_content_types(monkeypatch, content_type):
    class Response:
        headers = {"Content-Type": content_type}
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, size): return json.dumps({"msgCode": 0, "data": {"list": [row()]}}).encode()
    class Opener:
        def open(self, *args, **kwargs): return Response()
    monkeypatch.setattr("collector.urllib.request.build_opener", lambda *args: Opener())
    assert fetch()[0]["number"] == 7


def test_duplicate_conflict_and_gaps():
    col = mongomock.MongoClient().db.outcomes
    ensure_indexes(col)
    first = normalize(row(1, 7)); third = normalize(row(3, 8))
    assert insert_outcomes(col, [first, third]) == 2
    assert insert_outcomes(col, [first, third]) == 0
    assert progress(col)["unique_periods"] == 2
    assert progress(col)["missing_periods"] == 1
    with pytest.raises(ValueError): insert_outcomes(col, [normalize(row(1, 2))])
    assert col.count_documents({}) == 2


def test_access_denial_stops_without_retry(monkeypatch):
    def denied(*args, **kwargs):
        raise urllib.error.HTTPError("url", 429, "rate limited", {}, None)
    monkeypatch.setattr("collector.urllib.request.build_opener", lambda *a: type("O", (), {"open": denied})())
    with pytest.raises(StopCollection, match="HTTP 429"):
        fetch()


def test_http_403_logs_sanitized_diagnostics_and_stops_once(monkeypatch, caplog):
    headers = Message()
    headers["Server"] = "cloud-edge"
    headers["Content-Type"] = "text/html; charset=utf-8"
    headers["CF-Ray"] = "ray-test-123"
    headers["Set-Cookie"] = "auth-cookie-do-not-log"
    body = ("denied Authorization: Bearer bearer-secret "
            "Cookie: session=cookie-secret; other=value "
            '"token":"json-secret" password=pass-secret '
            "mongodb+srv://user:db-secret@host.example response=" + "x" * 1200)
    denied = urllib.error.HTTPError("safe-url", 403, "Forbidden", headers, io.BytesIO(body.encode()))
    calls = []
    def open_once(*args, **kwargs):
        calls.append(1)
        raise denied
    monkeypatch.setattr("collector.urllib.request.build_opener",
        lambda *args: type("Opener", (), {"open": open_once})())
    with pytest.raises(StopCollection, match="HTTP 403"):
        fetch()
    assert len(calls) == 1
    message = caplog.records[-1].getMessage()
    for text in ["status=403", "Forbidden", "cloud-edge", "text/html", "ray-test-123", "timestamp_utc"]:
        assert text in message
    for secret in ["bearer-secret", "cookie-secret", "json-secret", "pass-secret", "db-secret", "auth-cookie-do-not-log"]:
        assert secret not in message
    preview = sanitize_body_preview(body)
    assert len(preview) <= 1000


def test_target_completion_stops_at_exact_limit(monkeypatch):
    from collector import Collector
    db = mongomock.MongoClient().wingo_research
    collector = Collector.__new__(Collector)
    collector.db, collector.collection, collector.lock = db, db.outcomes, db["_collector_lock"]
    collector.state_collection = db["_collector_state"]
    collector.owner, collector.stop_event = "test-owner", __import__("threading").Event()
    collector.state, collector.last_success, collector.last_error = "starting", None, None
    monkeypatch.setenv("COLLECTION_AUTHORIZED", "true")
    for seq in range(1, 3):
        insert_outcomes(collector.collection, [normalize(row(seq, 7))])
    monkeypatch.setattr("collector.TARGET", 3)
    calls = []
    monkeypatch.setattr("collector.fetch", lambda: calls.append(True) or
                        [normalize(row(3, 7)), normalize(row(4, 7)), normalize(row(5, 7))])
    collector.run()
    assert collector.state == "target_reached"
    assert len(calls) == 1
    assert progress(collector.collection)["unique_periods"] == 3


def test_restart_recovery_and_single_collector_lease():
    import datetime as dt
    from database import acquire_lease, release_lease
    db = mongomock.MongoClient().db
    locks = db["_collector_lock"]
    now = dt.datetime.now(dt.timezone.utc)
    assert acquire_lease(locks, "first", now)
    assert not acquire_lease(locks, "second", now)
    # Persisted records survive construction of a fresh collector process.
    col = db.outcomes
    ensure_indexes(col)
    insert_outcomes(col, [normalize(row())])
    assert progress(col)["unique_periods"] == 1
    assert insert_outcomes(col, [normalize(row())]) == 0
    release_lease(locks, "first")
    assert acquire_lease(locks, "second", now)


def test_api_auth_stats_and_csv_export(monkeypatch):
    db = mongomock.MongoClient().db
    col = db.outcomes
    ensure_indexes(col)
    insert_outcomes(col, [normalize(row())])

    class Admin:
        @staticmethod
        def command(_): return {"ok": 1}
    class Client:
        admin = Admin()
        def __getitem__(self, _): return db
        def close(self): pass
    monkeypatch.setattr(main, "make_client", lambda: Client())
    monkeypatch.setenv("API_TOKEN", "test-secret")
    monkeypatch.setenv("COLLECTION_ENABLED", "false")
    with TestClient(main.app) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/stats").status_code == 401
        stats = client.get("/stats", headers={"Authorization": "Bearer test-secret"})
        assert stats.status_code == 200 and stats.json()["unique_periods"] == 1
        response = client.get("/export/csv", headers={"Authorization": "Bearer test-secret"})
        assert response.status_code == 200
        assert "github_archive" not in response.text
        assert "ar_lottery01_tiranga_observed_feed" in response.text


def test_health_recovers_after_temporary_database_failure(monkeypatch):
    db = mongomock.MongoClient().db
    class Admin:
        calls = 0
        @classmethod
        def command(cls, _):
            cls.calls += 1
            if cls.calls == 2:
                raise RuntimeError("temporary disconnect")
            return {"ok": 1}
    class Client:
        admin = Admin()
        def __getitem__(self, _): return db
        def close(self): pass
    monkeypatch.setattr(main, "make_client", lambda: Client())
    monkeypatch.setenv("COLLECTION_ENABLED", "false")
    with TestClient(main.app) as client:
        assert client.get("/health").status_code == 503
        assert client.get("/health").status_code == 200


def test_local_process_lock_rejects_overlap(tmp_path):
    path = tmp_path / "collector.lock"
    with ProcessLock(path):
        with pytest.raises(CollectorAlreadyRunning):
            ProcessLock(path).__enter__()
    with ProcessLock(path):
        pass


def test_batch_launcher_uses_180_seconds_and_never_self_authorizes():
    from pathlib import Path
    batch = Path("start_collector.bat").read_text(encoding="utf-8")
    assert "--interval 180" in batch and "--collect --authorized --sync-mongo" in batch
    assert "COLLECTION_AUTHORIZED=true in the project-root .env" in batch
    assert "set COLLECTION_AUTHORIZED=true" not in batch
