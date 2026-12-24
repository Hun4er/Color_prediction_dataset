import sqlite3

import mongomock
import pytest

from database import ensure_indexes, load_project_environment, make_client
from migrate import migrate


def test_migration_preserves_provenance_and_is_idempotent(tmp_path):
    path = tmp_path / "source.sqlite3"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE draws(source text, issue text, number integer, color text, premium text, total text, ordinal integer, observed_at text)")
    db.execute("INSERT INTO draws VALUES(?,?,?,?,?,?,?,?)", ("archive", "20261224100050001", 7, "green", "7", "0", 2131123200, "2026-12-24T01:02:03+00:00"))
    db.execute("INSERT INTO draws VALUES(?,?,?,?,?,?,?,?)", ("feed", "20261224100050003", 8, "red", "8", "0", 2131123202, "2026-12-24T01:03:03+00:00"))
    db.commit(); db.close()
    col = mongomock.MongoClient().wingo_research.outcomes
    ensure_indexes(col)
    report = migrate(path, col)
    assert report["verified"] and report["sqlite_source_records"] == 2
    assert col.count_documents({}) == 2
    assert col.find_one({"source": "archive"})["observed_at_utc"] == "2026-12-24T01:02:03+00:00"
    assert migrate(path, col)["atlas_after_records"] == 2


def test_project_env_loading_is_independent_of_cwd_and_preserves_process_env(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("MONGODB_URI=from-file\n", encoding="utf-8")
    monkeypatch.setenv("MONGODB_URI", "from-render")
    load_project_environment(env_file)
    assert __import__("os").environ["MONGODB_URI"] == "from-render"


def test_missing_mongodb_uri_has_actionable_error(monkeypatch):
    monkeypatch.delenv("MONGODB_URI", raising=False)
    with pytest.raises(RuntimeError, match="project-root .env.*Render service environment"):
        make_client()
