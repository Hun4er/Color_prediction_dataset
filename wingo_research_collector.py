
"""Read-only historical outcome collector for offline statistical research.
Python 3.10+. No external dependencies.
Use only where automated access is permitted.
"""

import argparse
import csv
import datetime as dt
import json
import os
import re
import sqlite3
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from collector_lock import CollectorAlreadyRunning, ProcessLock

URL = "https://draw.ar-lottery01.com/WinGo/WinGo_30S/GetHistoryIssuePage.json"

ARCHIVE = "github_archive_unverified_provenance"
FEED = "ar_lottery01_tiranga_observed_feed"

COLORS = (
    "red,violet",
    "green",
    "red",
    "green",
    "red",
    "green,violet",
    "red",
    "green",
    "red",
    "green"
)


class StopCollection(Exception):
    pass


def normalize(row):
    if not isinstance(row, dict):
        raise ValueError("Result is not an object")

    issue = str(row.get("issueNumber", ""))

    if not re.fullmatch(r"\d{8}10005\d{4}", issue):
        raise ValueError("Unexpected period ID: " + issue)

    day = dt.datetime.strptime(issue[:8], "%Y%m%d").date()
    seq = int(issue[-4:])

    if not 1 <= seq <= 2880:
        raise ValueError("Invalid period sequence")

    digit = str(row.get("number", ""))

    if not re.fullmatch(r"[0-9]", digit):
        raise ValueError("Invalid digit in " + issue)

    color = ",".join(
        sorted(
            str(row.get("color", ""))
            .lower()
            .replace(" ", "")
            .split(",")
        )
    )

    if color != COLORS[int(digit)]:
        raise ValueError("Invalid colour in " + issue)

    if any(k not in row for k in ("premium", "sum")):
        raise ValueError("Missing result fields")

    return (
        issue,
        int(digit),
        color,
        str(row["premium"]),
        str(row["sum"]),
        day.toordinal() * 2880 + seq - 1
    )


def init(path):
    db = sqlite3.connect(path)

    db.execute("PRAGMA journal_mode=WAL")

    db.execute("""
        CREATE TABLE IF NOT EXISTS draws (
            source TEXT NOT NULL,
            issue TEXT NOT NULL,
            number INTEGER NOT NULL,
            color TEXT NOT NULL,
            premium TEXT NOT NULL,
            total TEXT NOT NULL,
            ordinal INTEGER NOT NULL,
            observed_at TEXT NOT NULL,
            PRIMARY KEY(source, issue)
        )
    """)

    db.execute(
        "CREATE INDEX IF NOT EXISTS draws_issue ON draws(issue)"
    )

    db.commit()
    return db


def insert(db, rows, source):
    rows = [normalize(r) for r in rows]

    if not rows:
        raise ValueError("Empty result batch")

    stamp = dt.datetime.now(dt.timezone.utc).isoformat()
    added = 0

    with db:
        for issue, digit, color, premium, total, ordinal in rows:

            existing = db.execute(
                "SELECT number, color FROM draws WHERE issue = ?",
                (issue,)
            ).fetchall()

            if any(
                (d, c) != (digit, color)
                for d, c in existing
            ):
                raise StopCollection(
                    "Conflicting results for "
                    + issue
                    + ". Batch rolled back."
                )

            cursor = db.execute(
                """
                INSERT OR IGNORE INTO draws
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    source,
                    issue,
                    digit,
                    color,
                    premium,
                    total,
                    ordinal,
                    stamp
                )
            )

            added += cursor.rowcount

    return added


class NoRedirect(urllib.request.HTTPRedirectHandler):

    def redirect_request(
        self, req, fp, code, msg, headers, newurl
    ):
        return None


def fetch():
    timestamp = int(time.time() * 1000)

    req = urllib.request.Request(
        URL + "?ts=" + str(timestamp),
        headers={
            "Accept": "application/json",
            "User-Agent": "OfflineRandomnessResearch/1.0"
        }
    )

    opener = urllib.request.build_opener(NoRedirect())

    try:
        with opener.open(req, timeout=20) as res:

            # Updated content-type handling
            content_type = (
                res.headers.get("Content-Type", "")
                .split(";", 1)[0]
                .strip()
                .lower()
            )

            allowed_types = (
                "application/json",
                "application/octet-stream"
            )

            if content_type not in allowed_types:
                raise StopCollection(
                    f"Unexpected response type: {content_type}"
                )

            raw = res.read(2_000_001)

    except urllib.error.HTTPError as e:

        if e.code in (408, 500, 502, 503, 504):
            raise OSError(
                f"Temporary HTTP error {e.code}"
            ) from e

        raise StopCollection(
            f"HTTP {e.code}. Collection stopped."
        ) from e

    if len(raw) > 2_000_000:
        raise StopCollection("Response exceeds size limit")

    try:
        obj = json.loads(raw)

        if not isinstance(obj, dict):
            raise ValueError("Invalid response object")

        if obj.get("msgCode") != 0:
            raise ValueError("Unexpected response status")

        rows = obj["data"]["list"]

        if not isinstance(rows, list) or not rows:
            raise ValueError("No result list")

    except (ValueError, KeyError, TypeError) as e:
        raise StopCollection(
            "Invalid JSON response or unexpected schema."
        ) from e

    return rows


def report(db):

    total, lo, hi = db.execute("""
        SELECT COUNT(DISTINCT issue),
               MIN(ordinal),
               MAX(ordinal)
        FROM draws
    """).fetchone()

    sources = dict(
        db.execute("""
            SELECT source, COUNT(*)
            FROM draws
            GROUP BY source
        """)
    )

    feed_count, feed_lo, feed_hi = db.execute("""
        SELECT COUNT(*), MIN(ordinal), MAX(ordinal)
        FROM draws
        WHERE source = ?
    """, (FEED,)).fetchone()

    gaps = hi - lo + 1 - total if total else 0

    feed_gaps = (
        feed_hi - feed_lo + 1 - feed_count
        if feed_count else 0
    )

    return total, sources, gaps, feed_gaps


def export(db, out):

    path = out / "research_results.csv"
    tmp = out / "research_results.csv.tmp"

    with tmp.open(
        "w", newline="", encoding="utf-8"
    ) as f:

        writer = csv.writer(f)

        writer.writerow([
            "issueNumber",
            "number",
            "color",
            "premium",
            "sum",
            "source",
            "observed_at_utc"
        ])

        writer.writerows(db.execute("""
            SELECT issue, number, color, premium,
                   total, source, observed_at
            FROM draws
            ORDER BY ordinal, source
        """))

    os.replace(tmp, path)


def show(db, target, added=0):

    unique, sources, gaps, feed_gaps = report(db)

    progress = unique / target * 100

    print(
        f"{dt.datetime.now():%Y-%m-%d %H:%M:%S}"
        f" | +{added} rows"
        f" | Unique periods {unique:,}/{target:,}"
        f" | Progress {progress:.2f}%"
        f" | Source counts {sources}"
        f" | All-span missing {gaps:,}"
        f" | New-feed missing {feed_gaps:,}",
        flush=True
    )

    return unique


def self_test():

    def row(i, n):
        return {
            "issueNumber": f"2026122410005{i:04}",
            "number": str(n),
            "color": COLORS[n],
            "premium": str(n),
            "sum": 0
        }

    with tempfile.TemporaryDirectory() as t:

        out = Path(t)
        db = init(out / "test.sqlite3")

        assert insert(
            db, [row(1, 7), row(3, 8)], ARCHIVE
        ) == 2

        assert insert(
            db, [row(1, 7), row(3, 8)], ARCHIVE
        ) == 0

        assert insert(
            db, [row(3, 8), row(4, 5)], FEED
        ) == 2

        assert report(db)[0] == 3
        assert report(db)[2] == 1

        try:
            insert(
                db, [row(5, 2), row(3, 9)], FEED
            )
        except StopCollection:
            pass
        else:
            raise AssertionError("Conflict not detected")

        assert report(db)[0] == 3

        try:
            insert(db, [row(2881, 4)], FEED)
        except ValueError:
            pass
        else:
            raise AssertionError("Invalid sequence accepted")

        export(db, out)

        with (out / "research_results.csv").open() as f:
            assert len(list(csv.DictReader(f))) == 4

        db.close()

    print("Self-test passed (offline fixtures only).")


def main():

    parser = argparse.ArgumentParser(
        description="Historical outcome research collector"
    )

    parser.add_argument(
        "--archive",
        default="wingo_30s.csv"
    )

    parser.add_argument(
        "--output",
        default="research_data"
    )

    parser.add_argument(
        "--target",
        type=int,
        default=100000
    )

    parser.add_argument(
        "--interval",
        type=int,
        default=60
    )

    parser.add_argument(
        "--collect",
        action="store_true"
    )

    parser.add_argument(
        "--once",
        action="store_true"
    )

    parser.add_argument(
        "--authorized",
        action="store_true"
    )

    parser.add_argument(
        "--sync-mongo",
        action="store_true",
        help="sync validated local SQLite records to MongoDB after import and collection"
    )

    parser.add_argument(
        "--self-test",
        action="store_true"
    )

    args = parser.parse_args()

    if args.self_test:
        self_test()
        return 0

    if (
        args.interval < 60
        or args.target < 1
        or (args.once and args.collect)
    ):
        parser.error(
            "Interval must be >= 60 seconds, target positive, "
            "and choose either --once or --collect."
        )

    if (args.once or args.collect) and not args.authorized:
        parser.error(
            "Confirm automated access is permitted "
            "before using --authorized."
        )

    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    archive = Path(args.archive)

    if archive.resolve() == (
        out / "research_results.csv"
    ).resolve():
        parser.error("Archive and export must differ.")

    run_lock = ProcessLock(out / ".collector.lock")
    try:
        run_lock.__enter__()
    except CollectorAlreadyRunning as e:
        print("STOP:", e, file=sys.stderr)
        return 3

    db = init(out / "research.sqlite3")

    try:

        if archive.is_file():

            with archive.open(
                newline="", encoding="utf-8-sig"
            ) as f:

                added = insert(
                    db,
                    list(csv.DictReader(f)),
                    ARCHIVE
                )

            print(
                f"Archive import: {added:,} "
                "new source-labelled rows"
            )

        elif report(db)[0] == 0:
            raise StopCollection(
                "Original archive not found."
            )

        def sync_local_snapshot():
            if not args.sync_mongo:
                return
            try:
                from local_sync import sync_to_mongo
                result = sync_to_mongo(out / "research.sqlite3")
                print("MongoDB sync verified: " + str(result["atlas_after_records"]) +
                      " source-labelled records", flush=True)
            except Exception as e:
                print("WARNING: MongoDB sync failed; local SQLite and CSV remain saved. "
                      "Sync will retry on the next cycle:", type(e).__name__, flush=True)

        sync_local_snapshot()

        export(db, out)

        if (
            show(db, args.target) >= args.target
            or not (args.once or args.collect)
        ):
            return 0

        failures = 0
        last_export = time.monotonic()

        while True:

            try:

                rows = fetch()
                count = insert(db, rows, FEED)
                export(db, out)
                sync_local_snapshot()

                failures = 0

                total = show(
                    db, args.target, count
                )

                if args.once or total >= args.target:
                    break

                if time.monotonic() - last_export >= 300:
                    export(db, out)
                    last_export = time.monotonic()

                for remaining in range(args.interval, 0, -1):
                    print(f"Next collection in {remaining:3d}s", end="\r", flush=True)
                    time.sleep(1)
                print(" " * 32, end="\r", flush=True)

            except (OSError, TimeoutError) as e:

                failures += 1

                if args.once or failures >= 5:
                    raise StopCollection(
                        "Network error: " + str(e)
                    ) from e

                delay = min(
                    600,
                    args.interval * 2 ** (failures - 1)
                )

                print(
                    f"Temporary network error. "
                    f"Retry in {delay}s ({failures}/5)",
                    flush=True
                )

                time.sleep(delay)

        return 0

    except KeyboardInterrupt:
        print("\nStopped by user. Progress saved.")
        return 0

    except (
        ValueError,
        StopCollection,
        sqlite3.Error
    ) as e:
        print("STOP:", e, file=sys.stderr)
        return 1

    finally:
        try:
            export(db, out)
        finally:
            db.close()
            run_lock.__exit__(None, None, None)


if __name__ == "__main__":
    sys.exit(main())
