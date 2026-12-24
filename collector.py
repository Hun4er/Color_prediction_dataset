"""Validated, bounded and single-owner historical collection loop."""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import re
import threading
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

from database import acquire_lease, insert_outcomes, release_lease, renew_lease, utc_now
from pymongo.errors import PyMongoError

log = logging.getLogger("wingo.collector")
URL = "https://draw.ar-lottery01.com/WinGo/WinGo_30S/GetHistoryIssuePage.json"
COLORS = ("red,violet", "green", "red", "green", "red", "green,violet",
          "red", "green", "red", "green")
FEED = "ar_lottery01_tiranga_observed_feed"
TARGET = 100_000


class StopCollection(Exception):
    pass


def normalize(row: dict[str, Any]) -> dict[str, Any]:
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
    color = ",".join(sorted(str(row.get("color", "")).lower().replace(" ", "").split(",")))
    if color != COLORS[int(digit)]:
        raise ValueError("Invalid colour in " + issue)
    if any(k not in row for k in ("premium", "sum")):
        raise ValueError("Missing result fields")
    total = str(row["sum"])
    observed = utc_now()
    return {"issueNumber": issue, "issue": issue, "number": int(digit), "color": color,
            "premium": str(row["premium"]), "sum": total, "total": total,
            "ordinal": day.toordinal() * 2880 + seq - 1, "source": FEED,
            "observed_at_utc": observed, "observed_at": observed}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_SECRET_FIELD = re.compile(
    r"(?i)([\"']?\b(?:authorization|proxy-authorization|cookie|set-cookie|"
    r"x-api-key|api[_-]?key|access[_-]?token|refresh[_-]?token|"
    r"token|password|passwd|secret)\b[\"']?\s*[:=]\s*)(?:\"[^\"]*\"|'[^']*'|[^\s,;<>]+)"
)
_AUTH_VALUE = re.compile(r"(?i)\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+")
_URL_USERINFO = re.compile(r"(?i)(\b[a-z][a-z0-9+.-]*://)[^/@\s]+@")
_COOKIE_LINE = re.compile(r"(?im)(\b(?:cookie|set-cookie)\s*:\s*)[^\r\n<]+")


def sanitize_body_preview(body: str, limit: int = 1000) -> str:
    """Remove common credential-bearing forms before writing a bounded preview."""
    safe = _URL_USERINFO.sub(r"\1[REDACTED]@", body)
    safe = _COOKIE_LINE.sub(r"\1[REDACTED]", safe)
    safe = _AUTH_VALUE.sub(r"\1 [REDACTED]", safe)
    safe = _SECRET_FIELD.sub(r"\1[REDACTED]", safe)
    safe = "".join(ch if ch.isprintable() or ch in "\t\n\r" else " " for ch in safe)
    return safe[:limit]


def log_http_403(exc: urllib.error.HTTPError) -> None:
    """Log only an allowlist of response metadata and a sanitized bounded body."""
    headers = exc.headers

    def header(name: str) -> str:
        value = headers.get(name, "") if headers else ""
        return " ".join(str(value).split())[:200]

    try:
        raw = exc.read(4000)
        body = raw.decode("utf-8", errors="replace") if raw else ""
    except Exception:
        body = "[unavailable]"
    preview = sanitize_body_preview(body)
    reason = sanitize_body_preview(str(exc.reason), 200)
    timestamp = dt.datetime.now(dt.timezone.utc).isoformat()
    log.warning(
        "HTTP 403 diagnostics status=%d reason=%r server=%r content_type=%r "
        "cf_ray=%r timestamp_utc=%s body_preview=%r",
        exc.code, reason, header("Server"), header("Content-Type"),
        header("CF-Ray"), timestamp, preview
    )


def fetch(url: str = URL, timeout: int = 20) -> list[dict[str, Any]]:
    req = urllib.request.Request(url + "?ts=" + str(int(time.time() * 1000)),
        headers={"Accept": "application/json", "User-Agent": "OfflineRandomnessResearch/1.0"})
    opener = urllib.request.build_opener(NoRedirect())
    try:
        with opener.open(req, timeout=timeout) as res:
            ctype = res.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
            if ctype not in ("application/json", "application/octet-stream"):
                raise StopCollection(f"Unexpected response type: {ctype}")
            raw = res.read(2_000_001)
    except urllib.error.HTTPError as exc:
        if exc.code in (408, 500, 502, 503, 504):
            raise OSError(f"Temporary HTTP error {exc.code}") from exc
        if exc.code == 403:
            log_http_403(exc)
        # 429 and all access restrictions stop immediately.
        raise StopCollection(f"HTTP {exc.code}. Collection stopped.") from exc
    if len(raw) > 2_000_000:
        raise StopCollection("Response exceeds size limit")
    try:
        obj = json.loads(raw)
        if not isinstance(obj, dict) or obj.get("msgCode") != 0:
            raise ValueError("Unexpected response status")
        rows = obj["data"]["list"]
        if not isinstance(rows, list) or not rows:
            raise ValueError("No result list")
        return [normalize(row) for row in rows]
    except (ValueError, KeyError, TypeError) as exc:
        raise StopCollection("Invalid JSON response or unexpected schema") from exc


def progress(collection) -> dict[str, Any]:
    pipeline = [{"$group": {"_id": "$issueNumber", "ordinal": {"$first": "$ordinal"}}},
                {"$group": {"_id": None, "unique": {"$sum": 1}, "lo": {"$min": "$ordinal"},
                            "hi": {"$max": "$ordinal"}}}]
    row = next(collection.aggregate(pipeline), None)
    unique, lo, hi = (int(row.get("unique", 0)), row.get("lo"), row.get("hi")) if row else (0, None, None)
    sources = {doc["_id"]: doc["count"] for doc in collection.aggregate([
        {"$group": {"_id": "$source", "count": {"$sum": 1}}}])}
    feed = list(collection.find({"source": FEED}, {"ordinal": 1}).sort("ordinal", 1))
    feed_gaps = (feed[-1]["ordinal"] - feed[0]["ordinal"] + 1 - len(feed)) if feed else 0
    return {"unique_periods": unique, "source_records": sum(sources.values()), "sources": sources,
            "missing_periods": max(0, hi - lo + 1 - unique) if unique and lo is not None else 0,
            "feed_missing_periods": feed_gaps, "target": TARGET,
            "progress_percent": round(unique / TARGET * 100, 2)}


class Collector:
    def __init__(self, db, interval: int = 60):
        if interval < 60:
            raise ValueError("Collection interval must be at least 60 seconds")
        if os.getenv("COLLECTION_AUTHORIZED", "false").lower() != "true":
            raise StopCollection("COLLECTION_AUTHORIZED must be true after confirming permitted access")
        self.db, self.collection, self.interval = db, db["outcomes"], interval
        self.lock = db["_collector_lock"]
        self.state_collection = db["_collector_state"]
        self.owner = str(uuid.uuid4())
        self.stop_event = threading.Event()
        persisted = self.state_collection.find_one({"_id": "collector"}) or {}
        self.state, self.last_success, self.last_error = "starting", persisted.get("last_successful_collection_utc"), None

    def run(self):
        if not acquire_lease(self.lock, self.owner, dt.datetime.now(dt.timezone.utc)):
            self.state = "standby"
            log.warning("Another collector owns the database lease")
            return
        failures = 0
        try:
            self.state = "running"
            while not self.stop_event.is_set():
                try:
                    if not renew_lease(self.lock, self.owner, dt.datetime.now(dt.timezone.utc)):
                        self.state = "standby"
                        log.warning("Collector lease was lost; stopping this worker")
                        return
                    if progress(self.collection)["unique_periods"] >= TARGET:
                        self.state = "target_reached"
                        return
                    docs = fetch()
                    unique = progress(self.collection)["unique_periods"]
                    for doc in docs:
                        if unique >= TARGET:
                            break
                        is_new_period = self.collection.count_documents(
                            {"issueNumber": doc["issueNumber"]}, limit=1) == 0
                        insert_outcomes(self.collection, [doc])
                        unique += int(is_new_period)
                    self.last_success, self.last_error, failures = utc_now(), None, 0
                    self.state_collection.update_one({"_id": "collector"}, {"$set": {
                        "last_successful_collection_utc": self.last_success, "state": "running"}}, upsert=True)
                    if progress(self.collection)["unique_periods"] >= TARGET:
                        self.state = "target_reached"
                        self.state_collection.update_one({"_id": "collector"},
                            {"$set": {"state": self.state}}, upsert=True)
                        return
                except (OSError, TimeoutError, PyMongoError) as exc:
                    failures += 1
                    if failures >= 5:
                        self.state, self.last_error = "error", str(exc)
                        self.state_collection.update_one({"_id": "collector"},
                            {"$set": {"state": self.state, "last_error": self.last_error}}, upsert=True)
                        log.error("Collector stopped after bounded network retries: %s", exc)
                        return
                    delay = min(600, self.interval * 2 ** (failures - 1))
                    log.warning("Temporary collection failure; retry %s/5 in %ss", failures, delay)
                    if self.stop_event.wait(delay):
                        break
                    continue
                except (StopCollection, ValueError) as exc:
                    self.state, self.last_error = "stopped", str(exc)
                    self.state_collection.update_one({"_id": "collector"},
                        {"$set": {"state": self.state, "last_error": self.last_error}}, upsert=True)
                    log.error("Collection stopped: %s", exc)
                    return
                self.stop_event.wait(self.interval)
        finally:
            release_lease(self.lock, self.owner)

    def stop(self):
        self.stop_event.set()
