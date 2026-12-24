"""FastAPI service for the WinGo offline research collector."""
from __future__ import annotations

import csv
import hmac
import io
import json
import logging
import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import StreamingResponse

from collector import Collector, progress
from database import ensure_indexes, make_client, outcomes

class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({"timestamp": self.formatTime(record), "level": record.levelname,
                           "logger": record.name, "message": record.getMessage()})


handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), handlers=[handler])
log = logging.getLogger("wingo.api")


def require_token(authorization: str | None = Header(default=None)):
    expected = os.getenv("API_TOKEN", "")
    if not expected:
        raise HTTPException(503, "API authentication is not configured")
    presented = authorization.removeprefix("Bearer ") if authorization else ""
    if not hmac.compare_digest(presented, expected):
        raise HTTPException(401, "Unauthorized", headers={"WWW-Authenticate": "Bearer"})


@asynccontextmanager
async def lifespan(app: FastAPI):
    client = make_client()
    client.admin.command("ping")
    collection = outcomes(client)
    ensure_indexes(collection)
    app.state.mongo = client
    app.state.collection = collection
    app.state.collector = None
    if os.getenv("COLLECTION_ENABLED", "false").lower() == "true":
        worker = Collector(client["wingo_research"], int(os.getenv("COLLECTION_INTERVAL", "60")))
        import threading
        thread = threading.Thread(target=worker.run, name="wingo-collector", daemon=True)
        app.state.collector, app.state.collector_thread = worker, thread
        thread.start()
    try:
        yield
    finally:
        worker = getattr(app.state, "collector", None)
        if worker:
            worker.stop()
            app.state.collector_thread.join(timeout=25)
        client.close()


app = FastAPI(title="WinGo Offline Research Collector", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health():
    # Public monitor endpoint: deliberately excludes database details and credentials.
    try:
        client = getattr(app.state, "mongo", None)
        if client:
            client.admin.command("ping")
        worker = getattr(app.state, "collector", None)
        return {"status": "ok", "database": "connected" if client else "not_initialized",
                "collector": worker.state if worker else "disabled"}
    except Exception:
        raise HTTPException(503, "Service dependency unavailable")


@app.get("/stats", dependencies=[Depends(require_token)])
def stats():
    return progress(app.state.collection)


@app.get("/status", dependencies=[Depends(require_token)])
def status():
    worker = getattr(app.state, "collector", None)
    persisted = app.state.mongo["wingo_research"]["_collector_state"].find_one({"_id": "collector"}) or {}
    return {"collector": worker.state if worker else "disabled",
            "last_successful_collection_utc": worker.last_success if worker else persisted.get("last_successful_collection_utc"),
            "last_error": worker.last_error if worker else persisted.get("last_error")}


@app.get("/export/csv", dependencies=[Depends(require_token)])
def export_csv():
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(["issueNumber", "number", "color", "premium", "sum", "source", "observed_at_utc"])
    cursor = app.state.collection.find({}, {"_id": 0}).sort([("ordinal", 1), ("source", 1)])
    for doc in cursor:
        writer.writerow([doc["issueNumber"], doc["number"], doc["color"], doc["premium"],
                         doc["sum"], doc["source"], doc["observed_at_utc"]])
    return StreamingResponse(iter([output.getvalue()]), media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="research_results.csv"'})
