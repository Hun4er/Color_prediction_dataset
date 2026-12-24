# WinGo 30-second offline research collector

FastAPI + MongoDB Atlas backend for the existing historical collector. This system only records completed outcomes for offline statistical analysis. It contains no wagering, account, payment, or access-control features.

## Data and safety

The immutable SQLite ledger `research_data/research.sqlite3` is the migration source. At the latest local check it contained 26,938 source-labelled records across 26,938 unique periods: 26,849 archive-labelled and 89 feed-labelled. The CSV export contained the same 26,938 rows. Because the existing local collector is active, this count can grow before cloud migration; rerun the migration against the live ledger when ready. The original archive and SQLite database are not modified by migration. MongoDB documents retain both SQLite names (`issue`, `total`, `observed_at`) and CSV names (`issueNumber`, `sum`, `observed_at_utc`), plus `number`, `color`, `premium`, `source` and `ordinal` for period ordering and gap checks. Unique identity is `(source, issueNumber)`; outcome disagreements for one period stop collection.

The collector defaults to disabled. Confirm that automated requests are allowed by the data provider before setting `COLLECTION_AUTHORIZED=true` and `COLLECTION_ENABLED=true`. HTTP 401/403/429 and other non-temporary HTTP errors stop collection. Temporary failures have at most five attempts with exponential backoff. The collector polls no faster than every 60 seconds and stops at 100,000 distinct periods. API tokens and MongoDB credentials are environment variables only.

The documented endpoint interface available to this project exposes only the existing default history response. No authoritative provider documentation for page or date-range parameters was found, and Render has received HTTP 403. This project therefore does not send guessed pagination parameters and does not provide a one-time network backfill mode. Use the authorized CSV import below if the provider supplies historical data through an explicitly permitted channel.

## Local setup

Use Python 3.10 or newer. Create a virtual environment, install `requirements.txt`, copy `.env.example` to `.env`, and fill in a MongoDB Atlas URI and a long random `API_TOKEN`. Use an Atlas database user restricted to `wingo_research` with read/write access; allow network access only from the required deployment egress ranges where practical. Never commit `.env`.

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Migration and verification

Run migration before enabling collection:

```powershell
python migrate.py --sqlite research_data/research.sqlite3
```

The command prints before/after Atlas record counts, SQLite source counts and verifies every migrated value and provenance timestamp. It is idempotent and read-only against SQLite. It stops if a source-period conflicts with a stored outcome or if a migrated field differs. Make an Atlas snapshot/export before migration for operational recovery; do not delete the local source files.

Run local tests with `pytest -q`. Use a test Atlas database for a real connection/reconnection and restart drill; unit tests use an in-memory MongoDB-compatible mock and do not prove Atlas availability.

## Offline import, gap detection and MongoDB synchronization

`local_sync.py` provides separate operations that do not contact the history endpoint:

```powershell
py local_sync.py --gaps
py local_sync.py --import-csv authorized-history.csv --source provider_authorized_archive --gaps
py local_sync.py --sync-mongo
```

Imports validate each row with the original period, number and colour rules, preserve CSV source labels and observation timestamps, reject outcome conflicts, and roll back the whole import on invalid data. SQLite remains the local source of truth. MongoDB synchronization is incremental and idempotent: a local sync marker is recorded only after the batch is present and verified in Atlas. A failed MongoDB operation leaves SQLite rows available for a later retry. To synchronize automatically whenever the existing local collector imports or retrieves data, run it with `--sync-mongo` (and use `--authorized` only for permitted endpoint collection):

```powershell
py wingo_research_collector.py --once --authorized --sync-mongo
py wingo_research_collector.py --collect --authorized --sync-mongo
```


## Render deployment

1. Create a **private GitHub repository** and push this project. Add `render.yaml` and the original files. Do not add `.env`, credentials, or database dumps.
2. In Atlas, create an M0 cluster, a database user limited to `wingo_research`, and the required network access entry. Copy the SRV URI to a secret manager or clipboard; do not place it in Git.
3. In Render, choose **New → Blueprint**, connect the private repository, and apply `render.yaml`. It provisions one Free Web Service. Set `MONGODB_URI` in the service's environment. Keep `COLLECTION_ENABLED=false` until migration and smoke checks complete.
4. Deploy, then run `python migrate.py --sqlite research_data/research.sqlite3` from a trusted machine with the same `MONGODB_URI` configured. Verify the counts in its JSON report.
5. Set `API_TOKEN` to a long random secret in Render. Check `/health` without auth. Check `/stats` and `/status` with `Authorization: Bearer <API_TOKEN>`. Download `/export/csv` with the same header and compare row count and source labels with the migration report.
6. Only after those checks, set `COLLECTION_AUTHORIZED=true` if access is permitted, then `COLLECTION_ENABLED=true`; redeploy and verify `/status` shows `running` and later a successful collection timestamp. Keep the local collector available until this cloud check is complete. Then stop it manually to avoid two independent fetchers.

Render Free Web Services spin down after 15 minutes without inbound traffic, take roughly a minute to wake, and have ephemeral local files; monthly usage limits can suspend services. A background collector is therefore not guaranteed to run continuously. MongoDB is the persistence layer, but it does not make the web worker continuous. Render documents Free services as suitable for testing and hobby use rather than production. See [Render Free instance limitations](https://render.com/docs/free).

## UptimeRobot and 24-hour reliability run

Create one HTTPS monitor for `https://<service>.onrender.com/health` and configure email alerts. `/health` is public and contains no credentials. Do not send the API token in monitor URLs. Treat checks as availability monitoring, not as a guarantee of continuous collection or a workaround for hosting limits; monitor traffic may wake a sleeping service. Respect current UptimeRobot fair-use terms and Render Free service limits.

For an authorized 24-hour trial, record the UTC start time and starting `/stats` output, leave the service configuration unchanged, and query `/health`, authenticated `/status`, and `/stats` periodically from an independent client. At the end, export CSV and calculate observed coverage as `(distinct observed periods in the trial interval / expected periods in that interval) * 100`, where expected periods are derived from actual elapsed time at 30-second cadence (2 per minute). Also report missing periods, collector error/status transitions, Render restarts, and MongoDB errors. The export has no collection-attempt log, so coverage describes observed period records and cannot attribute gaps to provider silence versus host downtime. Do not claim a completed 24-hour result until the run has actually finished.

No Atlas/Render credentials or deployed service were available during implementation, so no cloud migration, real connection/restart verification, or 24-hour cloud coverage result has been produced. The local inventory above is the baseline, not a cloud reliability result.

## API

- `GET /health`: public liveness and database connectivity check.
- `GET /stats`: authenticated unique-period/source counts and missing-period counts.
- `GET /status`: authenticated collector state and last successful collection time.
- `GET /export/csv`: authenticated full export.

All private routes require `Authorization: Bearer <API_TOKEN>`. A distributed MongoDB lease prevents a second worker from collecting simultaneously. The lease is renewed during successful loop iterations and released at shutdown.
