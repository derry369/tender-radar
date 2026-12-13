# Tender Radar MVP 0.1.0

A small, independent MVP for discovering UK public-sector tender opportunities relevant to facilities and property-maintenance contractors.

## What works in this MVP
- Pulls published OCDS releases from the official Find a Tender API and Contracts Finder OCDS search API.
- Filters by service presets, additional keywords, buyer/location text and publication window.
- Shows buyer, deadline, value, location where present, source attribution, original notice link and keyword match.
- Deduplicates cross-source records using shared OCIDs and a title/buyer/publication-date fallback fingerprint.
- Persists normalized source records in SQLite so refreshes can build on prior observations.
- Exports the filtered results to CSV.
- Caches feed results for 10 minutes to avoid unnecessary repeat requests.
- Uses a hard cap of 500 releases per refresh.

## Important scope limits
- Find a Tender and Contracts Finder are included. Public Contracts Scotland, Sell2Wales and eTendersNI are not integrated yet.
- Scheduled feed ingestion runs on startup and then at `INGEST_INTERVAL_SECONDS` (default 3600 seconds).
- Stage 1 persistent storage, Stage 2 scheduled ingestion, Stage 3 duplicate detection, Stage 4 change detection, and Stage 5 saved search profiles and email alerts are implemented.
- No user accounts, billing, or per-customer access isolation. Profiles in this MVP belong to one shared app instance; do not expose it as a multi-customer service without adding authentication and tenant isolation.
- Keyword matching is a first-pass relevance filter, not an AI assessment or guarantee of eligibility.
- Notice fields are not always populated consistently. Always inspect the original notice and its procurement documents before acting.
- The application currently uses the official release package API and normalizes common OCDS fields. API schema changes may require adapter updates.

## Run locally
Requires Docker Desktop:
```bash
docker compose up --build
```
Open http://localhost:8001

Or run without Docker:
```bash
python -m venv .venv
# Windows: .venv\\Scripts\\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
export TENDER_RADAR_DB_PATH=./data/tender_radar.sqlite3
uvicorn app.main:app --reload
```

## API
- `GET /api/health`
- `GET /api/storage`
- `GET /api/ingest/status`
- `GET /api/duplicates`
- `GET /api/changes?limit=100`
- `GET /api/alerts/status`
- `GET/POST /api/profiles`
- `PUT/DELETE /api/profiles/{id}`
- `GET /api/profiles/{id}/opportunities`
- `GET /api/opportunities?services=cleaning,grounds&days=30`
- `GET /api/export.csv?services=cleaning,grounds&days=30`

Contracts Finder's OCDS search currently returns a shared `releases` package and a response URI; the adapter follows advertised pagination links and bounds each refresh to 500 releases.

SQLite is stored at `/data/tender_radar.sqlite3` in the named Docker volume `tender-radar-data`. Override `TENDER_RADAR_DB_PATH` for a local run. The table keeps one latest normalized record per provider and procurement process, with first-seen and last-seen timestamps.

Scheduled ingestion can be configured with `SCHEDULED_INGEST_ENABLED` and `INGEST_INTERVAL_SECONDS`. Each run stores per-source counts, status, timestamps, and any provider errors in the `ingest_runs` table. The latest run is visible from `/api/ingest/status`.

Duplicate detection keeps provider records separate in storage and links them to a canonical opportunity using shared OCIDs (confirmed) or an exact normalized title, buyer, and publication-date fingerprint (strong candidate). Ambiguous repeated fingerprints within one provider are left separate. Similar titles alone are not merged. Review groups and original source URLs at `/api/duplicates`; result cards and CSV include the duplicate method and provider links.

Change detection compares each incoming normalized snapshot with the previous stored state. It records deadline extensions/changes, cancellations and status changes, and contract-value additions, removals, or updates in `change_events`. Repeated unchanged snapshots do not create events. Review recent events at `/api/changes`; the UI shows the latest 10.

## Stage 5: customer search profiles and email opportunity alerts

Create and maintain saved customer profiles in the search panel. Each profile stores its service categories, keywords, location and geography filters, publication window, and optional alert email/preferences. Profiles persist in the SQLite `search_profiles` table. The API supports listing, creating, editing, deleting and running saved profiles at `/api/profiles` and `/api/profiles/{id}/opportunities`.

Scheduled ingestion can email a profile's recipient when it first stores a new, qualified notice. Alerts require a direct service match or CPV-supported service text, meet the profile's internal suitability threshold, exclude cancelled notices, and skip frameworks whose service scope is unverified. The suitability indicator is not a win probability or proof of eligibility. Each record and recipient is sent once; failed deliveries are retried at a later ingest. The SQLite `alert_deliveries` table stores delivery status and errors. A profile's email preference is customer-level opt-in; actual delivery also requires the operator-level SMTP switch below.

Email is off unless explicitly enabled. Create a local `.env` beside `docker-compose.yml` (do not commit it) with SMTP settings:

```dotenv
EMAIL_ALERTS_ENABLED=true
ALERT_EMAIL_TO=you@example.com
ALERT_SERVICES=cleaning,grounds,building,facilities
ALERT_MIN_SCORE=60
SMTP_HOST=smtp.example.com
SMTP_PORT=587
SMTP_FROM=tender-radar@example.com
SMTP_USER=tender-radar@example.com
SMTP_PASSWORD=your-smtp-password
SMTP_STARTTLS=true
```

Then recreate the service with `docker compose up --build -d`. Check `/api/alerts/status` for whether SMTP is ready and counts of sent/failed alerts. Ingest run responses include matching, sent, and failed alert counts. No email is sent merely by opening or searching the web interface.

## Source and attribution
Find a Tender OCDS release-package API:
https://www.find-tender.service.gov.uk/api/1.0/ocdsReleasePackages

Documentation:
https://www.gov.uk/government/publications/open-contracting

Contains public sector information licensed under the Open Government Licence v3.0. The Find a Tender API documents OCDS 1.1.5 mapping. The service also notes that notice schemas are based on TED XML schemas; review source terms and attribution before commercial launch.

## Next build milestone
Next milestone: add authentication and per-customer profile isolation before offering hosted multi-customer access.
