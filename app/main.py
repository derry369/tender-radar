from __future__ import annotations
import csv, io, os, re, time, smtplib, ssl, base64, hashlib, hmac, secrets
import sqlite3
import asyncio
import logging
from email.message import EmailMessage
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timedelta, timezone
from typing import Any
import httpx
from fastapi import FastAPI, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field, validator
from uuid import uuid4
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pathlib import Path
from urllib.parse import urlparse, urljoin
from app import storage

logger = logging.getLogger("tender_radar.ingestion")
INGEST_INTERVAL_SECONDS = max(60, int(os.getenv("INGEST_INTERVAL_SECONDS", "3600")))
SCHEDULED_INGEST_ENABLED = os.getenv("SCHEDULED_INGEST_ENABLED", "true").lower() in {"1", "true", "yes", "on"}
ALERTS_ENABLED = os.getenv("EMAIL_ALERTS_ENABLED", "false").lower() in {"1", "true", "yes", "on"}
ALERT_TO = os.getenv("ALERT_EMAIL_TO", "").strip()
ALERT_FROM = os.getenv("SMTP_FROM", os.getenv("SMTP_USER", "")).strip()
ALERT_SERVICES = [x.strip().lower() for x in os.getenv("ALERT_SERVICES", "cleaning,grounds,building,facilities").split(",") if x.strip()]
ALERT_MIN_SCORE = max(0, min(100, int(os.getenv("ALERT_MIN_SCORE", "60"))))
SESSION_TTL_DAYS = max(1, min(90, int(os.getenv("SESSION_TTL_DAYS", "14"))))
SESSION_COOKIE_SECURE = os.getenv("SESSION_COOKIE_SECURE", "false").lower() in {"1", "true", "yes", "on"}
SESSION_COOKIE_NAME = "tender_radar_session"

def _token_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()

def _password_digest(password: str) -> str:
    salt = secrets.token_bytes(16)
    derived = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1, dklen=32)
    return "scrypt$" + base64.urlsafe_b64encode(salt).decode() + "$" + base64.urlsafe_b64encode(derived).decode()

def _verify_password(password: str, stored: str) -> bool:
    try:
        algorithm, salt_text, digest_text = stored.split("$", 2)
        if algorithm != "scrypt":
            return False
        salt = base64.urlsafe_b64decode(salt_text.encode())
        expected = base64.urlsafe_b64decode(digest_text.encode())
        actual = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1, dklen=len(expected))
        return hmac.compare_digest(actual, expected)
    except (ValueError, TypeError):
        return False

def _set_session(response: Response, user_id: str) -> None:
    token = secrets.token_urlsafe(32)
    expires = datetime.now(timezone.utc) + timedelta(days=SESSION_TTL_DAYS)
    storage.create_session(_token_digest(token), user_id, expires.isoformat())
    response.set_cookie(SESSION_COOKIE_NAME, token, max_age=SESSION_TTL_DAYS * 86400,
                        httponly=True, secure=SESSION_COOKIE_SECURE, samesite="strict", path="/")

class AuthInput(BaseModel):
    email: str = Field(min_length=3, max_length=254)
    password: str = Field(min_length=12, max_length=256)
    invite_code: str = Field(default="", max_length=200)

    @validator("email")
    def normalize_email(cls, value):
        value = value.strip().lower()
        if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", value):
            raise ValueError("Enter a valid email address")
        return value

def alert_configuration_status() -> dict[str, Any]:
    required = ("SMTP_HOST", "SMTP_FROM or SMTP_USER")
    configured = bool(ALERTS_ENABLED and os.getenv("SMTP_HOST") and ALERT_FROM)
    return {"enabled": ALERTS_ENABLED, "configured": configured,
            "profile_count": len(storage.list_profiles()),
            "missing_configuration": [] if configured or not ALERTS_ENABLED else list(required)}

def _send_alert_email(record: dict[str, Any], recipient: str) -> None:
    host = os.environ["SMTP_HOST"]
    port = int(os.getenv("SMTP_PORT", "587"))
    message = EmailMessage()
    message["Subject"] = f"Tender Radar: {record['title']}"
    message["From"] = ALERT_FROM
    message["To"] = recipient
    reasons = "; ".join(record.get("suitability_reasons", []))
    message.set_content(
        f"A new opportunity matched your Tender Radar alert profile.\n\n"
        f"{record['title']}\nBuyer: {record['buyer']}\n"
        f"Delivery location: {record.get('location') or 'Unknown'}\n"
        f"Deadline: {record.get('deadline') or 'Unknown'}\n"
        f"Value: {record.get('value') if record.get('value') is not None else 'Not stated'} {record.get('currency') or ''}\n"
        f"Internal suitability indicator: {record['suitability_score']}/100 (not a probability or eligibility assessment)\n"
        f"Reasons: {reasons}\nSource: {record['source']}\nOriginal notice: {record['url']}\n"
    )
    context = ssl.create_default_context()
    with smtplib.SMTP(host, port, timeout=20) as client:
        client.ehlo()
        if os.getenv("SMTP_STARTTLS", "true").lower() in {"1", "true", "yes", "on"}:
            client.starttls(context=context)
            client.ehlo()
        username, password = os.getenv("SMTP_USER"), os.getenv("SMTP_PASSWORD")
        if username:
            client.login(username, password or "")
        client.send_message(message)

async def send_new_opportunity_alerts(
    records: list[dict[str, Any]],
    retry_deliveries: list[dict[str, Any]] | None = None,
) -> dict[str, int]:
    status = alert_configuration_status()
    result = {"matched": 0, "sent": 0, "failed": 0}
    if not status["configured"]:
        return result
    duplicate_info = storage.duplicate_map()
    profiles = [profile for profile in storage.list_profiles()
                if profile.get("email_alerts") and profile.get("email")]
    # Preserve compatibility with the original deployment-wide alert settings.
    if not profiles and ALERT_TO:
        profiles = [{"id": "deployment-default", "email": ALERT_TO,
                     "services": ALERT_SERVICES, "keywords": "", "days": 30,
                     "geography": "any", "buyer_geography": "any", "location": "",
                     "minimum_score": ALERT_MIN_SCORE, "min_value": None, "max_value": None}]
    retry_deliveries = retry_deliveries or []
    for profile in profiles:
        alerted_opportunities: set[str] = set()
        services = profile.get("services") or []
        terms, service_terms, cpv_prefixes = [], [], []
        for key in services:
            preset = PRESETS.get(key, [key])
            terms.extend(preset)
            service_terms.extend(preset)
            cpv_prefixes.extend(SERVICE_CPV_PREFIXES.get(key, ()))
        terms.extend([word.strip() for word in str(profile.get("keywords") or "").split(",") if word.strip()])
        terms = list(dict.fromkeys(terms))
        recipient = profile["email"]
        candidates = {storage.record_key(record): record for record in records}
        candidates.update({storage.record_key(delivery["record"]): delivery["record"]
                           for delivery in retry_deliveries if delivery["recipient"].casefold() == recipient.casefold()})
        for source_record in candidates.values():
            item = dict(source_record)
            add_buyer_geography(item)
            if item.get("is_cancelled") or not score_and_match(item, terms, service_terms, cpv_prefixes):
                continue
            if profile.get("geography", "any") != "any" and item.get("location_class") != profile["geography"]:
                continue
            if profile.get("buyer_geography", "any") != "any" and item.get("buyer_location_class") != profile["buyer_geography"]:
                continue
            if profile.get("location") and str(profile["location"]).lower() not in (
                    item.get("location", "") + " " + item.get("buyer", "") + " " + item.get("description", "")).lower():
                continue
            if item.get("published"):
                try:
                    if datetime.fromisoformat(item["published"]).date() < datetime.now(timezone.utc).date() - timedelta(days=int(profile.get("days", 30))):
                        continue
                except ValueError:
                    pass
            try:
                amount = float(item["value"]) if item.get("value") is not None else None
            except (TypeError, ValueError):
                amount = None
            if profile.get("min_value") is not None and (amount is None or amount < profile["min_value"]):
                continue
            if profile.get("max_value") is not None and (amount is None or amount > profile["max_value"]):
                continue
            suitability(item)
            # Alert on direct service matches or CPV-supported service text; avoid
            # notifying on incidental broad keyword hits and unverified frameworks.
            if item.get("match_strength") not in {"exact_service_match", "cpv_supported_match"}:
                continue
            if item.get("is_framework") and item.get("framework_scope_status") != "service_in_scope_evidence":
                continue
            if item["suitability_score"] < int(profile.get("minimum_score", ALERT_MIN_SCORE)):
                continue
            opportunity_id = duplicate_info.get(storage.record_key(item), {}).get("canonical_id") or storage.record_key(item)
            if opportunity_id in alerted_opportunities:
                continue
            alerted_opportunities.add(opportunity_id)
            result["matched"] += 1
            if not storage.claim_alert(item, recipient):
                continue
            try:
                await asyncio.to_thread(_send_alert_email, item, recipient)
                storage.finish_alert(item, recipient)
                result["sent"] += 1
            except Exception as exc:
                storage.finish_alert(item, recipient, error=str(exc)[:1000])
                result["failed"] += 1
                logger.exception("Tender alert delivery failed for %s", item.get("id"))
    return result

async def scheduled_ingest_loop():
    while True:
        try:
            await run_ingest_once()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Scheduled tender ingest failed")
        await asyncio.sleep(INGEST_INTERVAL_SECONDS)

@asynccontextmanager
async def lifespan(_app):
    if os.getenv("APP_ENV", "development").lower() in {"production", "prod"}:
        if not SESSION_COOKIE_SECURE:
            raise RuntimeError("SESSION_COOKIE_SECURE must be true in production")
        if not os.getenv("REGISTRATION_INVITE_CODE", "").strip():
            raise RuntimeError("REGISTRATION_INVITE_CODE must be set in production")
    storage.init_db()
    task = asyncio.create_task(scheduled_ingest_loop()) if SCHEDULED_INGEST_ENABLED else None
    yield
    if task:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

app = FastAPI(title="Tender Radar", version="0.1.0",
              description="A focused tender discovery tool using official UK procurement notices.",
              lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

@app.middleware("http")
async def require_authenticated_api(request: Request, call_next):
    path = request.url.path
    if path.startswith("/api/") and path != "/api/health" and not path.startswith("/api/auth/"):
        token = request.cookies.get(SESSION_COOKIE_NAME)
        user = storage.get_session_user(_token_digest(token)) if token else None
        if user is None:
            return JSONResponse({"detail": "Authentication required"}, status_code=401)
        request.state.user = user
    return await call_next(request)

FTS_URL = "https://www.find-tender.service.gov.uk/api/1.0/ocdsReleasePackages"
CF_URL = "https://www.contractsfinder.service.gov.uk/Published/Notices/OCDS/Search"
CACHE: dict[str, Any] = {"at": 0.0, "releases": [], "error": None,
                        "cf_at": 0.0, "cf_releases": [], "cf_error": None}
CACHE_TTL = int(os.getenv("CACHE_TTL_SECONDS", "600"))
HTTP_TIMEOUT = 25.0

class SearchProfileInput(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    services: list[str] = Field(default_factory=list, max_length=6)
    keywords: str = Field(default="", max_length=300)
    location: str = Field(default="", max_length=100)
    geography: str = "any"
    buyer_geography: str = "any"
    min_value: float | None = Field(default=None, ge=0)
    max_value: float | None = Field(default=None, ge=0)
    days: int = Field(default=30, ge=1, le=90)
    email: str = Field(default="", max_length=254)
    email_alerts: bool = False
    minimum_score: int = Field(default=60, ge=0, le=100)

    @validator("services")
    def supported_services(cls, value):
        allowed = set(PRESETS)
        if any(service not in allowed for service in value):
            raise ValueError("services must be selected from the available service categories")
        return list(dict.fromkeys(value))

    @validator("geography", "buyer_geography")
    def supported_geography(cls, value):
        if value not in {"any", "london", "outside_london", "unknown"}:
            raise ValueError("unsupported geography filter")
        return value

    @validator("email")
    def valid_alert_email(cls, value, values):
        value = value.strip()
        if values.get("email_alerts") and (not value or not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", value)):
            raise ValueError("a valid email is required when email alerts are enabled")
        return value

PRESETS = {
    "cleaning": ["cleaning", "janitorial", "washroom", "window cleaning", "deep cleaning"],
    "grounds": ["grounds maintenance", "landscaping", "grass cutting", "tree maintenance", "horticulture"],
    "building": ["building maintenance", "property maintenance", "fabric maintenance", "repairs", "handyperson"],
    "facilities": ["facilities management", "hard fm", "soft fm", "caretaking", "caretaker"],
    "electrical": ["electrical maintenance", "electrical installation", "lighting maintenance"],
    "plumbing": ["plumbing", "heating maintenance", "boiler maintenance", "drainage"],
}
CPV_SERVICE_MAP = {
    # Prefix map is intentionally conservative: broad parent divisions are
    # described, but do not count as a service-specific match.
    "cleaning": {"prefixes": ("9091", "9092", "9093"), "label": "Cleaning services"},
    "grounds": {"prefixes": ("7731", "7734", "773", "0345"), "label": "Grounds and horticulture"},
    "building": {"prefixes": ("507", "454", "4526"), "label": "Building maintenance and repair"},
    "facilities": {"prefixes": ("79993", "7033", "70332"), "label": "Facilities and property management"},
    "electrical": {"prefixes": ("5071", "4531"), "label": "Electrical installation and maintenance"},
    "plumbing": {"prefixes": ("5072", "4533"), "label": "Plumbing and heating"},
}
CPV_BROAD_CLASSIFICATIONS = {"45": "Construction works (broad; not service-specific)"}
SERVICE_CPV_PREFIXES = {key: value["prefixes"] for key, value in CPV_SERVICE_MAP.items()}

LONDON_TERMS = {"london", "greater london", "city of london"}
LONDON_POSTCODE_PREFIXES = ("e", "ec", "n", "nw", "se", "sw", "w", "wc")
LONDON_BOROUGHS = ("camden", "islington", "westminster", "kensington and chelsea", "hammersmith and fulham", "wandsworth", "lambeth", "southwark", "tower hamlets", "hackney", "haringey", "enfield", "barnet", "brent", "ealing", "hounslow", "richmond upon thames", "kingston upon thames", "merton", "sutton", "croydon", "bromley", "lewisham", "greenwich", "bexley", "havering", "redbridge", "newham", "waltham forest", "harrow", "hillingdon", "haringey")
FRAMEWORK_TERMS = ("framework", "dynamic purchasing system", "dps", "approved supplier list", "framework agreement")

def _first(*values):
    for v in values:
        if v not in (None, "", [], {}):
            return v
    return None

def _as_text(value):
    if isinstance(value, str): return value
    if isinstance(value, list): return " ".join(str(x) for x in value if x)
    if isinstance(value, dict): return str(value.get("name") or value.get("id") or "")
    return "" if value is None else str(value)

def _date(value):
    if not value: return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).date().isoformat()
    except Exception:
        return str(value)[:10]

def normalize_cpv(value: Any) -> str:
    """Normalize OCDS CPV identifiers that arrive as strings or numeric JSON values."""
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, float):
        raw = format(value, ".0f") if value.is_integer() else format(value, "g")
    else:
        raw = str(value).strip()
    if raw.endswith(".0") and raw[:-2].isdigit():
        raw = raw[:-2]
    digits = re.sub(r"\D", "", raw)
    return digits if digits else raw

def buyer_location_details(buyer: dict, parties: list[dict] | None = None) -> tuple[str, str]:
    address = buyer.get("address") or {}
    source = "buyer_address"
    if not address:
        buyer_id = _as_text(buyer.get("id"))
        buyer_name = _as_text(buyer.get("name")).strip().casefold()
        parties = parties or []
        party = next((p for p in parties if buyer_id and _as_text(p.get("id")) == buyer_id), None)
        if party is None:
            party = next((p for p in parties
                          if "buyer" in (p.get("roles") or [])
                          and _as_text(p.get("name")).strip().casefold() == buyer_name), None)
        if party and party.get("address"):
            address = party["address"]
            source = "buyer_party_address"
    parts = [_as_text(address.get(k)) for k in ("locality", "region", "postalCode")]
    parts = list(dict.fromkeys(part.strip() for part in parts if part.strip()))
    if parts:
        return ", ".join(parts), source
    name = _as_text(buyer.get("name"))
    lower = name.lower()
    borough = next((b for b in LONDON_BOROUGHS if re.search(rf"\b{re.escape(b)}\b", lower)), None)
    if borough:
        return borough.title(), "buyer_name_borough_inference"
    return "", "unknown"

def add_buyer_geography(item: dict) -> dict:
    if item.get("buyer_location_source") == "buyer_name_borough_inference":
        item["buyer_location_class"] = "london"
    else:
        item["buyer_location_class"] = classify_buyer_location(item.get("buyer_location") or "")
    return item

def classify_buyer_location(location: str) -> str:
    """Classify buyer geography from its own address, including UK NUTS codes."""
    if not location:
        return "unknown"
    classification = classify_location([location])
    if classification != "unknown":
        return classification
    text = re.sub(r"\s+", " ", location.upper()).strip()
    london_code = bool(re.search(r"\bUKI\d{0,2}\b", text))
    non_london_code = bool(re.search(r"\bUK[A-HJ-Z]\d{0,2}\b", text))
    if london_code and not non_london_code:
        return "london"
    if non_london_code and not london_code:
        return "outside_london"
    if london_code and non_london_code:
        return "unknown"
    # Borough names in an actual buyer address are useful geographic evidence;
    # buyer-name inference is handled separately above.
    if any(re.search(rf"\b{re.escape(borough)}\b", location, re.IGNORECASE)
           for borough in LONDON_BOROUGHS):
        return "london"
    return "unknown"

def classify_location(locations: list[str]) -> str:
    """Classify only explicit delivery locations; buyer address/name is not evidence."""
    if not locations:
        return "unknown"
    normalized = [re.sub(r"\s+", " ", place.lower()).strip() for place in locations]
    london = any(any(term in place for term in LONDON_TERMS) or
                 any(re.search(rf"\b{prefix}\d", place) for prefix in LONDON_POSTCODE_PREFIXES)
                 for place in normalized)
    # These are explicit broad/non-London regions. Mixed locations remain unknown.
    outside = any(any(term in place for term in (
        "north east", "north west", "yorkshire", "east midlands", "west midlands",
        "east of england", "south east", "south west", "wales", "scotland", "northern ireland"
    )) for place in normalized)
    if london and not outside:
        return "london"
    if outside and not london:
        return "outside_london"
    return "unknown"

def _extract_releases(payload):
    if isinstance(payload, list): return payload
    if not isinstance(payload, dict): return []
    if isinstance(payload.get("releases"), list): return payload["releases"]
    # Some OCDS APIs wrap each release in a package.
    if isinstance(payload.get("packages"), list):
        out = []
        for p in payload["packages"]:
            out.extend(p.get("releases", []) if isinstance(p, dict) else [])
        return out
    return []

async def fetch_releases(force: bool = False):
    now = time.time()
    if not force and CACHE["releases"] and now - CACHE["at"] < CACHE_TTL:
        return CACHE["releases"]
    since = (datetime.now(timezone.utc) - timedelta(days=30)).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    params = {"updatedFrom": since, "limit": 100}
    all_releases, next_url = [], FTS_URL
    try:
        async with httpx.AsyncClient(timeout=HTTP_TIMEOUT, headers={"User-Agent": "TenderRadarMVP/0.1 (public procurement data research)"}) as client:
            for page in range(5):  # hard cap: at most 500 releases per refresh
                response = await client.get(next_url, params=params if page == 0 else None)
                response.raise_for_status()
                data = response.json()
                all_releases.extend(_extract_releases(data))
                links = data.get("links", {}) if isinstance(data, dict) else {}
                next_link = links.get("next")
                if not next_link: break
                candidate = urljoin(str(response.url), str(next_link))
                parsed, base = urlparse(candidate), urlparse(FTS_URL)
                if parsed.scheme != "https" or parsed.netloc != base.netloc or parsed.path != base.path:
                    break
                next_url, params = candidate, None
        CACHE.update({"at": now, "releases": all_releases, "error": None})
        return all_releases
    except Exception as exc:
        CACHE["error"] = str(exc)
        if CACHE["releases"]:
            return CACHE["releases"]
        raise HTTPException(status_code=502, detail=f"Find a Tender feed unavailable: {exc}")

async def fetch_contracts_finder(force: bool = False):
    now = time.time()
    if not force and CACHE.get("cf_releases") and now - CACHE.get("cf_at", 0) < CACHE_TTL:
        return CACHE["cf_releases"]
    published_from = (datetime.now(timezone.utc) - timedelta(days=90)).date().isoformat()
    releases = []
    try:
        async with httpx.AsyncClient(timeout=HTTP_TIMEOUT, headers={"User-Agent": "TenderRadarMVP/0.1 (public procurement data research)"}) as client:
            next_url, params = CF_URL, {"publishedFrom": published_from, "stages": "tender",
                                        "orderBy": "publishedDate", "order": "DESC", "size": 100, "page": 1}
            for _ in range(5):  # bounded to 500 releases per refresh
                response = await client.get(next_url, params=params)
                response.raise_for_status()
                data = response.json()
                batch = _extract_releases(data)
                releases.extend(batch)
                links = data.get("links", {}) if isinstance(data, dict) else {}
                next_link = links.get("next") or links.get("nextPage")
                if not next_link:
                    break
                candidate = urljoin(str(response.url), str(next_link))
                parsed, base = urlparse(candidate), urlparse(CF_URL)
                if parsed.scheme != "https" or parsed.netloc != base.netloc or parsed.path != base.path:
                    break
                next_url, params = candidate, None
        CACHE.update({"cf_at": now, "cf_releases": releases, "cf_error": None})
        return releases
    except Exception as exc:
        CACHE["cf_error"] = str(exc)
        if CACHE.get("cf_releases"):
            return CACHE["cf_releases"]
        raise HTTPException(status_code=502, detail=f"Contracts Finder feed unavailable: {exc}")

async def run_ingest_once() -> dict[str, Any]:
    """Fetch both providers and persist normalized records independently of search requests."""
    started_at = datetime.now(timezone.utc).isoformat()
    fts_rows: list[dict] = []
    cf_rows: list[dict] = []
    errors: dict[str, str | None] = {"find_a_tender": None, "contracts_finder": None}
    try:
        fts_rows = await fetch_releases(force=True)
    except Exception as exc:
        errors["find_a_tender"] = str(exc)
    if errors["find_a_tender"] is None and CACHE.get("error"):
        errors["find_a_tender"] = CACHE["error"]
    try:
        cf_rows = await fetch_contracts_finder(force=True)
    except Exception as exc:
        errors["contracts_finder"] = str(exc)
    if errors["contracts_finder"] is None and CACHE.get("cf_error"):
        errors["contracts_finder"] = CACHE["cf_error"]
    normalized = []
    normalized.extend(add_buyer_geography(normalize(row, "Find a Tender")) for row in fts_rows if isinstance(row, dict))
    normalized.extend(add_buyer_geography(normalize(row, "Contracts Finder")) for row in cf_rows if isinstance(row, dict))
    stats_before = storage.storage_stats()
    changes_before = stats_before["change_events"]
    baseline_complete = storage.get_state("alerts_baseline_complete") == "true"
    # Existing installations already have a history; only an empty fresh install
    # needs a one-time baseline run that stores the catalogue without emailing it.
    if not baseline_complete and stats_before["stored_records"] > 0:
        baseline_complete = True
        storage.set_state("alerts_baseline_complete", "true")
    newly_inserted: list[dict] = []
    records_processed = storage.store_records(normalized, newly_inserted=newly_inserted)
    duplicate_stats = storage.reconcile_duplicates()
    if not baseline_complete and normalized and not all(errors.values()):
        storage.set_state("alerts_baseline_complete", "true")
        alert_result = {"matched": 0, "sent": 0, "failed": 0, "baseline": True}
    else:
        alert_result = await send_new_opportunity_alerts(
            newly_inserted, retry_deliveries=storage.failed_alert_deliveries())
    changes_detected = storage.storage_stats()["change_events"] - changes_before
    failed_sources = sum(error is not None for error in errors.values())
    status = "failed" if failed_sources == 2 else "partial" if failed_sources else "success"
    run_id = storage.record_ingest_run(started_at=started_at, status=status,
                                       fts_count=len(fts_rows), contracts_finder_count=len(cf_rows),
                                       records_processed=records_processed, changes_detected=changes_detected,
                                       errors=errors)
    return {"run_id": run_id, "status": status, "find_a_tender_count": len(fts_rows),
            "contracts_finder_count": len(cf_rows), "records_processed": records_processed,
            "duplicate_groups": duplicate_stats["duplicate_groups"],
            "changes_detected": changes_detected, "alerts": alert_result, "errors": errors}

def normalize(release: dict, source: str = "Find a Tender") -> dict:
    tender = release.get("tender") or {}
    buyer = release.get("buyer") or {}
    buyer_location, buyer_location_source = buyer_location_details(buyer, release.get("parties") or [])
    value = tender.get("value") or {}
    period = tender.get("tenderPeriod") or {}
    status = _as_text(tender.get("status") or release.get("tag") or "Notice")
    cancellation_text = " ".join(_as_text(value).lower() for value in (
        tender.get("status"), tender.get("statusDetails"), release.get("tag"), release.get("status")))
    is_cancelled = any(term in cancellation_text for term in ("cancel", "withdrawn", "terminated"))
    items = tender.get("items") or []
    cpvs, delivery = [], []
    for item in items:
        classifications = list(item.get("additionalClassifications") or [])
        if item.get("classification"):
            classifications.append(item.get("classification") or {})
        for cl in classifications:
            if cl.get("scheme") in (None, "CPV") and cl.get("id"):
                normalized = normalize_cpv(cl["id"])
                if normalized: cpvs.append(normalized)
        addresses = item.get("deliveryAddresses") or []
        if item.get("deliveryAddress"):
            addresses.append(item.get("deliveryAddress") or {})
        for addr in addresses:
            place = _first(addr.get("region"), addr.get("locality"), addr.get("postalCode"))
            if place: delivery.append(_as_text(place))
    notice_id = _first(release.get("id"), release.get("ocid"), "")
    docs = tender.get("documents") or release.get("documents") or []
    url = None
    # Prefer the public notice itself, not a bidding attachment or unrelated document.
    ordered_docs = sorted(docs, key=lambda d: 0 if d.get("documentType") == "tenderNotice" else 1)
    for d in ordered_docs:
        if d.get("documentType") == "tenderNotice":
            url = _first(d.get("url"), d.get("documentUrl"))
            if url: break
    if not url and notice_id:
        if source == "Contracts Finder":
            url = f"https://www.contractsfinder.service.gov.uk/Notice/{notice_id}"
        else:
            url = f"https://www.find-tender.service.gov.uk/Notice/{notice_id}"
    return {
        "id": str(notice_id),
        "ocid": release.get("ocid", ""),
        "title": _as_text(tender.get("title") or release.get("title") or "Untitled opportunity"),
        "description": _as_text(tender.get("description") or release.get("description") or ""),
        "buyer": _as_text(buyer.get("name") or "Buyer not stated"),
        "buyer_location": buyer_location,
        "buyer_location_source": buyer_location_source,
        "published": _date(_first(release.get("date"), release.get("publishedDate"))),
        "deadline": _date(period.get("endDate")),
        "deadline_status": "confirmed" if period.get("endDate") else "unknown",
        "value": _first(value.get("amountGross"), value.get("amount")),
        "currency": value.get("currency") or "GBP",
        "status": status,
        "is_cancelled": is_cancelled,
        "cpvs": sorted(set(cpvs)),
        "location": ", ".join(dict.fromkeys(delivery)),
        "location_class": classify_location(delivery),
        "url": url or "https://www.find-tender.service.gov.uk/",
        "source": source,
    }

def score_and_match(item, terms, service_terms=None, cpv_prefixes=None):
    # Normalize even pre-normalized or externally supplied rows before any matching/export.
    item["cpvs"] = sorted({normalize_cpv(code) for code in (item.get("cpvs") or []) if normalize_cpv(code)})
    title, description = item["title"].lower(), item["description"].lower()
    body = " ".join([title, description, " ".join(item["cpvs"])]).lower()
    broad = " ".join([body, item["buyer"].lower(), item["location"].lower()])
    service_terms = service_terms or terms
    exact = [t for t in service_terms if t.lower() in title or
             re.search(rf"(?:^|[.;\n])\s*{re.escape(t.lower())}(?:\s+(?:services?|works?|maintenance|contract))?\s*(?:$|[.;\n])", description)]
    matched = [t for t in terms if t.lower() in broad]
    selected_prefixes = [normalize_cpv(prefix) for prefix in (cpv_prefixes or [])]
    cpv_matches = [code for code in item["cpvs"]
                   if any(code.startswith(prefix) and len(code) > len(prefix) for prefix in selected_prefixes)]
    cpv_service_evidence = {
        service: [{"code": code, "classification": CPV_SERVICE_MAP[service]["label"], "evidence": "supporting_only"}
                  for code in item["cpvs"]
                  if any(code.startswith(normalize_cpv(prefix)) and len(code) > len(normalize_cpv(prefix))
                         for prefix in CPV_SERVICE_MAP[service]["prefixes"])]
        for service in CPV_SERVICE_MAP
    }
    cpv_broad_evidence = [{"code": code, "classification": label, "evidence": "broad_parent_only"}
                          for code in item["cpvs"] for prefix, label in CPV_BROAD_CLASSIFICATIONS.items()
                          if code == prefix + "000000" or (code.startswith(prefix) and len(code) <= len(prefix) + 2)]
    incidental = [t for t in matched if t not in exact]
    is_framework = any(term in body for term in FRAMEWORK_TERMS)
    item["matched_terms"] = matched
    item["exact_service_matches"] = exact
    item["incidental_matches"] = incidental
    item["match_strength"] = "exact_service_match" if exact else "broad_keyword_match" if matched else "no_match"
    item["match_score"] = 100 if exact else (35 if matched else 0)
    item["cpv_matches"] = cpv_matches
    item["cpv_service_evidence"] = {service: evidence for service, evidence in cpv_service_evidence.items() if evidence}
    item["cpv_broad_evidence"] = cpv_broad_evidence
    item["cpv_supports_service_text"] = bool(cpv_matches and matched and not exact)
    if item["cpv_supports_service_text"]:
        item["match_strength"] = "cpv_supported_match"
        item["match_score"] = 50
    item["is_framework"] = is_framework
    item["framework_scope_status"] = ("service_in_scope_evidence" if exact else "scope_unverified") if is_framework else "not_applicable"
    item["missing_fields"] = [field for field, value in (
        ("deadline", item.get("deadline")), ("value", item.get("value")),
        ("location", item.get("location"))) if value in (None, "")]
    # CPV classification supports a keyword/title match; by itself it does not
    # turn an opportunity into a result or establish scope/eligibility.
    return bool(matched)

def suitability(item):
    score, reasons = 50, []
    if item.get("exact_service_matches"):
        score += 25
        reasons.append("Service named directly in notice")
    elif item.get("cpv_supports_service_text"):
        score += 18
        reasons.append("CPV classification supports service-related notice text")
    elif item.get("matched_terms"):
        score += 5
        reasons.append("Only a broad keyword match")
    if item.get("deadline"):
        score += 10
        reasons.append("Deadline stated")
    else:
        score -= 15
        reasons.append("Deadline unknown")
    if item.get("location_class") == "london":
        score += 10
        reasons.append("Delivery location confirmed in London")
    elif item.get("location_class") == "outside_london":
        score -= 15
        reasons.append("Delivery location confirmed outside London")
    else:
        score -= 5
        reasons.append("Delivery location unknown")
    if item.get("is_framework") and item.get("framework_scope_status") == "scope_unverified":
        score -= 20
        reasons.append("Framework service scope not verified")
    item["suitability_score"] = max(0, min(100, score))
    item["suitability_score_label"] = "Internal suitability indicator (not a probability or eligibility assessment)"
    item["suitability_band"] = "investigate" if score >= 70 else "review" if score >= 45 else "low_fit"
    item["suitability_reasons"] = reasons

def serialize_csv_rows(rows: list[dict]) -> str:
    fields = ["title", "buyer", "buyer_location", "buyer_location_source", "buyer_location_class", "published", "deadline", "deadline_status", "value", "currency", "location", "location_class", "cpvs", "cpv_matches", "cpv_service_evidence", "cpv_broad_evidence", "cpv_supports_service_text", "canonical_id", "duplicate_match_method", "duplicate_match_strength", "duplicate_sources", "source_links", "match_strength", "matched_terms", "exact_service_matches", "incidental_matches", "suitability_score", "suitability_score_label", "suitability_band", "suitability_reasons", "is_framework", "framework_scope_status", "missing_fields", "url", "source"]
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=fields)
    writer.writeheader()
    for original in rows:
        row = dict(original)
        row["cpvs"] = "; ".join(sorted({normalize_cpv(code) for code in (row.get("cpvs") or []) if normalize_cpv(code)}))
        row["cpv_matches"] = "; ".join(sorted({normalize_cpv(code) for code in (row.get("cpv_matches") or []) if normalize_cpv(code)}))
        row["cpv_service_evidence"] = "; ".join(
            f"{service}: {', '.join(evidence['code'] + ' (' + evidence['classification'] + ', supporting only)' for evidence in entries)}"
            for service, entries in (row.get("cpv_service_evidence") or {}).items())
        row["cpv_broad_evidence"] = "; ".join(f"{entry['code']} ({entry['classification']})" for entry in row.get("cpv_broad_evidence") or [])
        row["duplicate_sources"] = "; ".join(row.get("duplicate_sources") or [])
        row["source_links"] = "; ".join(f"{link['source']}: {link['url']}" for link in row.get("source_links") or [])
        for key in ("matched_terms", "exact_service_matches", "incidental_matches", "missing_fields", "suitability_reasons"):
            row[key] = "; ".join(row.get(key) or [])
        writer.writerow({key: row.get(key, "") for key in fields})
    return output.getvalue()

@app.get("/api/health")
async def health():
    return {"status": "ok", "product": "Tender Radar", "version": app.version}

@app.get("/api/auth/session")
async def auth_session(request: Request):
    token = request.cookies.get(SESSION_COOKIE_NAME)
    user = storage.get_session_user(_token_digest(token)) if token else None
    if user is None:
        return JSONResponse({"detail": "Not signed in"}, status_code=401)
    return {"user": user}

@app.post("/api/auth/register", status_code=201)
async def auth_register(data: AuthInput, response: Response):
    configured_invite = os.getenv("REGISTRATION_INVITE_CODE", "").strip()
    production = os.getenv("APP_ENV", "development").lower() in {"production", "prod"}
    if production and not configured_invite:
        raise HTTPException(status_code=503, detail="Account registration is not configured")
    if configured_invite:
        if not hmac.compare_digest(data.invite_code, configured_invite):
            raise HTTPException(status_code=403, detail="Invitation code is invalid")
    elif storage.user_count() > 0:
        raise HTTPException(status_code=403, detail="Registration is closed")
    user_id = str(uuid4())
    try:
        user = storage.create_user(user_id, data.email, _password_digest(data.password))
    except sqlite3.IntegrityError:
        raise HTTPException(status_code=409, detail="An account with that email already exists")
    _set_session(response, user_id)
    return {"user": user}

@app.post("/api/auth/login")
async def auth_login(data: AuthInput, response: Response):
    user = storage.get_user_by_email(data.email)
    if user is None or not _verify_password(data.password, user["password_hash"]):
        raise HTTPException(status_code=401, detail="Email or password is incorrect")
    _set_session(response, user["id"])
    return {"user": {"id": user["id"], "email": user["email"]}}

@app.post("/api/auth/logout")
async def auth_logout(request: Request, response: Response):
    token = request.cookies.get(SESSION_COOKIE_NAME)
    if token:
        storage.delete_session(_token_digest(token))
    response.delete_cookie(SESSION_COOKIE_NAME, path="/", httponly=True,
                           secure=SESSION_COOKIE_SECURE, samesite="strict")
    return {"signed_out": True}

@app.get("/api/storage")
async def storage_status():
    return storage.storage_stats()

@app.get("/api/ingest/status")
async def ingest_status():
    return {"scheduler_enabled": SCHEDULED_INGEST_ENABLED,
            "interval_seconds": INGEST_INTERVAL_SECONDS if SCHEDULED_INGEST_ENABLED else None,
            "latest_run": storage.latest_ingest_run()}

@app.get("/api/duplicates")
async def duplicates_status():
    return {"duplicate_groups": storage.duplicate_groups(), "summary": storage.storage_stats()}

@app.get("/api/changes")
async def changes_status(limit: int = Query(100, ge=1, le=500)):
    return {"changes": storage.list_changes(limit=limit), "total": storage.storage_stats()["change_events"]}

@app.get("/api/alerts/status")
async def alerts_status():
    return {**alert_configuration_status(), "deliveries": storage.alert_stats()}

@app.get("/api/profiles")
async def profiles_list(request: Request):
    return {"profiles": storage.list_profiles(owner_id=request.state.user["id"])}

@app.post("/api/profiles", status_code=201)
async def profile_create(data: SearchProfileInput, request: Request):
    profile = data.dict()
    profile.update({"id": str(uuid4())})
    return storage.save_profile(profile, owner_id=request.state.user["id"])

@app.put("/api/profiles/{profile_id}")
async def profile_update(profile_id: str, data: SearchProfileInput, request: Request):
    owner_id = request.state.user["id"]
    if not storage.get_profile(profile_id, owner_id=owner_id):
        raise HTTPException(status_code=404, detail="Search profile not found")
    profile = data.dict()
    profile["id"] = profile_id
    return storage.save_profile(profile, owner_id=owner_id)

@app.delete("/api/profiles/{profile_id}", status_code=204)
async def profile_delete(profile_id: str, request: Request):
    if not storage.delete_profile(profile_id, owner_id=request.state.user["id"]):
        raise HTTPException(status_code=404, detail="Search profile not found")

@app.get("/api/profiles/{profile_id}/opportunities")
async def profile_opportunities(profile_id: str, request: Request, refresh: bool = False):
    profile = storage.get_profile(profile_id, owner_id=request.state.user["id"])
    if not profile:
        raise HTTPException(status_code=404, detail="Search profile not found")
    return await opportunities(services=",".join(profile.get("services") or []),
        keywords=profile.get("keywords", ""), location=profile.get("location", ""),
        geography=profile.get("geography", "any"), buyer_geography=profile.get("buyer_geography", "any"),
        min_value=profile.get("min_value"), max_value=profile.get("max_value"),
        days=profile.get("days", 30), refresh=refresh)

def _current_duplicate_map(records: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Add cross-feed duplicate links for feed rows not persisted by a search."""
    result = storage.duplicate_map()
    by_ocid: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        ocid = str(record.get("ocid") or "").strip().lower()
        if ocid:
            by_ocid.setdefault(ocid, []).append(record)
    assigned: set[str] = set()
    for ocid, group in by_ocid.items():
        if len({item.get("source") for item in group}) > 1:
            _add_current_duplicate_group(result, group, f"ocid:{ocid}", "shared_ocid", "confirmed")
            assigned.update(storage.record_key(item) for item in group)

    by_fingerprint: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for item in records:
        key = storage.record_key(item)
        if key in assigned:
            continue
        title = re.sub(r"\W+", " ", str(item.get("title") or "").lower()).strip()
        buyer = re.sub(r"\W+", " ", str(item.get("buyer") or "").lower()).strip()
        published = str(item.get("published") or "")
        if len(title) >= 12 and buyer not in {"", "buyer not stated"} and published:
            by_fingerprint.setdefault((title, buyer, published), []).append(item)
    for fingerprint, group in by_fingerprint.items():
        sources = [item.get("source") for item in group]
        if len(set(sources)) > 1 and all(sources.count(source) == 1 for source in set(sources)):
            digest = hashlib.sha256("|".join(fingerprint).encode()).hexdigest()[:20]
            _add_current_duplicate_group(result, group, f"fingerprint:{digest}",
                                         "exact_title_buyer_publication", "strong")
    return result

def _add_current_duplicate_group(result: dict[str, dict[str, Any]], group: list[dict[str, Any]],
                                 canonical_id: str, method: str, strength: str) -> None:
    links = [{"source": item.get("source"), "url": item.get("url"),
              "record_id": item.get("id"), "title": item.get("title")} for item in group]
    sources = sorted({str(item.get("source") or "unknown") for item in group})
    for item in group:
        result[storage.record_key(item)] = {"canonical_id": canonical_id,
            "duplicate_match_method": method, "duplicate_match_strength": strength,
            "duplicate_sources": sources, "source_links": links}

@app.get("/api/opportunities")
async def opportunities(
    services: str = Query("cleaning,grounds,building,facilities"),
    keywords: str = "",
    location: str = "",
    geography: str = Query("any", pattern="^(any|london|outside_london|unknown)$"),
    buyer_geography: str = Query("any", pattern="^(any|london|outside_london|unknown)$"),
    min_value: float | None = None,
    max_value: float | None = None,
    days: int = Query(30, ge=1, le=90),
    refresh: bool = False,
):
    fts_releases = await fetch_releases(force=refresh)
    cf_releases = await fetch_contracts_finder(force=refresh)
    terms, service_terms, cpv_prefixes = [], [], []
    for key in [x.strip().lower() for x in services.split(",") if x.strip()]:
        preset_terms = PRESETS.get(key, [key])
        terms.extend(preset_terms)
        service_terms.extend(preset_terms)
        cpv_prefixes.extend(SERVICE_CPV_PREFIXES.get(key, ()))
    terms.extend([x.strip() for x in keywords.split(",") if x.strip()])
    terms = list(dict.fromkeys(terms))
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=days)
    results, seen = [], set()
    combined = [(rel, "Find a Tender") for rel in fts_releases] + [(rel, "Contracts Finder") for rel in cf_releases]
    current_records = []
    for rel, source in combined:
        if isinstance(rel, dict):
            item = normalize(rel, source=source)
            add_buyer_geography(item)
            current_records.append(item)
    # Searches are read-only. Persisting here can make a later scheduled ingest
    # miss the first-seen transition needed to send a qualification alert.
    duplicate_info_by_record = _current_duplicate_map(current_records)
    for item in current_records:
        # OCDS release IDs are unique only within their procurement process.
        # Cross-source duplicate key: prefer OCID where shared; otherwise use
        # normalized title, buyer, and publication date as a conservative fingerprint.
        duplicate_info = duplicate_info_by_record.get(storage.record_key(item), {})
        item.update(duplicate_info)
        ident = item.get("canonical_id") or storage.record_key(item)
        if ident in seen: continue
        seen.add(ident)
        if item["published"]:
            try:
                if datetime.fromisoformat(item["published"]).date() < cutoff: continue
            except Exception: pass
        text_match = score_and_match(item, terms, service_terms, cpv_prefixes) if terms else False
        if not terms:
            score_and_match(item, [], [], cpv_prefixes)
        # CPV classification only supports a notice that also has service text;
        # CPV-only notices remain visible only when searching without a service filter.
        if terms and not text_match:
            continue
        if geography != "any" and item["location_class"] != geography:
            continue
        buyer_geo = item["buyer_location_class"]
        if buyer_geography != "any" and buyer_geo != buyer_geography:
            continue
        if location and location.lower() not in (item["location"] + " " + item["buyer"] + " " + item["description"]).lower(): continue
        try: amount = float(item["value"]) if item["value"] is not None else None
        except Exception: amount = None
        if min_value is not None and (amount is None or amount < min_value): continue
        if max_value is not None and (amount is None or amount > max_value): continue
        suitability(item)
        results.append(item)
    results.sort(key=lambda x: (x["suitability_score"], x.get("published") or ""), reverse=True)
    return {
        "count": len(results),
        "results": results[:250],
        "source": "Find a Tender and Contracts Finder OCDS feeds",
        "source_url": {"find_a_tender": FTS_URL, "contracts_finder": CF_URL},
        "retrieved_at": datetime.now(timezone.utc).isoformat(),
        "cached": bool(CACHE["at"] and time.time() - CACHE["at"] < CACHE_TTL and not refresh),
        "source_error": {"find_a_tender": CACHE["error"], "contracts_finder": CACHE.get("cf_error")},
        "terms_used": terms,
        "coverage_note": "Combined Find a Tender and Contracts Finder feed. Devolved-nation portals are not yet included.",
        "stored_record_count": storage.storage_stats()["stored_records"],
    }

@app.get("/api/export.csv")
async def export_csv(
    services: str = "cleaning,grounds,building,facilities",
    keywords: str = "",
    location: str = "",
    geography: str = "any",
    buyer_geography: str = "any",
    min_value: float | None = None,
    max_value: float | None = None,
    days: int = 30,
):
    data = await opportunities(services=services, keywords=keywords, location=location, geography=geography,
                               buyer_geography=buyer_geography,
                               min_value=min_value, max_value=max_value, days=days)
    csv_text = serialize_csv_rows(data["results"])
    return StreamingResponse(iter([csv_text]), media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=tender-radar-opportunities.csv"})

app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
