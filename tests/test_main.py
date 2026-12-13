import sys
import asyncio
import re
from pathlib import Path
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace
import httpx

import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app import main


def release(ocid, release_id):
    return {
        "ocid": ocid,
        "id": release_id,
        "date": "2026-12-10T12:00:00Z",
        "tender": {"title": "Cleaning services", "description": "Commercial cleaning",
                   "tenderPeriod": {"endDate": "2027-01-15T12:00:00Z"}},
        "buyer": {"name": "Example Council", "address": {"locality": "Leeds", "region": "Yorkshire"}},
    }


def test_same_release_id_in_distinct_ocids_is_preserved():
    rows = [main.normalize(release("ocid-one", "release-1")),
            main.normalize(release("ocid-two", "release-1"))]
    assert len({f'{row["ocid"]}:{row["id"]}' for row in rows}) == 2


def test_cross_source_duplicate_fingerprint_and_original_source_attribution():
    fts = main.normalize(release("shared-ocid", "notice-1"), source="Find a Tender")
    cf = main.normalize(release("shared-ocid", "notice-2"), source="Contracts Finder")
    key = lambda row: ("ocid:" + row["ocid"].lower()) if row["ocid"] else ":".join([
        re.sub(r"\W+", " ", row["title"].lower()).strip(),
        re.sub(r"\W+", " ", row["buyer"].lower()).strip(), row.get("published") or ""])
    assert key(fts) == key(cf)
    assert fts["source"] == "Find a Tender"
    assert cf["source"] == "Contracts Finder"


def test_combined_opportunity_pipeline_deduplicates_and_preserves_source(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "pipeline.sqlite3")
    fts = release("shared-process", "fts-release")
    cf = release("shared-process", "cf-release")
    cf["tender"]["title"] = "Cleaning services"
    fts["tender"]["title"] = "Cleaning services"
    async def fts_fetch(force=False):
        return [fts]
    async def cf_fetch(force=False):
        return [cf]
    monkeypatch.setattr(main, "fetch_releases", fts_fetch)
    monkeypatch.setattr(main, "fetch_contracts_finder", cf_fetch)
    import asyncio
    result = asyncio.run(main.opportunities(services="cleaning", keywords="", location="", geography="any",
                                             buyer_geography="any", min_value=None, max_value=None, days=90, refresh=False))
    assert result["count"] == 1
    assert result["results"][0]["source"] == "Find a Tender"
    assert "find-tender.service.gov.uk/Notice/fts-release" in result["results"][0]["url"]
    assert isinstance(result["source_url"], dict)
    assert result["stored_record_count"] == 0
    assert result["results"][0]["duplicate_match_method"] == "shared_ocid"
    assert len(result["results"][0]["source_links"]) == 2


def test_scheduled_ingest_fetches_and_persists_both_sources(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "scheduled.sqlite3")
    main.CACHE.update({"error": None, "cf_error": None})
    async def fts_fetch(force=False):
        return [release("fts-process", "fts-release")]
    async def cf_fetch(force=False):
        return [release("cf-process", "cf-release")]
    monkeypatch.setattr(main, "fetch_releases", fts_fetch)
    monkeypatch.setattr(main, "fetch_contracts_finder", cf_fetch)
    import asyncio
    result = asyncio.run(main.run_ingest_once())
    assert result["status"] == "success"
    assert result["find_a_tender_count"] == result["contracts_finder_count"] == 1
    assert result["records_processed"] == 2
    assert main.storage.storage_stats()["records_by_source"] == {"Contracts Finder": 1, "Find a Tender": 1}
    assert main.storage.latest_ingest_run()["status"] == "success"


def test_scheduled_ingest_records_partial_provider_failure(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "partial.sqlite3")
    main.CACHE.update({"error": None, "cf_error": None})
    async def fts_fetch(force=False):
        return [release("fts-process", "fts-release")]
    async def cf_fetch(force=False):
        raise RuntimeError("provider unavailable")
    monkeypatch.setattr(main, "fetch_releases", fts_fetch)
    monkeypatch.setattr(main, "fetch_contracts_finder", cf_fetch)
    import asyncio
    result = asyncio.run(main.run_ingest_once())
    assert result["status"] == "partial"
    assert result["records_processed"] == 1
    assert result["errors"]["contracts_finder"] == "provider unavailable"
    assert main.storage.latest_ingest_run()["status"] == "partial"


def test_scheduled_ingest_counts_detected_changes(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "change-run.sqlite3")
    main.CACHE.update({"error": None, "cf_error": None})
    earlier = release("process", "release-1")
    later = release("process", "release-2")
    later["tender"]["tenderPeriod"]["endDate"] = "2027-02-15T12:00:00Z"
    later["tender"]["value"] = {"amount": 25000, "currency": "GBP"}
    versions = [[earlier], [later]]
    async def fts_fetch(force=False):
        return versions.pop(0)
    async def cf_fetch(force=False):
        return []
    monkeypatch.setattr(main, "fetch_releases", fts_fetch)
    monkeypatch.setattr(main, "fetch_contracts_finder", cf_fetch)
    import asyncio
    first = asyncio.run(main.run_ingest_once())
    second = asyncio.run(main.run_ingest_once())
    assert first["changes_detected"] == 0
    assert second["changes_detected"] == 2
    assert main.storage.latest_ingest_run()["changes_detected"] == 2


def test_email_alert_only_sends_once_per_recipient_and_opportunity(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "alerts.sqlite3")
    monkeypatch.setattr(main, "ALERTS_ENABLED", True)
    monkeypatch.setattr(main, "ALERT_FROM", "tenders@example.test")
    monkeypatch.setattr(main, "ALERT_TO", "")
    monkeypatch.setenv("SMTP_HOST", "smtp.example.test")
    async def run_inline(function, *args):
        return function(*args)
    monkeypatch.setattr(main.asyncio, "to_thread", run_inline)
    main.storage.save_profile({"id": "profile-1", "name": "Cleaning", "services": ["cleaning"],
        "keywords": "", "location": "", "geography": "any", "buyer_geography": "any",
        "days": 30, "email": "recipient@example.test", "email_alerts": True,
        "minimum_score": 60, "min_value": None, "max_value": None})
    item = main.normalize(release("alert-process", "alert-release"))
    sent = []
    monkeypatch.setattr(main, "_send_alert_email", lambda record, to: sent.append((record["id"], to)))
    first = asyncio.run(main.send_new_opportunity_alerts([item]))
    second = asyncio.run(main.send_new_opportunity_alerts([item]))
    assert first["sent"] == 1
    assert second["sent"] == 0
    assert sent == [("alert-release", "recipient@example.test")]
    assert main.storage.alert_stats() == {"sent": 1}


def test_email_alert_retries_failed_delivery(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "alert-retry.sqlite3")
    monkeypatch.setattr(main, "ALERTS_ENABLED", True)
    monkeypatch.setattr(main, "ALERT_FROM", "tenders@example.test")
    monkeypatch.setattr(main, "ALERT_TO", "")
    monkeypatch.setenv("SMTP_HOST", "smtp.example.test")
    async def run_inline(function, *args):
        return function(*args)
    monkeypatch.setattr(main.asyncio, "to_thread", run_inline)
    main.storage.save_profile({"id": "profile-1", "name": "Cleaning", "services": ["cleaning"],
        "keywords": "", "location": "", "geography": "any", "buyer_geography": "any",
        "days": 30, "email": "recipient@example.test", "email_alerts": True,
        "minimum_score": 60, "min_value": None, "max_value": None})
    item = main.normalize(release("retry-process", "retry-release"))
    attempts = []
    def fail_once(record, recipient):
        attempts.append(recipient)
        if len(attempts) == 1:
            raise RuntimeError("simulated SMTP outage")
    monkeypatch.setattr(main, "_send_alert_email", fail_once)
    failed = asyncio.run(main.send_new_opportunity_alerts([item]))
    retried = asyncio.run(main.send_new_opportunity_alerts([item]))
    assert failed["failed"] == 1
    assert retried["sent"] == 1
    assert attempts == ["recipient@example.test", "recipient@example.test"]
    assert main.storage.alert_stats() == {"sent": 1}


def test_scheduled_ingest_alerts_only_first_sighting(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "scheduled-alert.sqlite3")
    monkeypatch.setattr(main, "ALERTS_ENABLED", True)
    monkeypatch.setattr(main, "ALERT_FROM", "tenders@example.test")
    monkeypatch.setattr(main, "ALERT_TO", "")
    monkeypatch.setenv("SMTP_HOST", "smtp.example.test")
    async def run_inline(function, *args):
        return function(*args)
    monkeypatch.setattr(main.asyncio, "to_thread", run_inline)
    main.storage.save_profile({"id": "profile-1", "name": "Cleaning", "services": ["cleaning"],
        "keywords": "", "location": "", "geography": "any", "buyer_geography": "any",
        "days": 30, "email": "recipient@example.test", "email_alerts": True,
        "minimum_score": 60, "min_value": None, "max_value": None})
    main.CACHE.update({"error": None, "cf_error": None})
    async def fts_fetch(force=False):
        return [release("new-cleaning-process", "new-cleaning-release")]
    async def cf_fetch(force=False):
        return []
    monkeypatch.setattr(main, "fetch_releases", fts_fetch)
    monkeypatch.setattr(main, "fetch_contracts_finder", cf_fetch)
    deliveries = []
    monkeypatch.setattr(main, "_send_alert_email", lambda record, to: deliveries.append(record["id"]))
    first = asyncio.run(main.run_ingest_once())
    second = asyncio.run(main.run_ingest_once())
    assert first["alerts"] == {"matched": 0, "sent": 0, "failed": 0, "baseline": True}
    assert second["alerts"] == {"matched": 0, "sent": 0, "failed": 0}
    assert deliveries == []


def test_scheduled_ingest_suppresses_initial_backlog_then_alerts_new_notice(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "baseline-alert.sqlite3")
    monkeypatch.setattr(main, "ALERTS_ENABLED", True)
    monkeypatch.setattr(main, "ALERT_FROM", "tenders@example.test")
    monkeypatch.setattr(main, "ALERT_TO", "")
    monkeypatch.setenv("SMTP_HOST", "smtp.example.test")
    async def run_inline(function, *args):
        return function(*args)
    monkeypatch.setattr(main.asyncio, "to_thread", run_inline)
    main.storage.save_profile({"id": "profile-1", "name": "Cleaning", "services": ["cleaning"],
        "keywords": "", "location": "", "geography": "any", "buyer_geography": "any",
        "days": 30, "email": "recipient@example.test", "email_alerts": True,
        "minimum_score": 60, "min_value": None, "max_value": None})
    first_release = release("baseline-process", "baseline-release")
    later_release = release("new-process", "new-release")
    feeds = [[first_release], [first_release, later_release]]
    async def fts_fetch(force=False):
        return feeds.pop(0)
    async def cf_fetch(force=False):
        return []
    monkeypatch.setattr(main, "fetch_releases", fts_fetch)
    monkeypatch.setattr(main, "fetch_contracts_finder", cf_fetch)
    deliveries = []
    monkeypatch.setattr(main, "_send_alert_email", lambda record, to: deliveries.append(record["id"]))
    first = asyncio.run(main.run_ingest_once())
    second = asyncio.run(main.run_ingest_once())
    assert first["alerts"]["baseline"] is True
    assert second["alerts"] == {"matched": 1, "sent": 1, "failed": 0}
    assert deliveries == ["new-release"]


def test_scheduled_ingest_retries_failed_email_delivery(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "scheduled-alert-retry.sqlite3")
    monkeypatch.setattr(main, "ALERTS_ENABLED", True)
    monkeypatch.setattr(main, "ALERT_FROM", "tenders@example.test")
    monkeypatch.setattr(main, "ALERT_TO", "")
    monkeypatch.setenv("SMTP_HOST", "smtp.example.test")
    main.storage.set_state("alerts_baseline_complete", "true")
    async def run_inline(function, *args):
        return function(*args)
    monkeypatch.setattr(main.asyncio, "to_thread", run_inline)
    main.storage.save_profile({"id": "profile-1", "name": "Cleaning", "services": ["cleaning"],
        "keywords": "", "location": "", "geography": "any", "buyer_geography": "any",
        "days": 30, "email": "recipient@example.test", "email_alerts": True,
        "minimum_score": 60, "min_value": None, "max_value": None})
    main.CACHE.update({"error": None, "cf_error": None})
    async def fts_fetch(force=False):
        return [release("retrying-process", "retrying-release")]
    async def cf_fetch(force=False):
        return []
    monkeypatch.setattr(main, "fetch_releases", fts_fetch)
    monkeypatch.setattr(main, "fetch_contracts_finder", cf_fetch)
    attempts = []
    def fail_once(record, recipient):
        attempts.append(recipient)
        if len(attempts) == 1:
            raise RuntimeError("simulated SMTP outage")
    monkeypatch.setattr(main, "_send_alert_email", fail_once)
    first = asyncio.run(main.run_ingest_once())
    second = asyncio.run(main.run_ingest_once())
    assert first["alerts"] == {"matched": 1, "sent": 0, "failed": 1}
    assert second["alerts"] == {"matched": 1, "sent": 1, "failed": 0}
    assert attempts == ["recipient@example.test", "recipient@example.test"]
    assert main.storage.alert_stats() == {"sent": 1}


def test_scheduler_repeats_until_cancelled(monkeypatch):
    import asyncio
    calls = []
    event = asyncio.Event()
    async def fake_ingest():
        calls.append(1)
        event.set()
        return {}
    monkeypatch.setattr(main, "run_ingest_once", fake_ingest)
    async def scenario():
        task = asyncio.create_task(main.scheduled_ingest_loop())
        await asyncio.wait_for(event.wait(), timeout=1)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    asyncio.run(scenario())
    assert calls == [1]


def test_contracts_finder_endpoint_and_pagination(monkeypatch):
    main.CACHE.update({"cf_at": 0.0, "cf_releases": [], "cf_error": None})
    response1 = SimpleNamespace(url=main.CF_URL, json=lambda: {"releases": [{"id": "a"}], "links": {"next": main.CF_URL + "?page=2"}}, raise_for_status=lambda: None)
    response2 = SimpleNamespace(url=main.CF_URL + "?page=2", json=lambda: {"releases": [{"id": "b"}]}, raise_for_status=lambda: None)
    client = AsyncMock()
    client.get.side_effect = [response1, response2]
    manager = AsyncMock()
    manager.__aenter__.return_value = client
    monkeypatch.setattr(main.httpx, "AsyncClient", lambda **kwargs: manager)
    import asyncio
    rows = asyncio.run(main.fetch_contracts_finder(force=True))
    assert len(rows) == 2
    assert client.get.await_count == 2
    assert client.get.await_args_list[0].args[0] == main.CF_URL
    assert client.get.await_args_list[0].kwargs["params"]["page"] == 1
    assert client.get.await_args_list[0].kwargs["params"]["stages"] == "tender"
    assert client.get.await_args_list[1].args[0] == main.CF_URL + "?page=2"
    assert client.get.await_args_list[1].kwargs.get("params") is None


def test_location_classification_uses_delivery_address_not_buyer_name():
    london_buyer = release("ocid", "r1")
    london_buyer["buyer"] = {"name": "London Borough Council"}
    assert main.normalize(london_buyer)["location_class"] == "unknown"
    london_buyer["tender"]["items"] = [{"deliveryAddress": {"region": "Greater London"}}]
    assert main.normalize(london_buyer)["location_class"] == "london"
    london_buyer["tender"]["items"] = [{"deliveryAddress": {"region": "Scotland"}}]
    assert main.normalize(london_buyer)["location_class"] == "outside_london"


def test_normalize_identifies_cancelled_notice_tags_and_status():
    data = release("cancelled-ocid", "release-cancelled")
    data["tender"]["status"] = "cancelled"
    assert main.normalize(data)["is_cancelled"] is True
    data["tender"]["status"] = "active"
    data["tag"] = ["tenderCancellation"]
    assert main.normalize(data)["is_cancelled"] is True


def test_relevance_and_framework_scope_are_cautious():
    item = main.normalize(release("ocid", "r1"))
    assert main.score_and_match(item, ["cleaning", "school"], ["cleaning"])
    assert item["match_strength"] == "exact_service_match"
    assert item["framework_scope_status"] == "not_applicable"

    broad = main.normalize(release("ocid", "r2"))
    broad["title"] = "Facilities framework"
    broad["description"] = "Multi-service supplier arrangement including cleaning among many categories"
    assert main.score_and_match(broad, ["cleaning"], ["cleaning"])
    assert broad["match_strength"] == "broad_keyword_match"
    assert broad["framework_scope_status"] == "scope_unverified"


def test_missing_fields_are_explicit():
    item = main.normalize(release("ocid", "r1"))
    item["deadline"] = None
    item["deadline_status"] = "unknown"
    main.score_and_match(item, ["cleaning"], ["cleaning"])
    assert set(item["missing_fields"]) == {"deadline", "value", "location"}


def test_cpv_only_match_and_suitability_deadline_effect():
    item = main.normalize(release("ocid", "r1"))
    item["title"] = "Multi-service framework opportunity"
    item["description"] = "Multi-service supplier arrangement"
    item["cpvs"] = ["90910000"]
    assert not main.score_and_match(item, ["cleaning"], ["cleaning"], ["909"])
    assert item["match_strength"] == "no_match"
    assert item["cpv_matches"] == ["90910000"]
    assert not item["cpv_supports_service_text"]
    main.suitability(item)
    assert item["deadline_status"] == "confirmed"
    assert "Deadline stated" in item["suitability_reasons"]


def test_buyer_and_delivery_locations_are_separate():
    data = release("ocid", "r1")
    data["buyer"]["address"] = {"locality": "London"}
    data["tender"]["items"] = [{"deliveryAddress": {"region": "Scotland"}}]
    item = main.normalize(data)
    main.add_buyer_geography(item)
    assert item["buyer_location"] == "London"
    assert item["location_class"] == "outside_london"


def test_buyer_location_uses_party_address_when_buyer_object_has_only_id_and_name():
    data = release("camden", "117160-2026")
    data["buyer"] = {"id": "GB-PPON-PZXL-5842-VBBG", "name": "London Borough of Camden"}
    data["parties"] = [{"id": "GB-PPON-PZXL-5842-VBBG", "name": "London Borough of Camden",
                        "roles": ["buyer"], "address": {"locality": "London",
                        "region": "UKI31", "postalCode": "WC1H 9JE"}}]
    item = main.normalize(data)
    main.add_buyer_geography(item)
    assert item["buyer_location"] == "London, UKI31, WC1H 9JE"
    assert item["buyer_location_source"] == "buyer_party_address"
    assert item["buyer_location_class"] == "london"


@pytest.mark.parametrize(("address", "expected"), [
    ("Swanage, UKK25, BH19 2NZ", "outside_london"),
    ("London, UKI31, WC1H 9JE", "london"),
    ("UKC, UKD, UKE, UKF, UKG, UKH, UKI, UKJ, UKK", "unknown"),
    ("UK", "unknown"),
])
def test_buyer_geography_classifies_uk_regions_without_guessing_mixed_or_generic_codes(address, expected):
    assert main.classify_buyer_location(address) == expected


def test_authentication_and_profile_ownership(monkeypatch, tmp_path):
    monkeypatch.setattr(main.storage, "DB_PATH", tmp_path / "auth.sqlite3")
    monkeypatch.setattr(main, "SCHEDULED_INGEST_ENABLED", False)
    monkeypatch.delenv("REGISTRATION_INVITE_CODE", raising=False)
    main.storage.save_profile({"id": "legacy-profile", "name": "Local profile", "services": ["cleaning"],
        "keywords": "", "location": "", "geography": "any", "buyer_geography": "any",
        "days": 30, "email": "", "email_alerts": False, "minimum_score": 60,
        "min_value": None, "max_value": None})
    async def scenario():
        main.storage.init_db()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
            assert (await client.get("/api/health")).status_code == 200
            assert (await client.get("/api/profiles")).status_code == 401
            alice = await client.post("/api/auth/register", json={"email": "ALICE@example.test",
                "password": "correct horse battery staple", "invite_code": ""})
            assert alice.status_code == 201
            assert alice.json()["user"]["email"] == "alice@example.test"
            assert client.cookies.get(main.SESSION_COOKIE_NAME)
            profiles = (await client.get("/api/profiles")).json()["profiles"]
            assert [profile["id"] for profile in profiles] == ["legacy-profile"]
            created = await client.post("/api/profiles", json={"name": "Alice private profile",
                "services": ["cleaning"], "email_alerts": False})
            assert created.status_code == 201
            alice_profile_id = created.json()["id"]

            monkeypatch.setenv("REGISTRATION_INVITE_CODE", "deployment-invite")
            rejected = await client.post("/api/auth/register", json={"email": "bob@example.test",
                "password": "another secure password", "invite_code": ""})
            assert rejected.status_code == 403
            bob = await client.post("/api/auth/register", json={"email": "bob@example.test",
                "password": "another secure password", "invite_code": "deployment-invite"})
            assert bob.status_code == 201
            assert (await client.get("/api/profiles")).json()["profiles"] == []
            assert (await client.delete(f"/api/profiles/{alice_profile_id}")).status_code == 404
            assert (await client.post("/api/auth/logout")).json() == {"signed_out": True}
            assert (await client.get("/api/profiles")).status_code == 401
    asyncio.run(scenario())


def test_camden_and_islington_buyer_name_inference():
    for buyer_name, expected in (("London Borough of Camden", "Camden"),
                                 ("Islington Council", "Islington")):
        data = release("ocid", "r1")
        data["buyer"] = {"name": buyer_name}
        item = main.normalize(data)
        main.add_buyer_geography(item)
        assert item["buyer_location"] == expected
        assert item["buyer_location_source"] == "buyer_name_borough_inference"
        assert item["location_class"] == "unknown"  # buyer location never becomes delivery evidence


def test_numeric_cpv_values_normalize_and_match():
    data = release("ocid", "r1")
    data["tender"]["items"] = [
        {"classification": {"scheme": "CPV", "id": 45000000.0}},
        {"classification": {"scheme": "CPV", "id": 90910000}},
    ]
    item = main.normalize(data)
    main.add_buyer_geography(item)
    assert item["cpvs"] == ["45000000", "90910000"]
    assert main.score_and_match(item, ["cleaning"], ["cleaning"], ["909"])
    assert item["cpv_matches"] == ["90910000"]
    assert "45000000.0" not in item["cpvs"]


def test_reported_45000000_code_normalizes_without_becoming_service_proof():
    for raw in (45000000.0, "45000000.0", 45000000, "45000000"):
        assert main.normalize_cpv(raw) == "45000000"
    item = main.normalize(release("camden", "notice"))
    item["title"] = "School construction works"
    item["description"] = "Construction of school facilities"
    item["cpvs"] = ["45000000.0"]
    # Construction CPV remains visible as classification evidence, but is not
    # mapped to cleaning/building maintenance and cannot establish suitability.
    main.score_and_match(item, main.PRESETS["building"], main.PRESETS["building"], main.SERVICE_CPV_PREFIXES["building"])
    assert item["cpvs"] == ["45000000"]
    assert item["cpv_matches"] == []
    assert item["match_strength"] == "no_match"
    assert item["cpv_broad_evidence"] == [{"code": "45000000", "classification": "Construction works (broad; not service-specific)", "evidence": "broad_parent_only"}]


def test_cpv_is_supporting_evidence_for_broad_service_text():
    item = main.normalize(release("ocid", "broad"))
    item["title"] = "Estates and facilities contract"
    item["description"] = "Works and services across several categories"
    item["description"] = "General contract with cleaning requirements across several sites"
    item["cpvs"] = ["90910000"]
    assert main.score_and_match(item, main.PRESETS["cleaning"], main.PRESETS["cleaning"], main.SERVICE_CPV_PREFIXES["cleaning"])
    assert item["match_strength"] == "cpv_supported_match"
    assert item["cpv_matches"] == ["90910000"]
    assert item["exact_service_matches"] == []
    assert item["cpv_supports_service_text"]


def test_labeled_quality_batch_60_exact_broad_and_irrelevant():
    cases = [
        ("Cleaning services", "Commercial cleaning contract", ["90910000"], "exact_service_match"),
        ("Facilities framework", "Multi-category supplier list; includes cleaning requirements", ["90910000"], "cpv_supported_match"),
        ("School construction", "New build school works", ["45000000"], "no_match"),
    ]
    checked = 0
    for i in range(60):
        title, description, cpvs, expected = cases[i % len(cases)]
        item = main.normalize(release(f"ocid-{i}", f"r-{i}"))
        item["title"], item["description"], item["cpvs"] = title, description, cpvs
        main.score_and_match(item, main.PRESETS["cleaning"], main.PRESETS["cleaning"], main.SERVICE_CPV_PREFIXES["cleaning"])
        assert item["match_strength"] == expected
        assert item["cpv_supports_service_text"] == (expected == "cpv_supported_match")
        assert all(isinstance(code, str) and "." not in code for code in item["cpvs"])
        if expected == "no_match":
            assert item["cpv_matches"] == []
            assert item["cpv_broad_evidence"][0]["classification"].startswith("Construction works")
        checked += 1
    assert checked == 60


def test_csv_export_normalizes_and_classifies_legacy_cpv_values(monkeypatch):
    import csv, io
    content = main.serialize_csv_rows([{
        "title": "Camden notice", "cpvs": [45000000.0], "cpv_matches": [],
        "cpv_service_evidence": {},
        "cpv_broad_evidence": [{"code": "45000000", "classification": "Construction works (broad; not service-specific)"}],
        "cpv_supports_service_text": False,
    }])
    row = next(csv.DictReader(io.StringIO(content)))
    assert row["cpvs"] == "45000000"
    assert row["cpv_matches"] == ""
    assert row["cpv_broad_evidence"].startswith("45000000 (Construction works")
    assert row["cpv_supports_service_text"] == "False"


def test_csv_export_includes_canonical_duplicate_and_source_links():
    import csv, io
    content = main.serialize_csv_rows([{
        "title": "Cleaning services", "canonical_id": "ocds:abc",
        "duplicate_match_method": "shared_ocid", "duplicate_match_strength": "confirmed",
        "duplicate_sources": ["Contracts Finder", "Find a Tender"],
        "source_links": [{"source": "Contracts Finder", "url": "https://cf.test/notice"},
                         {"source": "Find a Tender", "url": "https://fts.test/notice"}],
    }])
    row = next(csv.DictReader(io.StringIO(content)))
    assert row["canonical_id"] == "ocds:abc"
    assert row["duplicate_sources"] == "Contracts Finder; Find a Tender"
    assert "Contracts Finder: https://cf.test/notice" in row["source_links"]


def test_cpvs_match_appropriate_service_prefixes():
    cases = [("cleaning", "90919000"), ("grounds", "77314000"),
             ("building", "50700000"), ("facilities", "79993100"),
             ("electrical", "50711000"), ("plumbing", "50720000")]
    for service, code in cases:
        item = main.normalize(release("ocid", service))
        item["title"] = "Multi-service procurement"
        item["description"] = "General public contract"
        item["cpvs"] = [code]
        matched = main.score_and_match(item, main.PRESETS[service], main.PRESETS[service], main.SERVICE_CPV_PREFIXES[service])
        assert matched is False
        assert item["match_strength"] == "no_match"
        assert item["cpv_matches"] == [code]
        assert not item["cpv_supports_service_text"]


def test_known_service_cpv_samples_30_notices():
    samples = [
        ("grounds", "77314000", "Grounds maintenance services", "Maintenance of public parks"),
        ("cleaning", "90910000", "Cleaning services", "Cleaning of municipal buildings"),
        ("building", "50700000", "Building maintenance services", "Repair and maintenance of building installations"),
        ("building", "45453000", "Building repair works", "Building repair and refurbishment"),
        ("cleaning", "90500000", "Waste collection", "Waste collection and disposal"),
        ("building", "45000000", "School construction", "New build school works"),
    ]
    observed = {service: 0 for service in main.CPV_SERVICE_MAP}
    broad_parent = irrelevant = 0
    for i in range(30):
        service, code, title, description = samples[i % len(samples)]
        item = main.normalize(release(f"known-{i}", f"r-{i}"))
        item.update({"title": title, "description": description, "cpvs": [code]})
        terms = main.PRESETS[service]
        main.score_and_match(item, terms, terms, main.SERVICE_CPV_PREFIXES[service])
        if service in item["cpv_service_evidence"]:
            observed[service] += 1
        broad_parent += int(bool(item["cpv_broad_evidence"]))
        if code == "90500000":
            irrelevant += int(not item["cpv_matches"])
        if code == "45000000":
            assert item["cpv_matches"] == []
            assert item["cpv_broad_evidence"]
    assert observed["grounds"] == 5
    assert observed["cleaning"] == 5
    assert observed["building"] == 10
    assert broad_parent == 5
    assert irrelevant == 5


def test_qualification_batch_of_30_notice_shapes():
    boroughs = ["Camden", "Islington", "Hackney", "Tower Hamlets", "Southwark"]
    cpvs = ["45000000.0", 90910000, 77314000, "50711000", "50720000", "99999999"]
    checked = 0
    for i in range(30):
        data = release(f"ocid-{i}", f"release-{i}")
        data["buyer"] = {"name": f"London Borough of {boroughs[i % len(boroughs)]}"}
        data["tender"]["items"] = [{"classification": {"scheme": "CPV", "id": cpvs[i % len(cpvs)]},
                                    "deliveryAddress": {"region": "Greater London" if i % 2 == 0 else "Scotland"}}]
        item = main.normalize(data)
        main.add_buyer_geography(item)
        prefixes = main.SERVICE_CPV_PREFIXES["building"]
        main.score_and_match(item, main.PRESETS["building"], main.PRESETS["building"], prefixes)
        main.suitability(item)
        assert item["buyer_location"]
        assert item["buyer_location_class"] == "london"
        assert item["location_class"] == ("london" if i % 2 == 0 else "outside_london")
        assert all(isinstance(code, str) for code in item["cpvs"])
        assert 0 <= item["suitability_score"] <= 100
        assert item["suitability_score_label"].startswith("Internal suitability indicator")
        checked += 1
    assert checked == 30


def test_suitability_rank_rewards_known_deadline_and_matching_geography():
    known = main.normalize(release("ocid", "known"))
    known["location_class"] = "london"
    main.score_and_match(known, ["cleaning"], ["cleaning"])
    main.suitability(known)
    unknown = main.normalize(release("ocid", "unknown"))
    unknown["deadline"] = None
    unknown["deadline_status"] = "unknown"
    unknown["location_class"] = "unknown"
    main.score_and_match(unknown, ["cleaning"], ["cleaning"])
    main.suitability(unknown)
    assert known["suitability_score"] > unknown["suitability_score"]


def test_fetch_follows_server_next_url(monkeypatch):
    main.CACHE.update({"at": 0.0, "releases": [], "error": None})
    response1 = SimpleNamespace(url="https://www.find-tender.service.gov.uk/api/1.0/ocdsReleasePackages?limit=100",
                               json=lambda: {"releases": [release("a", "1")], "links": {"next": "https://www.find-tender.service.gov.uk/api/1.0/ocdsReleasePackages?cursor=abc"}},
                               raise_for_status=lambda: None)
    response2 = SimpleNamespace(url="https://www.find-tender.service.gov.uk/api/1.0/ocdsReleasePackages?cursor=abc",
                               json=lambda: {"releases": [release("b", "2")], "links": {}},
                               raise_for_status=lambda: None)
    client = AsyncMock()
    client.get.side_effect = [response1, response2]
    manager = AsyncMock()
    manager.__aenter__.return_value = client
    monkeypatch.setattr(main.httpx, "AsyncClient", lambda **kwargs: manager)

    import asyncio
    results = asyncio.run(main.fetch_releases(force=True))

    assert [r["ocid"] for r in results] == ["a", "b"]
    assert client.get.await_count == 2
    assert client.get.await_args_list[1].args[0] == response1.json()["links"]["next"]
    assert client.get.await_args_list[1].kwargs.get("params") is None


def test_fetch_rejects_next_url_outside_feed_host(monkeypatch):
    main.CACHE.update({"at": 0.0, "releases": [], "error": None})
    response = SimpleNamespace(url=main.FTS_URL,
                               json=lambda: {"releases": [release("a", "1")], "links": {"next": "https://example.com/steal"}},
                               raise_for_status=lambda: None)
    client = AsyncMock()
    client.get.return_value = response
    manager = AsyncMock()
    manager.__aenter__.return_value = client
    monkeypatch.setattr(main.httpx, "AsyncClient", lambda **kwargs: manager)

    import asyncio
    results = asyncio.run(main.fetch_releases(force=True))

    assert len(results) == 1
    assert client.get.await_count == 1


def test_csv_export_forwards_value_filters(monkeypatch):
    call = {}

    async def fake_opportunities(**kwargs):
        call.update(kwargs)
        return {"results": []}

    monkeypatch.setattr(main, "opportunities", fake_opportunities)
    import asyncio
    asyncio.run(main.export_csv(services="cleaning", keywords="school", location="Leeds",
                                min_value=1000, max_value=5000, days=14))
    assert call == {"services": "cleaning", "keywords": "school", "location": "Leeds", "geography": "any", "buyer_geography": "any",
                    "min_value": 1000, "max_value": 5000, "days": 14}
