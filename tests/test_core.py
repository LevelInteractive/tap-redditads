"""Offline tests for tap-redditads.

HTTP is replaced at ``RESTStream._request`` with a router that answers each
Reddit endpoint with a canned payload, so partitioning, pagination, the report
windowing (lookback, history clamp, account time zone) and the ad-parent
enrichment run through the SDK's real sync loop. The SDK's standard suite runs
only when ``TAP_REDDITADS_REFRESH_TOKEN`` is set.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
from typing import Any, cast
from unittest.mock import Mock
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import pytest
import requests
from singer_sdk.streams import RESTStream
from singer_sdk.testing import get_tap_test_class

from tap_redditads.auth import RedditAdsAuthenticator
from tap_redditads.client import (
    REPORT_HISTORY_DAYS,
    NextUrlPaginator,
    RedditAdsStream,
    ReportStream,
    day_windows,
    normalize_account_id,
    report_date,
)
from tap_redditads.tap import TapRedditAds

ACCOUNT = "a2_abc123example"
SAMPLE_CONFIG: dict[str, Any] = {
    "client_id": "test-client",
    "client_secret": "test-secret",
    "refresh_token": "test-refresh",
    "account_ids": ["abc123example"],
    "start_date": "2026-11-20T00:00:00Z",
}
NY = ZoneInfo("America/New_York")


def make_tap(**config: Any) -> TapRedditAds:
    return TapRedditAds(config={**SAMPLE_CONFIG, **config}, parse_env_config=False)


def _response(payload: Any, status: int = 200) -> Mock:
    return Mock(
        status_code=status,
        json=Mock(return_value=payload),
        headers={"Content-Type": "application/json"},
        links={},
        content=json.dumps(payload).encode(),
    )


AD_ACCOUNT = {"data": {"id": ACCOUNT, "name": "Example Account", "time_zone_id": NY.key}}
ADS_PAGE_1 = {
    "data": [{"id": "111", "ad_group_id": "g1", "campaign_id": "c1", "ad_account_id": ACCOUNT}],
    "pagination": {
        "next_url": f"https://ads-api.reddit.com/api/v3/ad_accounts/{ACCOUNT}/ads?page.token=p2"
    },
}
ADS_PAGE_2 = {
    "data": [{"id": "222", "ad_group_id": "g2", "campaign_id": "c1", "ad_account_id": ACCOUNT}],
    "pagination": {"next_url": None},
}


class Router:
    """Answer each prepared request by path; record every report payload."""

    def __init__(self, report_rows: list[dict[str, Any]] | None = None) -> None:
        """Start with no report rows and no recorded requests."""
        self.report_rows = report_rows or []
        self.report_payloads: list[dict[str, Any]] = []
        self.paths: list[str] = []

    def __call__(self, _stream: RESTStream, prepared: Any, _context: Any) -> Mock:
        """Route one request (installed as ``RESTStream._request``)."""
        url = urlparse(prepared.url)
        self.paths.append(url.path + (f"?{url.query}" if url.query else ""))
        if url.path.endswith("/reports"):
            payload = json.loads(prepared.body)
            self.report_payloads.append(payload)
            return _response(
                {
                    "data": {
                        "metrics": self.report_rows,
                        "metrics_updated_at": "2026-12-08T09:00:00Z",
                    }
                }
            )
        if url.path.endswith("/ads"):
            return _response(ADS_PAGE_2 if "page.token=p2" in url.query else ADS_PAGE_1)
        if url.path.endswith(f"/ad_accounts/{ACCOUNT}"):
            return _response(AD_ACCOUNT)
        if url.path.endswith(("/campaigns", "/ad_groups")):
            return _response({"data": [{"id": "x1", "ad_account_id": ACCOUNT}], "pagination": {}})
        msg = f"unexpected request {prepared.url}"
        raise AssertionError(msg)


@pytest.fixture(autouse=True)
def _fresh_authenticator() -> None:
    """``SingletonMeta`` keeps one authenticator per process; start each test clean."""
    setattr(RedditAdsAuthenticator, "_SingletonMeta__single_instance", None)  # noqa: B010


@pytest.fixture
def router(monkeypatch: pytest.MonkeyPatch) -> Router:
    instance = Router()
    monkeypatch.setattr(RESTStream, "_request", lambda s, p, c: instance(s, p, c))  # noqa: PLW0108
    monkeypatch.setattr("tap_redditads.client.REPORT_MIN_INTERVAL_SECONDS", 0)
    monkeypatch.setattr(RedditAdsAuthenticator, "is_token_valid", lambda self: True)
    monkeypatch.setattr(RedditAdsAuthenticator, "access_token", "token", raising=False)
    return instance


def _records(capsys: pytest.CaptureFixture[str], stream: str) -> list[dict[str, Any]]:
    out = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line]
    return [m["record"] for m in out if m["type"] == "RECORD" and m["stream"] == stream]


# --------------------------------------------------------------------------- discovery / config


def test_discovery_lists_seven_streams_with_keys() -> None:
    tap = make_tap()
    assert set(tap.streams) == {
        "ad_account",
        "campaigns",
        "ad_groups",
        "ads",
        "reports_by_ad",
        "reports",
        "reports_by_campaign_dma",
    }
    assert list(tap.streams["reports_by_ad"].primary_keys) == ["account_id", "ad_id", "date"]
    assert tap.streams["reports_by_ad"].replication_key == "date"
    for name in ("ad_account", "campaigns", "ad_groups", "ads"):
        assert tap.streams[name].replication_key is None


def test_credentials_are_secret_and_api_host_is_fixed() -> None:
    props = TapRedditAds.config_jsonschema["properties"]
    for key in ("client_id", "client_secret", "refresh_token"):
        assert props[key].get("secret") is True
    assert "api_url" not in props
    assert RedditAdsStream.url_base == "https://ads-api.reddit.com/api/v3"


def test_report_schemas_do_not_request_post_id() -> None:
    tap = make_tap()
    for name in ("reports_by_ad", "reports", "reports_by_campaign_dma"):
        stream = cast("ReportStream", tap.streams[name])
        assert "post_id" not in stream.schema["properties"]
        assert stream.schema["additionalProperties"] is False
        fields = stream.report_fields
        assert "POST_ID" not in fields
        assert "SPEND" in fields
        for not_a_field in ("ACCOUNT_ID", "DATE", "TIME_ZONE_ID", "METRICS_UPDATED_AT"):
            assert not_a_field not in fields
    assert "AD_GROUP_ID" not in cast("ReportStream", tap.streams["reports_by_ad"]).report_fields


def test_account_ids_are_normalised_and_deduplicated() -> None:
    assert normalize_account_id("abc123example") == ACCOUNT
    assert normalize_account_id(ACCOUNT) == ACCOUNT
    tap = make_tap(account_ids=["abc123example", ACCOUNT, "def456example"])
    assert tap.streams["ads"].partitions == [
        {"account_id": ACCOUNT},
        {"account_id": "a2_def456example"},
    ]


# --------------------------------------------------------------------------- helpers


def test_day_windows_and_report_date() -> None:
    first, last = dt.date(2026, 11, 1), dt.date(2026, 11, 16)
    assert list(day_windows(first, last, 7)) == [
        (dt.date(2026, 11, 1), dt.date(2026, 11, 7)),
        (dt.date(2026, 11, 8), dt.date(2026, 11, 14)),
        (dt.date(2026, 11, 15), dt.date(2026, 11, 16)),
    ]
    assert report_date("2026-07-15") == "2026-07-15T00:00:00Z"
    assert report_date("2026-07-15T00:00:00Z") == "2026-07-15T00:00:00Z"
    assert report_date(None) is None


def test_paginator_follows_page_token() -> None:
    paginator = NextUrlPaginator()
    token = paginator.get_next(_response(ADS_PAGE_1))
    assert token == "p2"
    assert paginator.get_next(_response(ADS_PAGE_2)) is None


# --------------------------------------------------------------------------- reports


def test_report_sync_uses_account_time_zone_and_adds_parent_ids(
    router: Router, capsys: pytest.CaptureFixture[str]
) -> None:
    today = dt.datetime.now(tz=NY).date()
    start = today - dt.timedelta(days=2)
    router.report_rows = [
        {"ad_id": 111, "date": start.isoformat(), "spend": 121180028, "impressions": 10},
        {"ad_id": "333", "date": start.isoformat(), "spend": 5, "impressions": 1},
        # Outside the requested window: dropped.
        {"ad_id": "222", "date": (start - dt.timedelta(days=9)).isoformat(), "spend": 1},
    ]
    tap = make_tap(start_date=f"{start.isoformat()}T12:00:00Z")
    stream = tap.streams["reports_by_ad"]
    stream.selected = True
    stream.sync()

    payload = router.report_payloads[0]["data"]
    assert payload["breakdowns"] == ["ad_id", "date"]
    assert payload["time_zone_id"] == "America/New_York"
    assert payload["starts_at"] == f"{start - dt.timedelta(days=1)}T00:00:00Z"
    # Never in the future, whether Reddit reads it as UTC or as New York time.
    assert payload["ends_at"] <= dt.datetime.now(tz=NY).strftime("%Y-%m-%dT%H:00:00Z")

    records = _records(capsys, "reports_by_ad")
    assert len(records) == 2
    first = records[0]
    assert first["account_id"] == ACCOUNT
    assert first["ad_id"] == "111"
    assert first["ad_group_id"] == "g1"
    assert first["campaign_id"] == "c1"
    assert first["date"] == f"{start.isoformat()}T00:00:00Z"
    assert first["time_zone_id"] == "America/New_York"
    assert first["metrics_updated_at"] == "2026-12-08T09:00:00Z"
    assert first["spend"] == 121180028
    assert records[1]["ad_group_id"] is None  # ad 333 is not in the ads list
    # The ads list was read across both pages, once.
    assert sum(1 for p in router.paths if p.endswith("/ads") or "/ads?" in p) == 2


def test_resume_rereads_lookback_and_clamps_to_history(router: Router) -> None:
    today = dt.datetime.now(tz=dt.timezone.utc).date()
    bookmark = today - dt.timedelta(days=3)
    tap = make_tap(
        start_date="2020-01-01T00:00:00Z",
        report_time_zone="GMT",
        lookback_days=10,
        request_window_days=31,
    )
    stream = cast("ReportStream", tap.streams["reports"])
    context = {"account_id": ACCOUNT}
    state = stream.get_context_state(context)
    state["replication_key"] = "date"
    state["replication_key_value"] = f"{bookmark.isoformat()}T00:00:00Z"
    assert stream.day_range(context) == (bookmark - dt.timedelta(days=10), today)

    fresh = make_tap(start_date="2020-01-01T00:00:00Z", report_time_zone="GMT")
    span = cast("ReportStream", fresh.streams["reports"]).day_range(context)
    assert span is not None
    first, _ = span
    assert first == today - dt.timedelta(days=REPORT_HISTORY_DAYS)
    assert not any("/ad_accounts/" in p and p.endswith(ACCOUNT) for p in router.paths)


def test_end_date_is_exclusive_and_window_is_padded_by_a_day(router: Router) -> None:
    tap = make_tap(
        start_date="2026-11-20T00:00:00Z",
        end_date="2026-11-23T00:00:00Z",
        report_time_zone="GMT",
    )
    stream = tap.streams["reports"]
    stream.selected = True
    stream.sync()
    assert len(router.report_payloads) == 1
    payload = router.report_payloads[0]["data"]
    assert payload["starts_at"] == "2026-11-19T00:00:00Z"
    assert payload["ends_at"] == "2026-11-24T00:00:00Z"
    assert payload["time_zone_id"] == "GMT"
    assert payload["breakdowns"] == ["campaign_id", "date"]


def test_each_window_is_one_request(router: Router) -> None:
    tap = make_tap(
        start_date="2026-11-01T00:00:00Z",
        end_date="2026-11-15T00:00:00Z",
        report_time_zone="GMT",
        request_window_days=5,
    )
    stream = tap.streams["reports"]
    stream.selected = True
    stream.sync()
    assert [p["data"]["starts_at"][:10] for p in router.report_payloads] == [
        "2026-10-31",
        "2026-11-05",
        "2026-11-10",
    ]


@pytest.mark.parametrize("zone_name", ["America/Los_Angeles", "Asia/Kolkata", "Pacific/Auckland"])
def test_bounds_cover_whole_days_as_wall_clock_or_as_utc(zone_name: str) -> None:
    stream = cast("ReportStream", make_tap(report_time_zone=zone_name).streams["reports"])
    zone = ZoneInfo(zone_name)
    first, last = dt.date(2026, 10, 30), dt.date(2026, 11, 5)  # spans the US DST change
    stream.window = (first, last)
    starts_at, ends_at = (
        dt.datetime.fromisoformat(value.rstrip("Z")) for value in stream.request_bounds(None)
    )
    day_start = dt.datetime.combine(first, dt.time(), tzinfo=zone)
    day_end = dt.datetime.combine(last + dt.timedelta(days=1), dt.time(), tzinfo=zone)
    for reading in (zone, dt.timezone.utc):
        assert starts_at.replace(tzinfo=reading) <= day_start
        assert ends_at.replace(tzinfo=reading) >= day_end


def test_padding_days_are_not_emitted(router: Router, capsys: pytest.CaptureFixture[str]) -> None:
    router.report_rows = [
        {"campaign_id": "c1", "date": f"2026-11-{day}", "spend": 1} for day in range(19, 25)
    ]
    tap = make_tap(end_date="2026-11-23T00:00:00Z", report_time_zone="GMT")
    stream = tap.streams["reports"]
    stream.selected = True
    stream.sync()
    days = [r["date"][:10] for r in _records(capsys, "reports")]
    assert days == ["2026-11-20", "2026-11-21", "2026-11-22"]


def test_dma_report_keeps_rows_without_a_dma(
    router: Router, capsys: pytest.CaptureFixture[str]
) -> None:
    base = {"campaign_id": "c1", "date": "2026-11-20", "impressions": 1}
    router.report_rows = [
        {**base, "dma": "New York, NY"},
        {**base, "dma": 501},
        {**base, "dma": None},
        {**base, "campaign_id": "c2"},
    ]
    tap = make_tap(end_date="2026-11-21T00:00:00Z", report_time_zone="GMT")
    stream = cast("ReportStream", tap.streams["reports_by_campaign_dma"])
    stream.selected = True
    stream.sync()
    payload = router.report_payloads[0]["data"]
    assert payload["breakdowns"] == ["campaign_id", "dma", "date"]
    assert "DMA" not in payload["fields"]
    records = _records(capsys, "reports_by_campaign_dma")
    assert [r["dma"] for r in records] == ["New York, NY", "501", "NONE", "NONE"]
    assert list(stream.primary_keys) == ["account_id", "campaign_id", "dma", "date"]


def test_conversions_are_split_by_action_source(
    router: Router, capsys: pytest.CaptureFixture[str]
) -> None:
    router.report_rows = [
        {
            "campaign_id": "c1",
            "date": "2026-11-20",
            "conversion_lead_clicks": 5,
            "conversion_lead_clicks_app": 1,
            "conversion_lead_clicks_offline": 2,
            "conversion_lead_clicks_other": 3,
        }
    ]
    tap = make_tap(end_date="2026-11-21T00:00:00Z", report_time_zone="GMT")
    stream = cast("ReportStream", tap.streams["reports"])
    stream.selected = True
    stream.sync()
    payload = router.report_payloads[0]["data"]
    assert {
        "conversion_field": "CONVERSION_LEAD_CLICKS",
        "action_sources": ["WEBSITE", "APP", "PHYSICAL_STORE", "OTHER"],
    } in payload["conversion_metrics"]
    # The split columns come from conversion_metrics; they are not report fields.
    assert not [f for f in payload["fields"] if f.endswith(("_APP", "_OFFLINE", "_OTHER"))]
    (record,) = _records(capsys, "reports")
    assert [
        record[f"conversion_lead_clicks{suffix}"] for suffix in ("", "_app", "_offline", "_other")
    ] == [5, 1, 2, 3]


def test_no_field_reddit_rejects_is_requested(router: Router) -> None:
    for name in ("reports_by_ad", "reports", "reports_by_campaign_dma"):
        fields = cast("ReportStream", make_tap().streams[name]).report_fields
        assert not [f for f in fields if f.startswith("CONVERSION_CUSTOM_")]
        assert not {"UPVOTES", "PACING", "VIEWABLE_IMPRESSIONS"} & set(fields)
    assert router.paths == []


# --------------------------------------------------------------------------- entities


@pytest.mark.usefixtures("router")
def test_ad_account_reads_single_object(capsys: pytest.CaptureFixture[str]) -> None:
    tap = make_tap()
    stream = tap.streams["ad_account"]
    stream.selected = True
    stream.sync()
    records = _records(capsys, "ad_account")
    assert records == [{"id": ACCOUNT, "name": "Example Account", "time_zone_id": NY.key}]


# --------------------------------------------------------------------------- auth and errors


def test_token_request_uses_basic_auth_and_user_agent() -> None:
    auth = RedditAdsAuthenticator(
        auth_endpoint="https://www.reddit.com/api/v1/access_token",
        client_id="id",
        client_secret="secret",
        refresh_token="refresh",
        user_agent="tap-redditads/0.1 (engineering@level.agency)",
    )
    assert auth.oauth_request_body == {"grant_type": "refresh_token", "refresh_token": "refresh"}
    assert auth._oauth_headers["Authorization"] == "Basic aWQ6c2VjcmV0"
    assert auth._oauth_headers["User-Agent"].startswith("tap-redditads/")


def test_failed_token_refresh_keeps_body_out_of_stdout_and_logs(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    auth = RedditAdsAuthenticator(
        auth_endpoint="https://www.reddit.com/api/v1/access_token",
        client_id="id",
        client_secret="secret",
        refresh_token="refresh",
        user_agent="ua",
    )
    response = requests.Response()
    response.status_code = 400
    response._content = b'{"error": "invalid_grant", "echo": "SENSITIVE-BODY"}'
    monkeypatch.setattr(auth._session, "post", Mock(return_value=response))
    with caplog.at_level(logging.DEBUG), pytest.raises(RuntimeError, match="status=400"):
        auth.update_access_token()
    assert capsys.readouterr().out == ""
    assert "SENSITIVE-BODY" not in caplog.text


def test_error_message_names_rejected_fields_only() -> None:
    stream = cast("RedditAdsStream", make_tap().streams["reports"])
    response = requests.Response()
    response.status_code = 400
    response.reason = "Bad Request"
    response._content = json.dumps(
        {"error": {"message": "secret detail", "fields": [{"field": "POST_ID", "message": "x"}]}}
    ).encode()
    message = stream.response_error_message(response)
    assert message == "HTTP 400 Bad Request for reports; rejected fields: POST_ID"


# --------------------------------------------------------------------------- SDK standard suite

if os.environ.get("TAP_REDDITADS_REFRESH_TOKEN"):
    TestTapRedditAds = get_tap_test_class(
        tap_class=TapRedditAds,
        config={
            "start_date": (dt.datetime.now(tz=dt.timezone.utc) - dt.timedelta(days=3)).strftime(
                "%Y-%m-%dT00:00:00Z"
            ),
        },
        parse_env_config=True,
    )
