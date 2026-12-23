"""REST client for tap-redditads: base stream, pagination and report windowing.

* ``RedditAdsStream``: OAuth, the v3 host, one partition per ad account in
  ``account_ids``, ``Retry-After``-aware backoff and error messages that never echo a
  response body.
* ``NextUrlPaginator``: v3 list and report responses carry
  ``pagination.next_url``; the next request sends its ``page.token``.
* ``ReportStream``: ``POST /ad_accounts/{id}/reports`` in day windows of
  ``request_window_days``, starting ``lookback_days`` before the saved bookmark so
  late conversions are re-read, with days cut in the ad account's own time zone.
"""

from __future__ import annotations

import datetime as dt
import sys
import threading
import time
from functools import cached_property
from typing import TYPE_CHECKING, Any, ClassVar, cast
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from singer_sdk.exceptions import ConfigValidationError
from singer_sdk.pagination import BaseAPIPaginator
from singer_sdk.streams import RESTStream

from tap_redditads.auth import REDDIT_TOKEN_ENDPOINT, RedditAdsAuthenticator

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Iterator

    import requests
    from singer_sdk.helpers.types import Context

    from tap_redditads.tap import TapRedditAds

API_BASE = "https://ads-api.reddit.com/api/v3"
ACCOUNT_KEY = "account_id"
ACCOUNT_PREFIX = "a2_"
RFC3339_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
DEFAULT_USER_AGENT = "tap-redditads/0.1 (engineering@level.agency)"
DEFAULT_REQUEST_WINDOW_DAYS = 7
#: Reddit restates conversions for the attribution window (28 days at most for clicks).
DEFAULT_LOOKBACK_DAYS = 28
#: Reddit serves 24 months of report data and rejects older ranges. One day of the 730
#: goes to the padding in ``request_bounds`` and one is spare.
REPORT_HISTORY_DAYS = 728
#: ``page.size`` maximum; the reporting quota counts requests, not rows.
PAGE_SIZE = 1000
#: Conversion ``action_sources``. The first is reported under the plain field name, the
#: others under the field name plus the suffix.
ACTION_SOURCES = ("WEBSITE", "APP", "PHYSICAL_STORE", "OTHER")
ACTION_SOURCE_SUFFIXES = ("_app", "_offline", "_other")
#: Metrics split by action source: what the manual feed splits into web/app/offline/other.
SOURCE_SPLIT_METRICS = (
    *(
        f"conversion_{event}_{kind}"
        for event in ("page_visit", "add_to_cart", "lead", "sign_up", "purchase")
        for kind in ("clicks", "views")
    ),
    "conversion_purchase_total_value",
)
#: Reporting endpoint group quota is 60 requests a minute per app and user.
REPORT_MIN_INTERVAL_SECONDS = 1.05
_MAX_FIELD_NAMES_IN_ERROR = 10


def normalize_account_id(value: object) -> str:
    """``abc123example`` or ``a2_abc123example`` -> ``a2_abc123example`` (the v3 path form)."""
    text = str(value).strip()
    return text if text.startswith(ACCOUNT_PREFIX) else f"{ACCOUNT_PREFIX}{text}"


def parse_rfc3339(value: str) -> dt.datetime:
    """Parse an RFC3339 timestamp (or a bare date) into an aware UTC datetime."""
    parsed = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def report_date(value: object) -> str | None:
    """A report row's ``date`` as ``YYYY-MM-DDT00:00:00Z``.

    Reddit returns the day the row covers (in the request's ``time_zone_id``); only
    its calendar date matters, so any time part is dropped rather than converted.
    """
    if value is None:
        return None
    day = dt.date.fromisoformat(str(value)[:10])
    return f"{day.isoformat()}T00:00:00Z"


def day_windows(
    first: dt.date,
    last: dt.date,
    window_days: int,
) -> Iterator[tuple[dt.date, dt.date]]:
    """Split the inclusive range ``[first, last]`` into inclusive windows."""
    step = dt.timedelta(days=max(window_days, 1))
    one_day = dt.timedelta(days=1)
    cursor = first
    while cursor <= last:
        end = min(cursor + step - one_day, last)
        yield cursor, end
        cursor = end + one_day


class NextUrlPaginator(BaseAPIPaginator[str | None]):
    """Follows ``pagination.next_url`` by its ``page.token`` query parameter."""

    def __init__(self) -> None:
        """Start with no token."""
        super().__init__(None)

    @override
    def get_next(self, response: requests.Response) -> str | None:
        body = response.json()
        next_url = (
            (body.get("pagination") or {}).get("next_url") if isinstance(body, dict) else None
        )
        if not next_url:
            return None
        tokens = parse_qs(urlparse(next_url).query).get("page.token")
        return tokens[0] if tokens else None


class RedditAdsStream(RESTStream):
    """Base stream: auth, host, account partitions, backoff and log hygiene."""

    url_base = API_BASE
    records_jsonpath = "$.data[*]"
    #: Report endpoints share a 60-a-minute quota; entity endpoints allow 400.
    throttled: ClassVar[bool] = False
    _throttle_lock: ClassVar[threading.Lock] = threading.Lock()
    _last_throttled_request: ClassVar[float] = 0.0

    @property
    def reddit_tap(self) -> TapRedditAds:
        """The owning tap, typed (holds the per-run account caches)."""
        return cast("TapRedditAds", self._tap)

    @override
    def backoff_max_tries(self) -> int:
        """Eight tries: the reporting quota is tight and 429s are expected on big runs."""
        return 8

    @override
    @cached_property
    def authenticator(self) -> RedditAdsAuthenticator:
        """One OAuth authenticator per stream object; ``SingletonMeta`` shares the token."""
        return RedditAdsAuthenticator(
            auth_endpoint=REDDIT_TOKEN_ENDPOINT,
            client_id=self.config["client_id"],
            client_secret=self.config["client_secret"],
            refresh_token=self.config["refresh_token"],
            user_agent=self.config.get("user_agent") or DEFAULT_USER_AGENT,
            default_expiration=3600,
        )

    @override
    @property
    def partitions(self) -> list[dict[str, Any]] | None:
        """One partition per ad account."""
        ids = [normalize_account_id(v) for v in self.config.get("account_ids") or [] if str(v)]
        return [{ACCOUNT_KEY: account_id} for account_id in dict.fromkeys(ids)] or None

    @override
    def get_new_paginator(self) -> BaseAPIPaginator[Any]:
        return NextUrlPaginator()

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        return {"page.token": next_page_token} if next_page_token else {}

    @override
    def _request(self, prepared_request: requests.PreparedRequest, context: Context | None) -> Any:
        """Space out reporting calls so a multi-account run stays under the quota."""
        if self.throttled:
            with RedditAdsStream._throttle_lock:
                wait = (
                    RedditAdsStream._last_throttled_request
                    + REPORT_MIN_INTERVAL_SECONDS
                    - time.monotonic()
                )
                if wait > 0:
                    time.sleep(wait)
                RedditAdsStream._last_throttled_request = time.monotonic()
        return super()._request(prepared_request, context)

    @override
    def backoff_wait_generator(self) -> Generator[float, Any, None]:
        """Honour ``Retry-After`` on 429s; otherwise 10s, 20s, 40s ... capped at 5 minutes."""
        attempts = {"n": 0}

        def _wait(exc: Exception) -> int:
            attempts["n"] += 1
            response = getattr(exc, "response", None)
            headers = getattr(response, "headers", None) or {}
            retry_after = headers.get("Retry-After") if hasattr(headers, "get") else None
            if retry_after:
                try:
                    return max(int(float(retry_after)), 1)
                except ValueError:
                    pass
            return min(10 * 2 ** (attempts["n"] - 1), 300)

        return self.backoff_runtime(value=_wait)

    @override
    def response_error_message(self, response: requests.Response) -> str:
        """Status, stream and, for a 400, the names of the fields Reddit rejected.

        The body itself is never echoed: it can carry request details. Field names
        are kept because an unknown report field fails the whole request and the
        name is the only way to find it.
        """
        message = f"HTTP {response.status_code} {response.reason} for {self.name}"
        try:
            error = response.json().get("error") or {}
        except (ValueError, AttributeError):
            return message
        if not isinstance(error, dict):
            return message
        fields = error.get("fields")
        names = (
            [
                str(item.get("field"))
                for item in fields
                if isinstance(item, dict) and item.get("field")
            ]
            if isinstance(fields, list)
            else []
        )
        if names:
            message += f"; rejected fields: {', '.join(names[:_MAX_FIELD_NAMES_IN_ERROR])}"
        return message


class ReportStream(RedditAdsStream):
    """``POST /reports`` by day, windowed, with a restatement lookback.

    The range for a partition is ``[bookmark - lookback_days, end]`` (or
    ``[start_date, end]`` on the first run), clamped to Reddit's 24-month history,
    in calendar days of ``report_time_zone`` (default: the ad account's own time
    zone, which is what Reddit Ads Manager and its scheduled exports use). Each
    window is one paginated request. ``date`` is the replication key.
    """

    path = "/ad_accounts/{account_id}/reports"
    http_method = "POST"
    rest_method = "POST"
    records_jsonpath = "$.data.metrics[*]"
    replication_key = "date"
    is_sorted = False
    throttled = True
    #: ``breakdowns`` sent to Reddit; ``date`` is always last.
    breakdowns: ClassVar[tuple[str, ...]] = ()
    #: Schema properties that are not report fields (breakdowns, values the tap adds).
    not_requested: ClassVar[frozenset[str]] = frozenset(
        {"account_id", "date", "time_zone_id", "metrics_updated_at"}
        | {f"{name}{suffix}" for name in SOURCE_SPLIT_METRICS for suffix in ACTION_SOURCE_SUFFIXES}
    )

    #: The window being requested: inclusive first and last day.
    window: tuple[dt.date, dt.date] | None = None
    _metrics_updated_at: str | None = None

    @cached_property
    def report_fields(self) -> list[str]:
        """Upper-case field names requested from Reddit, in schema order."""
        excluded = self.not_requested | set(self.breakdowns)
        return [name.upper() for name in self.schema["properties"] if name not in excluded]

    def time_zone(self, context: Context | None) -> str:
        """IANA zone used to cut days: ``report_time_zone`` or the account's own."""
        configured = self.config.get("report_time_zone")
        if configured and str(configured).lower() != "account":
            return str(configured)
        account_id = (context or {}).get(ACCOUNT_KEY)
        zone = self.reddit_tap.account_time_zone(account_id) if account_id else None
        return zone or "GMT"

    def zoneinfo(self, context: Context | None) -> ZoneInfo:
        """``ZoneInfo`` for ``time_zone``; Reddit's ``GMT`` maps to UTC."""
        name = self.time_zone(context)
        try:
            return ZoneInfo("UTC" if name.upper() in {"GMT", "UTC"} else name)
        except ZoneInfoNotFoundError as exc:
            msg = f"{self.name}: unknown time zone {name!r}"
            raise ConfigValidationError(msg) from exc

    def saved_bookmark(self, context: Context | None) -> str | None:
        """The partition's saved ``date`` bookmark (finished or in progress), if any."""
        state = self.get_context_state(context)
        value = state.get("replication_key_value")
        if value is None:
            value = (state.get("progress_markers") or {}).get("replication_key_value")
        return str(value) if value else None

    def day_range(self, context: Context | None) -> tuple[dt.date, dt.date] | None:
        """Inclusive ``(first_day, last_day)`` to request, or ``None`` when empty."""
        zone = self.zoneinfo(context)
        today = dt.datetime.now(tz=zone).date()
        last = today
        if self.config.get("end_date"):
            # end_date is exclusive: a DAG run pinned to [start, end) stops the day before.
            end = parse_rfc3339(self.config["end_date"]).astimezone(zone).date()
            last = min(today, end - dt.timedelta(days=1))
        floor = today - dt.timedelta(days=REPORT_HISTORY_DAYS)
        start_cfg = self.config.get("start_date")
        if not start_cfg:
            msg = f"{self.name}: start_date is required"
            raise ConfigValidationError(msg)
        first = parse_rfc3339(start_cfg).astimezone(zone).date()
        bookmark = self.saved_bookmark(context)
        if bookmark:
            lookback = int(self.config.get("lookback_days", DEFAULT_LOOKBACK_DAYS))
            resume = parse_rfc3339(bookmark).date() - dt.timedelta(days=lookback)
            first = max(first, resume)
        first = max(first, floor)
        return (first, last) if first <= last else None

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        return {"page.size": PAGE_SIZE, **super().get_url_params(context, next_page_token)}

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        span = self.day_range(context)
        if span is None:
            self.logger.info("%s: nothing to request for %s", self.name, context)
            return
        window_days = int(self.config.get("request_window_days", DEFAULT_REQUEST_WINDOW_DAYS))
        for window in day_windows(*span, window_days):
            self.window = window
            self.logger.info(
                "%s: requesting %s to %s (%s) for %s",
                self.name,
                window[0],
                window[1],
                self.time_zone(context),
                (context or {}).get(ACCOUNT_KEY),
            )
            yield from super().get_records(context)
        self.window = None

    def request_bounds(self, context: Context | None) -> tuple[str, str]:
        """``starts_at`` / ``ends_at`` for the current window, padded by a day each side.

        Reddit's spec calls ``time_zone_id`` "the time zone for ``ends_at`` and
        ``starts_at``", so these are wall-clock times in that zone although the format
        requires a ``Z``. Its time zone guide can also be read as UTC instants. Zone
        offsets are under a day, so the padding covers every hour of the window either
        way, and ``post_process`` drops the padding days.

        ``ends_at`` is capped at the current hour, by the earlier of the two clocks,
        because Reddit rejects future end times. That can only shorten the newest
        days, which the lookback re-reads.
        """
        if self.window is None:
            msg = "request_bounds called outside a window"
            raise RuntimeError(msg)
        zone = self.zoneinfo(context)
        first, last = self.window
        now = dt.datetime.now(tz=dt.timezone.utc)
        now_hour = min(now.replace(tzinfo=None), now.astimezone(zone).replace(tzinfo=None))
        now_hour = now_hour.replace(minute=0, second=0, microsecond=0)
        start = dt.datetime.combine(first - dt.timedelta(days=1), dt.time())
        end = min(dt.datetime.combine(last + dt.timedelta(days=2), dt.time()), now_hour)
        return start.strftime(RFC3339_FORMAT), end.strftime(RFC3339_FORMAT)

    @override
    def prepare_request_payload(
        self,
        context: Context | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        starts_at, ends_at = self.request_bounds(context)
        return {
            "data": {
                "breakdowns": [*self.breakdowns, "date"],
                "fields": self.report_fields,
                "starts_at": starts_at,
                "ends_at": ends_at,
                "time_zone_id": self.time_zone(context),
                "conversion_metrics": [
                    {"conversion_field": name.upper(), "action_sources": list(ACTION_SOURCES)}
                    for name in SOURCE_SPLIT_METRICS
                ],
            }
        }

    @override
    def parse_response(self, response: requests.Response) -> Iterable[dict[str, Any]]:
        data = response.json().get("data") or {}
        self._metrics_updated_at = data.get("metrics_updated_at")
        yield from data.get("metrics") or []

    @override
    def post_process(
        self,
        row: dict[str, Any],
        context: Context | None = None,
    ) -> dict[str, Any] | None:
        """Stamp account, time zone and freshness; drop rows outside the window."""
        row["date"] = report_date(row.get("date"))
        if row["date"] is None:
            self.logger.warning("%s: dropped a report row without a date", self.name)
            return None
        if self.window is not None:
            day = dt.date.fromisoformat(row["date"][:10])
            if not self.window[0] <= day <= self.window[1]:
                return None
        row[ACCOUNT_KEY] = (context or {}).get(ACCOUNT_KEY)
        row["time_zone_id"] = self.time_zone(context)
        row.setdefault("metrics_updated_at", self._metrics_updated_at)
        for key in self.breakdowns:
            if row.get(key) is not None:
                row[key] = str(row[key])
        return row
