"""Reddit Ads tap class."""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_redditads import streams
from tap_redditads.client import (
    ACCOUNT_KEY,
    DEFAULT_LOOKBACK_DAYS,
    DEFAULT_REQUEST_WINDOW_DAYS,
    DEFAULT_USER_AGENT,
    normalize_account_id,
)

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from singer_sdk.streams import Stream


class TapRedditAds(Tap):
    """Singer tap for the Reddit Ads API v3."""

    name = "tap-redditads"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "client_id",
            th.StringType,
            required=True,
            secret=True,
            description="Reddit app client ID (the app must have Ads API access).",
        ),
        th.Property(
            "client_secret",
            th.StringType,
            required=True,
            secret=True,
            description="Reddit app client secret.",
        ),
        th.Property(
            "refresh_token",
            th.StringType,
            required=True,
            secret=True,
            description="Permanent refresh token of a Reddit user with access to the accounts.",
        ),
        th.Property(
            "account_ids",
            th.ArrayType(th.StringType),
            required=True,
            description=(
                "Reddit ad account IDs to extract, with or without the a2_ prefix. "
                "Each account is one partition with its own bookmark."
            ),
        ),
        th.Property(
            "start_date",
            th.DateTimeType,
            required=True,
            description=(
                "Earliest report day to request on a first run (RFC3339 UTC). Reddit serves "
                "24 months of report data; earlier dates are clamped."
            ),
        ),
        th.Property(
            "end_date",
            th.DateTimeType,
            description=(
                "Exclusive end of the report range (RFC3339 UTC). Defaults to now; the "
                "Airflow DAG sets it for pinned reruns."
            ),
        ),
        th.Property(
            "lookback_days",
            th.IntegerType,
            default=DEFAULT_LOOKBACK_DAYS,
            description=(
                "Days before the saved bookmark that each run re-requests, so conversions "
                "Reddit attributes late are picked up. Cover the accounts' click window."
            ),
        ),
        th.Property(
            "request_window_days",
            th.IntegerType,
            default=DEFAULT_REQUEST_WINDOW_DAYS,
            description="Days per report request.",
        ),
        th.Property(
            "report_time_zone",
            th.StringType,
            default="account",
            description=(
                "Time zone that report days are cut in: 'account' (each ad account's own "
                "time_zone_id, as in Ads Manager and its exports) or an IANA name such as GMT."
            ),
        ),
        th.Property(
            "user_agent",
            th.StringType,
            default=DEFAULT_USER_AGENT,
            description="User-Agent sent on every request, including the token refresh.",
        ),
    ).to_dict()

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Set up the per-run caches of account time zones and ad parents."""
        self._account_time_zones: dict[str, str | None] = {}
        self._ad_parents: dict[str, dict[str, tuple[str | None, str | None]]] = {}
        self._unknown_ads: set[tuple[str, str]] = set()
        super().__init__(*args, **kwargs)

    @override
    def discover_streams(self) -> list[Stream]:
        return [
            streams.AdAccountStream(self),
            streams.CampaignsStream(self),
            streams.AdGroupsStream(self),
            streams.AdsStream(self),
            streams.ReportAdDateStream(self),
            streams.ReportCampaignDateStream(self),
            streams.ReportCampaignDmaDateStream(self),
        ]

    def account_time_zone(self, account_id: str) -> str | None:
        """The ad account's ``time_zone_id`` (read once per run per account)."""
        account_id = normalize_account_id(account_id)
        if account_id not in self._account_time_zones:
            stream = streams.AdAccountStream(self)
            record = next(iter(stream.get_records({ACCOUNT_KEY: account_id})), None) or {}
            zone = record.get("time_zone_id")
            self._account_time_zones[account_id] = str(zone) if zone else None
            if not zone:
                self.logger.warning("Ad account %s has no time_zone_id; using GMT", account_id)
        return self._account_time_zones[account_id]

    def ad_parents(self, account_id: str) -> dict[str, tuple[str | None, str | None]]:
        """``ad_id -> (ad_group_id, campaign_id)`` for one account (read once per run)."""
        account_id = normalize_account_id(account_id)
        if account_id not in self._ad_parents:
            stream = streams.AdsStream(self)
            self._ad_parents[account_id] = {
                str(ad["id"]): (
                    str(ad["ad_group_id"]) if ad.get("ad_group_id") else None,
                    str(ad["campaign_id"]) if ad.get("campaign_id") else None,
                )
                for ad in stream.get_records({ACCOUNT_KEY: account_id})
                if ad.get("id")
            }
        return self._ad_parents[account_id]

    def warn_unknown_ad(self, account_id: str | None, ad_id: object) -> None:
        """Warn once per ad that a report row's ad is missing from the ads list."""
        key = (str(account_id), str(ad_id))
        if key not in self._unknown_ads:
            self._unknown_ads.add(key)
            self.logger.warning(
                "Ad %s in %s is not in the ads list; ad_group_id and campaign_id are null",
                ad_id,
                account_id,
            )


if __name__ == "__main__":
    TapRedditAds.cli()
