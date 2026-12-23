"""Stream classes for tap-redditads.

Entity streams (``ad_account``, ``campaigns``, ``ad_groups``, ``ads``) are
``FULL_TABLE``: the v3 list endpoints take no modified-since filter, so the tap
would re-read everything anyway, and a ``modified_at`` bookmark would only pretend
otherwise. They are small (one row per entity).

Report streams (``reports_by_ad``, ``reports``, ``reports_by_campaign_dma``) are
incremental on ``date``; see ``ReportStream`` in ``client.py`` for the windowing.
Report metrics are loaded as Reddit returns them: ``spend``, ``cpc``, ``cpv``,
``ecpm`` and the ``*_ecpa`` metrics are in micro-currency (divide by 1,000,000),
``*_total_value`` metrics in hundredths (divide by 100). Stage models convert them.
"""

from __future__ import annotations

import copy
import json
import sys
from functools import cached_property
from importlib import resources
from typing import TYPE_CHECKING, Any, ClassVar

from tap_redditads.client import (
    ACCOUNT_KEY,
    ACTION_SOURCE_SUFFIXES,
    SOURCE_SPLIT_METRICS,
    RedditAdsStream,
    ReportStream,
)

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

SCHEMAS_DIR = resources.files("tap_redditads") / "schemas"

#: ``dma`` value for delivery Reddit reports without a DMA (outside the US, or unknown).
NO_DMA = "NONE"

_NULLABLE_STRING: dict[str, Any] = {"type": ["string", "null"]}
_NULLABLE_INTEGER: dict[str, Any] = {"type": ["integer", "null"]}


def load_schema(name: str) -> dict[str, Any]:
    """Read ``schemas/<name>.json``."""
    return json.loads((SCHEMAS_DIR / f"{name}.json").read_text(encoding="utf-8"))


def report_schema(dimensions: dict[str, dict[str, Any]], required: list[str]) -> dict[str, Any]:
    """The shared report metrics, their action-source splits and a stream's dimensions."""
    metrics = load_schema("report_metrics")["properties"]
    return {
        "type": "object",
        "properties": {
            ACCOUNT_KEY: {"type": ["string"]},
            "date": {"type": ["string"], "format": "date-time"},
            **dimensions,
            "time_zone_id": _NULLABLE_STRING,
            **copy.deepcopy(metrics),
            **{
                f"{name}{suffix}": _NULLABLE_INTEGER
                for name in SOURCE_SPLIT_METRICS
                for suffix in ACTION_SOURCE_SUFFIXES
            },
        },
        "required": [ACCOUNT_KEY, "date", *required],
        "additionalProperties": False,
    }


class AdAccountStream(RedditAdsStream):
    """``GET /ad_accounts/{id}``: one object, not a list."""

    name = "ad_account"
    path = "/ad_accounts/{account_id}"
    primary_keys = ("id",)
    replication_key = None
    records_jsonpath = "$.data"
    schema = load_schema("ad_account")


class CampaignsStream(RedditAdsStream):
    """``GET /ad_accounts/{id}/campaigns``."""

    name = "campaigns"
    path = "/ad_accounts/{account_id}/campaigns"
    primary_keys = ("id",)
    replication_key = None
    schema = load_schema("campaigns")


class AdGroupsStream(RedditAdsStream):
    """``GET /ad_accounts/{id}/ad_groups``."""

    name = "ad_groups"
    path = "/ad_accounts/{account_id}/ad_groups"
    primary_keys = ("id",)
    replication_key = None
    schema = load_schema("ad_groups")


class AdsStream(RedditAdsStream):
    """``GET /ad_accounts/{id}/ads`` (carries ``ad_group_id`` and ``campaign_id``)."""

    name = "ads"
    path = "/ad_accounts/{account_id}/ads"
    primary_keys = ("id",)
    replication_key = None
    schema = load_schema("ads")


class ReportAdDateStream(ReportStream):
    """Ad x day. The grain the manual feed and ``ad_performance_rd`` use.

    Reddit returns only ``ad_id`` for this breakdown, so the tap adds the ad's
    ``ad_group_id`` and ``campaign_id`` from the ads list of the same account
    (read once per account per run). The data dictionary joins on both.
    """

    name = "reports_by_ad"
    primary_keys = (ACCOUNT_KEY, "ad_id", "date")
    breakdowns: ClassVar[tuple[str, ...]] = ("ad_id",)
    not_requested = ReportStream.not_requested | {"ad_group_id", "campaign_id"}

    @cached_property
    @override
    def schema(self) -> dict[str, Any]:
        return report_schema(
            {
                "ad_id": {"type": ["string"]},
                "ad_group_id": _NULLABLE_STRING,
                "campaign_id": _NULLABLE_STRING,
            },
            ["ad_id"],
        )

    @override
    def post_process(
        self,
        row: dict[str, Any],
        context: Context | None = None,
    ) -> dict[str, Any] | None:
        processed = super().post_process(row, context)
        if processed is None:
            return None
        account_id = (context or {}).get(ACCOUNT_KEY)
        parents = self.reddit_tap.ad_parents(account_id) if account_id else {}
        ad_group_id, campaign_id = parents.get(str(processed.get("ad_id")), (None, None))
        processed["ad_group_id"] = ad_group_id
        processed["campaign_id"] = campaign_id
        if ad_group_id is None:
            self.reddit_tap.warn_unknown_ad(account_id, processed.get("ad_id"))
        return processed


class ReportCampaignDateStream(ReportStream):
    """Campaign x day. Kept for campaign-level checks; ``reports_by_ad`` sums to it."""

    name = "reports"
    primary_keys = (ACCOUNT_KEY, "campaign_id", "date")
    breakdowns: ClassVar[tuple[str, ...]] = ("campaign_id",)

    @cached_property
    @override
    def schema(self) -> dict[str, Any]:
        return report_schema({"campaign_id": {"type": ["string"]}}, ["campaign_id"])


class ReportCampaignDmaDateStream(ReportStream):
    """Campaign x DMA x day.

    ``dma`` is loaded as Reddit returns it. The spec types it as a nullable string and
    does not say whether it holds a name or a Nielsen code. It is part of the key, so
    rows without one get ``NO_DMA``. That keeps the rows summing to ``reports``.
    """

    name = "reports_by_campaign_dma"
    primary_keys = (ACCOUNT_KEY, "campaign_id", "dma", "date")
    breakdowns: ClassVar[tuple[str, ...]] = ("campaign_id", "dma")

    @cached_property
    @override
    def schema(self) -> dict[str, Any]:
        return report_schema(
            {"campaign_id": {"type": ["string"]}, "dma": {"type": ["string"]}},
            ["campaign_id", "dma"],
        )

    @override
    def post_process(
        self,
        row: dict[str, Any],
        context: Context | None = None,
    ) -> dict[str, Any] | None:
        processed = super().post_process(row, context)
        if processed is None:
            return None
        processed["dma"] = (processed.get("dma") or "").strip() or NO_DMA
        return processed
