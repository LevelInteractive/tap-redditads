# tap-redditads

Singer tap for the [Reddit Ads API v3](https://ads-api.reddit.com/docs/v3/), built with
the [Meltano Singer SDK](https://sdk.meltano.com) and run from
[`LevelInteractive/meltano`](https://github.com/LevelInteractive/meltano).

## Streams

| Stream | Endpoint | Key | Replication |
|---|---|---|---|
| `ad_account` | `GET /ad_accounts/{id}` | `id` | full table |
| `campaigns` | `GET /ad_accounts/{id}/campaigns` | `id` | full table |
| `ad_groups` | `GET /ad_accounts/{id}/ad_groups` | `id` | full table |
| `ads` | `GET /ad_accounts/{id}/ads` | `id` | full table |
| `reports_by_ad` | `POST /ad_accounts/{id}/reports`, breakdowns `ad_id, date` | `account_id, ad_id, date` | incremental on `date` |
| `reports` | `POST /ad_accounts/{id}/reports`, breakdowns `campaign_id, date` | `account_id, campaign_id, date` | incremental on `date` |
| `reports_by_campaign_dma` | `POST /ad_accounts/{id}/reports`, breakdowns `campaign_id, dma, date` | `account_id, campaign_id, dma, date` | incremental on `date` |

Every stream is partitioned by ad account (`account_ids`). Report rows carry
`account_id`, `time_zone_id` and Reddit's `metrics_updated_at`; `reports_by_ad` rows
also carry the ad's `ad_group_id` and `campaign_id`, looked up from the ads list.

`reports_by_campaign_dma` splits each campaign's day by US Designated Market Area. `dma`
is Reddit's own value; delivery without one (outside the US, or unknown) is loaded as
`NONE`. Reach and frequency are per DMA and cannot be summed.

Report days are cut in each ad account's own time zone (as in Ads Manager and its
scheduled exports) unless `report_time_zone` names another. Each run re-requests
`lookback_days` (default 28) before the bookmark so late-attributed conversions
land; rows are appended, so stage models keep the latest copy per key.

Page visit, add to cart, lead, sign-up and purchase conversions (clicks and views) and
purchase value are split by where they happened: the plain column is the website count,
and `_app`, `_offline` and `_other` columns hold the rest.

Report metrics come as Reddit sends them: `spend`, `cpc`, `cpv`, `ecpm` and
`*_ecpa` in micro-currency (divide by 1,000,000), `*_total_value` in hundredths
(divide by 100).

## Configuration

Run `uv run tap-redditads --about --format=markdown` for every setting. Required:
`client_id`, `client_secret`, `refresh_token` (a permanent token for a Reddit user
with access to the accounts), `account_ids` and `start_date`. See `.env.example`.

## Development

```bash
uv sync --all-groups
uv run pytest
uv run ruff check . && uv run ruff format --check .
uvx --with=tox-uv tox -e typing
```

The tests run offline against canned responses. With credentials in `.env`,
`TAP_REDDITADS_REFRESH_TOKEN` set also runs the SDK's standard suite, and
`meltano run tap-redditads target-jsonl` writes `output/<stream>.jsonl`.
