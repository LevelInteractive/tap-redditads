# CLAUDE.md — Agent guide for `tap-redditads`

Singer tap for the Reddit Ads API v3 on the Meltano Singer SDK (`singer-sdk~=0.54`),
rebuilt in December 2026 on the conventions of `LevelInteractive/tap-template` (see
`tap-amazon-ads` and `tap-leadsquared` for the reference shape). Read `README.md` first.

## Layout

| Path | Purpose |
|---|---|
| `tap_redditads/tap.py` | `TapRedditAds`: config schema, streams, per-run caches of account time zones and ad parents |
| `tap_redditads/auth.py` | `RedditAdsAuthenticator`: refresh-token grant, Basic client credentials, no response body in logs |
| `tap_redditads/client.py` | `RedditAdsStream` (host, account partitions, `next_url` paginator, backoff, report throttle, error messages) and `ReportStream` (day windows, lookback, history clamp, time zone) |
| `tap_redditads/streams.py` | Entity streams and the two report grains |
| `tap_redditads/schemas/` | Entity schemas and `report_metrics.json`, shared by both report streams |
| `tests/test_core.py` | Offline tests (HTTP mocked at `RESTStream._request`); SDK suite gated on `TAP_REDDITADS_REFRESH_TOKEN` |

## Gates (run before every commit)

```bash
uv run pytest
uv run ruff check . && uv run ruff format --check .
uvx --with=tox-uv tox -e typing
uv run tap-redditads --about --format=markdown
```

## Reddit Ads API facts

Sourced on 2026-12-08 from the Airbyte connector (manifest and docs), Fivetran and
Databricks docs, and the tap's July 2026 trial load. Reddit's own docs at
`ads-api.reddit.com/docs/v3` were not reachable from the build environment, so the
items marked "unverified" need a live check.

- **Reports:** `POST /ad_accounts/{id}/reports` with `data.breakdowns`, `data.fields`
  (upper case), `data.starts_at` / `data.ends_at` (hour-aligned, `ends_at` not in the
  future) and `data.time_zone_id`. Rows are in `data.metrics`, with one
  `data.metrics_updated_at` per response. Paginated by `pagination.next_url`.
- **Field list:** the list the July trial ran with, minus `POST_ID`. `post_id` is the
  `GALLERY_ITEM_ID` breakdown, not a metric, and requesting it is reported to fail.
  An unknown field fails the whole report, and the tap's error message names the
  rejected fields.
- **History:** 24 months; older `starts_at` is rejected (the tap clamps to 729 days).
- **Units:** money metrics in micros, `*_total_value` in hundredths.
- **Late data:** metrics settle within about 6 hours; late conversions are applied in a
  daily refresh, so the lookback defaults to 28 days (Reddit's longest click window).
- **Rate limits:** reporting 60 requests a minute, campaign management reads 400 a
  minute, per app and user. The tap spaces report calls about one second apart and
  honours `Retry-After`.
- **Time zone (unverified):** the tap sends the account's IANA `time_zone_id` and
  `starts_at`/`ends_at` at that zone's local midnights, as UTC instants. If Reddit
  reads `starts_at` as wall-clock time in `time_zone_id`, the first hours of each
  window would be cut; the first live run must compare a day's spend with Ads Manager.
- **Conversion source split (not available):** no public source lists web / app /
  offline splits of conversion metrics in v3 reports; only totals per event and
  `APP_INSTALL_*` counts. The manual feed's `web_*` / `app_*` columns have no tap
  equivalent.
- **Attribution windows:** not sent; the account's own setting applies.
- **Entities:** no modified-since filter on the list endpoints, so they are full table.

## Conventions

- Three places stay in sync when config changes: `config_jsonschema`, `meltano.yml`
  settings and `.env.example`.
- `additionalProperties: false` on every schema; PKs and the replication key required.
- Never log or print a response body or a config value.
