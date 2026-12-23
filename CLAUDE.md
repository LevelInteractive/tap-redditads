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
| `tap_redditads/streams.py` | Entity streams and the three report grains |
| `tap_redditads/schemas/` | Entity schemas and `report_metrics.json`, shared by the report streams |
| `tests/test_core.py` | Offline tests (HTTP mocked at `RESTStream._request`); SDK suite gated on `TAP_REDDITADS_REFRESH_TOKEN` |

## Gates (run before every commit)

```bash
uv run pytest
uv run ruff check . && uv run ruff format --check .
uvx --with=tox-uv tox -e typing
uv run tap-redditads --about --format=markdown
```

## Reddit Ads API facts

Sourced in December 2026 from the report endpoint in Reddit's OpenAPI spec (as
republished in the npm package `@corsair-dev/redditads` 0.1.0, 2026-12-10), the docs
mirror at `ads-api-reddit.netlify.app/docs/v3`, the Airbyte connector, and the tap's
July 2026 trial load. `ads-api.reddit.com` itself is not reachable from the build
environment, so the items marked "unverified" need a live check.

- **Version:** v3 is due to return `410 Gone` after Q3 2027; v4 is in preview and due
  to be stable in Q1 2027 (per estuary/connectors issue 5753). Plan the move.
- **Reports:** `POST /ad_accounts/{id}/reports` with `data.breakdowns`, `data.fields`
  (upper case), `data.starts_at` / `data.ends_at` (hour-aligned, `ends_at` not in the
  future) and `data.time_zone_id`. Rows are in `data.metrics`, with one
  `data.metrics_updated_at` per response. Paginated by `pagination.next_url`,
  `page.size` at most 1000.
- **Field list:** every requested field is in the spec's enum. Do not add back
  `CONVERSION_CUSTOM_*` (the spec says selecting one returns 400; use
  `conversion_custom_events` by name) or `POST_ID` (a breakdown). An unknown field
  fails the whole report, and the tap's error message names the rejected fields.
- **History:** 24 months; older `starts_at` is rejected (the tap clamps to 728 days plus
  one of padding).
- **DMA (unverified live):** breakdown `DMA` (alias `METRO`) works with `CAMPAIGN_ID` and
  `DATE`, but not with `KEYWORD`, `COMMUNITY`, `INTEREST` or `LANGUAGE`; at most 3
  breakdowns in all. The row's `dma` is a nullable string, and the spec does not say
  whether it is a name or a code. Null becomes `NONE` because `dma` is in the key.
- **Units:** money metrics in micros, `*_total_value` in hundredths.
- **Late data:** metrics settle within about 6 hours; late conversions are applied in a
  daily refresh, so the lookback defaults to 28 days (Reddit's longest click window).
- **Rate limits:** reporting 60 requests a minute, campaign management reads 400 a
  minute, per app and user. The tap spaces report calls about one second apart and
  honours `Retry-After`.
- **Time zone (reading unverified, handled either way):** the spec describes
  `time_zone_id` as "the time zone for `ends_at` and `starts_at`", i.e. wall-clock
  times, but the time zone guide can be read as UTC instants. The tap pads each window
  by a day on both sides and drops the extra days, so whole days load under both.
  Do not trim the padding without a live check.
- **Conversion source split:** `data.conversion_metrics` with `action_sources`
  (since 2026-03-11, when the manual feed's columns changed too). The spec's response
  has `<field>_app`, `<field>_offline` and `<field>_other`; the plain field is taken to
  be the website count, the manual feed's `web_*` (unverified: compare on a live run).
- **Attribution windows:** not sent; the account's own setting applies.
- **Entities:** no modified-since filter on the list endpoints, so they are full table.

## Conventions

- Three places stay in sync when config changes: `config_jsonschema`, `meltano.yml`
  settings and `.env.example`.
- `additionalProperties: false` on every schema; PKs and the replication key required.
- Never log or print a response body or a config value.
