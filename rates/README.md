# Dashboard Rates

Public, keyless, read-only MCP service with daily exchange rates for buyers' Financial Dashboard copies (Phase 4 step 4c, Dec 7, 2026).
Reached at `https://rates.swatfly.xyz/mcp` through the same Cloudflare tunnel as Digital Assets, from its own container.
Buyers add it in claude.ai Settings > Connectors as a custom connector named exactly **Dashboard Rates**.

## What it serves
- `get_fx_rates(series, since, until, source, quotes)`: the same arguments and answer as the Digital Assets connector's tool.
  Bank of Canada Valet by default (`FXUSDCAD` and the other `FX<CUR>CAD` series), or `source="global"` with `quotes`:
  Frankfurter v2 daily rates against USD for about 200 currencies. If a source can't be reached the stored rates are served
  with `error` and `kept: true`; a global currency with nothing stored gets CoinGecko's latest rate (keyless) in `latest_only`.
- Every answer also carries `dashboard: {latest, date, notes}` from `latest.json`, so a buyer's page can say "Version N is available".
- `get_dashboard_version()`: just `{dashboard}`, for a page that needs no rates.
- Both tools are marked read-only (`readOnlyHint`, Dec 18, 2026), for claude.ai's permission box.

## How it keeps the load down
- Answers come from its own store (`/data/rates.json` in the `rates-data` volume). The upstream source is asked only for what the
  store lacks: earlier days never fetched, or newer days once the last check is over an hour old (`RECHECK_SECONDS`). After a failure
  the source is left alone for 10 minutes (`COOL_SECONDS`). At most two upstream requests run at once. So Frankfurter and the Bank of
  Canada see about one request an hour per currency in use, however many dashboards ask.
- claude.ai calls connectors from Anthropic's servers, so every buyer arrives from the same few addresses. The request limits
  therefore protect the VPS as a whole: 600 requests a minute in total, 120 a minute per address (`TOTAL_PER_MIN`,
  `PER_CLIENT_PER_MIN`), request bodies up to 64 KB, at most 40 currencies and 40,000 rates per answer, nothing before 1999.
- No logs of who asked.

## Isolation
- No `env_file`: none of the secrets in `~/digital-assets/.env` reach it. Its own Docker network (`rates`), which only cloudflared
  also joins, so it can't reach the digital-assets container. Read-only file system, no Linux capabilities, no privilege gain,
  256 MB memory, half a CPU, 64 processes, its own non-root user (uid 10002).

## Files
- `app/server.py`: the MCP server and the request limits
- `app/fx.py`: the store, the Bank of Canada and Frankfurter fetchers, the CoinGecko fallback, the version file
- `app/selftest.py`: live check (`docker compose run --rm rates python selftest.py`)
- `latest.json`: the latest dashboard version, mounted read-only at `/config/latest.json`; edit it on the VPS when a new version is
  published (no restart needed: it is re-read when it changes)
- `tests/test_rates.py`: offline test (`python rates/tests/test_rates.py`; needs `pip install mcp httpx uvicorn`)

## Optional settings (environment in docker-compose.yml)
`RECHECK_SECONDS=3600`, `COOL_SECONDS=600`, `PER_CLIENT_PER_MIN=120`, `TOTAL_PER_MIN=600`, `MAX_BODY_BYTES=65536`, `MAX_POINTS=40000`,
`EARLIEST_DAY=1999-01-01`, `FRANKFURTER_URL`, `BOC_VALET_URL`, `COINGECKO_URL`, `DATA_DIR=/data`, `LATEST_FILE=/config/latest.json`, `PORT=8080`.
