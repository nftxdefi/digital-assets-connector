"""Exchange rates for the Dashboard Rates service: Bank of Canada and Frankfurter, served from a store.

Every rate fetched is kept in DATA_DIR (default /data): rates.json holds {"boc": {series: {day: rate}},
"global": {code: {day: rate}}} and, under "meta", how far back each one has been fetched ("from") and when it was last
brought up to date ("checked"). A request is answered from the store; the upstream source is asked only for what the
store doesn't have yet: days before the earliest fetched, or newer days once the last check is over an hour old. So
the load on Frankfurter and the Bank of Canada stays the same however many dashboards ask.

If an upstream source can't be reached, the stored rates are served with `error` and `kept: true`. A global currency
with nothing stored then gets CoinGecko's latest rate (keyless public API) for today only, listed in `latest_only`.
Answer shapes are the same as the Digital Assets connector's get_fx_rates.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx

log = logging.getLogger("rates.fx")


def env(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


DATA = Path(env("DATA_DIR", "/data"))
STORE_FILE = DATA / "rates.json"
LATEST_FILE = Path(env("LATEST_FILE", "/config/latest.json"))
BOC_VALET = env("BOC_VALET_URL", "https://www.bankofcanada.ca/valet/observations").rstrip("/")
FRANKFURTER = env("FRANKFURTER_URL", "https://api.frankfurter.dev").rstrip("/")
COINGECKO = env("COINGECKO_URL", "https://api.coingecko.com/api/v3").rstrip("/")
RECHECK_SECONDS = int(env("RECHECK_SECONDS", "3600"))      # bring a currency up to date at most this often
COOL_SECONDS = int(env("COOL_SECONDS", "600"))             # after an upstream failure, wait this long before retrying
EARLIEST = env("EARLIEST_DAY", "1999-01-01")
MAX_QUOTES = 40
MAX_POINTS = int(env("MAX_POINTS", "40000"))                # days x currencies in one answer
TIMEOUT = httpx.Timeout(20.0, connect=10.0)
HEADERS = {"User-Agent": "dashboard-rates/1.0 (+https://rates.swatfly.xyz)", "Accept": "application/json"}

BOC_SERIES = {"FXUSDCAD", "FXEURCAD", "FXGBPCAD", "FXJPYCAD", "FXCHFCAD", "FXAUDCAD", "FXCNYCAD", "FXHKDCAD",
              "FXMXNCAD", "FXINRCAD"}
DAY = re.compile(r"\d{4}-\d{2}-\d{2}")


class BadInput(ValueError):
    pass


# ---------------------------------------------------------------- helpers
def _f(x: Any) -> float | None:
    if x is None or x == "" or isinstance(x, bool):
        return None
    try:
        v = float(Decimal(str(x)))
    except Exception:  # noqa: BLE001
        return None
    return v if v > 0 and v < 1e12 else None


def today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def add_days(d: str, n: int) -> str:
    return (date.fromisoformat(d) + timedelta(days=n)).isoformat()


def short_err(e: Exception) -> str:
    if isinstance(e, httpx.HTTPStatusError):
        return f"HTTP {e.response.status_code} from {e.request.url.host}"
    if isinstance(e, httpx.HTTPError):
        return f"{type(e).__name__} reaching {getattr(getattr(e, 'request', None), 'url', None) and e.request.url.host}"
    return f"{type(e).__name__}: {e}"[:200]


_client: httpx.AsyncClient | None = None
_upstream = asyncio.Semaphore(2)   # at most two upstream requests at once, whatever the load


def client() -> httpx.AsyncClient:
    global _client
    if _client is None:
        _client = httpx.AsyncClient(timeout=TIMEOUT, headers=HEADERS, follow_redirects=True)
    return _client


async def get_json(url: str, params: dict | None = None, retries: int = 2) -> Any:
    last: Exception | None = None
    for attempt in range(retries + 1):
        try:
            async with _upstream:
                r = await client().get(url, params=params)
            if r.status_code in (429, 502, 503, 504) and attempt < retries:
                await asyncio.sleep(1.5 * (attempt + 1))
                continue
            r.raise_for_status()
            return r.json()
        except (httpx.HTTPError, ValueError) as e:
            last = e
            if isinstance(e, httpx.HTTPStatusError) and e.response.status_code < 500 and e.response.status_code != 429:
                break
            if attempt < retries:
                await asyncio.sleep(1.5 * (attempt + 1))
    assert last is not None
    raise last


# ---------------------------------------------------------------- store
_store: dict | None = None
_lock = asyncio.Lock()          # one upstream refresh at a time; concurrent callers wait and then read the store
_cool: dict[str, float] = {}    # source -> monotonic time before which it isn't asked again after a failure


def load() -> dict:
    global _store
    if _store is None:
        try:
            _store = json.loads(STORE_FILE.read_text())
        except Exception:  # noqa: BLE001
            _store = {}
        for k in ("boc", "global", "meta"):
            _store.setdefault(k, {})
    return _store


def save() -> None:
    s = load()
    try:
        DATA.mkdir(parents=True, exist_ok=True)
        tmp = STORE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(s, separators=(",", ":"), sort_keys=True))
        tmp.replace(STORE_FILE)
    except OSError as e:  # read-only or missing volume: keep working from memory
        log.warning("store not writable (%s): %s", STORE_FILE, e)


def _meta(kind: str, key: str) -> dict:
    return load()["meta"].setdefault(f"{kind}:{key}", {})


def _plan(kind: str, keys: list[str], since: str, until: str | None, now: float) -> list[tuple[str, str, list[str]]]:
    """Upstream windows still needed: [(from, to, keys)], keys grouped when they need the same window."""
    t = today()
    end = min(until or t, t)
    want: dict[tuple[str, str], list[str]] = {}
    for k in keys:
        m = _meta(kind, k)
        got = load()[kind].get(k) or {}
        first_from = m.get("from")
        if not first_from:
            want.setdefault((since, end), []).append(k)
            continue
        if since < first_from:                                      # earlier days never fetched
            want.setdefault((since, add_days(first_from, -1)), []).append(k)
        last = max(got) if got else None
        behind = not last or last < add_days(t, -1)
        if end >= (last or since) and behind and now - (m.get("checked") or 0) >= RECHECK_SECONDS:
            start = add_days(last, 1) if last else first_from
            if start <= t:   # always from the day after the last stored one, so the store never has a gap
                want.setdefault((start, t), []).append(k)
    return [(a, b, sorted(v)) for (a, b), v in sorted(want.items()) if a <= b]


def _slice(kind: str, keys: list[str], since: str, until: str | None) -> dict[str, dict[str, float]]:
    out: dict[str, dict[str, float]] = {}
    for k in keys:
        days = {d: v for d, v in (load()[kind].get(k) or {}).items() if d >= since and (not until or d <= until)}
        if days:
            out[k] = dict(sorted(days.items()))
    return out


# ---------------------------------------------------------------- upstream fetchers
async def _fetch_boc(series: str, a: str, b: str) -> dict[str, float]:
    r = await get_json(f"{BOC_VALET}/{series}/json", {"start_date": a, "end_date": b})
    out: dict[str, float] = {}
    for o in r.get("observations") or []:
        v = _f((o.get(series) or {}).get("v"))
        if o.get("d") and DAY.fullmatch(str(o["d"])) and v:
            out[o["d"]] = v
    return out


async def _fetch_global(codes: list[str], a: str, b: str) -> dict[str, dict[str, float]]:
    rows = await get_json(f"{FRANKFURTER}/v2/rates", {"base": "USD", "quotes": ",".join(codes), "from": a, "to": b})
    if isinstance(rows, dict):  # one-day answers may come as {date, base, rates: {...}}
        rows = [{"date": rows.get("date"), "quote": k, "rate": v} for k, v in (rows.get("rates") or {}).items()]
    out: dict[str, dict[str, float]] = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        c, d, v = str(row.get("quote") or "").upper(), row.get("date"), _f(row.get("rate"))
        if c in codes and d and DAY.fullmatch(str(d)) and v:
            out.setdefault(c, {})[d] = v
    return out


async def _cg_latest_per_usd(codes: list[str]) -> dict[str, float]:
    r = await get_json(f"{COINGECKO}/exchange_rates", retries=1)
    rates = (r or {}).get("rates") or {}
    usd = _f((rates.get("usd") or {}).get("value"))
    out: dict[str, float] = {}
    for c in codes:
        e = rates.get(c.lower()) or {}
        v = _f(e.get("value"))
        if usd and v and e.get("type") == "fiat":
            out[c] = round(v / usd, 8)
    return out


async def _refresh(kind: str, keys: list[str], since: str, until: str | None) -> str | None:
    """Fetch what the store lacks. Returns an error text if the source couldn't be reached (stored rates stay)."""
    src = "boc" if kind == "boc" else "frankfurter"
    if not _plan(kind, keys, since, until, time.time()):
        return None
    async with _lock:
        now = time.time()
        plan = _plan(kind, keys, since, until, now)          # again: another caller may have just done it
        if not plan:
            return None
        if time.monotonic() < _cool.get(src, 0):
            return ("Bank of Canada" if kind == "boc" else "Frankfurter") + " didn't answer a few minutes ago; stored rates served"
        err = None
        changed = False
        for a, b, ks in plan:
            try:
                if kind == "boc":
                    got = {ks[0]: await _fetch_boc(ks[0], a, b)}
                else:
                    got = await _fetch_global(ks, a, b)
            except Exception as e:  # noqa: BLE001
                _cool[src] = time.monotonic() + COOL_SECONDS
                err = ("Bank of Canada" if kind == "boc" else "Frankfurter") + " didn't answer: " + short_err(e)
                log.warning("%s %s %s..%s: %s", src, ",".join(ks), a, b, err)
                break
            for k in ks:
                for d, v in (got.get(k) or {}).items():
                    load()[kind].setdefault(k, {})[d] = v
                m = _meta(kind, k)
                m["from"] = min(m.get("from") or a, a)
                if b >= add_days(today(), -1):
                    m["checked"] = now
                changed = True
        if changed:
            save()
        return err


# ---------------------------------------------------------------- the two answers
def _check_days(since: str, until: str | None) -> None:
    for d in (since, until):
        if d is None:
            continue
        if not DAY.fullmatch(str(d)):
            raise BadInput(f"Dates must be YYYY-MM-DD, got {d!r}")
        try:
            date.fromisoformat(d)
        except ValueError:
            raise BadInput(f"Not a real date: {d!r}") from None
    if since < EARLIEST:
        raise BadInput(f"since must be {EARLIEST} or later")
    if until and until < since:
        raise BadInput("until is before since")


def _days_between(since: str, until: str | None) -> int:
    end = min(until or today(), today())
    return max(1, (date.fromisoformat(end) - date.fromisoformat(min(since, end))).days + 1)


async def boc_rates(series: str, since: str, until: str | None) -> dict:
    series = (series or "FXUSDCAD").strip().upper()
    if series not in BOC_SERIES:
        return {"error": f"Unknown series {series!r}; use one of " + ", ".join(sorted(BOC_SERIES))}
    _check_days(since, until)
    if _days_between(since, until) > MAX_POINTS:
        raise BadInput("That range is too long; ask for a shorter one")
    out: dict[str, Any] = {"series": series, "source": "Bank of Canada Valet " + series, "since": since, "until": until}
    err = await _refresh("boc", [series], since, until)
    rates = _slice("boc", [series], since, until).get(series, {})
    if err:
        out.update(error=err, kept=True)
    days = sorted(rates)
    out.update(count=len(days), first=days[0] if days else None, last=days[-1] if days else None, rates=rates)
    return out


async def global_rates(quotes: list[str], since: str, until: str | None) -> dict:
    codes = sorted({str(q).strip().upper() for q in (quotes or []) if str(q).strip()})
    bad = [c for c in codes if not re.fullmatch(r"[A-Z]{3}", c)]
    if bad:
        return {"error": "Currency codes must be three letters (ISO 4217), got " + ", ".join(bad[:10])}
    codes = [c for c in codes if c != "USD"]
    if not codes:
        return {"error": "Give at least one currency other than USD in quotes"}
    if len(codes) > MAX_QUOTES:
        return {"error": f"At most {MAX_QUOTES} currencies per call"}
    _check_days(since, until)
    if _days_between(since, until) * len(codes) > MAX_POINTS:
        raise BadInput("That range is too long for this many currencies; ask for a shorter one or fewer currencies")
    out: dict[str, Any] = {"source": "Frankfurter (blended central bank rates)", "base": "USD", "since": since,
                           "until": until}
    err = await _refresh("global", codes, since, until)
    rates = _slice("global", codes, since, until)
    stored = load()["global"]
    if err:
        out.update(error=err, kept=True)
        need = [c for c in codes if c not in rates and not stored.get(c)]
        if need:
            try:
                cg = await _cg_latest_per_usd(need)
                for c, v in cg.items():
                    rates[c] = {today(): v}
                if cg:
                    out["latest_only"] = sorted(cg)
            except Exception as e:  # noqa: BLE001
                out["error"] += "; CoinGecko didn't answer: " + short_err(e)
    out["rates"] = rates
    out["missing"] = [c for c in codes if c not in rates and not stored.get(c)]  # never seen at all
    days = sorted({d for r in rates.values() for d in r})
    out.update(count=sum(len(r) for r in rates.values()), first=days[0] if days else None,
               last=days[-1] if days else None)
    return out


# ---------------------------------------------------------------- latest dashboard version
_latest: tuple[float, dict | None] = (-1.0, None)


def latest() -> dict | None:
    """{"latest": int, "date": "YYYY-MM-DD", "notes": str} from LATEST_FILE, re-read when the file changes."""
    global _latest
    try:
        mt = LATEST_FILE.stat().st_mtime
    except OSError:
        return None
    if mt == _latest[0]:
        return _latest[1]
    val = None
    try:
        j = json.loads(LATEST_FILE.read_text())
        v = j.get("latest")
        if isinstance(v, int) and not isinstance(v, bool) and 0 < v < 100000:
            val = {"latest": v}
            if isinstance(j.get("date"), str) and DAY.fullmatch(j["date"]):
                val["date"] = j["date"]
            if isinstance(j.get("notes"), str) and j["notes"].strip():
                val["notes"] = j["notes"].strip()[:300]
    except Exception as e:  # noqa: BLE001
        log.warning("latest version file unreadable: %s", e)
    _latest = (mt, val)
    return val
