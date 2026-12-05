"""Offline test of the Dec 5, 2026 global rates (python tests/test_global_fx.py). No network.
get_fx_rates(source="global", quotes=[...]) reads Frankfurter v2 against USD, stores every answer, serves stored rates
when Frankfurter is down, falls back to CoinGecko's latest rate for a currency with nothing stored; Bank of Canada
calls are unchanged."""
import asyncio
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
os.environ["DATA_DIR"] = tempfile.mkdtemp()
os.environ["MCP_PATH_TOKEN"] = "x" * 30

import history as H  # noqa: E402
import sources as S  # noqa: E402

state = {"fr": "ok", "cg": "ok", "fr_calls": 0, "params": None}
ROWS = [{"date": "2026-11-27", "base": "USD", "quote": "CAD", "rate": 1.4238},
        {"date": "2026-11-27", "base": "USD", "quote": "DKK", "rate": 6.8179},
        {"date": "2026-11-27", "base": "USD", "quote": "EUR", "rate": 0.9118},
        {"date": "2026-11-28", "base": "USD", "quote": "DKK", "rate": 6.8190},
        {"date": "2026-11-28", "base": "USD", "quote": "EUR", "rate": 0.9120},
        {"date": "2026-11-28", "base": "USD", "quote": "XYZ", "rate": 5},      # not asked: ignored
        {"date": "bad", "base": "USD", "quote": "EUR", "rate": 1},            # bad date: ignored
        {"date": "2026-11-29", "base": "USD", "quote": "EUR", "rate": 0}]     # zero: ignored


async def fake_get_json(url, params=None, headers=None, retries=4):
    if "frankfurter" in url:
        state["fr_calls"] += 1
        state["params"] = dict(params or {})
        if state["fr"] == "down":
            raise S.httpx.ConnectError("no route")
        q = set(params["quotes"].split(","))
        return [r for r in ROWS if r["quote"] in q or r["quote"] == "XYZ" or r["date"] == "bad"]
    if url.endswith("/exchange_rates"):
        if state["cg"] == "down":
            raise S.httpx.ConnectError("cg down")
        return {"rates": {"usd": {"value": 100000, "type": "fiat"}, "ngn": {"value": 155000000, "type": "fiat"},
                          "eth": {"value": 30, "type": "crypto"}}}
    if "bankofcanada" in url:
        return {"observations": [{"d": "2026-11-02", "FXUSDCAD": {"v": "1.3944"}}]}
    raise AssertionError("unexpected url " + url)


S.get_json = fake_get_json


def reset():
    S._cache.clear()
    state.update(fr="ok", cg="ok", fr_calls=0, params=None)


async def main():
    import server
    call = server.get_fx_rates
    # 1. normal answer: units per USD, USD dropped, lower case accepted, junk rows ignored
    reset()
    r = await call(source="global", quotes=["eur", "DKK", "USD"], since="2026-11-27", until="2026-11-29")
    assert "error" not in r, r
    assert state["params"] == {"base": "USD", "quotes": "DKK,EUR", "from": "2026-11-27", "to": "2026-11-29"}, state
    assert r["rates"] == {"DKK": {"2026-11-27": 6.8179, "2026-11-28": 6.819},
                          "EUR": {"2026-11-27": 0.9118, "2026-11-28": 0.912}}, r
    assert r["base"] == "USD" and r["count"] == 4 and r["first"] == "2026-11-27" and r["last"] == "2026-11-28", r
    assert r["missing"] == [] and "kept" not in r, r
    # 2. cached for an hour
    await call(source="global", quotes=["EUR", "DKK"], since="2026-11-27", until="2026-11-29")
    assert state["fr_calls"] == 1, state
    # 3. stored on disk
    stored = json.loads(H.GLOBAL_FX_FILE.read_text())
    assert stored["EUR"] == {"2026-11-27": 0.9118, "2026-11-28": 0.912} and "XYZ" not in stored, stored
    # 4. Frankfurter down: stored rates kept; NGN (never stored) gets CoinGecko's latest only
    reset(); state["fr"] = "down"
    r = await call(source="global", quotes=["EUR", "NGN"], since="2026-11-28")
    assert r["kept"] and r["error"].startswith("Frankfurter didn't answer"), r
    assert r["rates"]["EUR"] == {"2026-11-28": 0.912}, r
    assert list(r["rates"]["NGN"].values()) == [1550.0] and r["latest_only"] == ["NGN"], r
    assert r["missing"] == [], r
    # 5. both down: NGN missing, EUR still kept
    reset(); state["fr"] = "down"; state["cg"] = "down"
    r = await call(source="global", quotes=["EUR", "NGN"], since="2026-11-28")
    assert r["missing"] == ["NGN"] and r["rates"]["EUR"] and "CoinGecko didn't answer" in r["error"], r
    # 6. a window with no new days is not "missing" once the currency has been seen
    reset(); r = await call(source="global", quotes=["EUR"], since="2026-12-01")
    assert r["rates"] == {} and r["missing"] == [] and r["count"] == 0, r
    # 7. bad input
    reset()
    assert "error" in await call(source="global", quotes=["EURO"])
    assert "error" in await call(source="global", quotes=["USD"])
    assert "error" in await call(source="global", quotes=[])
    assert "error" in await call(source="global", quotes=[f"A{chr(65 + i // 26)}{chr(65 + i % 26)}" for i in range(41)])
    assert "error" in await call(source="ecb", quotes=["EUR"])
    assert "error" in await call(source="global", quotes=["EUR"], since="2026/11/01")
    assert state["fr_calls"] == 0, state
    # 8. Bank of Canada unchanged (default and explicit)
    for r in (await call(since="2026-11-02"), await call(series="FXUSDCAD", since="2026-11-02", source="boc")):
        assert r["rates"] == {"2026-11-02": 1.3944} and r["series"] == "FXUSDCAD", r
    # 9. tool schema lists the new arguments
    tools = {t.name: t for t in await server.mcp.list_tools()}
    props = tools["get_fx_rates"].inputSchema["properties"]
    assert {"series", "since", "until", "source", "quotes"} <= set(props), props
    print("GLOBAL FX CHECKS PASSED")


asyncio.run(main())
