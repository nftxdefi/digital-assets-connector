"""Offline test of the Dashboard Rates service (python rates/tests/test_rates.py). No network.
Checks the store (asks upstream only for what it lacks, at most once an hour), the answer shapes (same as the Digital
Assets connector's get_fx_rates, plus `dashboard`), sources down, bad input, the version file, the request limits, and
a real MCP round trip over HTTP."""
import asyncio
import json
import os
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "app"))
TMP = tempfile.mkdtemp()
os.environ["DATA_DIR"] = TMP
os.environ["LATEST_FILE"] = os.path.join(TMP, "latest.json")
os.environ["PER_CLIENT_PER_MIN"] = "5"
os.environ["TOTAL_PER_MIN"] = "8"

import httpx  # noqa: E402

import fx  # noqa: E402

TODAY = "2026-12-07"
fx.today = lambda: TODAY
state = {"fr": "ok", "boc": "ok", "cg": "ok", "calls": [], "delay": 0}


def day_range(a, b):
    out, d = [], a
    while d <= b:
        out.append(d)
        d = fx.add_days(d, 1)
    return out


RATE = {"EUR": 0.92, "DKK": 6.86, "GBP": 0.77, "SEK": 10.4}


async def fake_get_json(url, params=None, retries=2):
    if state["delay"]:
        await asyncio.sleep(state["delay"])
    if "frankfurter" in url:
        state["calls"].append(("fr", params["quotes"], params["from"], params["to"]))
        if state["fr"] == "down":
            raise httpx.ConnectError("no route", request=httpx.Request("GET", url))
        rows = []
        for d in day_range(params["from"], params["to"]):
            for q in params["quotes"].split(","):
                if q in RATE:
                    rows.append({"date": d, "base": "USD", "quote": q, "rate": round(RATE[q] + int(d[-2:]) / 10000, 6)})
        rows.append({"date": "bad", "base": "USD", "quote": "EUR", "rate": 1})       # ignored
        rows.append({"date": params["from"], "base": "USD", "quote": "XYZ", "rate": 5})  # not asked: ignored
        return rows
    if "bankofcanada" in url:
        series = url.split("/")[-2]
        state["calls"].append(("boc", series, params["start_date"], params["end_date"]))
        if state["boc"] == "down":
            raise httpx.ConnectError("no route", request=httpx.Request("GET", url))
        obs = [{"d": d, series: {"v": f"{1.40 + int(d[-2:]) / 10000:.4f}"}} for d in day_range(params["start_date"], params["end_date"])
               if fx.date.fromisoformat(d).weekday() < 5 and d < TODAY]   # business days, today not published yet
        return {"observations": obs}
    if url.endswith("/exchange_rates"):
        state["calls"].append(("cg",))
        if state["cg"] == "down":
            raise httpx.ConnectError("cg down", request=httpx.Request("GET", url))
        return {"rates": {"usd": {"value": 100000, "type": "fiat"}, "ngn": {"value": 155000000, "type": "fiat"},
                          "eth": {"value": 30, "type": "crypto"}}}
    raise AssertionError("unexpected url " + url)


fx.get_json = fake_get_json


def calls(kind=None):
    return [c for c in state["calls"] if kind is None or c[0] == kind]


def reset_calls():
    state["calls"].clear()


async def main():
    import server
    call = server.get_fx_rates

    # 1. first global call: one upstream request for the whole window, units per USD, shape as Digital Assets
    r = await call(source="global", quotes=["eur", "DKK", "USD"], since="2026-12-01", until=None)
    assert "error" not in r, r
    assert calls() == [("fr", "DKK,EUR", "2026-12-01", TODAY)], calls()
    assert set(r) >= {"source", "base", "since", "until", "count", "first", "last", "rates", "missing"}, r
    assert r["base"] == "USD" and r["first"] == "2026-12-01" and r["last"] == TODAY and r["count"] == 14, r
    assert r["rates"]["EUR"]["2026-12-03"] == 0.9203 and r["missing"] == [] and "kept" not in r, r
    assert "dashboard" not in r, r                         # no version file yet
    # 2. same call again, and a later window: served from the store, no upstream request
    reset_calls()
    await call(source="global", quotes=["EUR", "DKK"], since="2026-12-01")
    r = await call(source="global", quotes=["EUR"], since="2026-12-05", until="2026-12-06")
    assert calls() == [] and r["rates"] == {"EUR": {"2026-12-05": 0.9205, "2026-12-06": 0.9206}}, (calls(), r)
    # 3. an earlier since: only the missing earlier days are asked for
    r = await call(source="global", quotes=["EUR", "DKK"], since="2026-11-25")
    assert calls() == [("fr", "DKK,EUR", "2026-11-25", "2026-11-30")], calls()
    assert r["first"] == "2026-11-25" and r["count"] == 26, r
    # 4. a new currency next to known ones: only it is fetched, for the whole window
    reset_calls()
    r = await call(source="global", quotes=["EUR", "GBP"], since="2026-12-01")
    assert calls() == [("fr", "GBP", "2026-12-01", TODAY)], calls()
    # 5. stored on disk and read back after a restart
    fx._store = None
    stored = json.loads(fx.STORE_FILE.read_text())
    assert stored["global"]["EUR"]["2026-11-25"] == 0.9225 and "XYZ" not in stored["global"], stored["global"].keys()
    assert fx.load()["global"]["DKK"]["2026-12-07"] == 6.8607
    # 6. next day, after the hour: brought up to date from the day after the last stored one
    reset_calls()
    fx.today = lambda: "2026-12-09"
    for k in list(fx.load()["meta"]):
        fx.load()["meta"][k]["checked"] -= 3601
    r = await call(source="global", quotes=["EUR", "DKK", "GBP"], since="2026-12-08")
    assert calls() == [("fr", "DKK,EUR,GBP", "2026-12-08", "2026-12-09")], calls()
    assert r["first"] == "2026-12-08" and r["last"] == "2026-12-09", r
    # within the hour, even though still "behind" tomorrow: no new request
    reset_calls()
    await call(source="global", quotes=["EUR"], since="2026-12-01")
    assert calls() == [], calls()
    fx.today = lambda: TODAY
    # 7. Frankfurter down: stored rates kept; NGN (never stored) gets CoinGecko's latest only; then a cool-down
    reset_calls()
    state["fr"] = "down"
    r = await call(source="global", quotes=["EUR", "NGN"], since="2026-12-01")
    assert r["kept"] and r["error"].startswith("Frankfurter didn't answer"), r
    assert r["rates"]["EUR"]["2026-12-01"] == 0.9201, r
    assert r["rates"]["NGN"] == {TODAY: 1550.0} and r["latest_only"] == ["NGN"] and r["missing"] == [], r
    n = len(calls("fr"))
    assert n == 1, calls()
    r = await call(source="global", quotes=["NGN"], since="2026-12-01")
    assert len(calls("fr")) == 1 and "a few minutes ago" in r["error"], (calls(), r)  # cooling down: not asked again
    # 8. both down: NGN missing, EUR still kept
    state["cg"] = "down"
    r = await call(source="global", quotes=["EUR", "NGN"], since="2026-12-01")
    assert r["missing"] == ["NGN"] and "CoinGecko didn't answer" in r["error"] and r["rates"]["EUR"], r
    state.update(fr="ok", cg="ok")
    fx._cool.clear()
    # 9. a currency Frankfurter doesn't know: missing, and asked again only after the hour
    reset_calls()
    r = await call(source="global", quotes=["XXQ"], since="2026-12-01")
    assert r["missing"] == ["XXQ"] and r["rates"] == {} and len(calls()) == 1, (r, calls())
    await call(source="global", quotes=["XXQ"], since="2026-12-01")
    assert len(calls()) == 1, calls()

    # 10. Bank of Canada: same shape as before, business days, stored; up to date on Dec 7 means Dec 4 (Friday)
    reset_calls()
    r = await call(series="FXUSDCAD", since="2026-12-01")
    assert calls() == [("boc", "FXUSDCAD", "2026-12-01", TODAY)], calls()
    assert set(r) >= {"series", "source", "since", "until", "count", "first", "last", "rates"}, r
    assert r["series"] == "FXUSDCAD" and r["source"] == "Bank of Canada Valet FXUSDCAD", r
    assert r["rates"] == {"2026-12-01": 1.4001, "2026-12-02": 1.4002, "2026-12-03": 1.4003, "2026-12-04": 1.4004}, r
    reset_calls()
    await call(series="FXUSDCAD", since="2026-12-02")
    await call(since="2026-12-01")                            # default series
    assert calls() == [], calls()
    r = await call(series="fxeurcad", since="2026-12-03", until="2026-12-04")
    assert calls() == [("boc", "FXEURCAD", "2026-12-03", "2026-12-04")] and r["count"] == 2, (calls(), r)
    # BoC down after the hour: stored rates kept
    reset_calls()
    state["boc"] = "down"
    for k in list(fx.load()["meta"]):
        fx.load()["meta"][k]["checked"] = 0
    r = await call(series="FXUSDCAD", since="2026-12-01")
    assert r["kept"] and r["error"].startswith("Bank of Canada didn't answer") and r["count"] == 4, r
    state["boc"] = "ok"
    fx._cool.clear()

    # 11. bad input: error answers, nothing asked upstream
    reset_calls()
    for kw, bit in [({"source": "global", "quotes": ["EURO"]}, "three letters"),
                    ({"source": "global", "quotes": ["USD"]}, "other than USD"),
                    ({"source": "global", "quotes": [f"A{chr(65 + i // 26)}{chr(65 + i % 26)}" for i in range(41)]}, "At most 40"),
                    ({"source": "global", "quotes": ["EUR"], "since": "2026-13-01"}, "Not a real date"),
                    ({"source": "global", "quotes": ["EUR"], "since": "12/01/2026"}, "YYYY-MM-DD"),
                    ({"source": "global", "quotes": ["EUR"], "since": "1990-01-01"}, "1999-01-01 or later"),
                    ({"source": "global", "quotes": ["EUR"], "since": "2026-12-05", "until": "2026-12-01"}, "before since"),
                    ({"source": "global", "quotes": [f"Q{chr(65 + i // 26)}{chr(65 + i % 26)}" for i in range(40)], "since": "2020-01-01"}, "too long"),
                    ({"series": "FXXYZCAD"}, "Unknown series"),
                    ({"source": "ecb"}, "source must be")]:
        r = await call(**kw)
        assert bit in (r.get("error") or ""), (kw, r)
    assert calls() == [], calls()

    # 12. many callers at once for something new: one upstream request
    reset_calls()
    state["delay"] = 0.05
    rs = await asyncio.gather(*[call(source="global", quotes=["SEK"], since="2026-12-01") for _ in range(20)])
    state["delay"] = 0
    assert len(calls()) == 1 and all(x["count"] == 7 for x in rs), (calls(), rs[0])

    # 13. the version file: absent, valid, changed, malformed
    lf = fx.LATEST_FILE
    lf.write_text(json.dumps({"latest": 85, "date": "2026-12-08", "notes": "  Rates service.  ", "x": 1}))
    r = await call(series="FXUSDCAD", since="2026-12-01")
    assert r["dashboard"] == {"latest": 85, "date": "2026-12-08", "notes": "Rates service."}, r
    assert (await server.get_dashboard_version()) == {"dashboard": r["dashboard"]}
    r = await call(source="nope")
    assert r["dashboard"]["latest"] == 85 and r["error"], r         # errors carry it too
    time.sleep(0.01)
    lf.write_text(json.dumps({"latest": 86, "date": "8 Dec"}))
    os.utime(lf, (time.time() + 5, time.time() + 5))
    assert fx.latest() == {"latest": 86}, fx.latest()
    lf.write_text("{not json")
    os.utime(lf, (time.time() + 10, time.time() + 10))
    assert fx.latest() is None and (await server.get_dashboard_version()) == {}
    lf.write_text(json.dumps({"latest": True}))
    os.utime(lf, (time.time() + 15, time.time() + 15))
    assert fx.latest() is None
    lf.write_text(json.dumps({"latest": 85, "date": "2026-12-08"}))
    os.utime(lf, (time.time() + 20, time.time() + 20))

    # 14. the request limits (5 per client and 8 in total a minute in this test), body cap, health check exempt
    async def inner(scope, receive, send):
        while True:
            m = await receive()
            if not m.get("more_body"):
                break
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})
    lim = server.Limits(inner)
    tr = httpx.ASGITransport(app=lim)
    async with httpx.AsyncClient(transport=tr, base_url="http://t") as c:
        st = [(await c.post("/mcp", headers={"cf-connecting-ip": "1.1.1.1"}, content=b"{}")).status_code for _ in range(6)]
        assert st == [200] * 5 + [429], st
        st = [(await c.post("/mcp", headers={"cf-connecting-ip": "2.2.2.2"}, content=b"{}")).status_code for _ in range(4)]
        assert st == [200, 200, 200, 429], st                          # 8 in total
        assert (await c.get("/healthz")).status_code == 200
        lim.win = 0
        big = await c.post("/mcp", content=b"x" * 70000)
        assert big.status_code == 413 and big.json()["error"] == "Request too large", big.text
        h = (await c.post("/mcp", headers={"cf-connecting-ip": "3.3.3.3"}, content=b"{}"))
        assert h.status_code == 200

    print("unit checks passed")


def e2e():
    """A real MCP round trip over HTTP: list tools, call get_fx_rates (served from the store) and get_dashboard_version."""
    import uvicorn
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client
    import server

    server.PER_CLIENT_PER_MIN = 1000
    server.TOTAL_PER_MIN = 1000
    cfg = uvicorn.Config(server.app, host="127.0.0.1", port=18765, log_level="warning", lifespan="on")
    srv = uvicorn.Server(cfg)
    th = threading.Thread(target=srv.run, daemon=True)
    th.start()
    for _ in range(100):
        if srv.started:
            break
        time.sleep(0.05)

    async def go():
        async with streamablehttp_client("http://127.0.0.1:18765/mcp") as (rd, wr, _):
            async with ClientSession(rd, wr) as s:
                info = await s.initialize()
                assert info.serverInfo.name == "Dashboard Rates", info
                listed = (await s.list_tools()).tools
                tools = sorted(t.name for t in listed)
                assert tools == ["get_dashboard_version", "get_fx_rates"], tools
                for t in listed:     # marked read-only, so claude.ai's permission box doesn't say "Read and change"
                    assert t.annotations and t.annotations.readOnlyHint is True, t
                    assert t.annotations.destructiveHint is False, t
                res = await s.call_tool("get_fx_rates", {"source": "global", "quotes": ["EUR"], "since": "2026-12-01"})
                j = json.loads(res.content[0].text)
                assert j["rates"]["EUR"]["2026-12-01"] == 0.9201 and j["dashboard"]["latest"] == 85, j
                res = await s.call_tool("get_fx_rates", {"since": "2026-12-01"})
                j = json.loads(res.content[0].text)
                assert j["series"] == "FXUSDCAD" and j["count"] == 4, j
                res = await s.call_tool("get_dashboard_version", {})
                assert json.loads(res.content[0].text) == {"dashboard": {"latest": 85, "date": "2026-12-08"}}
        r = httpx.get("http://127.0.0.1:18765/healthz")
        assert r.text == "ok"
        r = httpx.get("http://127.0.0.1:18765/assets")
        assert r.status_code == 404

    asyncio.run(go())
    srv.should_exit = True
    th.join(5)
    print("MCP round trip passed")


asyncio.run(main())
e2e()
print("all rates tests passed")
