"""Live check of the rates service (needs network): docker compose run --rm rates python selftest.py"""
import asyncio
import fx


async def main():
    since = fx.add_days(fx.today(), -7)
    r = await fx.boc_rates("FXUSDCAD", since, None)
    print("BOC FXUSDCAD", r.get("first"), "to", r.get("last"), r.get("count"), "rates, last", (r.get("rates") or {}).get(r.get("last")),
          "error:", r.get("error", "none"))
    g = await fx.global_rates(["EUR", "GBP", "DKK", "NGN"], since, None)
    last = g.get("last")
    print("GLOBAL", g.get("count"), "rates,", last, {c: v.get(last) for c, v in (g.get("rates") or {}).items()},
          "missing:", g.get("missing"), "error:", g.get("error", "none"))
    print("DASHBOARD", fx.latest())
    print("STORE", fx.STORE_FILE, "global codes:", len(fx.load()["global"]), "boc series:", len(fx.load()["boc"]))

asyncio.run(main())
