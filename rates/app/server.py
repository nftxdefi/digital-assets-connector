"""Dashboard Rates: a public, keyless, read-only MCP service with daily exchange rates for Financial Dashboard copies.

Served over streamable HTTP at /mcp (no secret: it holds no wallets, keys or personal data). One rates tool,
get_fx_rates, with the same arguments and answer shape as the Digital Assets connector's, plus `dashboard`
(the latest dashboard version) in every answer, and get_dashboard_version for pages that need no rates.

Limits: claude.ai calls connectors from Anthropic's servers, so all buyers arrive from the same few addresses; the
limits below protect the VPS as a whole rather than sorting callers. Rates are answered from the service's own store,
and the upstream sources are asked at most once an hour per currency (see fx.py), whatever the traffic.
"""
from __future__ import annotations

import json
import logging
import os
import time

import uvicorn
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import PlainTextResponse

import fx

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("rates")

PER_CLIENT_PER_MIN = int(fx.env("PER_CLIENT_PER_MIN", "120"))
TOTAL_PER_MIN = int(fx.env("TOTAL_PER_MIN", "600"))
MAX_BODY = int(fx.env("MAX_BODY_BYTES", "65536"))

mcp = FastMCP(
    "Dashboard Rates",
    instructions=(
        "Daily exchange rates for the Financial Dashboard. get_fx_rates returns Bank of Canada daily rates "
        "(USD/CAD by default, the rates the CRA accepts), or with source=\"global\" daily rates against USD for about "
        "200 currencies (Frankfurter: blended central bank rates). Every answer also carries `dashboard`, the latest "
        "Financial Dashboard version. Public and read-only; no account data."
    ),
    host="0.0.0.0",
    port=int(fx.env("PORT", "8080")),
    streamable_http_path="/mcp",
    stateless_http=True,
    json_response=True,
    # Reached only through the Cloudflare tunnel; there is nothing private behind it.
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


# Both tools only read. Without these marks claude.ai's permission box says "Read and change".
READ_RATES = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=True)
READ_VERSION = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)


def _with_version(r: dict) -> dict:
    v = fx.latest()
    if v:
        r["dashboard"] = v
    return r


@mcp.tool(annotations=READ_RATES)
async def get_fx_rates(series: str = "FXUSDCAD", since: str = "2026-01-01", until: str | None = None,
                       source: str = "boc", quotes: list[str] | None = None) -> dict:
    """Daily exchange rates. Bank of Canada by default (the rates the CRA accepts); source="global" for any currency.

    Args:
        series: Bank of Canada Valet series, default "FXUSDCAD" (CAD per 1 USD). Also FXEURCAD, FXGBPCAD and other
            FX<CUR>CAD. Ignored when source is "global".
        since: First day, YYYY-MM-DD.
        until: Last day, YYYY-MM-DD; default the latest published rate.
        source: "boc" (Bank of Canada, one rate per business day) or "global" (Frankfurter: rates blended from
            central banks and official sources, about 200 currencies, weekends included).
        quotes: With source "global": ISO currency codes, e.g. ["EUR", "DKK", "NGN"] (at most 40; USD is left out).
    Returns, for "boc": {series, source, count, first, last, rates: {"YYYY-MM-DD": rate}}.
    For "global": {source, base: "USD", count, first, last, rates: {code: {"YYYY-MM-DD": units per 1 USD}},
    missing: [codes with no rate at all], and if the source couldn't be reached `error` and `kept: true` (stored
    rates) plus `latest_only` for codes given only today's CoinGecko rate}. Both also carry `dashboard`:
    {latest, date, notes}, the latest Financial Dashboard version.
    """
    source = (source or "boc").strip().lower()
    try:
        if source == "global":
            return _with_version(await fx.global_rates(quotes or [], since, until))
        if source != "boc":
            return _with_version({"error": f'source must be "boc" or "global", got {source!r}'})
        return _with_version(await fx.boc_rates(series, since, until))
    except fx.BadInput as e:
        return _with_version({"error": str(e)})
    except Exception as e:  # noqa: BLE001
        log.exception("get_fx_rates failed")
        return _with_version({"error": "Rates failed: " + fx.short_err(e)})


@mcp.tool(annotations=READ_VERSION)
async def get_dashboard_version() -> dict:
    """The latest Financial Dashboard version: {dashboard: {latest, date, notes}} (empty if not published yet)."""
    return _with_version({})


@mcp.custom_route("/healthz", methods=["GET"])
async def healthz(_: Request):
    return PlainTextResponse("ok")


class Limits:
    """ASGI wrapper: body size cap and per-minute request limits (one per client address, one in total)."""

    def __init__(self, app):
        self.app = app
        self.win = 0
        self.total = 0
        self.per: dict[str, int] = {}

    def _client(self, scope) -> str:
        h = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers") or []}
        ip = h.get("cf-connecting-ip") or (h.get("x-forwarded-for") or "").split(",")[0].strip()
        return ip or ((scope.get("client") or ["?"])[0])

    def allow(self, key: str) -> bool:
        w = int(time.time() // 60)
        if w != self.win:
            self.win, self.total, self.per = w, 0, {}
        if self.total >= TOTAL_PER_MIN or self.per.get(key, 0) >= PER_CLIENT_PER_MIN:
            return False
        self.total += 1
        self.per[key] = self.per.get(key, 0) + 1
        return True

    async def _send_err(self, send, status: int, msg: str, retry: bool = False):
        body = json.dumps({"error": msg}).encode()
        headers = [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())]
        if retry:
            headers.append((b"retry-after", b"60"))
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body})

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("path") == "/healthz":
            return await self.app(scope, receive, send)
        if not self.allow(self._client(scope)):
            return await self._send_err(send, 429, "Too many requests; try again in a minute", True)
        for k, v in scope.get("headers") or []:
            if k == b"content-length":
                try:
                    if int(v) > MAX_BODY:
                        return await self._send_err(send, 413, "Request too large")
                except ValueError:
                    return await self._send_err(send, 400, "Bad content-length")
        seen = 0

        async def capped():
            nonlocal seen
            m = await receive()
            if m.get("type") == "http.request":
                seen += len(m.get("body") or b"")
                if seen > MAX_BODY:
                    raise ValueError("request body too large")
            return m

        return await self.app(scope, capped, send)


app = Limits(mcp.streamable_http_app())

if __name__ == "__main__":
    log.info("Dashboard Rates listening on :%s", mcp.settings.port)
    uvicorn.run(app, host="0.0.0.0", port=mcp.settings.port, log_level="warning", proxy_headers=True,
                forwarded_allow_ips="*", lifespan="on")
