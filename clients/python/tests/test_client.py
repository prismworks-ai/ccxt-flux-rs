import asyncio
import json
import unittest
from decimal import Decimal
from pathlib import Path

from aiohttp import web
from ccxt_flux_sidecar import SidecarClient


TICKER = json.loads(
    (Path(__file__).parent / "fixtures/ticker-envelope.json").read_text()
)


class ClientTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        async def current(_request):
            return web.json_response(TICKER)

        async def events(request):
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            for event, payload in (
                ("heartbeat", {"event": "heartbeat"}),
                ("warning", {"event": "warning", "skipped": 2}),
                ("ticker", TICKER),
            ):
                await response.write(f"event: {event}\ndata: {json.dumps(payload)}\n\n".encode())
            await response.write_eof()
            return response

        app = web.Application()
        app.router.add_get("/v1alpha1/streams/{stream}/current", current)
        app.router.add_get("/v1alpha1/streams/{stream}/sse", events)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.addAsyncCleanup(self.runner.cleanup)
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.client = SidecarClient(f"http://127.0.0.1:{self.runner.addresses[0][1]}")

    async def test_http_and_sse_preserve_decimals_and_skip_transport_events(self):
        current = await self.client.current_stream(TICKER["stream"]["id"])
        self.assertEqual(current.ticker.bid, Decimal("100.1"))
        self.assertIsNone(current.ticker.ask)
        async with asyncio.timeout(5):
            events = [event async for event in self.client.stream_tickers(TICKER["stream"]["id"])]
        self.assertEqual(events, [current])
