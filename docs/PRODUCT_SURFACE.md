# Product Surface

`ccxt-flux-rs` should be consumed first as a local sidecar service, not as an embedded binding.

That gives the project a usable surface for:

- Python apps using `ccxt`
- TypeScript apps using `ccxt`
- Python apps using Bybit's native SDK
- TypeScript apps using Bybit's native SDK

Exchange-specific integration pages:

- [docs/exchanges/BYBIT.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/exchanges/BYBIT.md)

The core idea is stable:

- Rust owns public market-data streaming, hydration, replayability, and recovery
- the host app keeps its existing SDK for REST, auth, and order execution

## First Supported Product Surface

The first product surface is a local sidecar process with a versioned API and a stream registry.

Current scope:

- multiple configured streams per process
- one implemented stream family today: Bybit public order books
- service-level health
- stream discovery
- per-stream point-in-time current book access
- per-stream SSE updates

This is still intentionally narrow. The registry/API shape is meant to scale before the exchange count scales.

## Sidecar Contract

Process startup:

```bash
cargo run -p ccxt-flux-sidecar -- \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50 \
  --stream bybit:linear:ETHUSDT:orderbook:200
```

Routes:

- `GET /health`
- `GET /v1alpha1/streams`
- `GET /v1alpha1/streams/{stream_id}/health`
- `GET /v1alpha1/streams/{stream_id}/current`
- `GET /v1alpha1/streams/{stream_id}/sse`

Compatibility aliases still exist for the primary configured Bybit order book stream:

- `GET /v1/bybit/orderbook/current`
- `GET /v1/bybit/orderbook/sse`

### `GET /health`

Use this to decide whether the service has enough live streams to trust.

Response shape:

```json
{
  "schema_version": "v1alpha1",
  "service": "ccxt-flux-sidecar",
  "total_streams": 2,
  "ready_streams": 1,
  "streams": [
    {
      "ready": true,
      "stream": {
        "id": "bybit-spot-btcusdt-orderbook-50",
        "exchange": "bybit",
        "channel": "orderbook",
        "symbol": "BTCUSDT",
        "depth": 50,
        "category": "spot",
        "market_type": "Spot",
        "testnet": false
      }
    }
  ]
}
```

### `GET /v1alpha1/streams`

Use this to discover stream ids instead of hardcoding them.

### `GET /v1alpha1/streams/{stream_id}/current`

Use this for a point-in-time hydrated order book.

If the sidecar has not reached a live state yet, it returns `503`.

### `GET /v1alpha1/streams/{stream_id}/sse`

Use this for continuous updates.

Event shape:

```json
{
  "schema_version": "v1alpha1",
  "event": "update",
  "recovery_mode": "startup",
  "emitted_at_ms": 1716863719031,
  "stream": {
    "id": "bybit-spot-btcusdt-orderbook-50",
    "exchange": "bybit",
    "channel": "orderbook",
    "symbol": "BTCUSDT",
    "depth": 50,
    "category": "spot",
    "market_type": "Spot",
    "testnet": false
  },
  "decision": "Applied",
  "sync": {
    "status": "Live",
    "window": {
      "last_applied": 1432604333,
      "buffered_from": null,
      "buffered_to": null
    }
  },
  "engine": {
    "phase": "Live",
    "consecutive_failures": 0,
    "successful_reconnects": 1,
    "resync_count": 0,
    "last_error": null
  },
  "book": {
    "exchange": "bybit",
    "symbol": "BTCUSDT",
    "timestamp_ms": 1716863718905,
    "nonce": 230704,
    "sequence": 1432604333,
    "bids": [["65485.47", "47.081829"]],
    "asks": [["65557.7", "16.606555"]]
  }
}
```

## Python Integration

### Python + CCXT

Use `ccxt` for orders and REST.
Use `ccxt-flux-sidecar` for market data.

```python
import asyncio
import httpx
import json
import aiohttp
import ccxt.async_support as ccxt

async def main():
    exchange = ccxt.bybit()

    async with httpx.AsyncClient() as client:
        streams = (await client.get("http://127.0.0.1:9001/v1alpha1/streams")).json()
        stream_id = streams["streams"][0]["id"]

    async with aiohttp.ClientSession() as session:
        async with session.get(f"http://127.0.0.1:9001/v1alpha1/streams/{stream_id}/sse") as resp:
            async for line in resp.content:
                if not line.startswith(b"data: "):
                    continue
                event = json.loads(line[6:])
                book = event["book"]
                # strategy logic here
                # keep ccxt for execution
                # await exchange.create_order(...)

asyncio.run(main())
```

### Python + Bybit Native SDK

Same pattern, except the app keeps Bybit's SDK for trading and private endpoints.

The migration is smaller:

- remove custom public order book websocket code
- consume sidecar updates instead
- leave the existing Bybit order path unchanged

## TypeScript Integration

### TypeScript + CCXT

```ts
import EventSource from "eventsource";
import ccxt from "ccxt";

const exchange = new ccxt.bybit();
const streams = await fetch("http://127.0.0.1:9001/v1alpha1/streams").then((resp) => resp.json());
const streamId = streams.streams[0].id;
const stream = new EventSource(`http://127.0.0.1:9001/v1alpha1/streams/${streamId}/sse`);

stream.addEventListener("update", async (msg: MessageEvent) => {
  const event = JSON.parse(msg.data);
  const book = event.book;
  // strategy logic here
  // keep ccxt for execution
});
```

### TypeScript + Bybit Native SDK

Keep the native SDK for orders/private APIs.
Replace public market-data streaming with the sidecar.

## Why Sidecar First

This is the right first surface because it:

- works across Python and TypeScript immediately
- avoids FFI packaging and runtime coupling first
- keeps the Rust engine isolated and testable
- lets app teams adopt only the market-data layer

## Later Product Surfaces

Current client scaffolds now exist in:

- [clients/python](/Users/rishirandhawa/projects/ccxt-flux-rs/clients/python)
- [clients/typescript](/Users/rishirandhawa/projects/ccxt-flux-rs/clients/typescript)

After the sidecar contract is stable, add:

1. stronger typed models and packaging around the current Python client scaffold
2. stronger typed models and packaging around the current TypeScript client scaffold
3. only then embedded bindings:
   - PyO3 for Python
   - `napi-rs` for Node.js

The sidecar contract should stay valid even after bindings exist.
