# Python Client

Thin Python client for the versioned `ccxt-flux-sidecar` HTTP/SSE surface.

For the full Bybit integration flow, see [docs/exchanges/BYBIT.md](/Users/rishirandhawa/projects/ccxt-flux-rs/docs/exchanges/BYBIT.md).

Published on PyPI:

```bash
pip install ccxt-flux-sidecar==0.1.0a3
```

Run the published sidecar binary locally:

```bash
cargo install ccxt-flux-sidecar --version 0.1.0-alpha.3
ccxt-flux-sidecar \
  --listen 127.0.0.1:9001 \
  --stream bybit:spot:BTCUSDT:orderbook:50
```

Current assumptions:

- sidecar schema version: `v1alpha1`
- local sidecar base URL: `http://127.0.0.1:9001`
- stream ids come from `GET /v1alpha1/streams`
- the checked-in package-oriented example is [examples/python/bybit_sidecar_client.py](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/python/bybit_sidecar_client.py)

Example:

```python
import asyncio
from ccxt_flux_sidecar import SidecarClient

async def main():
    client = SidecarClient("http://127.0.0.1:9001")
    streams = await client.list_streams()
    stream_id = streams.streams[0].id
    health = await client.stream_health(stream_id)
    print(health)

    async for event in client.stream_orderbooks(stream_id):
        print(event.book.symbol, event.book.sequence)

asyncio.run(main())
```
