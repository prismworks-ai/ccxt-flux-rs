# Python Client

Thin Python client for the versioned `ccxt-flux-sidecar` HTTP/SSE surface.

Requires Python 3.11 or later. `uv sync --locked` installs the development environment from `uv.lock`. From the repository root, run `uv run --project clients/python --locked python -m unittest discover -s clients/python/tests -v` to verify HTTP/SSE behavior.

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
  --stream bybit:spot:BTCUSDT:orderbook:50 \
  --stream bybit:spot:BTCUSDT:trade \
  --stream bybit:spot:BTCUSDT:ticker \
  --stream bybit:spot:BTCUSDT:kline:5 \
  --stream bybit:linear:BTCUSDT:allLiquidation
```

Category matters:

- Stream specs are `category + symbol`.
- `bybit:spot:BTCUSDT:...` and `bybit:linear:BTCUSDT:...` are different markets.

Current assumptions:

- sidecar schema version: `v1alpha1`
- local sidecar base URL: `http://127.0.0.1:9001`
- stream ids come from `GET /v1alpha1/streams`
- the checked-in package-oriented example is [examples/python/bybit_sidecar_client.py](/Users/rishirandhawa/projects/ccxt-flux-rs/examples/python/bybit_sidecar_client.py)
- the client ignores transport-only `heartbeat` events for you

Multi-stream example:

```python
import asyncio
from ccxt_flux_sidecar import SidecarClient

async def main():
    client = SidecarClient("http://127.0.0.1:9001")
    streams = await client.list_streams()
    orderbook_stream = next(
        stream.id for stream in streams.streams if stream.channel == "orderbook"
    )
    trade_stream = next(
        stream.id for stream in streams.streams if stream.channel == "trade"
    )
    ticker_stream = next(
        stream.id for stream in streams.streams if stream.channel == "ticker"
    )
    kline_stream = next(
        stream.id for stream in streams.streams if stream.channel == "kline"
    )
    liquidation_stream = next(
        stream.id for stream in streams.streams if stream.channel == "allLiquidation"
    )
    print(await client.stream_health(orderbook_stream))
    print(await client.stream_health(trade_stream))
    print(await client.stream_health(ticker_stream))
    print(await client.stream_health(kline_stream))
    print(await client.stream_health(liquidation_stream))

    async for event in client.stream_orderbooks(orderbook_stream):
        print("book", event.book.symbol, event.book.sequence)
        break

    async for event in client.stream_trades(trade_stream):
        print("trade", event.trade.symbol, event.trade.price, event.trade.amount)
        break

    async for event in client.stream_tickers(ticker_stream):
        print("ticker", event.ticker.symbol, event.ticker.bid, event.ticker.ask)
        break

    async for event in client.stream_klines(kline_stream):
        print("kline", event.kline.symbol, event.kline.interval, event.kline.close)
        break

    async for event in client.stream_liquidations(liquidation_stream):
        print(
            "allLiquidation",
            event.liquidation.symbol,
            event.liquidation.side,
            event.liquidation.size,
        )
        break

asyncio.run(main())
```
