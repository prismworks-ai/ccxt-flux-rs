import asyncio

from ccxt_flux_sidecar import SidecarClient


async def main() -> None:
    client = SidecarClient("http://127.0.0.1:9001")
    streams = await client.list_streams()
    orderbook_stream = next(
        stream.id for stream in streams.streams if stream.channel == "orderbook"
    )
    trade_stream = next(stream.id for stream in streams.streams if stream.channel == "trade")
    ticker_stream = next(stream.id for stream in streams.streams if stream.channel == "ticker")
    kline_stream = next(stream.id for stream in streams.streams if stream.channel == "kline")
    liquidation_stream = next(
        stream.id for stream in streams.streams if stream.channel == "allLiquidation"
    )

    print(await client.stream_health(orderbook_stream))
    print(await client.stream_health(trade_stream))
    print(await client.stream_health(ticker_stream))
    print(await client.stream_health(kline_stream))
    print(await client.stream_health(liquidation_stream))

    async def watch_orderbook() -> None:
        async for event in client.stream_orderbooks(orderbook_stream):
            top_bid = event.book.bids[0] if event.book.bids else None
            top_ask = event.book.asks[0] if event.book.asks else None
            print(
                "orderbook",
                event.event,
                event.book.symbol,
                event.book.sequence,
                top_bid.price if top_bid else None,
                top_ask.price if top_ask else None,
            )

    async def watch_trade() -> None:
        async for event in client.stream_trades(trade_stream):
            print(
                "trade",
                event.event,
                event.trade.symbol,
                event.trade.side,
                event.trade.price,
                event.trade.amount,
            )

    async def watch_ticker() -> None:
        async for event in client.stream_tickers(ticker_stream):
            print(
                "ticker",
                event.event,
                event.ticker.symbol,
                event.ticker.bid,
                event.ticker.ask,
                event.ticker.last,
            )

    async def watch_kline() -> None:
        async for event in client.stream_klines(kline_stream):
            print(
                "kline",
                event.event,
                event.kline.symbol,
                event.kline.interval,
                event.kline.open,
                event.kline.close,
            )

    async def watch_liquidation() -> None:
        async for event in client.stream_liquidations(liquidation_stream):
            print(
                "allLiquidation",
                event.event,
                event.liquidation.symbol,
                event.liquidation.side,
                event.liquidation.size,
                event.liquidation.bankruptcy_price,
            )

    await asyncio.gather(
        watch_orderbook(),
        watch_trade(),
        watch_ticker(),
        watch_kline(),
        watch_liquidation(),
    )


if __name__ == "__main__":
    asyncio.run(main())
