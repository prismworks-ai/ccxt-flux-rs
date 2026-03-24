import asyncio

from ccxt_flux_sidecar import SidecarClient


async def main() -> None:
    client = SidecarClient("http://127.0.0.1:9001")
    stream_id = (await client.list_streams()).streams[0].id

    print(await client.stream_health(stream_id))

    async for event in client.stream_orderbooks(stream_id):
        top_bid = event.book.bids[0] if event.book.bids else None
        top_ask = event.book.asks[0] if event.book.asks else None
        print(
            event.event,
            event.book.symbol,
            event.book.sequence,
            top_bid.price if top_bid else None,
            top_ask.price if top_ask else None,
        )


if __name__ == "__main__":
    asyncio.run(main())
