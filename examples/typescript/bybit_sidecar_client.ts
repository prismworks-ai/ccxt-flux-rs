import { SidecarClient } from "@ccxt-flux/sidecar-client";

const client = new SidecarClient("http://127.0.0.1:9001");
const streams = (await client.listStreams()).streams;
const orderbookStream = streams.find((stream) => stream.channel === "orderbook");
const tradeStream = streams.find((stream) => stream.channel === "trade");
const tickerStream = streams.find((stream) => stream.channel === "ticker");
const klineStream = streams.find((stream) => stream.channel === "kline");
const liquidationStream = streams.find(
  (stream) => stream.channel === "allLiquidation",
);

if (!orderbookStream || !tradeStream || !tickerStream || !klineStream || !liquidationStream) {
  throw new Error("expected orderbook, trade, ticker, kline, and allLiquidation streams");
}

console.log(await client.streamHealth(orderbookStream.id));
console.log(await client.streamHealth(tradeStream.id));
console.log(await client.streamHealth(tickerStream.id));
console.log(await client.streamHealth(klineStream.id));
console.log(await client.streamHealth(liquidationStream.id));

const orderbookSse = client.streamOrderbooks(orderbookStream.id, (event) => {
  if (event.event === "warning") {
    console.warn(event.message);
    return;
  }

  const topBid = event.book.bids[0];
  const topAsk = event.book.asks[0];
  console.log(
    event.event,
    event.book.symbol,
    event.book.sequence,
    topBid?.price,
    topAsk?.price,
  );
});

const tradeSse = client.streamTrades(tradeStream.id, (event) => {
  if (event.event === "warning") {
    console.warn(event.message);
    return;
  }

  console.log(
    "trade",
    event.event,
    event.trade.symbol,
    event.trade.side,
    event.trade.price,
    event.trade.amount,
  );
});

const tickerSse = client.streamTickers(tickerStream.id, (event) => {
  if (event.event === "warning") {
    console.warn(event.message);
    return;
  }

  console.log(
    "ticker",
    event.event,
    event.ticker.symbol,
    event.ticker.bid,
    event.ticker.ask,
    event.ticker.last,
  );
});

const klineSse = client.streamKlines(klineStream.id, (event) => {
  if (event.event === "warning") {
    console.warn(event.message);
    return;
  }

  console.log(
    "kline",
    event.event,
    event.kline.symbol,
    event.kline.interval,
    event.kline.open,
    event.kline.close,
  );
});

const liquidationSse = client.streamLiquidations(liquidationStream.id, (event) => {
  if (event.event === "warning") {
    console.warn(event.message);
    return;
  }

  console.log(
    "allLiquidation",
    event.event,
    event.liquidation.symbol,
    event.liquidation.side,
    event.liquidation.size,
    event.liquidation.bankruptcy_price,
  );
});

setTimeout(() => {
  orderbookSse.close();
  tradeSse.close();
  tickerSse.close();
  klineSse.close();
  liquidationSse.close();
}, 30_000);
