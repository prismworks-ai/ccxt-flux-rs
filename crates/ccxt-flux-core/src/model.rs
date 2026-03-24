use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Ticker {
    pub exchange: String,
    pub symbol: String,
    pub timestamp_ms: i64,
    pub bid: Option<Decimal>,
    pub ask: Option<Decimal>,
    pub last: Option<Decimal>,
    pub base_volume: Option<Decimal>,
    pub quote_volume: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Trade {
    pub exchange: String,
    pub symbol: String,
    pub trade_id: Option<String>,
    pub timestamp_ms: i64,
    pub side: Option<String>,
    pub price: Decimal,
    pub amount: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Kline {
    pub exchange: String,
    pub symbol: String,
    pub interval: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub timestamp_ms: i64,
    pub open: Decimal,
    pub close: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub volume: Decimal,
    pub turnover: Decimal,
    pub confirm: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Liquidation {
    pub exchange: String,
    pub symbol: String,
    pub timestamp_ms: i64,
    pub side: String,
    pub size: Decimal,
    pub bankruptcy_price: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrderBookLevel {
    pub price: Decimal,
    pub amount: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrderBook {
    pub exchange: String,
    pub symbol: String,
    pub timestamp_ms: i64,
    pub nonce: Option<u64>,
    pub sequence: Option<u64>,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
}

impl OrderBookLevel {
    pub fn price_f64(&self) -> Option<f64> {
        self.price.to_f64()
    }

    pub fn amount_f64(&self) -> Option<f64> {
        self.amount.to_f64()
    }
}

impl OrderBook {
    pub fn best_bid(&self) -> Option<&OrderBookLevel> {
        self.bids.first()
    }

    pub fn best_ask(&self) -> Option<&OrderBookLevel> {
        self.asks.first()
    }

    pub fn mid_price(&self) -> Option<Decimal> {
        let bid = self.best_bid()?.price;
        let ask = self.best_ask()?.price;
        Some((bid + ask) / Decimal::from(2u8))
    }

    pub fn mid_price_f64(&self) -> Option<f64> {
        self.mid_price()?.to_f64()
    }

    pub fn imbalance(&self, depth: usize) -> Option<Decimal> {
        if depth == 0 {
            return None;
        }

        let bid_total: Decimal = self.bids.iter().take(depth).map(|level| level.amount).sum();
        let ask_total: Decimal = self.asks.iter().take(depth).map(|level| level.amount).sum();
        let total = bid_total + ask_total;
        if total.is_zero() {
            return None;
        }

        Some((bid_total - ask_total) / total)
    }

    pub fn imbalance_f64(&self, depth: usize) -> Option<f64> {
        self.imbalance(depth)?.to_f64()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum MarketEvent {
    Ticker(Ticker),
    Trade(Trade),
    Kline(Kline),
    Liquidation(Liquidation),
    OrderBookSnapshot(OrderBook),
    OrderBookDelta(OrderBook),
}

#[cfg(test)]
mod tests {
    use super::{OrderBook, OrderBookLevel};
    use rust_decimal::Decimal;

    fn sample_book() -> OrderBook {
        OrderBook {
            exchange: "test".to_string(),
            symbol: "BTCUSDT".to_string(),
            timestamp_ms: 1,
            nonce: Some(1),
            sequence: Some(1),
            bids: vec![
                OrderBookLevel {
                    price: Decimal::from_str_exact("100.0").unwrap(),
                    amount: Decimal::from_str_exact("4.0").unwrap(),
                },
                OrderBookLevel {
                    price: Decimal::from_str_exact("99.5").unwrap(),
                    amount: Decimal::from_str_exact("2.0").unwrap(),
                },
            ],
            asks: vec![
                OrderBookLevel {
                    price: Decimal::from_str_exact("101.0").unwrap(),
                    amount: Decimal::from_str_exact("3.0").unwrap(),
                },
                OrderBookLevel {
                    price: Decimal::from_str_exact("101.5").unwrap(),
                    amount: Decimal::from_str_exact("1.0").unwrap(),
                },
            ],
        }
    }

    #[test]
    fn order_book_helpers_compute_mid_and_imbalance() {
        let book = sample_book();

        assert_eq!(book.best_bid().unwrap().price.to_string(), "100.0");
        assert_eq!(book.best_ask().unwrap().price.to_string(), "101.0");
        assert_eq!(book.mid_price().unwrap().to_string(), "100.5");
        assert_eq!(book.mid_price_f64().unwrap(), 100.5);
        assert_eq!(book.imbalance(2).unwrap().to_string(), "0.20");
        assert_eq!(book.imbalance_f64(2).unwrap(), 0.2);
    }

    #[test]
    fn order_book_helpers_handle_empty_inputs() {
        let book = OrderBook {
            exchange: "test".to_string(),
            symbol: "BTCUSDT".to_string(),
            timestamp_ms: 1,
            nonce: None,
            sequence: None,
            bids: Vec::new(),
            asks: Vec::new(),
        };

        assert!(book.mid_price().is_none());
        assert!(book.imbalance(0).is_none());
        assert!(book.imbalance(5).is_none());
    }
}
