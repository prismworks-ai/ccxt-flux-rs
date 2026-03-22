use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MarketType {
    Spot,
    PerpetualLinear,
    PerpetualInverse,
    FutureLinear,
    FutureInverse,
    Option,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketRef {
    pub exchange_symbol: String,
    pub market_type: Option<MarketType>,
}

impl MarketRef {
    pub fn spot(symbol: impl Into<String>) -> Self {
        Self {
            exchange_symbol: symbol.into(),
            market_type: Some(MarketType::Spot),
        }
    }

    pub fn new(symbol: impl Into<String>, market_type: Option<MarketType>) -> Self {
        Self {
            exchange_symbol: symbol.into(),
            market_type,
        }
    }
}
