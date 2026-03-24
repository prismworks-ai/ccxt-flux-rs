use crate::{
    adapter::{AdapterError, OrderBookProjector},
    capability::{GapRecoveryPolicy, SequencingMode},
    model::OrderBook,
    state::{BookSyncState, SyncStatus},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HydrationConfig {
    pub sequencing: SequencingMode,
    pub gap_recovery: GapRecoveryPolicy,
    pub max_buffered_deltas: usize,
    pub require_strict_increment: bool,
}

impl Default for HydrationConfig {
    fn default() -> Self {
        Self {
            sequencing: SequencingMode::None,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 1_024,
            require_strict_increment: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HydrationDecision {
    Applied,
    Buffered,
    Ignored,
    ResyncRequired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HydrationOutcome {
    pub decision: HydrationDecision,
    pub state: BookSyncState,
}

#[derive(Debug, Clone, Default)]
pub struct BTreeOrderBookProjector {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl BTreeOrderBookProjector {
    pub fn snapshot(&self, template: &OrderBook) -> OrderBook {
        let bids = self
            .bids
            .iter()
            .rev()
            .map(|(price, amount)| super::model::OrderBookLevel {
                price: *price,
                amount: *amount,
            })
            .collect();
        let asks = self
            .asks
            .iter()
            .map(|(price, amount)| super::model::OrderBookLevel {
                price: *price,
                amount: *amount,
            })
            .collect();

        OrderBook {
            exchange: template.exchange.clone(),
            symbol: template.symbol.clone(),
            timestamp_ms: template.timestamp_ms,
            nonce: template.nonce,
            sequence: template.sequence,
            bids,
            asks,
        }
    }
}

impl OrderBookProjector for BTreeOrderBookProjector {
    fn apply_snapshot(&mut self, snapshot: &OrderBook) {
        self.bids.clear();
        self.asks.clear();
        apply_levels(&mut self.bids, &snapshot.bids);
        apply_levels(&mut self.asks, &snapshot.asks);
    }

    fn apply_delta(&mut self, delta: &OrderBook) -> Result<(), AdapterError> {
        apply_delta_levels(&mut self.bids, &delta.bids);
        apply_delta_levels(&mut self.asks, &delta.asks);
        Ok(())
    }

    fn snapshot(&self, template: &OrderBook) -> OrderBook {
        Self::snapshot(self, template)
    }
}

#[derive(Debug, Clone)]
pub struct OrderBookHydrator<P> {
    config: HydrationConfig,
    projector: P,
    state: BookSyncState,
    template: Option<OrderBook>,
    buffered_deltas: Vec<OrderBook>,
}

impl<P> OrderBookHydrator<P>
where
    P: OrderBookProjector,
{
    pub fn new(config: HydrationConfig, projector: P) -> Self {
        Self {
            config,
            projector,
            state: BookSyncState::default(),
            template: None,
            buffered_deltas: Vec::new(),
        }
    }

    pub fn state(&self) -> &BookSyncState {
        &self.state
    }

    pub fn projector(&self) -> &P {
        &self.projector
    }

    pub fn template(&self) -> Option<&OrderBook> {
        self.template.as_ref()
    }

    pub fn projected_book(&self) -> Option<OrderBook> {
        self.template
            .as_ref()
            .map(|template| self.projector.snapshot(template))
    }

    pub fn into_projector(self) -> P {
        self.projector
    }

    pub fn ingest_delta(&mut self, delta: OrderBook) -> Result<HydrationOutcome, AdapterError> {
        if self.template.is_none() {
            return self.buffer_delta(delta);
        }

        if self.should_reject_delta(&delta) {
            self.state.status = SyncStatus::ResyncRequired;
            return Ok(HydrationOutcome {
                decision: HydrationDecision::ResyncRequired,
                state: self.state.clone(),
            });
        }

        if self.is_stale_delta(&delta) {
            return Ok(HydrationOutcome {
                decision: HydrationDecision::Ignored,
                state: self.state.clone(),
            });
        }

        self.projector.apply_delta(&delta)?;
        self.track_applied_sequence(&delta);
        self.template = Some(delta);
        self.state.status = SyncStatus::Live;

        Ok(HydrationOutcome {
            decision: HydrationDecision::Applied,
            state: self.state.clone(),
        })
    }

    pub fn ingest_snapshot(
        &mut self,
        snapshot: OrderBook,
    ) -> Result<HydrationOutcome, AdapterError> {
        self.projector.apply_snapshot(&snapshot);
        self.template = Some(snapshot.clone());
        self.state.status = if self.buffered_deltas.is_empty() {
            SyncStatus::Hydrating
        } else {
            SyncStatus::Hydrating
        };
        self.state.window.last_applied = preferred_sequence(&snapshot);

        let snapshot_sequence = preferred_sequence(&snapshot);
        let mut replayable = Vec::new();

        for delta in self.buffered_deltas.drain(..) {
            if is_after_sequence(preferred_sequence(&delta), snapshot_sequence) {
                replayable.push(delta);
            }
        }

        replayable.sort_by_key(preferred_sequence);

        for delta in replayable {
            if self.should_reject_delta(&delta) {
                self.state.status = SyncStatus::ResyncRequired;
                return Ok(HydrationOutcome {
                    decision: HydrationDecision::ResyncRequired,
                    state: self.state.clone(),
                });
            }

            self.projector.apply_delta(&delta)?;
            self.track_applied_sequence(&delta);
            self.template = Some(delta);
        }

        self.state.status = SyncStatus::Live;
        self.state.window.buffered_from = None;
        self.state.window.buffered_to = None;

        Ok(HydrationOutcome {
            decision: HydrationDecision::Applied,
            state: self.state.clone(),
        })
    }

    fn buffer_delta(&mut self, delta: OrderBook) -> Result<HydrationOutcome, AdapterError> {
        if self.buffered_deltas.len() >= self.config.max_buffered_deltas {
            self.state.status = SyncStatus::ResyncRequired;
            return Ok(HydrationOutcome {
                decision: HydrationDecision::ResyncRequired,
                state: self.state.clone(),
            });
        }

        let sequence = preferred_sequence(&delta);
        if self.buffered_deltas.is_empty() {
            self.state.status = SyncStatus::Buffering;
            self.state.window.buffered_from = sequence;
        }
        self.state.window.buffered_to = sequence;
        self.buffered_deltas.push(delta);

        Ok(HydrationOutcome {
            decision: HydrationDecision::Buffered,
            state: self.state.clone(),
        })
    }

    fn should_reject_delta(&self, delta: &OrderBook) -> bool {
        let last_applied = self.state.window.last_applied;
        let incoming = preferred_sequence(delta);

        match (self.config.require_strict_increment, last_applied, incoming) {
            (true, Some(last), Some(next)) if next > last + 1 => true,
            _ => false,
        }
    }

    fn is_stale_delta(&self, delta: &OrderBook) -> bool {
        match (self.state.window.last_applied, preferred_sequence(delta)) {
            (Some(last), Some(incoming)) => incoming <= last,
            _ => false,
        }
    }

    fn track_applied_sequence(&mut self, book: &OrderBook) {
        self.state.window.last_applied = preferred_sequence(book);
    }
}

fn apply_levels(side: &mut BTreeMap<Decimal, Decimal>, levels: &[super::model::OrderBookLevel]) {
    for level in levels {
        if !level.amount.is_zero() {
            side.insert(level.price, level.amount);
        }
    }
}

fn apply_delta_levels(
    side: &mut BTreeMap<Decimal, Decimal>,
    levels: &[super::model::OrderBookLevel],
) {
    for level in levels {
        if level.amount.is_zero() {
            side.remove(&level.price);
        } else {
            side.insert(level.price, level.amount);
        }
    }
}

fn preferred_sequence(book: &OrderBook) -> Option<u64> {
    match book.sequence {
        Some(sequence) => Some(sequence),
        None => book.nonce,
    }
}

fn is_after_sequence(left: Option<u64>, right: Option<u64>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left > right,
        (Some(_), None) => true,
        _ => false,
    }
}
