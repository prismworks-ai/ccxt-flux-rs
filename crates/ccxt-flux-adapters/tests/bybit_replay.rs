use ccxt_flux_adapters::{BybitAdapter, BybitMarketCategory};
use ccxt_flux_core::{
    AdapterError, GapRecoveryPolicy, HydrationConfig, SequencingMode, SyncStatus,
};
use ccxt_flux_testing::{parse_captured_payloads_jsonl, run_captured_order_book_replay};
use rust_decimal::Decimal;

#[test]
fn bybit_replays_captured_orderbook_jsonl_fixture() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_success.jsonl"
    ))
    .expect("valid fixture jsonl");

    let report = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 16,
            require_strict_increment: false,
        },
        payloads,
        |path, body| {
            assert_eq!(
                path,
                "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50"
            );
            BybitAdapter::parse_orderbook_snapshot_response(body)
        },
    )
    .expect("captured replay should succeed");

    assert_eq!(report.snapshot_messages, 1);
    assert_eq!(report.websocket_messages, 3);
    assert_eq!(
        report.decisions,
        vec![
            ccxt_flux_core::HydrationDecision::Applied,
            ccxt_flux_core::HydrationDecision::Applied,
            ccxt_flux_core::HydrationDecision::Applied,
        ]
    );
    assert_eq!(report.final_state.status, SyncStatus::Live);

    let final_book = report.final_book.expect("final projected book");
    assert_eq!(final_book.sequence, Some(102));
    assert_eq!(final_book.nonce, Some(52));
    assert_eq!(final_book.bids.len(), 2);
    assert!(final_book.asks.is_empty());
    assert_eq!(final_book.bids[0].price, decimal("100.0"));
    assert_eq!(final_book.bids[0].amount, decimal("2.0"));
    assert_eq!(final_book.bids[1].price, decimal("99.5"));
    assert_eq!(final_book.bids[1].amount, decimal("1.0"));
}

#[test]
fn bybit_replay_surfaces_captured_exchange_errors() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_failure.jsonl"
    ))
    .expect("valid fixture jsonl");

    let error = run_captured_order_book_replay(
        &adapter,
        HydrationConfig::default(),
        payloads,
        |_, body| BybitAdapter::parse_orderbook_snapshot_response(body),
    )
    .expect_err("captured failure should surface");

    match error {
        AdapterError::Transport(message) => assert!(message.contains("too many sessions")),
        other => panic!("unexpected replay error: {other:?}"),
    }
}

#[test]
fn bybit_replay_resyncs_when_real_startup_deltas_exhaust_buffer() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_buffer_resync.jsonl"
    ))
    .expect("valid buffer resync fixture jsonl");

    let report = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 1,
            require_strict_increment: false,
        },
        payloads,
        |_, body| BybitAdapter::parse_orderbook_snapshot_response(body),
    )
    .expect("buffer exhaustion replay should complete with resync signal");

    assert_eq!(report.snapshot_messages, 0);
    assert_eq!(report.websocket_messages, 2);
    assert_eq!(
        report.decisions,
        vec![
            ccxt_flux_core::HydrationDecision::Buffered,
            ccxt_flux_core::HydrationDecision::ResyncRequired,
        ]
    );
    assert_eq!(report.final_state.status, SyncStatus::ResyncRequired);
    assert!(
        report.final_book.is_none(),
        "no snapshot should have been applied"
    );
}

#[test]
fn bybit_replay_handles_level_one_snapshot_keepalives() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_level1_keepalive.jsonl"
    ))
    .expect("valid fixture jsonl");

    let report = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 16,
            require_strict_increment: false,
        },
        payloads,
        |_, body| BybitAdapter::parse_orderbook_snapshot_response(body),
    )
    .expect("level one replay should succeed");

    assert_eq!(report.snapshot_messages, 0);
    assert_eq!(report.websocket_messages, 3);
    assert_eq!(
        report.decisions,
        vec![
            ccxt_flux_core::HydrationDecision::Applied,
            ccxt_flux_core::HydrationDecision::Applied,
            ccxt_flux_core::HydrationDecision::Applied,
        ]
    );
    assert_eq!(report.final_state.status, SyncStatus::Live);

    let final_book = report.final_book.expect("final projected book");
    assert_eq!(final_book.sequence, Some(21));
    assert_eq!(final_book.nonce, Some(11));
    assert_eq!(final_book.bids[0].price, decimal("100.5"));
    assert_eq!(final_book.bids[0].amount, decimal("2.0"));
    assert_eq!(final_book.asks[0].price, decimal("101.5"));
    assert_eq!(final_book.asks[0].amount, decimal("3.0"));
}

#[test]
fn bybit_replay_rejects_malformed_live_delta_fixture() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_malformed_delta.jsonl"
    ))
    .expect("valid malformed delta fixture jsonl");

    let error = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 64,
            require_strict_increment: false,
        },
        payloads,
        |path, body| {
            assert_eq!(
                path,
                "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50"
            );
            BybitAdapter::parse_orderbook_snapshot_response(body)
        },
    )
    .expect_err("malformed live delta fixture should fail deterministically");

    match error {
        AdapterError::InvalidMessage(message) => {
            assert!(message.contains("duplicate bids price level: 68803.7"));
        }
        other => panic!("unexpected replay error: {other:?}"),
    }
}

#[test]
fn bybit_replays_trimmed_real_capture_excerpt() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_real_excerpt.jsonl"
    ))
    .expect("valid real capture fixture jsonl");

    let report = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 64,
            require_strict_increment: false,
        },
        payloads,
        |path, body| {
            assert_eq!(
                path,
                "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50"
            );
            BybitAdapter::parse_orderbook_snapshot_response(body)
        },
    )
    .expect("real capture replay should succeed");

    assert_eq!(report.snapshot_messages, 1);
    assert_eq!(report.websocket_messages, 5);
    assert_eq!(report.final_state.status, SyncStatus::Live);

    let final_book = report.final_book.expect("final projected book");
    assert_eq!(final_book.sequence, Some(102975438340));
    assert_eq!(final_book.nonce, Some(11350884));
    assert_eq!(final_book.bids[0].price, decimal("68810.5"));
    assert_eq!(final_book.bids[0].amount, decimal("0.231854"));
    assert_eq!(final_book.asks[0].price, decimal("68810.6"));
    assert_eq!(final_book.asks[0].amount, decimal("0.39247"));

    let bid_68803_7 = final_book
        .bids
        .iter()
        .find(|level| level.price == decimal("68803.7"))
        .expect("68803.7 bid should exist after replay");
    assert_eq!(bid_68803_7.amount, decimal("0.009289"));
    assert!(
        final_book
            .bids
            .iter()
            .all(|level| level.price != decimal("68793.4")),
        "68793.4 bid should have been removed by the replayed deltas"
    );
    assert!(
        final_book
            .bids
            .iter()
            .all(|level| level.price != decimal("68789.9")),
        "68789.9 bid should have been removed by the replayed deltas"
    );
}

#[test]
fn bybit_replays_real_capture_window_with_bid_and_ask_mutations() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_real_window.jsonl"
    ))
    .expect("valid real capture window fixture jsonl");

    let report = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 128,
            require_strict_increment: false,
        },
        payloads,
        |path, body| {
            assert_eq!(
                path,
                "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50"
            );
            BybitAdapter::parse_orderbook_snapshot_response(body)
        },
    )
    .expect("real capture window replay should succeed");

    assert_eq!(report.snapshot_messages, 1);
    assert_eq!(report.websocket_messages, 20);
    assert_eq!(report.final_state.status, SyncStatus::Live);

    let final_book = report.final_book.expect("final projected book");
    assert_eq!(final_book.sequence, Some(102975438560));
    assert_eq!(final_book.nonce, Some(11350899));
    assert_eq!(final_book.bids[0].price, decimal("68810.5"));
    assert_eq!(final_book.bids[0].amount, decimal("0.230899"));
    assert_eq!(final_book.asks[0].price, decimal("68810.6"));
    assert_eq!(final_book.asks[0].amount, decimal("0.39247"));

    let bid_68800_3 = final_book
        .bids
        .iter()
        .find(|level| level.price == decimal("68800.3"))
        .expect("68800.3 bid should exist after replay");
    assert_eq!(bid_68800_3.amount, decimal("0.012625"));

    let ask_68810_7 = final_book
        .asks
        .iter()
        .find(|level| level.price == decimal("68810.7"))
        .expect("68810.7 ask should exist after replay");
    assert_eq!(ask_68810_7.amount, decimal("0.018304"));

    let ask_68821 = final_book
        .asks
        .iter()
        .find(|level| level.price == decimal("68821"))
        .expect("68821 ask should exist after replay");
    assert_eq!(ask_68821.amount, decimal("0.004024"));

    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68814.1")),
        "68814.1 ask should have been removed by the replayed deltas"
    );
    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68829.6")),
        "68829.6 ask should have been removed by the replayed deltas"
    );
}

#[test]
fn bybit_replay_resets_book_on_reconnect_snapshot_then_applies_fresh_deltas() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_reconnect_reset.jsonl"
    ))
    .expect("valid reconnect reset fixture jsonl");

    let report = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 128,
            require_strict_increment: false,
        },
        payloads,
        |path, body| {
            assert_eq!(
                path,
                "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50"
            );
            BybitAdapter::parse_orderbook_snapshot_response(body)
        },
    )
    .expect("reconnect reset replay should succeed");

    assert_eq!(report.snapshot_messages, 1);
    assert_eq!(report.websocket_messages, 8);
    assert_eq!(report.final_state.status, SyncStatus::Live);

    let final_book = report.final_book.expect("final projected book");
    assert_eq!(final_book.sequence, Some(102975438499));
    assert_eq!(final_book.nonce, Some(11350893));
    assert_eq!(final_book.bids[0].price, decimal("68810.5"));
    assert_eq!(final_book.bids[0].amount, decimal("0.231854"));
    assert_eq!(final_book.asks[0].price, decimal("68810.6"));
    assert_eq!(final_book.asks[0].amount, decimal("0.39247"));

    let bid_68793_4 = final_book
        .bids
        .iter()
        .find(|level| level.price == decimal("68793.4"))
        .expect("68793.4 bid should exist after reconnect reset");
    assert_eq!(bid_68793_4.amount, decimal("0.009363"));

    let bid_68800_3 = final_book
        .bids
        .iter()
        .find(|level| level.price == decimal("68800.3"))
        .expect("68800.3 bid should exist after reconnect reset");
    assert_eq!(bid_68800_3.amount, decimal("0.012625"));

    let ask_68810_7 = final_book
        .asks
        .iter()
        .find(|level| level.price == decimal("68810.7"))
        .expect("68810.7 ask should exist after reconnect reset");
    assert_eq!(ask_68810_7.amount, decimal("0.018304"));

    let ask_68821 = final_book
        .asks
        .iter()
        .find(|level| level.price == decimal("68821"))
        .expect("68821 ask should exist after reconnect reset");
    assert_eq!(ask_68821.amount, decimal("0.004024"));

    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68814.1")),
        "68814.1 ask should have been removed after reconnect reset replay"
    );
    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68823.5")),
        "68823.5 ask should have been removed after reconnect reset replay"
    );
    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68829.6")),
        "68829.6 ask should have been removed after reconnect reset replay"
    );
}

#[test]
fn bybit_replays_exact_live_forced_reconnect_capture() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_live_forced_reconnect.jsonl"
    ))
    .expect("valid forced reconnect capture fixture jsonl");

    let report = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 128,
            require_strict_increment: false,
        },
        payloads,
        |path, body| {
            assert_eq!(
                path,
                "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50"
            );
            BybitAdapter::parse_orderbook_snapshot_response(body)
        },
    )
    .expect("forced reconnect capture replay should succeed");

    assert_eq!(report.snapshot_messages, 2);
    assert_eq!(report.websocket_messages, 8);
    assert_eq!(report.final_state.status, SyncStatus::Live);

    let final_book = report.final_book.expect("final projected book");
    assert_eq!(final_book.sequence, Some(102980593122));
    assert_eq!(final_book.nonce, Some(11588013));
    assert_eq!(final_book.bids[0].price, decimal("68690.3"));
    assert_eq!(final_book.bids[0].amount, decimal("0.825443"));
    assert_eq!(final_book.asks[0].price, decimal("68690.4"));
    assert_eq!(final_book.asks[0].amount, decimal("0.201589"));

    let bid_68689_3 = final_book
        .bids
        .iter()
        .find(|level| level.price == decimal("68689.3"))
        .expect("68689.3 bid should exist after reconnect replay");
    assert_eq!(bid_68689_3.amount, decimal("0.053323"));

    let bid_68673_6 = final_book
        .bids
        .iter()
        .find(|level| level.price == decimal("68673.6"))
        .expect("68673.6 bid should exist after reconnect replay");
    assert_eq!(bid_68673_6.amount, decimal("0.00198"));

    assert!(
        final_book
            .bids
            .iter()
            .all(|level| level.price != decimal("68671.6")),
        "68671.6 bid from the pre-reconnect phase should not survive the reconnect snapshot"
    );
    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68689.4")),
        "68689.4 ask from the pre-reconnect phase should not survive the reconnect snapshot"
    );
    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68708.5")),
        "68708.5 ask should have been removed by the post-reconnect delta"
    );
}

#[test]
fn bybit_replays_exact_live_forced_resync_capture() {
    let adapter = BybitAdapter::new(BybitMarketCategory::Spot, false);
    let payloads = parse_captured_payloads_jsonl(include_str!(
        "fixtures/bybit_orderbook_capture_live_forced_resync.jsonl"
    ))
    .expect("valid forced resync capture fixture jsonl");

    let report = run_captured_order_book_replay(
        &adapter,
        HydrationConfig {
            sequencing: SequencingMode::CrossSequence,
            gap_recovery: GapRecoveryPolicy::RefetchSnapshot,
            max_buffered_deltas: 128,
            require_strict_increment: false,
        },
        payloads,
        |path, body| {
            assert_eq!(
                path,
                "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50"
            );
            BybitAdapter::parse_orderbook_snapshot_response(body)
        },
    )
    .expect("forced resync capture replay should succeed");

    assert_eq!(report.snapshot_messages, 2);
    assert_eq!(report.websocket_messages, 8);
    assert_eq!(report.final_state.status, SyncStatus::Live);

    let final_book = report.final_book.expect("final projected book");
    assert_eq!(final_book.sequence, Some(102980750583));
    assert_eq!(final_book.nonce, Some(11595027));
    assert_eq!(final_book.bids[0].price, decimal("68697.5"));
    assert_eq!(final_book.bids[0].amount, decimal("0.716829"));
    assert_eq!(final_book.asks[0].price, decimal("68697.6"));
    assert_eq!(final_book.asks[0].amount, decimal("0.254481"));

    let bid_68678_8 = final_book
        .bids
        .iter()
        .find(|level| level.price == decimal("68678.8"))
        .expect("68678.8 bid should exist after resync replay");
    assert_eq!(bid_68678_8.amount, decimal("0.078708"));

    let ask_68712 = final_book
        .asks
        .iter()
        .find(|level| level.price == decimal("68712"))
        .expect("68712 ask should exist after resync replay");
    assert_eq!(ask_68712.amount, decimal("0.012235"));

    let ask_68715_4 = final_book
        .asks
        .iter()
        .find(|level| level.price == decimal("68715.4"))
        .expect("68715.4 ask should exist after resync replay");
    assert_eq!(ask_68715_4.amount, decimal("0.002479"));

    assert!(
        final_book
            .bids
            .iter()
            .all(|level| level.price != decimal("68678.2")),
        "68678.2 bid from the pre-resync phase should not survive the resync snapshot"
    );
    assert!(
        final_book
            .bids
            .iter()
            .all(|level| level.price != decimal("68675.9")),
        "68675.9 bid should have been removed by a post-resync delta"
    );
    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68699")),
        "68699 ask should have been removed by a post-resync delta"
    );
    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68708.1")),
        "68708.1 ask should have been removed by a post-resync delta"
    );
    assert!(
        final_book
            .asks
            .iter()
            .all(|level| level.price != decimal("68708.5")),
        "68708.5 ask should have been removed by a post-resync delta"
    );
}

fn decimal(value: &str) -> Decimal {
    Decimal::from_str_exact(value).expect("valid decimal")
}
