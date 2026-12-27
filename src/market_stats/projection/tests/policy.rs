use super::*;

#[test]
fn selected_oi_validation_uses_the_same_policy_as_acquisition() {
    for venue in Venue::ALL {
        let exchange = venue.public_id();
        let result = normalize_topic(request(
            json!({"exchange": exchange, "fields":["openInterest"]}),
        ));
        assert!(
            result.is_ok(),
            "{exchange} incorrectly requires selected OI"
        );
    }
    let result = normalize_topic(request(json!({
        "exchange": "binance", "params": {"category":"option"}, "fields": ["openInterest"]
    })));
    let Err(ApiError::Validation(message)) = result else {
        panic!("selection must be required")
    };
    assert_eq!(
        message,
        "Binance option openInterest requires selected marketIds"
    );
}

#[test]
fn selection_identity_rules_remain_venue_local() {
    for (exchange, params, product, category, dex, native, valid) in [
        (
            "binance",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "BTCUSDT",
            true,
        ),
        (
            "binance",
            json!({}),
            UnifiedMarketType::Perp,
            Some("linear"),
            None,
            "BTCUSDT",
            false,
        ),
        (
            "bybit",
            json!({}),
            UnifiedMarketType::Perp,
            Some("linear"),
            None,
            "BTCUSDT",
            true,
        ),
        (
            "bybit",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "BTCUSDT",
            false,
        ),
        (
            "bybit",
            json!({}),
            UnifiedMarketType::Perp,
            Some("inverse"),
            None,
            "BTCUSD",
            false,
        ),
        (
            "bybit",
            json!({"category":"inverse"}),
            UnifiedMarketType::Perp,
            Some("inverse"),
            None,
            "BTCUSD",
            true,
        ),
        (
            "lighterxyz",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "0",
            true,
        ),
        (
            "lighterxyz",
            json!({}),
            UnifiedMarketType::Spot,
            None,
            None,
            "1",
            true,
        ),
        (
            "lighterxyz",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "01",
            false,
        ),
        (
            "lighterxyz",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "-1",
            false,
        ),
        (
            "lighterxyz",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "18446744073709551616",
            false,
        ),
        (
            "lighterxyz",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            Some(""),
            "0",
            false,
        ),
        (
            "hyperliquid",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            Some(""),
            "BTC",
            true,
        ),
        (
            "hyperliquid",
            json!({}),
            UnifiedMarketType::Spot,
            None,
            None,
            "0",
            true,
        ),
        (
            "hyperliquid",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "BTC",
            false,
        ),
        (
            "aster",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "BTCUSDT",
            true,
        ),
        (
            "extended",
            json!({}),
            UnifiedMarketType::Perp,
            None,
            None,
            "BTC-USD",
            true,
        ),
    ] {
        let id = make_market_id(exchange, product, category, dex, native).unwrap();
        let result = normalize_topic(request(
            json!({"exchange":exchange, "params":params, "marketIds":[id], "fields":["openInterest"]}),
        ));
        assert_eq!(result.is_ok(), valid, "{id}: {result:?}");
    }
}

#[test]
fn payment_expiry_is_opt_in_and_uses_original_per_field_source_clock() {
    let now = Instant::now();
    for venue in Venue::ALL {
        for kind in [
            FundingKind::Estimate,
            FundingKind::CurrentUnclassified,
            FundingKind::Settled,
        ] {
            for exchange_time in [Some(10_000), None] {
                let mut market = row("BTC", UnifiedMarketType::Perp, true, 10_000, Some("0"));
                market.market.exchange = venue.public_id().into();
                let funding = market
                    .fields
                    .get_mut(&MarketStatsFieldName::Funding)
                    .unwrap();
                funding.exchange_timestamp = exchange_time;
                let Some(MarketStatsValue::Funding(value)) = &mut funding.value else {
                    unreachable!()
                };
                value.kind = kind;
                value.next_payment_timestamp = Some(11_000);
                let funding = funding.clone();
                market
                    .fields
                    .insert(MarketStatsFieldName::LastSettledFunding, funding);
                let id = row_id(&market).unwrap().to_string();
                // Bulk receipt is newer: expiry must follow the original funding receipt.
                let mut baseline = source(vec![market], now + Duration::from_secs(10));
                baseline.field_received_at.insert(
                    id,
                    BTreeMap::from([
                        (MarketStatsFieldName::Funding, now),
                        (MarketStatsFieldName::LastSettledFunding, now),
                    ]),
                );
                assert!(expire_snapshot(&baseline, now + Duration::from_millis(999)).is_none());
                let expired = expire_snapshot(&baseline, now + Duration::from_secs(1));
                let enabled = matches!(venue, Venue::Aster | Venue::Bybit | Venue::Kucoin)
                    && kind == FundingKind::Estimate;
                assert_eq!(expired.is_some(), enabled, "{venue:?} {kind:?}");
                if let Some(expired) = expired {
                    let field = &expired.rows[0].fields[&MarketStatsFieldName::Funding];
                    assert_eq!(field.reason.as_deref(), Some("funding-payment-passed"));
                    assert_eq!(
                        field.value,
                        baseline.rows[0].fields[&MarketStatsFieldName::Funding].value
                    );
                    assert_eq!(
                        expired.rows[0].fields[&MarketStatsFieldName::LastSettledFunding].state,
                        MarketStatsFieldState::Available
                    );
                    assert_eq!(
                        expired.rows[0].fields[&MarketStatsFieldName::MarkPrice].state,
                        MarketStatsFieldState::Available
                    );
                } else {
                    let expired = expire_snapshot(&baseline, now + STALE_AFTER).unwrap();
                    assert_eq!(
                        expired.rows[0].fields[&MarketStatsFieldName::Funding]
                            .reason
                            .as_deref(),
                        Some("stale-threshold")
                    );
                }
            }
        }
    }
}

fn with_open_interest(exchange: &str, product: UnifiedMarketType) -> MarketStatsRow {
    let mut market = row("BTC", UnifiedMarketType::Perp, true, 10, Some("0"));
    market.market.exchange = exchange.into();
    market.market.market_type = product;
    let mut open = market.fields[&MarketStatsFieldName::MarkPrice].clone();
    open.value = Some(MarketStatsValue::OpenInterest(
        crate::models::OpenInterestValue {
            open_interest_amount: Some(1.5),
            open_interest_value: None,
        },
    ));
    market
        .fields
        .insert(MarketStatsFieldName::OpenInterest, open);
    market
}

#[test]
fn swept_open_interest_may_be_older_than_everything_else() {
    let now = Instant::now();
    let minutes = |n: u64| now + Duration::from_secs(n * 60);
    for (exchange, product, limit) in [
        ("binance", UnifiedMarketType::Perp, 660),
        ("binance", UnifiedMarketType::Future, 660),
        ("binance", UnifiedMarketType::Option, 90),
        ("aster", UnifiedMarketType::Perp, 660),
        ("bybit", UnifiedMarketType::Perp, 90),
    ] {
        let baseline = source(vec![with_open_interest(exchange, product)], now);
        let state = |at| {
            let expired = expire_snapshot(&baseline, at).unwrap();
            let fields = &expired.rows[0].fields;
            assert_eq!(
                fields[&MarketStatsFieldName::MarkPrice].state,
                MarketStatsFieldState::Stale
            );
            fields[&MarketStatsFieldName::OpenInterest].state
        };
        assert_eq!(state(minutes(11)), MarketStatsFieldState::Stale);
        assert_eq!(
            state(minutes(10)) == MarketStatsFieldState::Available,
            limit == 660,
            "{exchange} {product:?}"
        );
    }
}

#[test]
fn a_reading_outlives_the_poll_that_failed_in_between() {
    let read = Instant::now();
    let polled = |at| {
        let market = with_open_interest("binance", UnifiedMarketType::Perp);
        let id = row_id(&market).unwrap().to_string();
        let mut snapshot = source(vec![market], at);
        snapshot.field_received_at.insert(
            id,
            BTreeMap::from([(MarketStatsFieldName::OpenInterest, read)]),
        );
        snapshot
    };
    let open = |snapshot: &MarketStatsSourceSnapshot| {
        snapshot.rows[0].fields[&MarketStatsFieldName::OpenInterest].clone()
    };
    let failed = merge_outcome(
        &polled(read),
        Err(ExchangeError::UpstreamRequest("offline".into())),
        "binance",
        &json!({}),
    );
    assert_eq!(open(&failed).state, MarketStatsFieldState::Stale);
    let next = merge_outcome(
        &failed,
        Ok(polled(read + POLL_INTERVAL)),
        "binance",
        &json!({}),
    );
    assert_eq!(open(&next).state, MarketStatsFieldState::Available);
    assert_eq!(
        next.field_received_at.values().next().unwrap()[&MarketStatsFieldName::OpenInterest],
        read
    );
    // Too old is too old, however often it is brought.
    let late = read + Duration::from_secs(660);
    let expired = expire_snapshot(&next, late).unwrap();
    let again = merge_outcome(&expired, Ok(polled(late)), "binance", &json!({}));
    assert_eq!(open(&again).state, MarketStatsFieldState::Stale);
}
