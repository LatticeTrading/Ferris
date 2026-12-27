use super::*;
use crate::{
    exchanges::ccxt::{catalog::Catalog, venue::CatalogScope},
    models::CcxtOrderBook,
    orderbook::LiquidityKind,
};

fn snapshot(generation: u64, rfq: Option<bool>) -> Arc<CatalogSnapshot> {
    let market = json!({
        "id":"BTC-USD", "symbol":"BTC/USDC:USDC", "base":"BTC", "quote":"USDC", "settle":"USDC",
        "type":"swap", "swap":true, "contract":true, "linear":true, "inverse":false,
        "active":true,"precision":{},"limits":{},"info":{"isRfq":rfq,"collateralAssetName":"USD"}
    });
    Arc::new(CatalogSnapshot {
        venue: Venue::Extended,
        scope: CatalogScope::Default,
        received_at: tokio::time::Instant::now(),
        generation,
        timestamp: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64,
        catalog: Catalog::from_markets(
            Venue::Extended,
            vec![ccxt::types::Market::from_value(value(market))],
            4,
        )
        .unwrap(),
    })
}

fn book_spec(watch: &Arc<CatalogWatch>) -> Arc<LiveSpec> {
    Arc::new(LiveSpec {
        key: "test-book".into(),
        venue: Venue::Extended,
        scope: CatalogScope::Default,
        channel: LiveChannel::Client(RealtimeChannel::OrderBook),
        symbol: "BTC/USDC:USDC".into(),
        timeframe: None,
        depth: Some(1000),
        params: json!({}),
        market: watch.load().catalog.entries()[0].raw.clone(),
        url: "ws://127.0.0.1:1".into(),
        slots: None,
        hash: "orderbook:BTC/USDC:USDC".into(),
        catalog: None,
        book_catalog: Some(watch.clone()),
        liquidation: None,
        config: super::catalog::provider_config(Venue::Extended),
        candle_cache_key: None,
    })
}

#[tokio::test]
async fn a_book_is_replayed_only_while_its_feed_is_alive_and_its_epoch_lasts() {
    use futures_util::FutureExt;
    let watch = Arc::new(CatalogWatch::new(snapshot(1, Some(false))));
    let changed = Arc::new(Notify::new());
    let (feed, _first) = new_feed(book_spec(&watch), Arc::clone(&changed), false);
    let mut current = ActiveFeed::new(Arc::clone(&feed));
    let replayed = |feed: &Feed| {
        let mut joiner = feed.viewer(Arc::clone(&changed), false);
        let update = joiner.recv().now_or_never();
        matches!(update, Some(Ok(RealtimeUpdate::OrderBook(_))))
    };
    let publish = |current: &ActiveFeed| {
        let book = RealtimeUpdate::OrderBook(Arc::new(CcxtOrderBook::default()));
        current.publish(book, usize::MAX);
    };

    assert!(!replayed(&feed), "nothing published yet");
    publish(&current);
    assert!(replayed(&feed));
    assert!(replayed(&feed), "every joiner gets it, not only the first");

    // The upstream goes silent; the session still looks live. How long that is
    // ordinary depends on the pauses the feed has shown.
    let silent = |seconds: u64, pause: Option<u64>| {
        let mut latest = feed.latest.lock();
        let latest = latest.as_mut().unwrap();
        let silence = Duration::from_secs(seconds) + Duration::from_millis(1);
        latest.at = Instant::now().checked_sub(silence).unwrap();
        latest.pause = pause.map(Duration::from_secs);
    };
    for (seconds, pause, current) in [
        (9, None, true),
        (10, None, false),
        (0, Some(0), true),
        (1, Some(0), false),
        (5, Some(3), true),
        (6, Some(3), false),
        (9, Some(60), true),
        (10, Some(60), false),
    ] {
        silent(seconds, pause);
        assert_eq!(
            replayed(&feed),
            current,
            "silent for {seconds} s, longest pause {pause:?} s"
        );
    }
    // The pause that just ended is the longest one now.
    silent(3, Some(1));
    publish(&current);
    let pause = feed.latest.lock().as_ref().unwrap().pause;
    assert!(pause >= Some(Duration::from_secs(3)));

    publish(&current);
    current.invalidate();
    assert!(!replayed(&feed), "the epoch that published it is over");
    publish(&current);
    publish_error(&feed, "upstream dropped".into());
    assert!(!replayed(&feed), "no book from before an error");
}

#[test]
fn book_watch_updates_semantics_without_seeding_stock_with_the_whole_catalog() {
    let watch = Arc::new(CatalogWatch::new(snapshot(1, Some(false))));
    let spec = book_spec(&watch);
    // A book metadata watch must not activate the statistics provider path.
    assert!(spec.catalog.is_none());
    let (feed, _receiver) = new_feed(spec.clone(), Arc::new(Notify::new()), false);
    let mut current = ActiveFeed::new(feed);
    let first = book_policy(&mut current, &spec).unwrap();
    assert_eq!(
        CcxtOrderBook::default()
            .with_policy(first)
            .metadata
            .liquidity_kind,
        LiquidityKind::OrderBook
    );
    watch.publish(snapshot(2, Some(false)));
    assert!(book_policy(&mut current, &spec).is_ok());
    assert_eq!(current.catalog.as_ref().unwrap().generation, 2);
    watch.publish(snapshot(3, Some(true)));
    assert!(
        book_policy(&mut current, &spec).is_err(),
        "must not mix retained CLOB levels with RFQ quotes"
    );
    current.invalidate(); // the production owner reconnects and requests a fresh snapshot
    let rfq = book_policy(&mut current, &spec).unwrap();
    assert_eq!(
        CcxtOrderBook::default()
            .with_policy(rfq)
            .metadata
            .liquidity_kind,
        LiquidityKind::Indicative
    );
    watch.publish(snapshot(4, None));
    assert!(book_policy(&mut current, &spec).is_err());
    current.invalidate();
    let unknown = book_policy(&mut current, &spec).unwrap();
    assert_eq!(
        CcxtOrderBook::default()
            .with_policy(unknown)
            .metadata
            .liquidity_kind,
        LiquidityKind::Unknown
    );
}
