use super::*;
use crate::{
    config::Config,
    exchanges::ccxt::{
        catalog::Catalog,
        venue::{CatalogScope, ProviderConfig},
    },
};

fn snapshot(generation: u64, ids: &[u64]) -> Arc<CatalogSnapshot> {
    let markets = ids
        .iter()
        .map(|id| {
            ccxt::types::Market::from_value(value(json!({
                "id": id.to_string(), "symbol": format!("M{id}/USDC:USDC"),
                "base": format!("M{id}"), "quote":"USDC", "settle":"USDC",
                "type":"swap", "spot":false, "swap":true, "future":false, "option":false,
                "active":true, "contract":true, "linear":true, "inverse":false,
                "precision":{}, "limits":{}, "info":{}
            })))
        })
        .collect();
    Arc::new(CatalogSnapshot {
        venue: Venue::Lighter,
        scope: CatalogScope::Default,
        catalog: Catalog::from_markets(Venue::Lighter, markets, 4).unwrap(),
        received_at: tokio::time::Instant::now(),
        timestamp: 0,
        generation,
    })
}

pub(in crate::exchanges::ccxt) fn config() -> Config {
    Config {
        host: "127.0.0.1".into(),
        port: 0,
        request_timeout_ms: 100,
        hyperliquid_base_url: "http://127.0.0.1:1".into(),
        hyperliquid_catalog_ttl_ms: 30_000,
        extended_rest_base_url: "http://127.0.0.1:1/api/v1".into(),
        extended_ws_url: "ws://127.0.0.1:1".into(),
        lighter_rest_base_url: "http://127.0.0.1:1".into(),
        lighter_ws_url: "ws://127.0.0.1:1".into(),
        binance_base_url: "http://127.0.0.1:1".into(),
        bybit_base_url: "http://127.0.0.1:1".into(),
        aster_base_url: "http://127.0.0.1:1".into(),
        apex_rest_base_url: "http://127.0.0.1:1/api".into(),
        apex_ws_url: "ws://127.0.0.1:1".into(),
        bitfinex_rest_base_url: "http://127.0.0.1:1".into(),
        bitfinex_ws_url: "ws://127.0.0.1:1".into(),
        kucoin_rest_base_url: "http://127.0.0.1:1".into(),
        kucoin_futures_rest_base_url: "http://127.0.0.1:1".into(),
        kucoin_ws_url: "ws://127.0.0.1:1".into(),
        kucoin_futures_ws_url: "ws://127.0.0.1:1".into(),
        nado_gateway_base_url: "http://127.0.0.1:1".into(),
        nado_archive_base_url: "http://127.0.0.1:1".into(),
        nado_ws_url: "ws://127.0.0.1:1".into(),
    }
}

pub(in crate::exchanges::ccxt) fn provider_config(venue: Venue) -> ProviderConfig {
    ProviderConfig::new(venue, &config()).unwrap()
}

#[test]
fn only_hyperliquid_metadata_follows_the_configured_catalog_ttl() {
    let mut config = config();
    config.hyperliquid_catalog_ttl_ms = 300_000;
    for venue in Venue::ALL {
        let expected = if venue == Venue::Hyperliquid {
            Duration::from_secs(300)
        } else {
            Duration::from_secs(30)
        };
        assert_eq!(
            ProviderConfig::new(venue, &config).unwrap().catalog_ttl(),
            expected,
            "{}",
            venue.public_id()
        );
    }
    // A zero TTL would reload metadata on every request.
    config.hyperliquid_catalog_ttl_ms = 0;
    assert!(ProviderConfig::new(Venue::Hyperliquid, &config).is_err());
    assert!(ProviderConfig::new(Venue::Binance, &config).is_ok());
}

#[tokio::test]
async fn maintained_feed_refreshes_identity_without_freshening_held_rows() {
    let config = provider_config(Venue::Lighter);
    let watch = Arc::new(CatalogWatch::new(snapshot(1, &[0])));
    let prepared = feed()
        .prepare(watch.load(), &config, watch.clone())
        .await
        .unwrap();
    let spec = prepared.spec;
    let mut provider = LiveProvider::new(&spec, None);
    let (feed, _receiver) = new_feed(spec.clone(), Arc::new(Notify::new()), false);
    let mut current = ActiveFeed::new(feed);
    refresh_statistics_catalog(&mut provider, &mut current, &spec);
    let LiveProvider::Lighter(core) = &mut provider else {
        unreachable!()
    };
    core.tickers = value(json!({
        "M0/USDC:USDC":{"info":{"market_id":0,"mark_price":"1"}},
        "M1/USDC:USDC":{"info":{"market_id":1,"mark_price":"2"}}
    }));
    assert_eq!(
        statistics_update(&provider, &mut current, &spec)
            .unwrap()
            .len(),
        1
    );
    assert!(statistics_update(&provider, &mut current, &spec)
        .unwrap()
        .is_empty());
    watch.publish(snapshot(2, &[0, 1]));
    refresh_statistics_catalog(&mut provider, &mut current, &spec);
    let rows = statistics_update(&provider, &mut current, &spec).unwrap();
    assert_eq!(rows.len(), 1, "catalog refresh replayed the old row");
    assert_eq!(rows[0].market_id, r#"["lighterxyz","perp",null,null,"1"]"#);
    current.invalidate();
    refresh_statistics_catalog(&mut provider, &mut current, &spec);
    assert_eq!(
        statistics_update(&provider, &mut current, &spec)
            .unwrap()
            .len(),
        2,
        "new epoch must clear held row marks"
    );
    provider.clear_feed(&spec);
    assert!(provider.cache(&spec).as_map().unwrap().is_empty());
}
