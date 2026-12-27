//! The asset class of builder markets, from `perpCategories`.
//!
//! One request covers every builder exchange. The answer rarely changes, so it
//! is kept for a catalog's lifetime: while statistics are watched, catalogs are
//! loaded every 30 seconds and share it.

use std::{collections::HashMap, sync::Arc, time::Duration};

use ccxt::{Params, Value};
use tokio::time::Instant;
use tracing::warn;

use crate::{
    exchanges::{
        ccxt::{
            statistics::acquisition::run_call,
            venue::{Provider, Venue},
        },
        traits::ExchangeError,
    },
    models::AssetClass,
};

pub(in crate::exchanges::ccxt) struct Categories {
    /// By native name, such as `xyz:GOLD`.
    pub classes: HashMap<String, AssetClass>,
    read_at: Instant,
}

/// `known` while it is younger than `lifetime`, else a new answer. If that
/// fails, the old one is used on, and the next load asks again.
pub(in crate::exchanges::ccxt) async fn refresh(
    mut provider: Provider,
    known: Option<Arc<Categories>>,
    lifetime: Duration,
) -> Option<Arc<Categories>> {
    if known
        .as_ref()
        .is_some_and(|known| known.read_at.elapsed() < lifetime)
    {
        return known;
    }
    let request = Params::new().with_str("type", "perpCategories");
    let answer = run_call(
        &mut provider,
        Venue::Hyperliquid,
        "public_post_info",
        vec![request.into_value_object()],
    )
    .await;
    match answer.and_then(|answer| parse(&answer)) {
        Ok(classes) => Some(Arc::new(Categories {
            classes,
            read_at: Instant::now(),
        })),
        Err(error) => {
            warn!(%error, "Hyperliquid's market categories could not be read");
            known
        }
    }
}

fn parse(answer: &Value) -> Result<HashMap<String, AssetClass>, ExchangeError> {
    let rows = answer.as_array().ok_or_else(|| {
        ExchangeError::UpstreamData("Hyperliquid perpCategories is not a list".into())
    })?;
    let class = |row: &Value| {
        let row = row.as_array()?;
        let name = row.first()?.as_str()?;
        Some((name.to_string(), asset_class(row.get(1)?.as_str()?)?))
    };
    Ok(rows.iter().filter_map(class).collect())
}

/// Deployers write the category themselves, and not all alike.
fn asset_class(category: &str) -> Option<AssetClass> {
    match category.trim().to_ascii_lowercase().as_str() {
        "crypto" => Some(AssetClass::Crypto),
        "stock" | "stocks" => Some(AssetClass::Stock),
        "index" | "indices" => Some(AssetClass::Index),
        "commodity" | "commodities" => Some(AssetClass::Commodity),
        "fx" => Some(AssetClass::Fx),
        "preipo" => Some(AssetClass::PreIpo),
        "rates" => Some(AssetClass::Rates),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn spellings_fold_and_unknown_categories_are_left_out() {
        let answer = Value::from_json(&json!([
            ["xyz:TSLA", "stocks"],
            ["para:ANTH", "stock"],
            ["km:EUR", "FX"],
            ["xyz:JPY", "fx"],
            ["io:OAI", "preipo"],
            ["para:10Y", "rates"],
            ["mkts:US500", "indices"],
            ["xyz:GOLD", "commodities"],
            ["flx:XMR", "crypto"],
            ["new:ART", "paintings"],
            ["broken"]
        ]));
        let classes = parse(&answer).unwrap();
        assert_eq!(classes.len(), 9);
        assert_eq!(classes["xyz:TSLA"], classes["para:ANTH"]);
        assert_eq!(classes["km:EUR"], AssetClass::Fx);
        assert_eq!(classes["xyz:JPY"], AssetClass::Fx);
        assert_eq!(classes["io:OAI"], AssetClass::PreIpo);
        assert_eq!(classes["para:10Y"], AssetClass::Rates);
        assert_eq!(classes["mkts:US500"], AssetClass::Index);
        assert_eq!(classes["xyz:GOLD"], AssetClass::Commodity);
        assert!(parse(&Value::from_json(&json!({"error": "no"}))).is_err());
    }
}
