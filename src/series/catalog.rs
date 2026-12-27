//! Every series there is, from what the providers say.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use super::types::{SeriesInfo, Source};

/// Whose figures a series is made of: one source, or several if it is computed.
#[derive(Debug, Clone, Default)]
pub(super) struct Credits(Vec<Source>);

impl Credits {
    pub fn of(source: Source) -> Self {
        Self(vec![source])
    }

    fn add(&mut self, others: &Self) {
        for source in &others.0 {
            if self.0.iter().all(|known| known.id != source.id) {
                self.0.push(*source);
            }
        }
    }

    pub fn id(&self) -> &'static str {
        match &self.0[..] {
            [source] => source.id,
            _ => "ferris",
        }
    }

    /// `CoinGecko and DefiLlama`.
    pub fn name(&self) -> String {
        let names: Vec<_> = self.0.iter().map(|source| source.name).collect();
        match names.split_last() {
            Some((last, [])) => last.to_string(),
            Some((last, others)) => format!("{} and {last}", others.join(", ")),
            None => String::new(),
        }
    }

    pub fn url(&self) -> &'static str {
        self.0.first().map_or("", |source| source.url)
    }

    pub fn credit(&self) -> String {
        let credits: Vec<_> = self.0.iter().map(|source| source.credit).collect();
        credits.join("; ")
    }
}

/// A series and who brings it.
pub(super) struct Row {
    pub info: SeriesInfo,
    /// Its place in the list of providers.
    pub provider: usize,
    pub credits: Credits,
}

#[derive(Default)]
pub(super) struct Catalog {
    /// Those of no coin first, else in the order of the providers.
    pub rows: Vec<Arc<Row>>,
    ids: HashMap<String, usize>,
    assets: HashSet<String>,
}

impl Catalog {
    /// `listed` are the series of each provider that is not switched off, with
    /// the provider's place.
    pub fn new(listed: Vec<(usize, Source, Vec<SeriesInfo>)>) -> Self {
        let mut rows = Vec::new();
        let mut computed = Vec::new();
        for (provider, source, series) in listed {
            for info in series {
                let row = Row {
                    credits: Credits::of(source),
                    provider,
                    info,
                };
                match row.info.inputs.is_empty() {
                    true => rows.push(row),
                    false => computed.push(row),
                }
            }
        }
        let ids: HashMap<_, _> = rows
            .iter()
            .enumerate()
            .map(|(at, row)| (row.info.id.clone(), at))
            .collect();
        for mut row in computed {
            let inputs = row.info.inputs.iter();
            let inputs: Option<Vec<&Row>> =
                inputs.map(|id| ids.get(id).map(|at| &rows[*at])).collect();
            let Some(inputs) = inputs else { continue };
            row.credits = Credits::default();
            for input in inputs {
                row.credits.add(&input.credits);
            }
            rows.push(row);
        }
        rows.sort_by_key(|row| row.info.asset.is_some());
        let mut catalog = Self::default();
        for row in rows {
            if catalog.ids.contains_key(&row.info.id) {
                tracing::error!(id = row.info.id, "two series have this id");
                continue;
            }
            catalog.ids.insert(row.info.id.clone(), catalog.rows.len());
            catalog.assets.extend(row.info.asset.clone());
            catalog.rows.push(Arc::new(row));
        }
        catalog
    }

    pub fn get(&self, id: &str) -> Option<&Arc<Row>> {
        self.ids.get(id).map(|at| &self.rows[*at])
    }

    pub fn has_asset(&self, coin: &str) -> bool {
        self.assets.contains(coin)
    }
}
