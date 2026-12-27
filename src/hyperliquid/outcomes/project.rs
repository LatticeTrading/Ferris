//! From Hyperliquid's own words to markets: a question or an outcome names a
//! template, whose text has holes, and a description that fills them
//! (`perp:BTC|target:55000|time:20270101-0000`). What Hyperliquid deploys
//! itself is called `Recurring` and says its class instead.

use std::collections::{HashMap, HashSet};

use chrono::NaiveDateTime;
use serde::{de::IgnoredAny, Deserialize, Serialize};
use serde_json::Value;

use crate::{
    coins,
    hyperliquid::info::{number, unexpected, InfoError},
    models::{AssetClass, UnifiedMarketType},
    recorder::six_digits,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Group {
    Rates,
    Price,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    /// What a central bank does at its next meeting. The outcomes are always an
    /// increase, no change and a decrease, in this order, and `expires_at` is
    /// when it is due.
    Decision,
    /// Whether a price reaches a level at any time before expiry.
    Touch,
    /// Whether it is above the level at expiry.
    Above,
    /// Which of several ranges something falls in.
    Bucket,
    /// Pays the more, the higher the price is between two bounds.
    Range,
    Other,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Outcome {
    /// Of the side that says it happens, as in the coin `#660630`.
    pub id: String,
    pub name: String,
    /// The mid, and in a question its share of the sum of all mids.
    pub probability: Option<f64>,
    /// `None` where nobody quotes both sides.
    pub mid: Option<f64>,
    pub change24h: Option<f64>,
    /// USDC, both sides.
    pub volume24h: Option<f64>,
    /// Of the side that says it happens.
    pub shares: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Market {
    /// `q816` for a question, `o53892` for an outcome of its own.
    pub id: String,
    pub group: Group,
    #[serde(rename = "type")]
    pub kind: Kind,
    /// Who decides, for a decision.
    #[serde(skip)]
    pub institution: Option<String>,
    pub title: String,
    /// The coin, as [`coins::of`] calls it.
    pub asset: Option<String>,
    /// The perpetual it settles on, by Hyperliquid's own name: `xyz:GOLD`.
    pub perp: Option<String>,
    pub level: Option<f64>,
    pub low: Option<f64>,
    pub high: Option<f64>,
    pub implied_price: Option<f64>,
    /// ms.
    pub expires_at: Option<i64>,
    pub outcomes: Vec<Outcome>,
}

#[derive(Deserialize)]
pub(super) struct Meta {
    outcomes: Vec<RawOutcome>,
    #[serde(default)]
    questions: Vec<RawQuestion>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawOutcome {
    outcome: u64,
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    side_specs: Vec<Side>,
}

#[derive(Deserialize)]
struct Side {
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawQuestion {
    question: u64,
    name: String,
    #[serde(default)]
    description: String,
    /// Wins when none of the named ones does. Nobody trades it.
    fallback_outcome: Option<u64>,
    #[serde(default)]
    named_outcomes: Vec<u64>,
    #[serde(default)]
    settled_named_outcomes: Vec<u64>,
}

impl Meta {
    pub fn check(self) -> Result<Self, InfoError> {
        match self.outcomes.is_empty() {
            true => Err(unexpected("outcomeMeta", "no outcomes")),
            false => Ok(self),
        }
    }
}

#[derive(Deserialize)]
pub(super) struct RawTemplate {
    id: String,
    name: String,
    #[serde(default)]
    role: Value,
}

/// The text of each template, by its id.
pub(super) struct Templates(HashMap<String, Template>);

struct Template {
    text: String,
    /// It is a possible result of a question and no market of its own.
    is_part: bool,
}

impl Templates {
    pub fn project(raw: Vec<RawTemplate>) -> Result<Self, InfoError> {
        if raw.is_empty() {
            return Err(unexpected("outcomeTemplates", "no templates"));
        }
        let templates = raw.into_iter().map(|raw| {
            let is_part = raw.role.get("questionOutcome").is_some();
            let text = raw.name;
            (raw.id, Template { text, is_part })
        });
        Ok(Self(templates.collect()))
    }

    fn is_part(&self, id: &str) -> bool {
        self.0.get(id).is_some_and(|template| template.is_part)
    }

    /// The template's text with its holes filled. One that is not known yet, or
    /// misses something, goes by its id.
    fn text(&self, id: &str, fields: &Fields) -> String {
        let text = self
            .0
            .get(id)
            .and_then(|template| fields.fill(&template.text));
        text.unwrap_or_else(|| id.to_string())
    }
}

/// What the outcomes trade at now, by coin without its `#`.
pub(super) struct Quotes(HashMap<String, Quote>);

#[derive(Default)]
struct Quote {
    mid: Option<f64>,
    before: Option<f64>,
    volume: Option<f64>,
    shares: Option<f64>,
}

/// The reply of `spotMetaAndAssetCtxs`: the spot markets, then a row for each
/// coin, outcomes included.
pub(super) type SpotContexts = (IgnoredAny, Vec<Value>);

/// Whether a mid is nobody's opinion. Without any quote Hyperliquid marks a
/// share at 0.5, and where nobody has traded yet and somebody bids next to
/// nothing and asks next to a dollar, the mid says the same.
fn is_placeholder(mid: f64, context: &Value) -> bool {
    let is_zero = |key| number(context, key).is_none_or(|value| value == 0.0);
    mid == 0.5
        && number(context, "markPx") == Some(0.5)
        && is_zero("prevDayPx")
        && is_zero("dayNtlVlm")
}

impl Quotes {
    pub fn project((_, contexts): SpotContexts) -> Result<Self, InfoError> {
        let quotes: HashMap<_, _> = contexts
            .iter()
            .filter_map(|context| {
                let id = context["coin"].as_str()?.strip_prefix('#')?;
                let figure = |key| number(context, key);
                let quote = Quote {
                    mid: figure("midPx").filter(|mid| !is_placeholder(*mid, context)),
                    before: figure("prevDayPx").filter(|price| *price > 0.0),
                    volume: figure("dayNtlVlm"),
                    shares: figure("circulatingSupply"),
                };
                Some((id.to_string(), quote))
            })
            .collect();
        match quotes.is_empty() {
            true => Err(unexpected("spotMetaAndAssetCtxs", "no outcomes")),
            false => Ok(Self(quotes)),
        }
    }

    /// The side that says it happens is 0, the other 1.
    fn outcome(&self, number: u64, name: String) -> Outcome {
        let (yes, no) = (format!("{number}0"), format!("{number}1"));
        let other_volume = self.0.get(&no).and_then(|quote| quote.volume);
        let nothing = Quote::default();
        let quote = self.0.get(&yes).unwrap_or(&nothing);
        let moved = quote.mid.zip(quote.before);
        Outcome {
            id: yes,
            name,
            probability: quote.mid,
            mid: quote.mid,
            change24h: moved.map(|(now, before)| rounded(now - before)),
            volume24h: quote
                .volume
                .zip(other_volume)
                .map(|(yes, no)| rounded(yes + no)),
            shares: quote.shares,
        }
    }
}

/// Without the noise of a calculation.
fn rounded(value: f64) -> f64 {
    (value * 1e6).round() / 1e6
}

/// A description: `key:value` pairs with `|` between them. Some values have a
/// `:` themselves, some a space at the end.
struct Fields<'a>(HashMap<&'a str, &'a str>);

impl<'a> Fields<'a> {
    fn read(descriptions: impl IntoIterator<Item = &'a str>) -> Self {
        let pairs = descriptions.into_iter().flat_map(|text| text.split('|'));
        let pairs = pairs.filter_map(|pair| pair.split_once(':'));
        Self(
            pairs
                .map(|(key, value)| (key.trim(), value.trim()))
                .collect(),
        )
    }

    fn get(&self, key: &str) -> Option<&'a str> {
        self.0.get(key).copied()
    }

    fn number(&self, key: &str) -> Option<f64> {
        let number: f64 = self.get(key)?.parse().ok()?;
        number.is_finite().then_some(number)
    }

    /// `None` when a hole stays open.
    fn fill(&self, text: &str) -> Option<String> {
        let mut filled = String::with_capacity(text.len() * 2);
        let mut rest = text;
        while let Some((before, after)) = rest.split_once('{') {
            let (key, after) = after.split_once('}')?;
            filled.push_str(before);
            filled.push_str(&self.words(key)?);
            rest = after;
        }
        filled.push_str(rest);
        // `BTC above 49000 at …?` is a title here and no question.
        filled.truncate(filled.trim_end_matches('?').len());
        Some(filled)
    }

    fn words(&self, key: &str) -> Option<String> {
        let value = self.get(key)?;
        Some(match time(value) {
            Some(time) => time.format("%-d %b %Y %H:%M UTC").to_string(),
            None if key == "perp" => ticker(value).to_string(),
            None => value.to_string(),
        })
    }

    /// When it is decided: the time it is about, not the last day to settle it.
    fn expires_at(&self) -> Option<i64> {
        let named = [
            "scheduledDecision",
            "time",
            "expiry",
            "dateTime",
            "deadline",
            "listingDeadline",
            "resolutionDeadline",
        ];
        let at = named.iter().find_map(|key| time(self.get(key)?));
        at.map(|at| at.and_utc().timestamp_millis())
    }
}

/// `20270101-0000`, UTC.
fn time(text: &str) -> Option<NaiveDateTime> {
    NaiveDateTime::parse_from_str(text, "%Y%m%d-%H%M").ok()
}

/// A perpetual without its builder: `xyz:GOLD` is `GOLD`.
fn ticker(perp: &str) -> &str {
    perp.split_once(':').map_or(perp, |(_builder, name)| name)
}

fn coin(perp: &str) -> String {
    const EXCHANGE: &str = "hyperliquid";
    let name = ticker(perp);
    let class = match name == perp {
        true => Some(AssetClass::Crypto),
        // Builders list few coins. What no table knows, and a ticker that is
        // both, is a stock.
        false => coins::class_of(EXCHANGE, perp, name, UnifiedMarketType::Perp)
            .or(Some(AssetClass::Stock)),
    };
    coins::of(EXCHANGE, perp, name, class).coin
}

/// What a market is about, without its outcomes.
struct Subject {
    group: Group,
    kind: Kind,
    institution: Option<String>,
    title: String,
    perp: Option<String>,
    level: Option<f64>,
    bounds: Option<(f64, f64)>,
}

impl Subject {
    fn of_template(id: &str, title: String, fields: &Fields) -> Self {
        let perp = fields.get("perp").map(String::from);
        let level = |key| perp.is_some().then(|| fields.number(key)).flatten();
        let mut subject = Self {
            group: match id.starts_with("policyRate") {
                true => Group::Rates,
                false => Group::Other,
            },
            kind: Kind::Other,
            institution: fields.get("institution").map(String::from),
            title,
            perp: perp.clone(),
            level: None,
            bounds: None,
        };
        match id {
            "policyRateDecision" => subject.kind = Kind::Decision,
            "policyRateLadder" => subject.kind = Kind::Bucket,
            "priceTouch" => {
                subject.level = level("target");
                subject.kind = Kind::Touch;
            }
            "binaryPrice" => {
                subject.level = level("threshold");
                subject.kind = Kind::Above;
            }
            "scalarPrice" => {
                subject.bounds = level("low").zip(level("high"));
                subject.kind = Kind::Range;
            }
            _ => {}
        }
        if subject.perp.is_some() {
            subject.group = Group::Price;
        }
        subject
    }

    fn of_class(fields: &Fields) -> Self {
        let class = fields.get("class").unwrap_or("recurring");
        let perp = fields.get("underlying").map(String::from);
        let name = perp.as_deref().map_or("", ticker);
        let at = fields.words("expiry").unwrap_or_default();
        let level = fields.number("targetPrice");
        let (kind, title) = match class {
            "priceBinary" => (
                Kind::Above,
                format!(
                    "{name} above {} at {at}",
                    fields.get("targetPrice").unwrap_or("?")
                ),
            ),
            "priceBucket" => (Kind::Bucket, format!("{name} price at {at}")),
            other => (Kind::Other, format!("{name} {other} at {at}")),
        };
        Self {
            group: match perp.is_some() {
                true => Group::Price,
                false => Group::Other,
            },
            kind,
            institution: None,
            title: title.trim().to_string(),
            perp,
            level,
            bounds: None,
        }
    }

    fn market(self, id: String, expires_at: Option<i64>, mut outcomes: Vec<Outcome>) -> Market {
        let mut implied_price = None;
        if self.kind == Kind::Range {
            let mid = outcomes.first().and_then(|outcome| outcome.mid);
            implied_price = self
                .bounds
                .zip(mid)
                .map(|((low, high), mid)| six_digits(low + mid * (high - low)));
            for outcome in &mut outcomes {
                outcome.probability = None;
            }
        }
        Market {
            id,
            group: self.group,
            kind: self.kind,
            institution: self.institution,
            title: self.title,
            asset: self.perp.as_deref().map(coin),
            perp: self.perp,
            level: self.level,
            low: self.bounds.map(|(low, _)| low),
            high: self.bounds.map(|(_, high)| high),
            implied_price,
            expires_at,
            outcomes,
        }
    }
}

/// Which template a name stands for: `template:priceTouch`.
fn template(name: &str) -> Option<&str> {
    name.strip_prefix("template:")
}

const RECURRING: &str = "Recurring";

/// Sports, and rounds of five minutes on a price of another place.
fn is_left_out(template: &str) -> bool {
    template.starts_with("sports") || template == "binaryPriceExternal"
}

/// The name of `index:1` between the thresholds `48246,50215`.
fn bucket(description: &str, fields: &Fields) -> Option<String> {
    let index: usize = Fields::read([description]).get("index")?.parse().ok()?;
    let thresholds: Vec<_> = fields.get("priceThresholds")?.split(',').collect();
    let above = index.checked_sub(1).and_then(|at| thresholds.get(at));
    match (above, thresholds.get(index)) {
        (None, Some(high)) => Some(format!("Below {high}")),
        (Some(low), Some(high)) => Some(format!("{low} to {high}")),
        (Some(low), None) => Some(format!("{low} or above")),
        (None, None) => None,
    }
}

/// Divides the probabilities by their sum, or drops them if one is missing.
fn share_out(outcomes: &mut [Outcome], is_whole: bool) {
    let mids = outcomes.iter().map(|outcome| outcome.mid);
    let sum = mids.sum::<Option<f64>>();
    let sum = sum.filter(|sum| is_whole && *sum > 0.0);
    for outcome in outcomes {
        outcome.probability = outcome.mid.zip(sum).map(|(mid, sum)| rounded(mid / sum));
    }
}

fn question(
    raw: &RawQuestion,
    outcomes: &HashMap<u64, &RawOutcome>,
    templates: &Templates,
    quotes: &Quotes,
) -> Option<Market> {
    let fields = Fields::read([raw.description.as_str()]);
    let subject = match template(&raw.name) {
        Some(id) if is_left_out(id) => return None,
        Some(id) => Subject::of_template(id, templates.text(id, &fields), &fields),
        None if raw.name == RECURRING => Subject::of_class(&fields),
        None => Subject::of_template("", raw.name.clone(), &fields),
    };
    let named = raw.named_outcomes.iter();
    let open: Vec<_> = named
        .filter(|id| !raw.settled_named_outcomes.contains(id))
        .collect();
    let mut rows: Vec<_> =
        open.iter()
            .filter_map(|id| {
                let outcome = *outcomes.get(id)?;
                let template = template(&outcome.name);
                let name = match template {
                    Some(id) => {
                        let texts = [raw.description.as_str(), &outcome.description];
                        templates.text(id, &Fields::read(texts))
                    }
                    None => bucket(&outcome.description, &fields)
                        .unwrap_or_else(|| outcome.name.clone()),
                };
                Some((template, quotes.outcome(**id, name)))
            })
            .collect();
    if subject.kind == Kind::Decision {
        rows.sort_by_key(|(template, _)| match template {
            Some("policyRateIncrease") => 0,
            Some("policyRateNoChange") => 1,
            _ => 2,
        });
    }
    let mut rows: Vec<_> = rows.into_iter().map(|(_, outcome)| outcome).collect();
    if rows.is_empty() {
        return None;
    }
    let is_whole = rows.len() == open.len();
    share_out(&mut rows, is_whole);
    let id = format!("q{}", raw.question);
    Some(subject.market(id, fields.expires_at(), rows))
}

fn standalone(raw: &RawOutcome, templates: &Templates, quotes: &Quotes) -> Option<Market> {
    let fields = Fields::read([raw.description.as_str()]);
    let subject = match template(&raw.name) {
        Some(id) if is_left_out(id) || templates.is_part(id) => return None,
        Some(id) => Subject::of_template(id, templates.text(id, &fields), &fields),
        None if raw.name == RECURRING => Subject::of_class(&fields),
        // What is left of a question that is gone.
        None if raw.description == "other" || raw.description.starts_with("index:") => {
            return None;
        }
        None => Subject::of_template("", raw.name.clone(), &fields),
    };
    let side = raw.side_specs.first().map_or("Yes", |side| &side.name);
    let side = side.strip_prefix("template:").unwrap_or(side);
    let side = fields.fill(side).unwrap_or_else(|| side.to_string());
    let outcomes = vec![quotes.outcome(raw.outcome, side)];
    let id = format!("o{}", raw.outcome);
    Some(subject.market(id, fields.expires_at(), outcomes))
}

/// Every open market at `now` (ms), by group, expiry, coin and level. One about
/// a price is over at its expiry, though it settles some minutes later.
pub(super) fn markets(
    meta: &Meta,
    templates: &Templates,
    quotes: &Quotes,
    now: i64,
) -> Vec<Market> {
    let outcomes: HashMap<_, _> = meta.outcomes.iter().map(|raw| (raw.outcome, raw)).collect();
    let parts: HashSet<u64> = meta
        .questions
        .iter()
        .flat_map(|raw| raw.named_outcomes.iter().chain(&raw.fallback_outcome))
        .copied()
        .collect();
    let questions = meta
        .questions
        .iter()
        .filter_map(|raw| question(raw, &outcomes, templates, quotes));
    let alone = meta
        .outcomes
        .iter()
        .filter(|raw| !parts.contains(&raw.outcome))
        .filter_map(|raw| standalone(raw, templates, quotes));
    let is_open = |market: &Market| {
        market.group != Group::Price || market.expires_at.is_none_or(|expires| expires > now)
    };
    let mut markets: Vec<_> = questions.chain(alone).filter(is_open).collect();
    markets.sort_by(|a, b| {
        let first = |market: &Market| {
            let expires_at = market.expires_at.unwrap_or(i64::MAX);
            (market.group, expires_at)
        };
        let level = |market: &Market| market.level.or(market.low).unwrap_or(0.0);
        first(a)
            .cmp(&first(b))
            .then_with(|| a.asset.cmp(&b.asset))
            .then_with(|| level(a).total_cmp(&level(b)))
            .then_with(|| a.id.cmp(&b.id))
    });
    markets
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_description_fills_the_text_and_keeps_its_colons() {
        let fields = Fields::read(["perp:xyz:GOLD|target:3400|time:20270101-0000|by:A |x"]);
        let fill = |text| fields.fill(text);
        assert_eq!(
            fill("{perp} touches {target} by {time}?").as_deref(),
            Some("GOLD touches 3400 by 1 Jan 2027 00:00 UTC")
        );
        assert_eq!(fill("{by}.").as_deref(), Some("A."));
        assert_eq!(fill("{nobody}"), None);
        assert_eq!(fields.expires_at(), Some(1_798_761_600_000));
    }

    #[test]
    fn a_perpetual_goes_by_the_coin_of_every_other_route() {
        assert_eq!(coin("BTC"), "BTC");
        assert_eq!(coin("kPEPE"), "PEPE");
        assert_eq!(coin("xyz:GOLD"), "XAU");
        assert_eq!(coin("xyz:STX"), "STX.stock");
        assert_eq!(coin("STX"), "STX");
        assert_eq!(coin("xyz:NOSUCH"), "NOSUCH");
    }

    #[test]
    fn a_bucket_is_named_by_the_thresholds_around_it() {
        let fields = Fields::read(["class:priceBucket|priceThresholds:48246,50215"]);
        let name = |index| bucket(&format!("index:{index}"), &fields);
        assert_eq!(name(0).as_deref(), Some("Below 48246"));
        assert_eq!(name(1).as_deref(), Some("48246 to 50215"));
        assert_eq!(name(2).as_deref(), Some("50215 or above"));
        assert_eq!(name(3), None);
    }
}
