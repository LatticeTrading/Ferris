//! What each exchange keeps of its past, and how it is asked: one small
//! function each. Every open interest leaves here counted on one side, in the
//! unit the live figure is stored in, at the moment it was true. A row's time
//! is that moment on all but Extended: compared with a recording of each
//! minute, 2026-12-27.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use reqwest::{header::RETRY_AFTER, Client, RequestBuilder};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};

use super::Target;
use crate::{
    config::Config,
    exchanges::{
        budget::{Ban, Budget, BINANCE_FUTURES_DATA},
        open_interest::number,
        phoenix,
    },
    recorder::{StoreError, Unit, DAY, HOUR, MINUTE},
};

const MARK: i64 = 5 * MINUTE;
const TIMEOUT: Duration = Duration::from_secs(30);
/// Waits before a request without an answer is sent again.
const AGAIN: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(20)];
/// After a 403: firewalls block for longer than limits do.
const BLOCKED: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Binance,
    Bybit,
    Kucoin,
    Extended,
    Phoenix,
    Nado,
    Bitfinex,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Reach {
    /// The last so many ms.
    Last(i64),
    /// Since this time, ms: just before the exchange's own first value.
    Since(i64),
}

pub(super) struct Source {
    pub id: &'static str,
    pub kind: Kind,
    pub base: String,
    /// The statistics requests that name its markets.
    pub lists: Vec<Value>,
    pub budget: Arc<Budget>,
    /// Requests under way at a time, so that a slow answer keeps the pace.
    pub flights: usize,
    /// Markets in one request.
    pub batch: usize,
    pub reach: Reach,
}

pub(super) fn all(config: &Config) -> Vec<Source> {
    let one = |id, kind, base: &str, reach, budget| Source {
        id,
        kind,
        base: base.trim_end_matches('/').into(),
        lists: vec![json!({})],
        budget,
        flights: 2,
        batch: 1,
        reach,
    };
    let budget = |limit, seconds, background| {
        Arc::new(Budget::new(limit, Duration::from_secs(seconds), background))
    };
    vec![
        one(
            "binance",
            Kind::Binance,
            &config.binance_base_url,
            // It refuses a start older than 30 days, also by the seconds that a
            // request waits for its turn.
            Reach::Last(30 * DAY - HOUR),
            BINANCE_FUTURES_DATA.clone(),
        ),
        Source {
            lists: vec![
                json!({"category": "linear"}),
                json!({"category": "inverse"}),
            ],
            flights: 4,
            ..one(
                "bybit",
                Kind::Bybit,
                &config.bybit_base_url,
                Reach::Last(365 * DAY),
                budget(600, 5, 300),
            )
        },
        Source {
            // Without a type the spot market would come too.
            lists: vec![json!({"type": "swap"})],
            flights: 4,
            ..one(
                "kucoin",
                Kind::Kucoin,
                &config.kucoin_rest_base_url,
                Reach::Last(7 * DAY),
                // Each costs 10 of 2,000 in 30 s.
                budget(200, 30, 300),
            )
        },
        one(
            "extended",
            Kind::Extended,
            &config.extended_rest_base_url,
            // 2025-07-01
            Reach::Since(1_751_328_000_000),
            budget(1_000, 60, 120),
        ),
        one(
            "phoenix",
            Kind::Phoenix,
            &phoenix::api_url(),
            // 2025-11-01
            Reach::Since(1_761_955_200_000),
            budget(120, 60, 60),
        ),
        Source {
            // A request may ask for 2,000 pairs of product and time, and costs
            // a weight of 20 then, of 400 in 10 s.
            batch: 4,
            ..one(
                "nado",
                Kind::Nado,
                &config.nado_archive_base_url,
                // Its first snapshot, 2025-11-17 15:29. It refuses requests
                // that end before that.
                Reach::Since(1_763_393_400_000),
                budget(20, 10, 60),
            )
        },
        one(
            "bitfinex",
            Kind::Bitfinex,
            &config.bitfinex_rest_base_url,
            Reach::Last(30 * DAY),
            budget(90, 60, 20),
        ),
    ]
}

/// One moment of a market.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Sample {
    /// ms.
    pub time: i64,
    /// One side, in the target's unit.
    pub open_interest: Option<f64>,
    pub mark: Option<f64>,
    pub index: Option<f64>,
}

pub(super) struct Page {
    /// One list for each market asked for.
    pub samples: Vec<Vec<Sample>>,
    /// The page has everything from here on, ms.
    pub reached: i64,
}

#[derive(Debug, PartialEq)]
pub(super) enum Failure {
    /// The exchange has no past for this market, or not in this form.
    Rejected(String),
    /// Worth another try later.
    Trouble(String),
}

impl From<StoreError> for Failure {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Invalid(_) => Self::Rejected(error.to_string()),
            _ => Self::Trouble(error.to_string()),
        }
    }
}

/// What the body of a `200` can still say.
enum Verdict {
    Fine,
    /// The rate limit.
    Refused,
    Rejected(String),
}

pub(super) struct Http {
    client: Client,
    budget: Arc<Budget>,
    ban: Arc<Ban>,
    id: &'static str,
}

impl Http {
    pub fn new(source: &Source, ban: Arc<Ban>) -> reqwest::Result<Self> {
        let client = Client::builder()
            .user_agent("ferris-market-data-backend/past")
            .timeout(TIMEOUT)
            .build()?;
        Ok(Self {
            client,
            budget: source.budget.clone(),
            ban,
            id: source.id,
        })
    }

    /// Sends a request in its turn. A refusal for the rate is waited out,
    /// however long it takes.
    async fn ask<T: DeserializeOwned>(
        &self,
        request: RequestBuilder,
        verdict: impl Fn(&T) -> Verdict,
    ) -> Result<T, Failure> {
        let mut waits = AGAIN.into_iter();
        loop {
            self.ban.over().await;
            self.budget.background().await;
            if self.ban.until().is_some() {
                continue;
            }
            let request = request.try_clone().expect("the body is in memory");
            let trouble = match request.send().await {
                Err(error) => error.without_url().to_string(),
                Ok(response) => {
                    let status = response.status().as_u16();
                    let retry_after = response
                        .headers()
                        .get(RETRY_AFTER)
                        .and_then(|value| value.to_str().ok()?.trim().parse().ok())
                        .map(Duration::from_secs)
                        .or((status == 403).then_some(BLOCKED));
                    match response.text().await {
                        Err(error) => error.without_url().to_string(),
                        Ok(text) => {
                            let mut refused = matches!(status, 403 | 418 | 429)
                                || (status >= 400 && text.contains("ratelimit"));
                            if status == 200 {
                                match serde_json::from_str::<T>(&text) {
                                    Ok(body) => match verdict(&body) {
                                        Verdict::Fine => {
                                            self.budget.answered();
                                            return Ok(body);
                                        }
                                        Verdict::Rejected(message) => {
                                            self.budget.answered();
                                            return Err(Failure::Rejected(message));
                                        }
                                        Verdict::Refused => refused = true,
                                    },
                                    Err(error) => {
                                        return Err(Failure::Trouble(format!(
                                            "unexpected answer: {error}"
                                        )))
                                    }
                                }
                            }
                            if status == 418 {
                                self.ban.banned(retry_after);
                            }
                            if refused {
                                let seconds = self.budget.refused(retry_after).as_secs();
                                tracing::warn!(
                                    exchange = self.id,
                                    status,
                                    seconds,
                                    "refused while fetching the past; waiting"
                                );
                                continue;
                            }
                            let said: String = text.chars().take(200).collect();
                            let message = format!("HTTP {status}: {said}");
                            if (400..500).contains(&status) {
                                self.budget.answered();
                                return Err(Failure::Rejected(message));
                            }
                            message
                        }
                    }
                }
            };
            match waits.next() {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Err(Failure::Trouble(trouble)),
            }
        }
    }
}

/// What a page covers.
#[derive(Clone, Copy)]
struct Span {
    /// ms, inclusive.
    from: i64,
    /// ms, exclusive.
    until: i64,
    /// Between two values, ms.
    step: i64,
}

impl Source {
    /// Nothing before this is asked for.
    pub fn floor(&self, now: i64) -> i64 {
        match self.reach {
            Reach::Last(length) => now - length,
            Reach::Since(time) => time,
        }
    }

    /// Between two values of the page that ends at `until`.
    pub fn step(&self, until: i64, now: i64) -> i64 {
        match self.kind {
            Kind::Extended | Kind::Phoenix => HOUR,
            Kind::Bybit if until <= now - BYBIT_FINE => HOUR,
            _ => MARK,
        }
    }

    /// The newest page before `until`, but nothing before `floor`.
    pub async fn page(
        &self,
        http: &Http,
        targets: &[Target],
        floor: i64,
        until: i64,
        now: i64,
    ) -> Result<Page, Failure> {
        let step = self.step(until, now);
        let rows = match self.kind {
            Kind::Binance | Kind::Nado => 500,
            Kind::Bybit | Kind::Kucoin => 200,
            Kind::Extended => 1_000,
            Kind::Phoenix => 10_000,
            // As many as there are; it says itself how far it got.
            Kind::Bitfinex => 30 * DAY / step,
        };
        let mut from = floor.max(until - rows * step);
        if self.kind == Kind::Bybit && step == MARK {
            from = from.max(now - BYBIT_FINE);
        }
        let span = Span { from, until, step };
        let one = async {
            let target = &targets[0];
            match self.kind {
                Kind::Binance => binance(http, &self.base, target, span).await,
                Kind::Bybit => bybit(http, &self.base, target, span).await,
                Kind::Kucoin => kucoin(http, &self.base, target, span).await,
                Kind::Extended => extended(http, &self.base, target, span).await,
                _ => phoenix(http, &self.base, target, span).await,
            }
        };
        match self.kind {
            Kind::Nado => Ok(Page {
                samples: nado(http, &self.base, targets, span).await?,
                reached: from,
            }),
            Kind::Bitfinex => bitfinex(http, &self.base, &targets[0], span).await,
            _ => Ok(Page {
                samples: vec![one.await?],
                reached: from,
            }),
        }
    }
}

fn price(value: Option<f64>) -> Option<f64> {
    value.filter(|price| *price > 0.0)
}

/// Snapshots taken at any time, on 5-minute marks: each mark gets the last one
/// before it that is less than 5 minutes old.
fn on_marks(mut samples: Vec<Sample>) -> Vec<Sample> {
    samples.sort_by_key(|sample| sample.time);
    let mut marks = BTreeMap::new();
    for sample in samples {
        let time = (sample.time + MARK - 1).div_euclid(MARK) * MARK;
        marks.insert(time, Sample { time, ..sample });
    }
    marks.into_values().collect()
}

/// `openInterestHist` keeps 30 days. Its value at the mark price is in the same
/// row, so the price is value ÷ amount.
async fn binance(
    http: &Http,
    base: &str,
    target: &Target,
    span: Span,
) -> Result<Vec<Sample>, Failure> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Row {
        sum_open_interest: Value,
        sum_open_interest_value: Value,
        timestamp: i64,
    }
    let request = http
        .client
        .get(format!("{base}/futures/data/openInterestHist"))
        .query(&[("symbol", target.native_id.as_str()), ("period", "5m")])
        .query(&[
            ("limit", 500),
            ("startTime", span.from),
            ("endTime", span.until - 1),
        ]);
    let rows: Vec<Row> = http.ask(request, |_| Verdict::Fine).await?;
    Ok(rows
        .iter()
        .map(|row| {
            let coins = number(&row.sum_open_interest);
            let value = number(&row.sum_open_interest_value);
            Sample {
                time: row.timestamp,
                open_interest: coins,
                mark: price(
                    coins
                        .filter(|coins| *coins > 0.0)
                        .and_then(|coins| Some(value? / coins)),
                ),
                index: None,
            }
        })
        .collect())
}

/// Bybit's last 30 days are fetched at 5 minutes, what is older at an hour.
const BYBIT_FINE: i64 = 30 * DAY;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitRow {
    open_interest: Value,
    #[serde(default)]
    single_open_interest: Value,
    timestamp: Value,
}

impl BybitRow {
    fn single(&self) -> Option<f64> {
        number(&self.single_open_interest)
    }
}

/// `singleOpenInterest` counts one side. `openInterest` counts both, in the
/// whole past that was looked at (since August 2022, always exactly twice), but
/// a row without the single figure is halved only if a neighbour shows that.
async fn bybit(
    http: &Http,
    base: &str,
    target: &Target,
    span: Span,
) -> Result<Vec<Sample>, Failure> {
    let rows = bybit_rows(http, base, target, span).await?;
    let mut divisor = None;
    if rows.iter().any(|row| row.single().is_none()) {
        divisor = bybit_divisor(&rows);
        if divisor.is_none() {
            let until = crate::proxy_cache::now_ms() as i64 + 1;
            let last_hour = Span {
                from: until - HOUR,
                until,
                step: MARK,
            };
            divisor = bybit_divisor(&bybit_rows(http, base, target, last_hour).await?);
        }
    }
    Ok(rows
        .iter()
        .filter_map(|row| {
            Some(Sample {
                time: number(&row.timestamp)? as i64,
                open_interest: row
                    .single()
                    .or_else(|| Some(number(&row.open_interest)? / divisor?)),
                ..Sample::default()
            })
        })
        .collect())
}

async fn bybit_rows(
    http: &Http,
    base: &str,
    target: &Target,
    span: Span,
) -> Result<Vec<BybitRow>, Failure> {
    #[derive(Default, Deserialize)]
    struct List {
        #[serde(default)]
        list: Vec<BybitRow>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Body {
        ret_code: i64,
        #[serde(default)]
        ret_msg: String,
        #[serde(default)]
        result: List,
    }
    let category = match target.unit {
        Unit::Coins => "linear",
        Unit::Dollars => "inverse",
    };
    let interval = if span.step == HOUR { "1h" } else { "5min" };
    let request = http
        .client
        .get(format!("{base}/v5/market/open-interest"))
        .query(&[
            ("category", category),
            ("symbol", &target.native_id),
            ("intervalTime", interval),
        ])
        .query(&[
            ("limit", 200),
            ("startTime", span.from),
            ("endTime", span.until - 1),
        ]);
    let body: Body = http
        .ask(request, |body: &Body| match body.ret_code {
            0 => Verdict::Fine,
            10_006 | 10_018 => Verdict::Refused,
            code => Verdict::Rejected(format!("{code}: {}", body.ret_msg)),
        })
        .await?;
    Ok(body.result.list)
}

/// How often `openInterest` counts a contract, by the rows that have both.
fn bybit_divisor(rows: &[BybitRow]) -> Option<f64> {
    rows.iter().find_map(|row| {
        let ratio = number(&row.open_interest)? / row.single()?;
        [1.0, 2.0]
            .into_iter()
            .find(|sides| (ratio / sides - 1.0).abs() < 0.01)
    })
}

/// Lots, as the live figure, and like that one stored as it comes: which sides
/// they count is not known.
async fn kucoin(
    http: &Http,
    base: &str,
    target: &Target,
    span: Span,
) -> Result<Vec<Sample>, Failure> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Row {
        open_interest: Value,
        ts: i64,
    }
    #[derive(Deserialize)]
    struct Body {
        code: String,
        #[serde(default)]
        msg: String,
        #[serde(default)]
        data: Option<Vec<Row>>,
    }
    let size = target
        .contract_size
        .ok_or_else(|| Failure::Rejected("no contract size".into()))?;
    let request = http
        .client
        .get(format!("{base}/api/ua/v1/market/open-interest"))
        .query(&[("symbol", target.native_id.as_str()), ("interval", "5min")])
        .query(&[
            ("pageSize", 200),
            ("startAt", span.from),
            ("endAt", span.until - 1),
        ]);
    let body: Body = http
        .ask(request, |body: &Body| match body.code.as_str() {
            "200000" => Verdict::Fine,
            "429000" => Verdict::Refused,
            code => Verdict::Rejected(format!("{code}: {}", body.msg)),
        })
        .await?;
    Ok(body
        .data
        .unwrap_or_default()
        .iter()
        .map(|row| Sample {
            time: row.ts,
            open_interest: number(&row.open_interest).map(|lots| lots * size),
            ..Sample::default()
        })
        .collect())
}

/// A row's time is the start of its hour, and its open interest that of the
/// hour's end: the running hour's row moves with the live figure. So a value
/// belongs an hour later, and the running hour has none yet.
///
/// Adds longs and shorts, as its live figure does. Its value ÷ amount is no
/// price of that hour: it repeats for hours while the mark price moves.
async fn extended(
    http: &Http,
    base: &str,
    target: &Target,
    span: Span,
) -> Result<Vec<Sample>, Failure> {
    #[derive(Deserialize)]
    struct Row {
        #[serde(rename = "I")]
        both_sides: Value,
        t: i64,
    }
    #[derive(Deserialize)]
    struct Body {
        status: String,
        #[serde(default)]
        data: Vec<Row>,
    }
    let request = http
        .client
        .get(format!("{base}/info/{}/open-interests", target.native_id))
        .query(&[("interval", "PT1H")])
        .query(&[
            ("limit", 1_000),
            ("startTime", span.from - HOUR),
            ("endTime", span.until - 1 - HOUR),
        ]);
    let body: Body = http
        .ask(request, |body: &Body| match body.status.as_str() {
            "OK" => Verdict::Fine,
            status => Verdict::Rejected(status.into()),
        })
        .await?;
    Ok(body
        .data
        .iter()
        .map(|row| Sample {
            time: row.t + HOUR,
            open_interest: number(&row.both_sides).map(|both| both / 2.0),
            ..Sample::default()
        })
        .filter(|sample| sample.time < span.until)
        .collect())
}

async fn phoenix(
    http: &Http,
    base: &str,
    target: &Target,
    span: Span,
) -> Result<Vec<Sample>, Failure> {
    #[derive(Deserialize)]
    struct Row {
        open_interest: Value,
        #[serde(default)]
        mark_price: Value,
        /// The oracle's.
        #[serde(default)]
        spot_price: Value,
        timestamp: String,
    }
    #[derive(Deserialize)]
    struct Body {
        stats: Vec<Row>,
    }
    let time = |ms| {
        chrono::DateTime::from_timestamp_millis(ms)
            .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_default()
    };
    let request = http
        .client
        .get(format!("{base}/v1/market/{}/stats", target.native_id))
        .query(&[
            ("timeframe", "1h"),
            ("limit", "10000"),
            ("start_time", &time(span.from)),
            ("end_time", &time(span.until - 1)),
        ]);
    let body: Body = http.ask(request, |_| Verdict::Fine).await?;
    Ok(body
        .stats
        .iter()
        .filter_map(|row| {
            let time = chrono::DateTime::parse_from_rfc3339(&row.timestamp).ok()?;
            Some(Sample {
                time: time.timestamp_millis(),
                open_interest: number(&row.open_interest),
                mark: price(number(&row.mark_price)),
                index: price(number(&row.spot_price)),
            })
        })
        .collect())
}

/// The archive's snapshots: the last one before each mark. Open interest is
/// there in dollars at the oracle price, longs and shorts added.
async fn nado(
    http: &Http,
    base: &str,
    targets: &[Target],
    span: Span,
) -> Result<Vec<Vec<Sample>>, Failure> {
    #[derive(Deserialize)]
    struct Snapshot {
        /// Seconds.
        timestamp: Value,
        #[serde(default)]
        open_interests: HashMap<String, String>,
        #[serde(default)]
        oracle_prices: HashMap<String, String>,
    }
    #[derive(Deserialize)]
    struct Body {
        snapshots: Vec<Snapshot>,
    }
    let products: Vec<u32> = targets
        .iter()
        .map(|target| target.native_id.parse())
        .collect::<Result<_, _>>()
        .map_err(|_| Failure::Rejected("a product without a number".into()))?;
    let last = (span.until - 1).div_euclid(span.step) * span.step;
    let count = (last - span.from).div_euclid(span.step) + 1;
    let request = http.client.post(format!("{base}/v1")).json(&json!({
        "market_snapshots": {
            "interval": {
                "count": count.max(1),
                "granularity": span.step / 1_000,
                "max_time": last / 1_000,
            },
            "product_ids": products,
        }
    }));
    let body: Body = http.ask(request, |_| Verdict::Fine).await?;
    // Decimals are written as whole numbers of 10^-18.
    let decimal = |text: Option<&String>| -> Option<f64> {
        Some(text?.parse::<f64>().ok()? / 1e18).filter(|number| *number >= 0.0)
    };
    Ok(targets
        .iter()
        .map(|target| {
            let samples = body.snapshots.iter().filter_map(|snapshot| {
                let index = price(decimal(snapshot.oracle_prices.get(&target.native_id)));
                let dollars = decimal(snapshot.open_interests.get(&target.native_id));
                Some(Sample {
                    time: (number(&snapshot.timestamp)? * 1_000.0) as i64,
                    open_interest: dollars.and_then(|both| match target.unit {
                        Unit::Coins => Some(both / 2.0 / index?),
                        Unit::Dollars => Some(both / 2.0),
                    }),
                    mark: None,
                    index,
                })
            });
            on_marks(samples.filter(|s| s.open_interest.is_some()).collect())
        })
        .collect())
}

const BITFINEX_ROWS: usize = 5_000;

/// Snapshots every few seconds to a minute, newest first.
async fn bitfinex(http: &Http, base: &str, target: &Target, span: Span) -> Result<Page, Failure> {
    let request = http
        .client
        .get(format!("{base}/v2/status/deriv/{}/hist", target.native_id))
        .query(&[
            ("limit", BITFINEX_ROWS as i64),
            ("sort", -1),
            ("start", span.from),
            ("end", span.until - 1),
        ]);
    let rows: Vec<Vec<Value>> = http.ask(request, |_| Verdict::Fine).await?;
    // Without the key that comes first in the live answer.
    let samples: Vec<_> = rows
        .iter()
        .filter_map(|row| {
            Some(Sample {
                time: row.first()?.as_i64()?,
                open_interest: row.get(17).and_then(number),
                mark: price(row.get(14).and_then(number)),
                index: None,
            })
        })
        .collect();
    let oldest = samples.iter().map(|sample| sample.time).min();
    Ok(Page {
        reached: match oldest {
            Some(oldest) if rows.len() >= BITFINEX_ROWS => oldest,
            _ => span.from,
        },
        samples: vec![on_marks(samples)],
    })
}
