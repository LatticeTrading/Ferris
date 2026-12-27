//! `GET /v1/events`, answered from memory.

use std::sync::Arc;

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{
    de::value::{Error as Unknown, StrDeserializer},
    Deserialize, Serialize,
};
use serde_json::json;

use super::{
    odds::Odds,
    record::{Importance, Kind},
    store::{Event, SourceState},
    Events,
};
use crate::{
    coins,
    exchanges::registry::ExchangeRegistry,
    proxy_cache::now_ms,
    recorder::Recorder,
    series::{coin_of, SeriesError},
};

const DAY: u64 = 86_400_000;
const DEFAULT_PAST: u64 = 14 * DAY;
const DEFAULT_AHEAD: u64 = 120 * DAY;
/// Five years, leap days included.
const MOST_SPAN: u64 = 5 * 366 * DAY;
const DEFAULT_LIMIT: usize = 1_000;
const MAX_LIMIT: usize = 2_000;
const CLIENT_CACHE_CONTROL: &str = "public, max-age=30";

#[derive(Debug, thiserror::Error)]
enum EventsError {
    #[error("events are switched off on this server")]
    Off,
    #[error("no source has answered yet")]
    Empty,
    #[error("{0}")]
    Validation(String),
    /// Of the market whose coin is asked for.
    #[error(transparent)]
    Market(SeriesError),
}

impl IntoResponse for EventsError {
    fn into_response(self) -> Response {
        let (status, code) = match self {
            Self::Off => (StatusCode::SERVICE_UNAVAILABLE, "EVENTS_OFF"),
            Self::Empty => (StatusCode::SERVICE_UNAVAILABLE, "UPSTREAM_REQUEST_FAILED"),
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::Market(error) => return error.into_response(),
        };
        let body = Json(json!({"code": code, "message": self.to_string()}));
        let mut response = (status, body).into_response();
        if matches!(self, Self::Empty) {
            let headers = response.headers_mut();
            headers.insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
        }
        response
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EventsQuery {
    from: Option<u64>,
    to: Option<u64>,
    kinds: Option<String>,
    importance: Option<Importance>,
    asset: Option<String>,
    market_id: Option<String>,
    limit: Option<usize>,
}

/// What is asked for, checked.
#[derive(Debug, PartialEq)]
struct Asked {
    from: u64,
    to: u64,
    /// Empty: all.
    kinds: Vec<Kind>,
    least: Importance,
    limit: usize,
}

impl EventsQuery {
    fn checked(&self, now: u64) -> Result<Asked, EventsError> {
        let invalid = |message: String| Err(EventsError::Validation(message));
        let from = self.from.unwrap_or(now.saturating_sub(DEFAULT_PAST));
        let to = self.to.unwrap_or(now + DEFAULT_AHEAD);
        if from > to || to - from > MOST_SPAN {
            return invalid("`to` must be at or after `from`, by five years at most".into());
        }
        let limit = self.limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_LIMIT).contains(&limit) {
            return invalid(format!("`limit` must be 1 to {MAX_LIMIT}"));
        }
        let names = self.kinds.as_deref().unwrap_or_default().split(',');
        let names = names.map(str::trim).filter(|name| !name.is_empty());
        let kinds = names.map(|name| {
            Kind::deserialize(StrDeserializer::<Unknown>::new(name))
                .map_err(|_| EventsError::Validation(format!("no kind `{name}`")))
        });
        Ok(Asked {
            from,
            to,
            kinds: kinds.collect::<Result<_, _>>()?,
            least: self.importance.unwrap_or(Importance::Low),
            limit,
        })
    }

    /// The coin asked for. `Some(None)`: something that is no coin, which only
    /// events that name none are about.
    async fn asset(
        &self,
        recorder: &Recorder,
        registry: &Arc<ExchangeRegistry>,
    ) -> Result<Option<Option<String>>, EventsError> {
        if let Some(market_id) = &self.market_id {
            let coin = coin_of(recorder, registry, market_id).await;
            let coin = coin.map_err(EventsError::Market)?;
            return Ok(Some(Some(coin.to_uppercase())));
        }
        Ok(self.asset.as_deref().map(coins::typed))
    }
}

#[derive(Serialize)]
struct EventsReply<'a> {
    timestamp: u64,
    total: usize,
    sources: Vec<SourceState>,
    events: Vec<EventReply<'a>>,
}

#[derive(Serialize)]
struct EventReply<'a> {
    #[serde(flatten)]
    event: &'a Event,
    /// Of the Fed's next decision.
    odds: Option<Odds>,
}

/// The events of `asked` in order of their time, and how many there are: a
/// limit keeps those nearest to `now`.
fn choose<'a>(
    events: impl Iterator<Item = &'a Event>,
    asked: &Asked,
    asset: Option<&Option<String>>,
    now: u64,
) -> (Vec<&'a Event>, usize) {
    let is_wanted = |event: &Event| {
        let record = &event.record;
        let Some(time) = record.time() else {
            return false;
        };
        let end = record.until.unwrap_or(time).max(time);
        let assets = &record.assets;
        time <= asked.to
            && end >= asked.from
            && (asked.kinds.is_empty() || asked.kinds.contains(&record.kind))
            && record.importance >= asked.least
            && (assets.is_empty()
                || asset.is_none_or(|coin| coin.as_ref().is_some_and(|c| assets.contains(c))))
    };
    let mut events: Vec<_> = events.filter(|event| is_wanted(event)).collect();
    let total = events.len();
    if total > asked.limit {
        let distance = |event: &&Event| {
            let record = &event.record;
            let time = record.time().unwrap_or(0);
            // One that goes on now is as near as can be.
            match record.until {
                Some(until) if (time..=until).contains(&now) => 0,
                _ => time.abs_diff(now),
            }
        };
        events.sort_by_cached_key(|event| (distance(event), event.record.id.clone()));
        events.truncate(asked.limit);
    }
    events.sort_by(|a, b| {
        let key = |event: &&'a Event| (event.record.time(), &event.record.id);
        key(a).cmp(&key(b))
    });
    (events, total)
}

async fn get_events(
    State(service): State<Events>,
    query: Result<Query<EventsQuery>, QueryRejection>,
) -> Result<Response, EventsError> {
    let Query(query) = query.map_err(|error| EventsError::Validation(error.body_text()))?;
    if !service.is_on() {
        return Err(EventsError::Off);
    }
    let now = now_ms();
    let asked = query.checked(now)?;
    let inner = &service.inner;
    let asset = query.asset(&inner.recorder, &inner.registry).await?;
    let board = inner.board.lock();
    if !board.has_answered() && board.events().next().is_none() {
        return Err(EventsError::Empty);
    }
    let (events, total) = choose(board.events(), &asked, asset.as_ref(), now);
    let markets = inner.odds.lock();
    let events = events.into_iter().map(|event| EventReply {
        odds: markets
            .iter()
            .find_map(|market| market.of(&event.record, now)),
        event,
    });
    let body = EventsReply {
        timestamp: now,
        total,
        sources: board.sources(),
        events: events.collect(),
    };
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(CLIENT_CACHE_CONTROL),
    );
    Ok(response)
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(events: Events) -> Router {
    Router::new()
        .route("/v1/events", get(get_events))
        .with_state(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::record::Record;

    const NOW: u64 = 1_798_345_000_000;

    fn event(id: &str, days: i64, change: impl FnOnce(&mut Record)) -> Event {
        let at = NOW.checked_add_signed(days * DAY as i64);
        let mut record = Record {
            at,
            ..Record::new(id.into(), "x", Kind::Notice, id.into())
        };
        change(&mut record);
        Event::of(record)
    }

    fn ids(
        events: &[Event],
        query: EventsQuery,
        asset: Option<Option<String>>,
    ) -> (Vec<&str>, usize) {
        let asked = query.checked(NOW).unwrap();
        let (chosen, total) = choose(events.iter(), &asked, asset.as_ref(), NOW);
        (chosen.iter().map(|e| &*e.record.id).collect(), total)
    }

    #[test]
    fn a_range_takes_what_goes_on_in_it_and_a_limit_the_nearest() {
        let events = [
            event("far", 119, |_| {}),
            event("out", 121, |_| {}),
            event("vote", -20, |record| record.until = Some(NOW + DAY)),
            event("over", -20, |record| record.until = Some(NOW - 15 * DAY)),
            event("no time", 0, |record| {
                record.at = None;
                record.published_at = Some(NOW - 3 * DAY);
            }),
            event("soon", 2, |record| record.importance = Importance::High),
        ];
        let all = ids(&events, EventsQuery::default(), None);
        assert_eq!(all, (vec!["vote", "no time", "soon", "far"], 4));
        let two = EventsQuery {
            limit: Some(2),
            ..EventsQuery::default()
        };
        assert_eq!(ids(&events, two, None), (vec!["vote", "soon"], 4));
        let high = EventsQuery {
            importance: Some(Importance::Medium),
            kinds: Some("fed, notice".into()),
            ..EventsQuery::default()
        };
        assert_eq!(ids(&events, high, None).0, ["soon"]);
    }

    #[test]
    fn a_coins_events_are_its_own_and_those_of_nobody() {
        let events = [
            event("btc", 1, |record| record.assets = vec!["BTC".into()]),
            event("eth", 2, |record| record.assets = vec!["ETH".into()]),
            event("all", 3, |_| {}),
        ];
        let of = |asset| ids(&events, EventsQuery::default(), asset).0;
        assert_eq!(of(None).len(), 3);
        assert_eq!(of(Some(Some("ETH".into()))), ["eth", "all"]);
        assert_eq!(of(Some(None)), ["all"]);
    }

    #[test]
    fn what_makes_no_sense_is_refused() {
        let refused = |query: EventsQuery| query.checked(NOW).is_err();
        let query = EventsQuery::default;
        assert!(!refused(EventsQuery {
            from: Some(NOW - 1_700 * DAY),
            ..query()
        }));
        for bad in [
            EventsQuery {
                from: Some(NOW - 1_900 * DAY),
                ..query()
            },
            EventsQuery {
                to: Some(1),
                ..query()
            },
            EventsQuery {
                limit: Some(0),
                ..query()
            },
            EventsQuery {
                kinds: Some("fed,eclipse".into()),
                ..query()
            },
        ] {
            assert!(refused(bad));
        }
    }
}
