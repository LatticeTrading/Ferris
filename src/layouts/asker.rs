//! Who asks, as far as it is needed to count an opening once a day and to
//! limit sharing.
//!
//! Cloudflare and Caddy stand before Ferris. Cloudflare names the address in
//! `CF-Connecting-IP`; Caddy adds the one it sees at the end of
//! `X-Forwarded-For`. What comes before that last one the client may have
//! written itself.

use std::{
    collections::VecDeque,
    convert::Infallible,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};

use axum::{
    async_trait,
    extract::{ConnectInfo, FromRequestParts},
    http::{request::Parts, HeaderMap},
};
use parking_lot::Mutex;

use super::error::LayoutError;

/// An IPv4 address, or the /64 an IPv6 address is in: one customer has at
/// least that many. It cannot be printed, so it gets into no log.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Asker(pub(super) [u8; 16]);

impl From<IpAddr> for Asker {
    fn from(address: IpAddr) -> Self {
        match address.to_canonical() {
            IpAddr::V4(address) => Self(address.to_ipv6_mapped().octets()),
            IpAddr::V6(address) => {
                let mut bytes = address.octets();
                bytes[8..].fill(0);
                Self(bytes)
            }
        }
    }
}

fn from_headers(headers: &HeaderMap) -> Option<IpAddr> {
    let cloudflare = headers.get("cf-connecting-ip");
    let cloudflare = cloudflare.and_then(|value| value.to_str().ok()?.trim().parse().ok());
    cloudflare.or_else(|| {
        let forwarded = headers.get_all("x-forwarded-for").iter().next_back()?;
        let last = forwarded.to_str().ok()?.rsplit(',').next()?;
        last.trim().parse().ok()
    })
}

#[async_trait]
impl<S: Sync> FromRequestParts<S> for Asker {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Infallible> {
        let peer = || {
            let peer = parts.extensions.get::<ConnectInfo<SocketAddr>>();
            peer.map(|ConnectInfo(peer)| peer.ip())
        };
        let address = from_headers(&parts.headers).or_else(peer);
        // All whose address is not known count as one.
        Ok(address.unwrap_or(Ipv6Addr::UNSPECIFIED.into()).into())
    }
}

const AN_HOUR: Duration = Duration::from_secs(3_600);
const A_DAY: Duration = Duration::from_secs(24 * 3_600);
pub(super) const PER_HOUR: usize = 10;
pub(super) const PER_DAY: usize = 30;
pub(super) const ALL_PER_DAY: usize = 2_000;

/// Who shared a layout in the last 24 hours, oldest first. Only what was let
/// through is in it, so it never holds more than [`ALL_PER_DAY`]. In memory
/// alone: a restart forgets it.
#[derive(Default)]
pub(super) struct Limits {
    shared: Mutex<VecDeque<(Instant, Asker)>>,
}

impl Limits {
    /// Counts one more layout of `who`, or says how long to wait.
    pub fn claim(&self, who: Asker, now: Instant) -> Result<(), LayoutError> {
        let mut shared = self.shared.lock();
        let age = |at: Instant| now.saturating_duration_since(at);
        while shared.front().is_some_and(|(at, _)| age(*at) >= A_DAY) {
            shared.pop_front();
        }
        let own: Vec<Instant> = shared
            .iter()
            .filter(|(_, other)| *other == who)
            .map(|(at, _)| *at)
            .collect();
        // Room comes when the oldest of the last `most` leaves the window.
        let wait = |times: &[Instant], most: usize, window: Duration| {
            let oldest = times.len().checked_sub(most).map(|index| times[index]);
            oldest.map_or(Duration::ZERO, |at| window.saturating_sub(age(at)))
        };
        let of_one = wait(&own, PER_HOUR, AN_HOUR).max(wait(&own, PER_DAY, A_DAY));
        if !of_one.is_zero() {
            return Err(LayoutError::RateLimited {
                message: "10 layouts an hour and 30 a day can be shared from one address",
                retry_after: of_one,
            });
        }
        if let Some((oldest, _)) = shared.front().filter(|_| shared.len() >= ALL_PER_DAY) {
            return Err(LayoutError::RateLimited {
                message: "no more layouts can be shared today",
                retry_after: A_DAY.saturating_sub(age(*oldest)),
            });
        }
        shared.push_back((now, who));
        Ok(())
    }
}
