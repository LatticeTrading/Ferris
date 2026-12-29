//! Who asks, as far as it is needed to count an opening once a day and to
//! limit sharing.
//!
//! Caddy stands before Ferris and writes the address of the connection it got
//! at the end of `X-Forwarded-For`. For most that is Cloudflare's, which names
//! its visitor in `CF-Connecting-IP`. But Caddy can be reached without
//! Cloudflare, and then anybody may have written that header, as well as all of
//! `X-Forwarded-For` before the last address.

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

use super::{cloudflare::is_cloudflare, error::LayoutError};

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

/// The address of who asks, as far as somebody we trust says it. `peer` is the
/// other end of the connection.
pub(super) fn address(headers: &HeaderMap, peer: Option<IpAddr>) -> Option<IpAddr> {
    let visitor = || {
        let named = headers.get("cf-connecting-ip")?.to_str().ok()?;
        named.trim().parse().ok()
    };
    let Some(forwarded) = headers.get_all("x-forwarded-for").iter().next_back() else {
        // No proxy: on this machine somebody tries things out, or a test does.
        let is_local = peer.is_some_and(|peer| peer.to_canonical().is_loopback());
        return visitor().filter(|_| is_local).or(peer);
    };
    let last = forwarded.to_str().ok().and_then(|all| {
        let last = all.rsplit(',').next()?;
        last.trim().parse().ok()
    });
    let visitor = last
        .filter(|last| is_cloudflare(*last))
        .and_then(|_| visitor());
    visitor.or(last).or(peer)
}

#[async_trait]
impl<S: Sync> FromRequestParts<S> for Asker {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Infallible> {
        let peer = parts.extensions.get::<ConnectInfo<SocketAddr>>();
        let peer = peer.map(|ConnectInfo(peer)| peer.ip());
        let address = address(&parts.headers, peer);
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
