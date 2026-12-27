//! One exchange's state, read again and again.

use serde::{Deserialize, Serialize};

use super::venues::Reading;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum State {
    Normal,
    /// Cancel only, or some part of it does not work.
    Limited,
    /// It does not trade, planned or not.
    Maintenance,
    /// It does not say, or was not reached.
    #[default]
    Unknown,
}

/// The last state an exchange was seen in, for the next start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Known {
    pub state: State,
    /// When it was seen to begin. `None`: it was so at the first read.
    pub since: Option<u64>,
}

/// An exchange went from one state into another.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Change {
    pub state: State,
    pub at: u64,
    pub message: Option<String>,
}

#[derive(Debug, Default)]
pub(super) struct Watch {
    /// The last one that was not unknown.
    known: Option<Known>,
    /// Since when the exchange was not reached, once two reads failed.
    lost: Option<u64>,
    /// What the last read said, and when, if it is not what is shown.
    seen: Option<(State, u64)>,
    message: Option<String>,
    checked_at: Option<u64>,
}

impl Watch {
    /// Goes on from an earlier run. Nothing is shown before the first read.
    pub fn since(known: Known) -> Self {
        Self {
            known: Some(known),
            ..Self::default()
        }
    }

    pub fn state(&self) -> State {
        match self.known {
            Some(known) if self.checked_at.is_some() && self.lost.is_none() => known.state,
            _ => State::Unknown,
        }
    }

    pub fn known(&self) -> Option<Known> {
        self.known
    }

    pub fn began_at(&self) -> Option<u64> {
        match self.state() {
            State::Unknown => self.lost,
            _ => self.known?.since,
        }
    }

    pub fn message(&self) -> Option<&str> {
        let is_known = self.state() != State::Unknown;
        self.message.as_deref().filter(|_| is_known)
    }

    /// The last time the exchange answered.
    pub fn checked_at(&self) -> Option<u64> {
        self.checked_at
    }

    pub fn is_settled(&self) -> bool {
        self.seen.is_none()
    }

    /// `None`: the request failed. Answers what is known to have changed.
    pub fn read(&mut self, reading: Option<Reading>, now: u64) -> Option<Change> {
        let Some(Reading { state, message }) = reading else {
            if self.lost.is_none() && self.checked_at.is_some() {
                self.lost = self.again(State::Unknown, now);
            }
            return None;
        };
        // Its first answer, or the one it gave before: nothing to confirm.
        if self.known.is_none_or(|known| known.state == state) {
            self.known.get_or_insert(Known { state, since: None });
            (self.lost, self.seen) = (None, None);
            (self.checked_at, self.message) = (Some(now), message);
            return None;
        }
        self.checked_at = self.checked_at.map(|_| now);
        let at = self.again(state, now)?;
        self.known = Some(Known {
            state,
            since: Some(at),
        });
        self.lost = None;
        (self.checked_at, self.message) = (Some(now), message.clone());
        Some(Change { state, at, message })
    }

    /// When `state` was first seen, if the read before this one saw it too.
    fn again(&mut self, state: State, now: u64) -> Option<u64> {
        match self.seen.take() {
            Some((seen, at)) if seen == state => Some(at),
            _ => {
                self.seen = Some((state, now));
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn says(state: State) -> Option<Reading> {
        Some(Reading {
            state,
            message: None,
        })
    }

    #[test]
    fn two_equal_reads_make_a_change_and_a_failure_none() {
        use State::*;
        let mut watch = Watch::default();
        assert_eq!((watch.state(), watch.began_at()), (Unknown, None));
        // It was so already when Ferris came.
        assert_eq!(watch.read(says(Normal), 1), None);
        assert_eq!((watch.state(), watch.began_at()), (Normal, None));

        // One read may be a slip.
        assert_eq!(watch.read(says(Maintenance), 2), None);
        assert_eq!((watch.state(), watch.is_settled()), (Normal, false));
        assert_eq!(watch.read(says(Normal), 3), None);
        assert_eq!(watch.read(says(Maintenance), 4), None);
        assert_eq!(watch.read(says(Limited), 5), None);
        let change = watch.read(says(Limited), 6).unwrap();
        assert_eq!((change.state, change.at), (Limited, 5));
        assert_eq!((watch.state(), watch.began_at()), (Limited, Some(5)));

        // Not reached: unknown after the second time, and no event. It comes
        // back as it was.
        assert_eq!(watch.read(None, 7), None);
        assert_eq!((watch.state(), watch.checked_at()), (Limited, Some(6)));
        assert_eq!(watch.read(None, 8), None);
        assert_eq!(watch.read(None, 9), None);
        assert_eq!((watch.state(), watch.began_at()), (Unknown, Some(7)));
        assert_eq!(watch.read(says(Limited), 10), None);
        assert_eq!((watch.state(), watch.began_at()), (Limited, Some(5)));

        // It changed while it was not reached.
        watch.read(None, 11);
        watch.read(None, 12);
        assert_eq!(watch.read(says(Normal), 13), None);
        assert_eq!(watch.state(), Unknown);
        assert_eq!(watch.read(says(Normal), 14).unwrap().at, 13);
        assert_eq!((watch.state(), watch.began_at()), (Normal, Some(13)));
    }

    #[test]
    fn a_restart_keeps_since_when_and_sees_what_changed() {
        let known = Known {
            state: State::Maintenance,
            since: Some(3),
        };
        let mut watch = Watch::since(known);
        assert_eq!((watch.state(), watch.began_at()), (State::Unknown, None));
        watch.read(says(State::Maintenance), 10);
        assert_eq!(watch.state(), State::Maintenance);
        assert_eq!(watch.began_at(), Some(3));

        let mut watch = Watch::since(known);
        assert_eq!(watch.read(says(State::Normal), 10), None);
        assert_eq!(watch.state(), State::Unknown);
        assert_eq!(watch.read(says(State::Normal), 11).unwrap().at, 10);
        assert_eq!(watch.state(), State::Normal);
    }
}
