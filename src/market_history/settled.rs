//! `funding_settled`: what perpetuals paid, for the figures that need every
//! market at once. The route itself asks the exchange.

use crate::recorder::{Job, Recorder, StoreError};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS funding_settled (
    market INTEGER NOT NULL,   -- market.id
    time INTEGER NOT NULL,     -- the settlement, ms
    rate REAL NOT NULL,        -- percent of the position, positive when longs pay
    interval INTEGER,          -- ms since the settlement before
    sampled INTEGER NOT NULL,  -- 1: the rate seen at that time, 0: the exchange's own
    PRIMARY KEY (market, time)
) WITHOUT ROWID;
";

/// Makes the tables behind the history that this process has to fill.
pub async fn create(recorder: &Recorder) -> Result<(), StoreError> {
    if !recorder.runs(Job::Funding) {
        return Ok(());
    }
    recorder.store(true)?.create(SCHEMA).await
}
