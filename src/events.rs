//! What is dated: networks' upgrades and votes on protocols, stablecoins
//! made and destroyed.
//!
//! Each source is a file under [`sources`] with a function that reads it once
//! and returns every event it holds, as [`record::Record`]s.

pub mod record;
pub mod sources;
