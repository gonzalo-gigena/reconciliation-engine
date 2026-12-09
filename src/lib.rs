//! Reconciliation engine. Design and contracts: docs/PLAN.md.
#![deny(
    clippy::float_arithmetic,
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_types
)]

pub mod api;
pub mod card_processor;
pub mod consumer;
pub mod contract;
pub mod ingest;
pub mod kafka;
pub mod maintain;
pub mod matcher;
pub mod metrics;
pub mod money;
pub mod outbox;
pub mod runs;
pub mod simulate;
