//! Reconciliation engine. Design and contracts: docs/PLAN.md.
#![deny(
    clippy::float_arithmetic,
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_types
)]

pub mod card_processor;
pub mod contract;
pub mod ingest;
pub mod matcher;
pub mod money;
