mod archive;
mod budget;
mod events;
mod harness;
mod lease;
mod live;
mod merge;
mod merge_failure;
mod policy;
mod precision;
mod reconcile;
mod replay;
mod transcript;
mod trees;

use harness::Fixture;

type Test<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const NOW: &str = "2026-12-24T00:00:00.000Z";
const BEFORE: &str = "2026-12-24T00:00:00.999Z";
const DUE: &str = "2026-12-24T00:00:01.000Z";
