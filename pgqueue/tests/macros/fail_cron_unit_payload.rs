//! A cron takes no payload: every parameter is an extractor, and the unsatisfied bound says so.
//!
//! A file of its own so rustc's parallel frontend cannot reorder type-checking diagnostics across unrelated jobs.

#[pgqueue::cron("* * * * *")]
async fn cron_with_a_payload(_: ()) {}

fn main() {}
