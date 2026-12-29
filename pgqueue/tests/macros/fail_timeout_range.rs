//! A file of its own so rustc's parallel frontend cannot reorder const-evaluation diagnostics across unrelated jobs.

#[pgqueue::job(timeout_ms = 3_153_600_000_001)]
async fn out_of_range_timeout(_: ()) {}

fn main() {}
