//! A file of its own so rustc's parallel frontend cannot reorder type-checking diagnostics across unrelated jobs.

#[derive(serde::Serialize, serde::Deserialize)]
struct Payload;

#[pgqueue::cron("* * * * *")]
async fn cron_payload(value: Payload) {
    let _ = value;
}

fn main() {}
