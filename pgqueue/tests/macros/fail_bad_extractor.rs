//! A file of its own so rustc's parallel frontend cannot reorder type-checking diagnostics across unrelated jobs.

#[derive(Clone)]
struct NotAnExtractor;

#[pgqueue::job]
async fn bad_extractor(_: (), value: NotAnExtractor) {
    let _ = value;
}

fn main() {}
