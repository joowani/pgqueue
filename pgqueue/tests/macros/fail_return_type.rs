//! A file of its own so rustc's parallel frontend cannot reorder type-checking diagnostics across unrelated jobs.

#[pgqueue::job]
async fn returns_a_bare_value(_: ()) -> u32 {
    1
}

fn main() {}
