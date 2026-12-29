//! A payload missing its `serde` derives has to say so on the payload type, the way the two `IntoJobResult`
//! obligations land on the return type. The `DeserializeOwned` bound used to be spanned at the attribute instead, so
//! one missing derive reported three errors pointing at two different places.
//!
//! A file of its own so rustc's parallel frontend cannot reorder type-checking diagnostics across unrelated jobs.

struct NotSerde;

#[pgqueue::job]
async fn payload_without_derives(_: NotSerde) {}

fn main() {}
