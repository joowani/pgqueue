//! Holding a non-`Send` value across an `.await` is the common handler mistake, and the erased future is the only
//! place the expansion cannot avoid producing a diagnostic. Spanned on the handler body, "future created by async
//! block is not `Send`" underlines the block that holds the `Rc` rather than `#[pgqueue::job]`, which named none of
//! the user's tokens.
//!
//! A file of its own so rustc's parallel frontend cannot reorder type-checking diagnostics across unrelated jobs.

async fn tick() {}

#[pgqueue::job]
async fn not_send_across_await(_: ()) {
    let local = ::std::rc::Rc::new(1u32);
    tick().await;
    drop(local);
}

fn main() {}
