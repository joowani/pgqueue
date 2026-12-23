//! Makes the embedded migrations a build input.
//!
//! `sqlx::migrate!()` expands to one `include_str!` per file that existed when
//! the crate was last compiled, so an *added* migration is not a tracked input:
//! `cargo build` after writing a new migration file does nothing, and the binary keeps
//! the old migration set: a warm `pgqueue-migrate` never applies the new file,
//! and the next `cargo test` passes against the old schema while proving
//! nothing about the new one. CI never sees it, because CI builds cold; only a
//! warm local tree does.
//!
//! `sqlx.toml` is the same input under another name. The `sqlx-toml` feature makes
//! `sqlx::migrate!()` read `create-schemas` and `table-name` from it at expansion time, and naming any
//! `rerun-if-changed` at all replaces cargo's default "rerun on any change in the package", so leaving it
//! untracked left a warm tree using the *old* history table.
//!
//! The dashboard's assets are the same input a third time: `include_dir!`, without its nightly-only tracking, expands
//! to one `include_bytes!` per file, so an added or removed asset left a warm tree serving the old set.
fn main() {
    println!("cargo:rerun-if-changed=migrations");
    println!("cargo:rerun-if-changed=sqlx.toml");
    println!("cargo:rerun-if-changed=dashboard");
}
