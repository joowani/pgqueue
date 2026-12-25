//! Applies the embedded PGQueue database migrations and exits.

use anyhow::Context;
use pgqueue::Queue;

const USAGE: &str = "\
Applies the pending PGQueue migrations to the database that DATABASE_URL names.

Usage: DATABASE_URL=postgres://user:password@host/database pgqueue-migrate";

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    if let Some(argument) = std::env::args_os().nth(1) {
        if argument == "--help" || argument == "-h" {
            println!("{USAGE}");
            return Ok(());
        }
        anyhow::bail!("unexpected argument {argument:?}\n\n{USAGE}");
    }
    let database_url = std::env::var("DATABASE_URL").context("DATABASE_URL is not set")?;
    Queue::connect(&database_url).await?;
    println!("PGQueue migrations are current");
    Ok(())
}
