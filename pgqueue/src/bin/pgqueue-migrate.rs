//! Applies the embedded PGQueue database migrations and exits.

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
        // Not repeated, because it can be a URL with a password, and this goes to a deployment's log.
        anyhow::bail!("unexpected argument; pgqueue-migrate takes none\n\n{USAGE}");
    }
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(std::env::VarError::NotPresent) => anyhow::bail!("DATABASE_URL is not set"),
        // Avoid printing the raw value, which may contain a password.
        Err(std::env::VarError::NotUnicode(_)) => anyhow::bail!("DATABASE_URL is not valid UTF-8"),
    };
    Queue::connect(&database_url).await?;
    println!("PGQueue migrations are current");
    Ok(())
}
