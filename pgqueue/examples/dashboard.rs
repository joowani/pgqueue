//! The README's standalone dashboard server, compiled with the crate so the quickstart cannot
//! drift from the API. Run it against the Docker Compose Postgres:
//!
//! `DATABASE_URL=postgres://pgqueue:pgqueue@localhost:3532/pgqueue \
//!  PGQUEUE_DASHBOARD_PASSWORD=local-password cargo run --features dashboard --example dashboard`
//!
//! It is set up for opening <http://localhost:8080> directly rather than through the README's reverse proxy: plain HTTP
//! needs `secure_cookies(false)`, no public host name needs allowing, and with no proxy in front `trusted_proxy_hops`
//! keeps its default of `0` — set to `1`, it would trust whatever `X-Forwarded-For` a client wrote.

use pgqueue::{Dashboard, Queue};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let database_url = std::env::var("DATABASE_URL")?;
    let default = Queue::connect(&database_url).await?;
    let cron = Queue::builder(&database_url).name("cron").connect().await?;

    Dashboard::new([default, cron])
        .basic_auth("admin", std::env::var("PGQUEUE_DASHBOARD_PASSWORD")?)
        .secure_cookies(false) // only for direct HTTP on a trusted network
        .serve_on("localhost", 8080)
        .run()
        .await?;

    Ok(())
}
