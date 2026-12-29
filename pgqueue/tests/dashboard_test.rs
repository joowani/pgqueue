//! Dashboard router tests, driven with `tower::ServiceExt::oneshot` — no
//! listener needed.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::cron_test::{set_cron_due, wait_for_schedule};
use crate::worker_test::SilenceableRelay;
use crate::{
    EnqueueResultTestExt, HandlerGate, QueueProtocolTestExt, TestDb, hold_row_lock, lock_waiters, new_job, stop_run,
    test_timers, wait_for_some, wait_for_worker_intake_closed, wait_until,
};
use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use pgqueue::{
    CronMisfirePolicy, CronOptions, Dashboard, DashboardServer, Error, JobRequest, JobState, JobStatus, Queue, Worker,
    WorkerHealthStatus, WorkerTimers,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use uuid::Uuid;

#[pgqueue::job]
async fn dashboard_probe(_: ()) {}

#[pgqueue::job]
async fn dashboard_slow(_: (), state: JobState<HandlerGate>) {
    state.0.park().await;
}

fn dashboard(queues: impl IntoIterator<Item = Queue>) -> Dashboard {
    Dashboard::new(queues).allow_unauthenticated()
}

async fn get_json(router: &Router, path: &str) -> (StatusCode, Value) {
    request(router, "GET", path, None).await
}

async fn post_json(router: &Router, path: &str) -> (StatusCode, Value) {
    request(router, "POST", path, None).await
}

pub(crate) async fn request(router: &Router, method: &str, path: &str, auth: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    if method == "POST" {
        builder = builder.header("x-pgqueue-request", "dashboard");
    }
    let response = router.clone().oneshot(builder.body(Body::empty()).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::String(String::from_utf8_lossy(&bytes).to_string()));
    (status, value)
}

/// A login form post, for a test to add the headers or the peer address it is about.
fn login_request() -> axum::http::request::Builder {
    Request::builder().method("POST").uri("/login").header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
}

/// Sends the login form post `request` with `password`.
async fn send_login(router: &Router, request: axum::http::request::Builder, password: &str) -> Response {
    let form = Body::from(format!("username=admin&password={password}"));
    router.clone().oneshot(request.body(form).unwrap()).await.unwrap()
}

/// The `name=value` pair of the session cookie `response` sets.
fn session_cookie(response: &Response) -> String {
    response.headers()[header::SET_COOKIE].to_str().unwrap().split(';').next().unwrap().to_string()
}

async fn login_cookie(router: &Router) -> String {
    let response = dashboard_login(router, "s3cretpw").await;
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    session_cookie(&response)
}

/// The status the queue listing answers a browser with that sends `cookie`.
async fn queues_status(router: &Router, cookie: impl AsRef<[u8]>) -> StatusCode {
    let cookie = axum::http::HeaderValue::from_bytes(cookie.as_ref()).unwrap();
    let request = Request::builder().uri("/api/queues").header(header::COOKIE, cookie).body(Body::empty()).unwrap();
    router.clone().oneshot(request).await.unwrap().status()
}

/// Runs `server`, once it accepts connections on the returned address, until the returned token is cancelled.
async fn run_dashboard(
    server: DashboardServer,
) -> (SocketAddr, CancellationToken, tokio::task::JoinHandle<Result<(), Error>>) {
    let mut handle = server.server_handle();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(server.run_until(shutdown.clone()));
    let address = tokio::time::timeout(Duration::from_secs(5), handle.wait_until_ready()).await.unwrap().unwrap();
    (address, shutdown, run)
}

async fn http_get(address: SocketAddr, path: &str, auth: Option<&str>) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut stream = loop {
        match tokio::net::TcpStream::connect(address).await {
            Ok(stream) => break stream,
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("dashboard did not listen at {address}: {error}"),
        }
    };
    let auth = auth.map(|value| format!("Authorization: {value}\r\n")).unwrap_or_default();
    stream
        .write_all(format!("GET {path} HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

/// Whether the dashboard that was listening on `address` has stopped serving.
///
/// Not a bare `TcpStream::connect(..).is_err()`. `serve_on(.., 0)` takes an ephemeral port and gives it back on
/// shutdown, and the operating system is free to hand the same one straight to any other test binding `127.0.0.1:0` —
/// including this file's own bind-failure test, whose listener accepts connections and answers nothing. Connecting to a
/// reuser like that reads as a dashboard that never stopped, and fails an assertion about a server that really did.
/// Requiring an HTTP answer asks what the assertion means instead: a refused connection is gone, and so is a peer that
/// will not answer `/health` within a second.
///
/// Any status counts as an answer, not only `200`: a worker-hosted dashboard answers `/health` with `503` once its
/// worker has stopped, so a server leaked past its worker's shutdown — still serving every route, retry and abort
/// included — passed for a stopped one.
async fn dashboard_stopped_serving(address: SocketAddr) -> bool {
    let Ok(Ok(mut stream)) =
        tokio::time::timeout(Duration::from_secs(1), tokio::net::TcpStream::connect(address)).await
    else {
        return true;
    };
    let probe = async {
        stream
            .write_all(format!("GET /health HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n").as_bytes())
            .await
            .ok()?;
        let mut response = String::new();
        stream.read_to_string(&mut response).await.ok()?;
        Some(response)
    };
    !tokio::time::timeout(Duration::from_secs(1), probe)
        .await
        .ok()
        .flatten()
        .is_some_and(|response| response.starts_with("HTTP/1.1 "))
}

#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_config_validation_and_startup_warnings(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Explicit authentication mode is required for both router() and serve_on().
    let error = Dashboard::new([db.queue.clone()]).router().unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message.contains("authentication mode")),
        "unexpected error: {error}"
    );
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let error = Dashboard::new([db.queue.clone()]).serve_on("127.0.0.1", 0).run_until(shutdown).await.unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message.contains("authentication mode")),
        "unexpected error: {error}"
    );

    // 2. Refuses to serve with no queues (both router and served path), accepts one queue.
    let error = dashboard([]).router().unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message.contains("at least one queue")),
        "unexpected error: {error}"
    );
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let error = dashboard([]).serve_on("127.0.0.1", 0).run_until(shutdown).await.unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message.contains("at least one queue")),
        "unexpected error: {error}"
    );
    let router = dashboard([db.queue.clone()]).router().unwrap();
    let (status, _) = request(&router, "GET", "/health", None).await;
    assert_eq!(status, StatusCode::OK);

    // 3. Refuses empty basic_auth username/password on both router and served paths.
    for (user, password) in [("admin", ""), ("", "s3cretpw"), ("", "")] {
        match dashboard([db.queue.clone()]).basic_auth(user, password).router() {
            Err(Error::Config(message)) => assert!(message.contains("basic_auth"), "{user:?}/{password:?}: {message}"),
            Err(error) => panic!("{user:?}/{password:?}: unexpected error: {error}"),
            Ok(_) => panic!("{user:?}/{password:?}: empty credentials built a router"),
        }
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let error = dashboard([db.queue.clone()])
            .basic_auth(user, password)
            .serve_on("127.0.0.1", 0)
            .run_until(shutdown)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::Config(message) if message.contains("basic_auth")),
            "{user:?}/{password:?}: unexpected error: {error}"
        );
    }
    let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
    let (status, _) = request(&router, "GET", "/api/queues", Some("Basic YWRtaW46")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "an empty password must never match a configured one");
    let unprotected = dashboard([db.queue.clone()]).router().unwrap();
    assert_eq!(get_json(&unprotected, "/api/queues").await.0, StatusCode::OK);

    // 4. Refuses an initial password that is one character short.
    match dashboard([db.queue.clone()]).basic_auth("admin", "s3cretp").router() {
        Err(Error::Config(message)) => assert!(message.contains("at least 8 characters"), "{message}"),
        Err(error) => panic!("unexpected error: {error}"),
        Ok(_) => panic!("a short dashboard password built a router"),
    }

    // 5. Refuses a colon in basic_auth username, allows one in the password.
    match dashboard([db.queue.clone()]).basic_auth("ops:admin", "s3cretpw").router() {
        Err(Error::Config(message)) => assert!(message.contains("':'"), "{message}"),
        Err(error) => panic!("unexpected error: {error}"),
        Ok(_) => panic!("an ambiguous Basic credential built a router"),
    }
    let router = dashboard([db.queue.clone()]).basic_auth("ops", "admin:s3cretpw").router().unwrap();
    let (status, _) = request(&router, "GET", "/api/queues", Some("Basic b3BzOmFkbWluOnMzY3JldHB3")).await;
    assert_eq!(status, StatusCode::OK, "a colon in the password is unambiguous and must work");

    // 6. Rejects protocol-relative and cookie-unsafe mount paths.
    for path in [
        "//attacker.example",
        "/admin; SameSite=None",
        "/admin\"><script>",
        "/admin?redirect=elsewhere",
        "/admin\\login",
        "/admin/../login",
    ] {
        match dashboard([db.queue.clone()]).mount_path(path).router() {
            Err(Error::Config(message)) => assert!(message.contains("mount_path"), "{path}: {message}"),
            Err(error) => panic!("{path}: unexpected error: {error}"),
            Ok(_) => panic!("{path}: unsafe mount path was accepted"),
        }
    }

    // 7. Rejects repeated queue names.
    let duplicate = TestDb::new(pool).await;
    match dashboard([db.queue.clone(), duplicate.queue.clone()]).router() {
        Err(Error::Config(message)) => assert!(message.contains("configured more than once"), "{message}"),
        Err(error) => panic!("unexpected error: {error}"),
        Ok(_) => panic!("duplicate queue names must not leave one database outside /health"),
    }

    // 8. Standalone server limit validation & connection cap below default request cap.
    for server in [
        dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0).header_read_timeout(Duration::ZERO),
        dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0).request_timeout(Duration::ZERO),
        dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0).max_connections(0),
        dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0).max_concurrent_requests(0),
    ] {
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let error = server.run_until(shutdown).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
    }
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0).max_connections(64).run_until(shutdown).await.unwrap();

    // 9. Worker-hosted dashboard rejects custom mount_path.
    let hosted = dashboard([db.queue.clone()]).mount_path("/admin").serve_on("127.0.0.1", 0);
    match Worker::builder(db.queue.clone()).register_job(dashboard_probe).dashboard(hosted).build() {
        Err(Error::Config(message)) => assert!(message.contains("requires mount_path `/`")),
        Err(other) => panic!("expected configuration error, got {other}"),
        Ok(_) => panic!("custom mount path should be rejected"),
    }

    // 10. Startup warnings: unauthenticated dashboard warns once; unkeyed auth throttle warns once.
    {
        let (recorded, _guard) = crate::RecordedEvents::start("message");
        let _ = dashboard([db.queue.clone()]).router().unwrap();
        assert_eq!(
            recorded.matching("without authentication").len(),
            1,
            "an unauthenticated dashboard must announce itself"
        );
        let authed = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        assert_eq!(
            recorded.matching("without authentication").len(),
            1,
            "a protected dashboard has nothing to warn about"
        );
        for _ in 0..3 {
            let (status, _) = get_json(&authed, "/api/queues").await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }
        assert_eq!(
            recorded.matching("one throttle bucket").len(),
            1,
            "the deployment problem is reported once, not once per request"
        );
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_worker_hosted_health_reports_degraded_worker_components(pool: PgPool) {
    // A pool of the test's own, because the test closes the queue's pool below: closing the one the `#[sqlx::test]`
    // fixture owns stalled the harness's own teardown, often by ten seconds or more, and reported the test as having
    // held onto its pool.
    let db = TestDb::new(crate::pool_with_max(&pool, 5).await).await;
    let key = "dashboard-health-revision";
    // Publish revision 1, then bring up a worker that reuses that revision for a
    // different schedule. The database rejects the definition, which is a real
    // deploy mistake and degrades `Scheduler` health. (A *superseded* revision
    // is not a failure — that is the normal state of a not-yet-upgraded worker.)
    let authority = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(
            "0 0 1 1 *",
            dashboard_probe::job(()).dedupe_key(key),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::default() },
        )
        .timers(test_timers())
        .build()
        .unwrap();
    let authority_shutdown = CancellationToken::new();
    let authority_run = tokio::spawn(authority.run_until(authority_shutdown.clone()));
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "authoritative cron revision was not stored",
        || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT revision FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2",
            )
            .bind(db.queue.name())
            .bind(key)
            .fetch_optional(&pool)
            .await
            .unwrap()
                == Some(1)
        },
    )
    .await;
    stop_run(&authority_shutdown, authority_run).await;

    let dashboard =
        pgqueue::__test_support::dashboard_health_probe_ttl(dashboard([db.queue.clone()]), Duration::from_millis(50))
            .serve_on("127.0.0.1", 0);
    let mut dashboard_handle = dashboard.server_handle();
    let lower = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(
            "0 0 2 1 *",
            dashboard_probe::job(()).dedupe_key(key),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::default() },
        )
        .timers(WorkerTimers { schedule: Duration::from_millis(50), ..test_timers() })
        .dashboard(dashboard)
        .build()
        .unwrap();
    let health = lower.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(lower.run_until(shutdown.clone()));
    let address =
        tokio::time::timeout(Duration::from_secs(5), dashboard_handle.wait_until_ready()).await.unwrap().unwrap();
    wait_until(Duration::from_secs(5), Duration::from_millis(10), "lower revision worker did not degrade", || async {
        health.snapshot().status == WorkerHealthStatus::Degraded
    })
    .await;

    // A degraded component remains ready while its queue is reachable, and the
    // degradation is still visible in the body and in `Worker::health`.
    let response = http_get(address, "/health", None).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("DEGRADED"), "{response}");

    // Degradation must not bypass the database half of the readiness check.
    // Let the successful probe age out, then make the shared queue pool fail
    // immediately without depending on an external Postgres outage.
    db.queue.pool().close().await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let response = http_get(address, "/health", None).await;
    assert!(response.starts_with("HTTP/1.1 500"), "{response}");
    assert!(response.contains("unhealthy"), "{response}");
    stop_run(&shutdown, run).await;
}

/// Worker views, non-object stats, cursor pagination without totals, and hiding
/// expired leases.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_worker_views_cursors_and_expired_leases(pool: PgPool) {
    // 1. Queues overview bounded signals and worker detail/404.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("workers_overview")).await;
        db.queue.enqueue_raw(new_job("a", |_| {})).await.unwrap();
        let worker_id = Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({"complete": 1}), None, Duration::from_secs(60)).await.unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, "/api/queues").await;
        assert_eq!(status, StatusCode::OK);
        let queues = body["queues"].as_array().unwrap();
        assert_eq!(queues.len(), 1);
        assert_eq!(queues[0]["name"], "workers_overview");
        assert!(queues[0]["oldest_ready_at"].is_string());
        assert_eq!(queues[0]["execution"], "idle");
        assert_eq!(queues[0]["has_live_workers"], true);
        assert!(queues[0]["latest_failure_or_abort_at"].is_null());

        let (status, body) = get_json(&router, "/api/queues/workers_overview/workers?limit=1").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["workers"].as_array().unwrap().len(), 1);
        assert!(body["next_cursor"].is_null());

        let (status, body) = get_json(&router, &format!("/api/queues/workers_overview/workers/{worker_id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["worker"]["id"], worker_id.to_string());

        let missing = Uuid::now_v7();
        let (status, _) = get_json(&router, &format!("/api/queues/workers_overview/workers/{missing}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    // 2. Worker pages accept non-object stats (null and scalar JSON).
    {
        let db = TestDb::with(pool.clone(), |b| b.name("workers_non_obj")).await;
        let null_stats_worker = Uuid::now_v7();
        db.queue.write_worker_info(null_stats_worker, Value::Null, None, Duration::from_secs(60)).await.unwrap();
        let scalar_stats_worker = Uuid::now_v7();
        db.queue.write_worker_info(scalar_stats_worker, json!(7), None, Duration::from_secs(60)).await.unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, "/api/queues/workers_non_obj/workers").await;
        assert_eq!(status, StatusCode::OK);
        let workers = body["workers"].as_array().unwrap();
        assert!(workers.iter().any(|worker| worker["stats"].is_null()));
        assert!(workers.iter().any(|worker| worker["stats"] == 7));

        let (status, body) =
            get_json(&router, &format!("/api/queues/workers_non_obj/workers/{null_stats_worker}")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["worker"]["stats"].is_null());

        let (status, body) =
            get_json(&router, &format!("/api/queues/workers_non_obj/workers/{scalar_stats_worker}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["worker"]["stats"], 7);
    }

    // 3. Worker pages use keyset cursors without exact totals and reject half cursors.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("workers_cursor")).await;
        for complete in 1..=3 {
            db.queue
                .write_worker_info(Uuid::now_v7(), json!({"complete": complete}), None, Duration::from_secs(60))
                .await
                .unwrap();
        }
        let router = dashboard([db.queue.clone()]).router().unwrap();

        let (status, first) = get_json(&router, "/api/queues/workers_cursor/workers?limit=2").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(first["workers"].as_array().unwrap().len(), 2);
        assert!(first.get("total").is_none());
        let first_ids = first["workers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|worker| worker["id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        let cursor = first["next_cursor"].as_object().unwrap();
        let cursor_time = cursor["started_at"].as_str().unwrap();
        let cursor_id = cursor["id"].as_str().unwrap();

        let (status, second) = get_json(
            &router,
            &format!(
                "/api/queues/workers_cursor/workers?limit=2&cursor_started_at={cursor_time}&cursor_id={cursor_id}"
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(second["workers"].as_array().unwrap().len(), 1);
        assert!(second["next_cursor"].is_null());
        assert!(!first_ids.contains(&second["workers"][0]["id"].as_str().unwrap().to_owned()));

        let (status, _) =
            get_json(&router, "/api/queues/workers_cursor/workers?cursor_id=00000000-0000-0000-0000-000000000000")
                .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    // 4. Expired worker leases are omitted from listings and 404 on detail.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("workers_expired")).await;
        let live = Uuid::now_v7();
        let lapsed = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO pgqueue.workers (id, queue, stats, expires_at) VALUES
                 ($1, $3, '{}'::jsonb, now() + interval '60 seconds'),
                 ($2, $3, '{}'::jsonb, now() - interval '1 second')",
        )
        .bind(live)
        .bind(lapsed)
        .bind(db.queue.name())
        .execute(&pool)
        .await
        .unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, &format!("/api/queues/workers_expired/workers/{live}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["worker"]["id"], json!(live));

        let (status, body) = get_json(&router, &format!("/api/queues/workers_expired/workers/{lapsed}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "This worker is no longer running.");

        let (status, body) = get_json(&router, "/api/queues/workers_expired/workers").await;
        assert_eq!(status, StatusCode::OK);
        let listed = body["workers"].as_array().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0]["id"], json!(live));
    }
}

/// Queue signals, retried ready-since timestamps, multi-queue scoping, and
/// retry/abort actions including cron reruns beside a live occurrence.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_queue_signals_multi_queue_scoping_and_actions(pool: PgPool) {
    // 1. Queue signals report ready, scheduled, execution, and terminal states.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("signals_states")).await;
        db.queue.enqueue_raw(new_job("ready", |_| {})).await.unwrap();
        db.queue.enqueue(dashboard_probe::job(()).delay(Duration::from_secs(3_600))).await.unwrap().unwrap();
        let mut running = db.queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        let running = running.remove(0);
        db.queue.enqueue_raw(new_job("failure", |_| {})).await.unwrap();
        let mut failed = db.queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        let failed = failed.remove(0);
        assert!(db.queue.finish(&failed, JobStatus::Failed, None, Some("test failure")).await.unwrap());
        let failed_at = db.queue.fetch_job(failed.id).await.unwrap().unwrap().completed_at.unwrap();
        sqlx::query("INSERT INTO pgqueue.jobs (queue, name, status) VALUES ($1, 'foreign-failure', 'failed')")
            .bind(db.queue.name())
            .execute(&pool)
            .await
            .unwrap();

        let (_, body) = get_json(&dashboard([db.queue.clone()]).router().unwrap(), "/api/queues").await;
        assert_eq!(body["queues"][0]["latest_failure_or_abort_at"], failed_at.to_string());

        let aborted = db.queue.enqueue_raw(new_job("aborted", |_| {})).await.unwrap().unwrap();
        assert!(db.queue.abort_job(aborted, "test abort").await.unwrap());
        let aborted_at = db.queue.fetch_job(aborted).await.unwrap().unwrap().completed_at.unwrap();

        let router = pgqueue::__test_support::dashboard_queue_signals_ttl(
            dashboard([db.queue.clone()]),
            Duration::from_millis(50),
        )
        .router()
        .unwrap();
        let (status, body) = get_json(&router, "/api/queues").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["queues"][0]["oldest_ready_at"].is_null());
        assert!(body["queues"][0]["next_scheduled_at"].is_string());
        assert_eq!(body["queues"][0]["execution"], "running");
        assert_eq!(body["queues"][0]["latest_failure_or_abort_at"], aborted_at.to_string());

        assert!(db.queue.abort_job(running.id, "dashboard signal test").await.unwrap());
        wait_until(
            Duration::from_secs(5),
            Duration::from_millis(20),
            "the queue overview never reported the aborting execution",
            || async {
                let (_, body) = get_json(&router, "/api/queues").await;
                body["queues"][0]["execution"] == "aborting"
            },
        )
        .await;

        let (status, _) = get_json(&router, "/api/queues/signals_states").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    // 2. Ready-since reflects when a zero-delay retried job became ready again.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("signals_retry")).await;
        let id = db
            .queue
            .enqueue_raw(new_job("retried", |job| {
                job.scheduled_at = Some(jiff::Timestamp::now() - jiff::SignedDuration::from_secs(3600));
                job.config.max_attempts = 2;
                job.config.retry_delay = Duration::ZERO;
            }))
            .await
            .unwrap()
            .unwrap();
        let claimed = db.queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(db.queue.retry(&claimed, "failed: transient").await.unwrap());
        let row = db.queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.scheduled_at, claimed.scheduled_at, "the retry keeps its place in line");

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, "/api/queues").await;
        assert_eq!(status, StatusCode::OK);
        let ready_since = body["queues"][0]["oldest_ready_at"].as_str().unwrap().parse::<jiff::Timestamp>().unwrap();
        assert_eq!(Some(ready_since), row.touched_at, "ready since the retry put it back, not since it was first due");
    }

    // 3. Multi-queue overview & cross-queue read/mutation isolation.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("scope_default")).await;
        let other = db.another_queue(|b| b.name("emails")).await;
        let other_id = other.enqueue_raw(JobRequest::new("send", json!({"to": "x"}))).await.unwrap().unwrap();
        let owned_id = db.queue.enqueue_raw(new_job("owned", |_| {})).await.unwrap().unwrap();

        let router = dashboard([db.queue.clone(), other]).router().unwrap();
        let (_, body) = get_json(&router, "/api/queues").await;
        let queues = body["queues"].as_array().unwrap();
        assert_eq!(queues.len(), 2);
        assert_eq!(queues[0]["name"], "scope_default");
        assert_eq!(queues[1]["name"], "emails");
        assert!(queues[1]["oldest_ready_at"].is_string());

        assert_eq!(
            get_json(&router, &format!("/api/queues/scope_default/jobs/{other_id}")).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            post_json(&router, &format!("/api/queues/emails/jobs/{owned_id}/abort")).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(db.queue.fetch_job(owned_id).await.unwrap().unwrap().status, JobStatus::Queued);

        let (_, body) = post_json(&router, &format!("/api/queues/scope_default/jobs/{owned_id}/abort")).await;
        assert_eq!(body["aborted"], true);
        assert_eq!(
            post_json(&router, &format!("/api/queues/emails/jobs/{owned_id}/retry")).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(db.queue.fetch_job(owned_id).await.unwrap().unwrap().status, JobStatus::Aborted);
    }

    // 4. Job detail retry and abort actions, CSRF guard, no-op retry, and missing job 404.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("actions_detail")).await;
        let id = db.queue.enqueue_raw(new_job("j", |_| {})).await.unwrap().unwrap();
        let router = dashboard([db.queue.clone()]).router().unwrap();

        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/queues/actions_detail/jobs/{id}/abort"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "CSRF guard");

        let (status, body) = get_json(&router, &format!("/api/queues/actions_detail/jobs/{id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["job"]["id"], json!(id.to_string()));
        assert_eq!(body["job"]["status"], "queued");

        let (status, body) = post_json(&router, &format!("/api/queues/actions_detail/jobs/{id}/abort")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["aborted"], true);
        let row = db.queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("aborted from dashboard"));

        let (status, body) = post_json(&router, &format!("/api/queues/actions_detail/jobs/{id}/retry")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["retried"], true);
        let retry_id: Uuid = body["job_id"].as_str().unwrap().parse().unwrap();
        assert_ne!(retry_id, id);
        assert_eq!(db.queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborted);
        assert_eq!(db.queue.fetch_job(retry_id).await.unwrap().unwrap().status, JobStatus::Queued);
        let (_, body) = get_json(&router, &format!("/api/queues/actions_detail/jobs/{id}")).await;
        assert!(body["job"]["retried_at"].is_string(), "{body}");
        let (_, body) = get_json(&router, &format!("/api/queues/actions_detail/jobs/{retry_id}")).await;
        assert_eq!(body["job"]["retried_at"], Value::Null, "{body}");

        let (status, body) = post_json(&router, &format!("/api/queues/actions_detail/jobs/{retry_id}/retry")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["retried"], false);

        let missing = Uuid::now_v7();
        assert_eq!(
            get_json(&router, &format!("/api/queues/actions_detail/jobs/{missing}")).await.0,
            StatusCode::NOT_FOUND
        );
        for action in ["retry", "abort"] {
            let (status, body) =
                post_json(&router, &format!("/api/queues/actions_detail/jobs/{missing}/{action}")).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{action}: {body}");
        }
    }

    // 5. Retrying a failed cron occurrence creates a keyless one-off beside a live next occurrence.
    {
        let db = TestDb::with(pool, |b| b.name("cron_retry")).await;
        let failed = db.queue.enqueue_raw(new_job("tick", |_| {})).await.unwrap().unwrap();
        sqlx::query(
            "UPDATE pgqueue.jobs SET kind = 'cron', cron_expr = '* * * * *', \
             dedupe_key = 'cron:tick', status = 'failed', completed_at = now(), \
             error = 'failed: boom' WHERE id = $1",
        )
        .bind(failed)
        .execute(db.queue.pool())
        .await
        .unwrap();
        let next = db
            .queue
            .enqueue_raw(new_job("tick", |job| job.dedupe_key = Some("cron:tick".into())))
            .await
            .unwrap()
            .unwrap();
        sqlx::query("UPDATE pgqueue.jobs SET kind = 'cron', cron_expr = '* * * * *' WHERE id = $1")
            .bind(next)
            .execute(db.queue.pool())
            .await
            .unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = post_json(&router, &format!("/api/queues/cron_retry/jobs/{failed}/retry")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["retried"], true, "{body}");
        let retry_id: Uuid = body["job_id"].as_str().unwrap().parse().unwrap();

        let rerun = db.queue.fetch_job(retry_id).await.unwrap().unwrap();
        assert_eq!(rerun.status, JobStatus::Queued);
        assert_eq!(rerun.dedupe_key, None);
        assert_eq!(
            db.queue.fetch_job(next).await.unwrap().unwrap().status,
            JobStatus::Queued,
            "the scheduled occurrence is untouched"
        );
    }
}

/// Jobs listing filtering, newest-first keyset pagination, empty kind parameter,
/// and query validation (overlong names, NUL bytes, out-of-range cursors).
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_jobs_listing_pagination_and_query_validation(pool: PgPool) {
    // 1. Status/name filtering, single-step cursor, typeahead prefix, and bad query params.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("listing_filter")).await;
        for name in ["alpha", "alpha", "beta"] {
            db.queue.enqueue_raw(new_job(name, |_| {})).await.unwrap();
        }
        db.queue.dequeue(1, Uuid::now_v7()).await.unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (_, body) = get_json(&router, "/api/queues/listing_filter/jobs").await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 3);
        let (_, body) = get_json(&router, "/api/queues/listing_filter/jobs?status=queued").await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 2);
        let (_, body) = get_json(&router, "/api/queues/listing_filter/jobs?status=queued,running").await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 3);
        let (_, body) = get_json(&router, "/api/queues/listing_filter/jobs?status=queued,queued").await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 2);
        let (_, body) = get_json(&router, "/api/queues/listing_filter/jobs?status=").await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 3);
        let (_, body) = get_json(&router, "/api/queues/listing_filter/jobs?name=beta").await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 1);
        let (_, body) = get_json(&router, "/api/queues/listing_filter/jobs?name=ALP").await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 0, "job listing uses an exact handler name");

        let (_, body) = get_json(&router, "/api/queues/listing_filter/jobs?limit=1").await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 1);
        let first_id = body["jobs"][0]["id"].as_str().unwrap();
        let cursor = body["next_cursor"].as_object().unwrap();
        let cursor_time = cursor["enqueued_at"].as_str().unwrap();
        let cursor_id = cursor["id"].as_str().unwrap();
        let (_, body) = get_json(
            &router,
            &format!("/api/queues/listing_filter/jobs?limit=1&cursor_enqueued_at={cursor_time}&cursor_id={cursor_id}"),
        )
        .await;
        assert_eq!(body["jobs"].as_array().unwrap().len(), 1);
        assert_ne!(body["jobs"][0]["id"], first_id);

        let (_, body) = get_json(&router, "/api/queues/listing_filter/job-names?kind=job&prefix=ALP").await;
        assert_eq!(body["names"], json!(["alpha"]));

        for bad in [
            "/api/queues/listing_filter/jobs?cursor_id=00000000-0000-0000-0000-000000000000",
            "/api/queues/listing_filter/jobs?status=bogus",
            "/api/queues/listing_filter/jobs?status=queued,bogus",
            "/api/queues/listing_filter/jobs?status=active",
            "/api/queues/listing_filter/jobs?kind=bogus",
            "/api/queues/listing_filter/job-names?kind=bogus&prefix=job",
            "/api/queues/listing_filter/jobs?offset=1",
            "/api/queues/listing_filter/jobs?updated_within=60",
        ] {
            assert_eq!(get_json(&router, bad).await.0, StatusCode::BAD_REQUEST, "{bad}");
        }

        // What axum itself refuses is answered like the API's other errors, in the JSON the page reads.
        for (method, path) in [
            ("GET", "/api/queues/%FF/jobs"),
            ("GET", "/api/queues/%FF/workers"),
            ("GET", "/api/queues/%FF/job-names"),
            ("GET", "/api/queues/listing_filter/jobs/not-an-id"),
            ("GET", "/api/queues/listing_filter/workers/not-an-id"),
            ("POST", "/api/queues/listing_filter/jobs/not-an-id/retry"),
            ("POST", "/api/queues/listing_filter/jobs/not-an-id/abort"),
        ] {
            let refusal = (StatusCode::BAD_REQUEST, json!({"error": "This address has an invalid queue name or ID."}));
            assert_eq!(request(&router, method, path, None).await, refusal, "{method} {path}");
        }
        for path in [
            "/api/queues/listing_filter/jobs?limit=ten",
            "/api/queues/listing_filter/workers?limit=ten",
            "/api/queues/listing_filter/job-names?limit=1",
        ] {
            let refusal = (StatusCode::BAD_REQUEST, json!({"error": "invalid query parameter"}));
            assert_eq!(get_json(&router, path).await, refusal, "{path}");
        }

        // Overlong job names and prefixes (255 ok, 256 refused before query).
        let longest = "n".repeat(255);
        let overlong = "n".repeat(256);
        for (route, value) in [
            ("/api/queues/listing_filter/jobs?name=", &longest),
            ("/api/queues/listing_filter/job-names?prefix=", &longest),
        ] {
            assert_eq!(get_json(&router, &format!("{route}{value}")).await.0, StatusCode::OK);
        }
        for (route, message) in [
            ("/api/queues/listing_filter/jobs?name=", "job name is too long"),
            ("/api/queues/listing_filter/job-names?prefix=", "job name prefix is too long"),
        ] {
            let (status, body) = get_json(&router, &format!("{route}{overlong}")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{route}");
            assert_eq!(body["error"], message);
        }

        // NUL bytes in name and prefix filters return 400; clean filters still succeed.
        for (path, message) in [
            ("/api/queues/listing_filter/jobs?name=%00", "job name must not contain NUL"),
            ("/api/queues/listing_filter/jobs?name=alp%00ha", "job name must not contain NUL"),
            ("/api/queues/listing_filter/job-names?prefix=%00", "job name prefix must not contain NUL"),
            ("/api/queues/listing_filter/job-names?prefix=alp%00ha", "job name prefix must not contain NUL"),
        ] {
            let (status, body) = get_json(&router, path).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
            assert!(body.to_string().contains(message), "{path}: {body}");
        }
        for path in [
            "/api/queues/listing_filter/jobs?name=alpha",
            "/api/queues/listing_filter/job-names?prefix=alp",
        ] {
            let (status, body) = get_json(&router, path).await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
            assert!(body.to_string().contains("alpha"), "{path}: {body}");
        }

        // Timestamps below PostgreSQL's timestamptz floor are 400; floor itself is 200.
        let cursor_id = Uuid::now_v7();
        for (endpoint, key) in [
            ("/api/queues/listing_filter/jobs", "cursor_enqueued_at"),
            ("/api/queues/listing_filter/workers", "cursor_started_at"),
        ] {
            for timestamp in [
                "-004713-11-23T23:59:59.999999999Z",
                "-004713-11-23T23:59:59Z",
                "-009000-01-01T00:00:00Z",
            ] {
                let path = format!("{endpoint}?{key}={timestamp}&cursor_id={cursor_id}");
                let (status, body) = get_json(&router, &path).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
                assert!(body.to_string().contains("page cursor timestamp is out of range"), "{path}: {body}");
            }
            let path = format!("{endpoint}?{key}=-004713-11-24T00:00:00Z&cursor_id={cursor_id}");
            let (status, body) = get_json(&router, &path).await;
            assert_eq!(status, StatusCode::OK, "{path}: {body}");
        }
    }

    // 2. Keyset pagination newest-first to exhaustion with and without `?name=`.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("listing_page")).await;
        let mut newest_first = Vec::new();
        for (name, status, minutes_ago) in [
            ("walk", "complete", 1),
            ("noise", "failed", 2),
            ("walk", "failed", 3),
            ("walk", "complete", 4),
            ("walk", "complete", 5),
        ] {
            let id: Uuid = sqlx::query_scalar(
                "INSERT INTO pgqueue.jobs (queue, name, status, kind, enqueued_at)
                 VALUES ('listing_page', $1, $2, 'job', now() - $3 * interval '1 minute')
                 RETURNING id",
            )
            .bind(name)
            .bind(status)
            .bind(minutes_ago)
            .fetch_one(&pool)
            .await
            .unwrap();
            newest_first.push((name, id.to_string()));
        }
        let all = newest_first.iter().map(|(_, id)| id.clone()).collect::<Vec<_>>();
        let walk =
            newest_first.iter().filter(|(name, _)| *name == "walk").map(|(_, id)| id.clone()).collect::<Vec<_>>();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        for (base, expected) in [
            ("/api/queues/listing_page/jobs?limit=1", all),
            ("/api/queues/listing_page/jobs?name=walk&limit=1", walk),
        ] {
            let mut seen = Vec::new();
            let mut url = base.to_string();
            for _ in 0..=expected.len() {
                let (status, body) = get_json(&router, &url).await;
                assert_eq!(status, StatusCode::OK, "{url} answered {body}");
                for job in body["jobs"].as_array().unwrap() {
                    seen.push(job["id"].as_str().unwrap().to_string());
                }
                let Some(cursor) = body["next_cursor"].as_object() else {
                    break;
                };
                let time = cursor["enqueued_at"].as_str().unwrap();
                let id = cursor["id"].as_str().unwrap();
                url = format!("{base}&cursor_enqueued_at={time}&cursor_id={id}");
            }
            assert_eq!(seen, expected, "{base} must page newest-first");
        }
    }

    // 3. Empty `?kind=` parameter means the default kind (`job`).
    {
        let db = TestDb::with(pool.clone(), |b| b.name("empty_kind")).await;
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind) VALUES
                 ('empty_kind', 'plain_job', 'complete', 'job'),
                 ('empty_kind', 'nightly', 'complete', 'cron')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let router = dashboard([db.queue.clone()]).router().unwrap();

        let (status, empty) = get_json(&router, "/api/queues/empty_kind/jobs?kind=").await;
        assert_eq!(status, StatusCode::OK);
        let (_, absent) = get_json(&router, "/api/queues/empty_kind/jobs").await;
        assert_eq!(empty, absent);
        assert_eq!(empty["jobs"].as_array().unwrap().len(), 1);
        assert_eq!(empty["jobs"][0]["name"], "plain_job");

        let (status, body) = get_json(&router, "/api/queues/empty_kind/job-names?kind=&prefix=p").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["names"], json!(["plain_job"]));
    }
}

/// Job and worker body shaping: list omits bodies, detail includes and truncates
/// oversized bodies at 64 KiB, exact-cap bodies come back parsed, and deeply
/// nested unparseable JSON is returned as raw text.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_body_shaping_truncation_and_unparseable_json(pool: PgPool) {
    // 1. List omits bodies while detail includes them.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("body_shape")).await;
        let id = db.queue.enqueue_raw(new_job("body-shape", |_| {})).await.unwrap().unwrap();
        sqlx::query("UPDATE pgqueue.jobs SET attempts = 2, refunds = 2, max_attempts = 3 WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        let router = dashboard([db.queue.clone()]).router().unwrap();

        let (status, body) = get_json(&router, "/api/queues/body_shape/jobs").await;
        assert_eq!(status, StatusCode::OK);
        let summary = body["jobs"][0].as_object().unwrap();
        assert_eq!(summary["id"], id.to_string());
        assert_eq!(summary["refunds"], 2, "the page takes the claims given back off the attempts it shows");
        for field in ["payload", "result", "error", "meta"] {
            assert!(!summary.contains_key(field), "list summary unexpectedly included {field}");
        }

        let (status, body) = get_json(&router, &format!("/api/queues/body_shape/jobs/{id}")).await;
        assert_eq!(status, StatusCode::OK);
        let detail = body["job"].as_object().unwrap();
        for field in ["payload", "result", "error", "meta"] {
            assert!(detail.contains_key(field), "job detail omitted required field {field}");
        }
    }

    // 2. Job detail truncates bodies > 64 KiB while leaving small bodies intact.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("job_trunc")).await;
        let huge: Uuid = sqlx::query_scalar(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind, payload, result, meta, error)
             VALUES ('job_trunc', 'huge', 'complete', 'job',
                     jsonb_build_object('blob', repeat('x', 200000)),
                     jsonb_build_object('blob', repeat('y', 200000)),
                     jsonb_build_object('blob', repeat('z', 200000)),
                     repeat('e', 200000))
             RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, &format!("/api/queues/job_trunc/jobs/{huge}")).await;
        assert_eq!(status, StatusCode::OK);
        for field in ["payload", "result", "meta", "error"] {
            let value = body["job"][field]
                .as_str()
                .unwrap_or_else(|| panic!("{field} must come back as the prefix that fit, not the whole body"));
            assert_eq!(value.chars().count(), 64 * 1024, "{field} must be cut to the cap");
            assert_eq!(body["job"][format!("{field}_truncated")], json!(true));
        }

        let small = db.queue.enqueue_raw(new_job("small", |_| {})).await.unwrap().unwrap();
        let (status, body) = get_json(&router, &format!("/api/queues/job_trunc/jobs/{small}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["job"]["payload"], json!({"n": 1}));
        for flag in [
            "payload_truncated",
            "result_truncated",
            "meta_truncated",
            "error_truncated",
        ] {
            assert_eq!(body["job"][flag], json!(false));
        }

        let short: Uuid = sqlx::query_scalar(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind, payload, error)
             VALUES ('job_trunc', 'short', 'failed', 'job', '{}', 'boom')
             RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let (status, body) = get_json(&router, &format!("/api/queues/job_trunc/jobs/{short}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["job"]["error"], json!("boom"));
        assert_eq!(body["job"]["error_truncated"], json!(false));
    }

    // 3. Worker list and detail views truncate stats/metadata > 64 KiB.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("worker_trunc")).await;
        let huge = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO pgqueue.workers (id, queue, stats, metadata, expires_at)
             VALUES ($1, $2,
                     jsonb_build_object('blob', repeat('x', 200000)),
                     jsonb_build_object('blob', repeat('y', 200000)),
                     now() + interval '60 seconds')",
        )
        .bind(huge)
        .bind(db.queue.name())
        .execute(&pool)
        .await
        .unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, "/api/queues/worker_trunc/workers").await;
        assert_eq!(status, StatusCode::OK);
        let listed = &body["workers"][0];
        let (status, body) = get_json(&router, &format!("/api/queues/worker_trunc/workers/{huge}")).await;
        assert_eq!(status, StatusCode::OK);
        let detailed = &body["worker"];

        for worker in [listed, detailed] {
            for field in ["stats", "metadata"] {
                let value = worker[field]
                    .as_str()
                    .unwrap_or_else(|| panic!("{field} must come back as the prefix that fit, not the whole document"));
                assert_eq!(value.chars().count(), 64 * 1024, "{field} must be cut to the cap");
                assert_eq!(worker[format!("{field}_truncated")], json!(true));
            }
        }

        let small = Uuid::now_v7();
        db.queue
            .write_worker_info(small, json!({"complete": 3}), Some(json!({"region": "eu"})), Duration::from_secs(60))
            .await
            .unwrap();
        let (status, body) = get_json(&router, &format!("/api/queues/worker_trunc/workers/{small}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["worker"]["stats"], json!({"complete": 3}));
        assert_eq!(body["worker"]["metadata"], json!({"region": "eu"}));
        assert_eq!(body["worker"]["stats_truncated"], json!(false));
        assert_eq!(body["worker"]["metadata_truncated"], json!(false));

        let bare = Uuid::now_v7();
        db.queue.write_worker_info(bare, json!({}), None, Duration::from_secs(60)).await.unwrap();
        let (status, body) = get_json(&router, &format!("/api/queues/worker_trunc/workers/{bare}")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["worker"]["metadata"].is_null());
        assert_eq!(body["worker"]["metadata_truncated"], json!(false));
    }

    // 4. Exact 64 KiB boundary comes back parsed; 64 KiB + 1 comes back truncated.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("cap_exact")).await;
        let insert = "INSERT INTO pgqueue.jobs (queue, name, status, kind, payload)
             SELECT 'cap_exact', 'at-the-cap', 'complete', 'job',
                    jsonb_build_object('blob', repeat('x', $1 - length(jsonb_build_object('blob', '')::text)))
             RETURNING id";
        let exact: Uuid = sqlx::query_scalar(insert).bind(64 * 1024_i32).fetch_one(&pool).await.unwrap();
        let over: Uuid = sqlx::query_scalar(insert).bind(64 * 1024_i32 + 1).fetch_one(&pool).await.unwrap();
        let rendered = async |id: Uuid| {
            sqlx::query_scalar::<_, i32>("SELECT length(payload::text)::int FROM pgqueue.jobs WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap()
        };
        assert_eq!(rendered(exact).await, 64 * 1024, "fixture is off the cap");
        assert_eq!(rendered(over).await, 64 * 1024 + 1, "fixture is off the cap");

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, &format!("/api/queues/cap_exact/jobs/{exact}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["job"]["payload_truncated"], json!(false), "a body that reaches the cap fits in it");
        assert_eq!(
            body["job"]["payload"]["blob"].as_str().map(str::len),
            Some(64 * 1024 - 12),
            "and comes back parsed, not as its own rendering"
        );

        let (status, body) = get_json(&router, &format!("/api/queues/cap_exact/jobs/{over}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["job"]["payload_truncated"], json!(true));
        assert_eq!(body["job"]["payload"].as_str().map(|body| body.chars().count()), Some(64 * 1024));
    }

    // 5. Deeply nested JSON beyond serde_json's recursion limit is shown as text, not 500.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("unreadable")).await;
        let id: Uuid = sqlx::query_scalar(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind, payload)
             VALUES ('unreadable', 'unreadable', 'complete', 'job', $1::jsonb)
             RETURNING id",
        )
        .bind(format!("{}0{}", "[".repeat(256), "]".repeat(256)))
        .fetch_one(&pool)
        .await
        .unwrap();
        let stored: String = sqlx::query_scalar("SELECT payload::text FROM pgqueue.jobs WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(serde_json::from_str::<Value>(&stored).is_err());

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, &format!("/api/queues/unreadable/jobs/{id}")).await;
        assert_eq!(status, StatusCode::OK, "an unreadable body is not a 500");
        assert_eq!(body["job"]["payload"], json!(stored), "it is handed over as the text PostgreSQL rendered");
        assert_eq!(body["job"]["payload_truncated"], json!(false));
        assert_eq!(body["job"]["payload_unparsed"], json!(true), "the page must not print it as a stored string");
        assert_eq!(body["job"]["meta_unparsed"], json!(false));

        sqlx::query(
            "INSERT INTO pgqueue.workers (id, queue, stats, metadata, expires_at)
             VALUES ($1, 'unreadable', $2::jsonb, '{}', now() + interval '60 seconds')",
        )
        .bind(Uuid::now_v7())
        .bind(&stored)
        .execute(&pool)
        .await
        .unwrap();
        let (status, body) = get_json(&router, "/api/queues/unreadable/workers").await;
        assert_eq!(status, StatusCode::OK);
        let worker = &body["workers"][0];
        assert_eq!(worker["stats"], json!(stored));
        assert_eq!(worker["stats_unparsed"], json!(true), "the page must not show it as never reported");
        assert_eq!(worker["metadata_unparsed"], json!(false));
    }

    // 6. Bodies go out exactly as PostgreSQL printed them. Compared as text, since the tests' own `serde_json` keeps
    //    the digits an application's build drops.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("verbatim")).await;
        let stored =
            r#"{"id": 123456789012345678901234567890, "rate": 0.12345678901234567890, "least": -9223372036854775809}"#;
        let job: Uuid = sqlx::query_scalar(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind, payload, result, meta)
             VALUES ('verbatim', 'verbatim', 'complete', 'job', $1::jsonb, $1::jsonb, $1::jsonb)
             RETURNING id",
        )
        .bind(stored)
        .fetch_one(&pool)
        .await
        .unwrap();
        let worker = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO pgqueue.workers (id, queue, stats, metadata, expires_at)
             VALUES ($1, 'verbatim', $2::jsonb, $2::jsonb, now() + interval '60 seconds')",
        )
        .bind(worker)
        .bind(stored)
        .execute(&pool)
        .await
        .unwrap();
        let printed: String = sqlx::query_scalar("SELECT payload::text FROM pgqueue.jobs WHERE id = $1")
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        for (path, fields) in [
            (format!("jobs/{job}"), &["payload", "result", "meta"][..]),
            (format!("workers/{worker}"), &["stats", "metadata"][..]),
        ] {
            let request = Request::builder().uri(format!("/api/queues/verbatim/{path}")).body(Body::empty()).unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap();
            let body = std::str::from_utf8(&body).unwrap();
            for field in fields {
                assert!(body.contains(&format!("\"{field}\":{printed}")), "{field} was rewritten: {body}");
            }
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_separates_jobs_and_crons(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    db.queue.enqueue(dashboard_probe::job(())).await.unwrap().unwrap();
    let shutdown = CancellationToken::new();
    let worker = Worker::builder(db.queue.clone())
        .schedule_cron("0 * * * *", dashboard_probe::job(()).dedupe_key("custom-dashboard-cron"))
        .timers(test_timers())
        .poll_interval(Duration::from_millis(20))
        .dequeue_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    let router = dashboard([db.queue.clone()]).router().unwrap();

    wait_for_schedule(&pool, db.queue.name(), "custom-dashboard-cron").await;
    set_cron_due(&pool, db.queue.name(), "custom-dashboard-cron", None).await;

    let cron = wait_for_some(Duration::from_secs(15), Duration::from_millis(20), "cron row did not appear", || async {
        let (_, body) = get_json(&router, "/api/queues/default/jobs?kind=cron").await;
        body["jobs"].as_array().and_then(|jobs| jobs.first()).cloned()
    })
    .await;

    assert_eq!(cron["kind"], "cron");
    assert_eq!(cron["cron_expr"], "0 * * * *");
    assert_eq!(cron["dedupe_key"], "custom-dashboard-cron");
    let (_, body) = get_json(&router, "/api/queues/default/jobs?kind=job").await;
    assert_eq!(body["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(body["jobs"][0]["kind"], "job");
    assert!(body["jobs"][0]["cron_expr"].is_null());

    let id = cron["id"].as_str().unwrap();
    let (_, body) = get_json(&router, &format!("/api/queues/default/jobs/{id}")).await;
    assert_eq!(body["job"]["kind"], "cron");
    assert_eq!(body["job"]["cron_expr"], "0 * * * *");
    // The detail is `{"job": ...}`, so the field would sit on the job.
    assert!(body["job"].get("cron_description").is_none());

    stop_run(&shutdown, run).await;
}

/// Basic/browser authentication, sessions, cookies (multiple headers, non-ASCII
/// neighbors, empty/planted same-name cookies, namespaces, mount-path scoping,
/// rotated Max-Age, opt-out Secure), CSRF header guard, and character-counted
/// password minimum.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_authentication_sessions_cookies_and_csrf_guards(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Basic auth gates every route (case-insensitive scheme, extra whitespace, mutation protection).
    {
        let job_id = db.queue.enqueue_raw(new_job("protected", |_| {})).await.unwrap().unwrap();
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();

        assert_eq!(get_json(&router, "/api/queues").await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(get_json(&router, "/").await.0, StatusCode::UNAUTHORIZED);

        // /health bypasses auth.
        let (status, body) = get_json(&router, "/health").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, Value::String("OK".into()));

        // echo -n "admin:s3cretpw" | base64 => YWRtaW46czNjcmV0cHc=
        assert_eq!(request(&router, "GET", "/api/queues", Some("Basic YWRtaW46czNjcmV0cHc=")).await.0, StatusCode::OK);
        let (status, body) = request(&router, "GET", "/", Some("Basic YWRtaW46czNjcmV0cHc=")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.as_str().unwrap().contains("name=\"pgqueue-user\" content=\"admin\""));
        assert_eq!(request(&router, "GET", "/api/queues", Some("basic YWRtaW46czNjcmV0cHc=")).await.0, StatusCode::OK);
        assert_eq!(request(&router, "GET", "/api/queues", Some("BASIC  YWRtaW46czNjcmV0cHc=")).await.0, StatusCode::OK);
        assert_eq!(
            request(&router, "GET", "/api/queues", Some("Basic d3Jvbmc6Y3JlZHM=")).await.0,
            StatusCode::UNAUTHORIZED
        );

        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/queues/default/jobs/{job_id}/abort"))
                    .header("x-pgqueue-request", "dashboard")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(db.queue.fetch_job(job_id).await.unwrap().unwrap().status, JobStatus::Queued);

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/queues/default/jobs/{job_id}/abort"))
                    .header(header::AUTHORIZATION, "Basic YWRtaW46czNjcmV0cHc=")
                    .header("x-pgqueue-request", "dashboard")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(db.queue.fetch_job(job_id).await.unwrap().unwrap().status, JobStatus::Aborted);
    }

    // 2. Unauthenticated dashboard requests carrying X-PGQueue-Request get no WWW-Authenticate challenge.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let response =
            router.clone().oneshot(Request::builder().uri("/api/queues").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Basic realm=\"pgqueue\"");

        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/queues")
                    .header("x-pgqueue-request", "dashboard")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(response.headers().get(header::WWW_AUTHENTICATE).is_none());
    }

    // 3. Every state-changing route refuses a POST without X-PGQueue-Request.
    {
        let id = db.queue.enqueue_raw(new_job("guarded", |_| {})).await.unwrap().unwrap();
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let credential = "Basic YWRtaW46czNjcmV0cHc=";
        for (path, body) in [
            (format!("/api/queues/default/jobs/{id}/abort"), "{}"),
            (format!("/api/queues/default/jobs/{id}/retry"), "{}"),
            ("/api/account/password".to_string(), r#"{"current_password":"s3cretpw","new_password":"a-new-password"}"#),
            ("/api/account/logout".to_string(), "{}"),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(&path)
                        .header(header::AUTHORIZATION, credential)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path} accepted a POST with no action header");
        }
        assert_eq!(db.queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Queued);
    }

    // 4. Browser auth: redirect to /login, login, password rotation (evicts old & inherits Max-Age), logout.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();

        let response = router
            .clone()
            .oneshot(Request::builder().uri("/").header(header::ACCEPT, "text/html").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        assert_eq!(response.headers()[header::LOCATION], "/login");

        // Signing in returns to the page asked for, through a failed try as well, and to no other site or route.
        let page = "/queues/email%20jobs/jobs/0199-a&b";
        let response = router
            .clone()
            .oneshot(Request::builder().uri(page).header(header::ACCEPT, "text/html").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let sign_in = response.headers()[header::LOCATION].to_str().unwrap().to_string();
        assert_eq!(sign_in, "/login?next=/queues/email%2520jobs/jobs/0199-a%26b");
        let field = r#"name="next" value="/queues/email%20jobs/jobs/0199-a&amp;b""#;
        let (_, form) = get_json(&router, &sign_in).await;
        assert!(form.as_str().unwrap().contains(field), "{form}");
        let next = sign_in.strip_prefix("/login?").unwrap();
        let refused = send_login(&router, login_request(), &format!("wrong&{next}")).await;
        assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
        let form = axum::body::to_bytes(refused.into_body(), 1 << 20).await.unwrap();
        assert!(std::str::from_utf8(&form).unwrap().contains(field));
        let accepted = send_login(&router, login_request(), &format!("s3cretpw&{next}")).await;
        assert_eq!(accepted.status(), StatusCode::SEE_OTHER);
        assert_eq!(accepted.headers()[header::LOCATION], page);
        for outside in [
            "//evil.example/queues/a",
            "https://evil.example/queues/a",
            "/queues/../../evil",
            "/queues/%252e%252E/evil",
            "/queues/a%5C..%5Cevil",
            "/queues/a%0D%0ASet-Cookie:x",
            "/api/queues",
            &format!("/queues/{}", "a".repeat(1_024)),
        ] {
            let (_, form) = get_json(&router, &format!("/login?next={outside}")).await;
            assert!(form.as_str().unwrap().contains(r#"name="next" value="""#), "{outside}");
            let accepted = send_login(&router, login_request(), &format!("s3cretpw&next={outside}")).await;
            assert_eq!(accepted.headers()[header::LOCATION], "/", "{outside}");
        }

        let (status, body) = get_json(&router, "/login").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.as_str().unwrap().contains("<span>PGQueue</span>"));
        assert!(!body.as_str().unwrap().contains("value=\"admin\""));

        let response = dashboard_login(&router, "s3cretpw").await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        assert_eq!(response.headers()[header::LOCATION], "/");
        assert!(response.headers()[header::SET_COOKIE].to_str().unwrap().contains("; Secure;"));
        let issued_max_age = cookie_max_age(&response);
        let cookie = session_cookie(&response);
        let other_cookie = login_cookie(&router).await;
        assert_eq!(queues_status(&router, &cookie).await, StatusCode::OK);

        // Password minimum counts characters, not UTF-8 bytes.
        assert_eq!(
            dashboard_change_password(&router, &cookie, "s3cretpw", "éééé").await.status(),
            StatusCode::BAD_REQUEST
        );
        // Wrong current password changes nothing.
        assert_eq!(
            dashboard_change_password(&router, &cookie, "wrong", "newsecret").await.status(),
            StatusCode::FORBIDDEN
        );
        // Rotation replaces cookie, inherits remaining Max-Age, and evicts other sessions.
        let response = dashboard_change_password(&router, &cookie, "s3cretpw", "newsecret").await;
        assert_eq!(response.status(), StatusCode::OK);
        let rotated_max_age = cookie_max_age(&response);
        let remaining = issued_max_age - 60..=issued_max_age;
        assert!(remaining.contains(&rotated_max_age), "issued {issued_max_age}, rotated {rotated_max_age}");
        let rotated_cookie = session_cookie(&response);
        assert_ne!(rotated_cookie, cookie);

        assert_eq!(queues_status(&router, &rotated_cookie).await, StatusCode::OK);
        for stale in [&cookie, &other_cookie] {
            assert_eq!(queues_status(&router, stale).await, StatusCode::UNAUTHORIZED, "{stale}");
        }
        // Multibyte 8-char password is accepted.
        let mb_response = dashboard_change_password(&router, &rotated_cookie, "newsecret", "ééééééée").await;
        assert_eq!(mb_response.status(), StatusCode::OK);
        let final_cookie = session_cookie(&mb_response);
        // Reset back to known ASCII password via Basic auth (also verifies Basic password change sets no cookie).
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/account/password")
                    .header(header::COOKIE, &final_cookie)
                    .header("x-pgqueue-request", "dashboard")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"current_password":"ééééééée","new_password":"newsecret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let rotated_cookie = session_cookie(&response);

        assert_eq!(
            request(&router, "GET", "/api/queues", Some("Basic YWRtaW46czNjcmV0cHc=")).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(request(&router, "GET", "/api/queues", Some("Basic YWRtaW46bmV3c2VjcmV0")).await.0, StatusCode::OK);

        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/account/logout")
                    .header(header::COOKIE, &rotated_cookie)
                    .header("x-pgqueue-request", "dashboard")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers()[header::SET_COOKIE].to_str().unwrap().contains("Max-Age=0"));
        assert!(response.headers()[header::SET_COOKIE].to_str().unwrap().contains("; Secure;"));
        assert_eq!(queues_status(&router, rotated_cookie).await, StatusCode::UNAUTHORIZED);

        // Password change over Basic auth sets no Set-Cookie header.
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/account/password")
                    .header(header::AUTHORIZATION, "Basic YWRtaW46bmV3c2VjcmV0")
                    .header("x-pgqueue-request", "dashboard")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"current_password":"newsecret","new_password":"thirdsecret"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key(header::SET_COOKIE));
    }

    // 5. Cookie parsing edge cases: split Cookie headers, non-ASCII neighbor, empty decoy, planted decoy.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();

        // Split Cookie headers (HTTP/2) on read & logout.
        let cookie = login_cookie(&router).await;
        let split_cookies = |request: axum::http::request::Builder| {
            request.header(header::COOKIE, "theme=dark").header(header::COOKIE, &cookie)
        };
        let response = router
            .clone()
            .oneshot(split_cookies(Request::builder().uri("/api/queues")).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = router
            .clone()
            .oneshot(
                split_cookies(
                    Request::builder()
                        .method("POST")
                        .uri("/api/account/logout")
                        .header("x-pgqueue-request", "dashboard"),
                )
                .body(Body::empty())
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(queues_status(&router, &cookie).await, StatusCode::UNAUTHORIZED);

        // Non-ASCII neighbor cookie on read & logout.
        let cookie = login_cookie(&router).await;
        let lines = [
            format!("theme=caf\u{e9}; {cookie}"),
            format!("{cookie}; theme=caf\u{e9}"),
        ];
        for line in &lines {
            assert_eq!(queues_status(&router, line).await, StatusCode::OK);
        }
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/account/logout")
                    .header(header::COOKIE, axum::http::HeaderValue::from_bytes(lines[0].as_bytes()).unwrap())
                    .header("x-pgqueue-request", "dashboard")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(queues_status(&router, &cookie).await, StatusCode::UNAUTHORIZED);

        // Empty same-name decoy cookie ahead of real cookie.
        let cookie = login_cookie(&router).await;
        let (name, _) = cookie.split_once('=').expect("a name=value cookie");
        let empty = format!("{name}=");
        for cookies in [
            vec![format!("{empty}; {cookie}")],
            vec![empty.clone(), cookie.clone()],
            vec![cookie.clone(), empty.clone()],
        ] {
            let mut req = Request::builder().uri("/api/queues");
            for line in &cookies {
                req = req.header(header::COOKIE, line);
            }
            let response = router.clone().oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "the session must be found behind {cookies:?}");
        }
    }

    // 6. Opt-out of Secure cookies, per-dashboard cookie namespacing, mount-path scoping, and planted decoy under
    // mount.
    {
        let http_router =
            dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").secure_cookies(false).router().unwrap();
        let response = dashboard_login(&http_router, "s3cretpw").await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        let set_cookie = response.headers()[header::SET_COOKIE].to_str().unwrap();
        assert!(!set_cookie.contains("; Secure;"));
        assert!(set_cookie.contains("; HttpOnly; SameSite=Strict;"));

        let first = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let second = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let first_cookie = login_cookie(&first).await;
        let second_cookie = login_cookie(&second).await;
        assert_ne!(
            first_cookie.split_once('=').map(|(name, _)| name),
            second_cookie.split_once('=').map(|(name, _)| name)
        );
        let browser_cookies = format!("{first_cookie}; {second_cookie}");
        for router in [&first, &second] {
            assert_eq!(queues_status(router, &browser_cookies).await, StatusCode::OK);
        }

        // Mount-path scoped cookie + planted decoy cookie on nested mount.
        let nested = Router::new().nest(
            "/admin",
            dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").mount_path("/admin").router().unwrap(),
        );
        let deep = Request::builder().uri("/admin/queues/default").header(header::ACCEPT, "text/html");
        let response = nested.clone().oneshot(deep.body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.headers()[header::LOCATION], "/admin/login?next=/queues/default");
        let login = send_login(&nested, login_request().uri("/admin/login"), "s3cretpw&next=/queues/default").await;
        assert_eq!(login.status(), StatusCode::SEE_OTHER);
        assert_eq!(login.headers()[header::LOCATION], "/admin/queues/default");
        let set_cookie = login.headers()[header::SET_COOKIE].to_str().unwrap();
        assert!(set_cookie.contains("; Path=/admin;"));
        let cookie = session_cookie(&login);
        let (name, token) = cookie.split_once('=').expect("a name=value cookie");
        let planted = format!("{name}=0000000000000000000000000000000000000000000000000000000000000000");

        for cookies in [
            vec![format!("{planted}; {cookie}")],
            vec![planted.clone(), cookie.clone()],
        ] {
            let mut req = Request::builder().uri("/admin/api/queues");
            for line in &cookies {
                req = req.header(header::COOKIE, line);
            }
            let response = nested.clone().oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "a planted cookie hid the session behind {cookies:?}");
        }
        let logout = nested
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/admin/api/account/logout")
                    .header(header::COOKIE, format!("{planted}; {cookie}"))
                    .header("x-pgqueue-request", "dashboard")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(logout.status(), StatusCode::OK);
        assert!(logout.headers()[header::SET_COOKIE].to_str().unwrap().contains("; Path=/admin;"));
        let after = nested
            .oneshot(
                Request::builder()
                    .uri("/admin/api/queues")
                    .header(header::COOKIE, format!("{name}={token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(after.status(), StatusCode::UNAUTHORIZED, "logout reported success without revoking the session");
    }
}

/// Static files, SPA shell, CSP/HSTS/cache headers, framing guard, public static
/// allowlist, and nested mount-path routing.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_static_files_spa_shell_headers_and_nested_routing(pool: PgPool) {
    let db = TestDb::new(pool).await;

    // 1. /health OK, SPA shell, static files, CSP, no-store, and HSTS.
    {
        let router = dashboard([db.queue.clone()]).mount_path("/admin").router().unwrap();
        let (status, body) = get_json(&router, "/health").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, Value::String("OK".into()));

        for path in [
            "/",
            "/queues/default",
            &format!("/queues/default/workers/{}", Uuid::now_v7()),
            &format!("/queues/default/jobs/{}", Uuid::now_v7()),
        ] {
            assert_eq!(get_json(&router, path).await.0, StatusCode::OK, "{path}");
        }

        let (_, shell) = get_json(&router, "/").await;
        let version = shell
            .as_str()
            .and_then(|html| html.split_once("<script type=\"module\" src=\"/admin/static/app.mjs?v="))
            .and_then(|(_, rest)| rest.split_once('"'))
            .map(|(version, _)| version)
            .unwrap_or_else(|| panic!("the shell must load the dashboard as an ES module: {shell}"));

        for file in [
            "app.mjs",
            "app.css",
            "favicon.svg",
            "login.css",
            "pico.min.css",
        ] {
            // A rolling deploy can bring the page of another version these files, which its browser must not keep.
            for (query, policy) in [
                (String::new(), "max-age=3600"),
                (format!("?v={version}"), "max-age=3600"),
                ("?v=0123456789abcdef".to_owned(), "no-store"),
            ] {
                let uri = format!("/static/{file}{query}");
                let request = Request::builder().uri(&uri).body(Body::empty()).unwrap();
                let response = router.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK, "{uri}");
                assert_eq!(response.headers().get(header::CACHE_CONTROL).unwrap(), policy, "{uri}");
            }
        }
        assert_eq!(get_json(&router, "/static/nope.css").await.0, StatusCode::NOT_FOUND);

        let response = router.clone().oneshot(Request::builder().uri("/").body(Body::empty()).unwrap()).await.unwrap();
        let csp = response
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .and_then(|value| value.to_str().ok())
            .expect("a content security policy");
        for directive in [
            "frame-ancestors 'none'",
            "base-uri 'none'",
            "form-action 'self'",
        ] {
            assert!(csp.contains(directive), "{directive} missing from {csp:?}");
        }
        assert!(csp.contains("style-src 'self';"), "style-src must be exactly 'self' in {csp:?}");
        assert!(!csp.contains("unsafe-inline"), "no directive may license inline styles: {csp:?}");
        assert_eq!(response.headers().get(header::CACHE_CONTROL).unwrap(), "no-store");
        assert_eq!(response.headers().get(header::STRICT_TRANSPORT_SECURITY).unwrap(), "max-age=31536000");

        // Ambiguous request framing (CL + TE) returns 400 + Connection: close + security headers.
        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/queues")
                    .header(header::CONTENT_LENGTH, "4")
                    .header(header::TRANSFER_ENCODING, "chunked")
                    .body(Body::from("0\r\n\r\n"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.headers().get(header::CONNECTION).unwrap(), "close");
        assert!(response.headers().contains_key(header::CONTENT_SECURITY_POLICY));
        assert_eq!(response.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(), "nosniff");
        assert_eq!(response.headers().get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
    }

    // 2. Omits HSTS when secure_cookies is false.
    {
        let router = dashboard([db.queue.clone()]).secure_cookies(false).router().unwrap();
        let response = router.oneshot(Request::builder().uri("/").body(Body::empty()).unwrap()).await.unwrap();
        assert!(response.headers().get(header::STRICT_TRANSPORT_SECURITY).is_none());
    }

    // 3. Static route serves only the public file allowlist on an authenticated router.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        for guarded in ["/api/queues", "/api/account/password", "/"] {
            assert_eq!(get_json(&router, guarded).await.0, StatusCode::UNAUTHORIZED, "{guarded}");
        }
        for public in [
            "/static/app.mjs",
            "/static/app.css",
            "/static/favicon.svg",
            "/static/login.css",
            "/static/pico.min.css",
        ] {
            assert_eq!(get_json(&router, public).await.0, StatusCode::OK, "{public}");
        }
        for private in ["/static/index.html", "/static/login.html"] {
            assert_eq!(get_json(&router, private).await.0, StatusCode::NOT_FOUND, "{private}");
        }
    }

    // 4. Nested router keeps static cache policy and serves the home breadcrumb URL (`/admin`, not `/admin/`).
    {
        let router = Router::new().nest("/admin", dashboard([db.queue.clone()]).mount_path("/admin").router().unwrap());
        let response = router
            .clone()
            .oneshot(Request::builder().uri("/admin/static/app.mjs").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(header::CACHE_CONTROL).unwrap(), "max-age=3600");

        let (status, body) = get_json(&router, "/admin/queues/default").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.as_str().unwrap_or_default().contains("name=\"pgqueue-root\" content=\"/admin\""));
        assert!(body.as_str().unwrap_or_default().contains("name=\"pgqueue-request-timeout-ms\" content=\"0\""));
        assert_eq!(get_json(&router, "/admin").await.0, StatusCode::OK);
        assert_eq!(get_json(&router, "/admin/").await.0, StatusCode::NOT_FOUND);
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_broken_database_yields_500s(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let router = dashboard([db.queue.clone()]).router().unwrap();
    // Nuke the schema out from under the dashboard.
    sqlx::query("DROP SCHEMA pgqueue CASCADE").execute(db.queue.pool()).await.unwrap();

    let (status, body) = get_json(&router, "/api/queues").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["error"], "Something went wrong on the dashboard server. Its log has the details.");

    let (status, _) = get_json(&router, "/health").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}

/// Standalone dashboard server lifecycle, partial-header timeout, connection
/// cap, multi-family localhost binding, bind conflict, and dual-stack per-client
/// login throttling.
#[sqlx::test(migrations = "./migrations")]
async fn test_standalone_dashboard_server_lifecycle_limits_and_per_client_throttling(pool: PgPool) {
    let db = TestDb::new(pool).await;

    // 1. Runs with Basic auth until cancelled and stops serving afterward.
    {
        let server = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").serve_on("localhost", 0);
        let mut handle = server.server_handle();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(server.run_until(shutdown.clone()));
        let address = tokio::time::timeout(Duration::from_secs(5), handle.wait_until_ready()).await.unwrap().unwrap();
        assert_eq!(handle.local_addr(), Some(address));

        let response = http_get(address, "/api/queues", None).await;
        assert!(response.starts_with("HTTP/1.1 401"), "{response}");
        let response = http_get(address, "/api/queues", Some("Basic YWRtaW46czNjcmV0cHc=")).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("\"name\":\"default\""), "{response}");

        stop_run(&shutdown, run).await;
        assert!(dashboard_stopped_serving(address).await, "the dashboard kept serving after its run returned");
    }

    // 2. Times out partial headers.
    {
        let server =
            dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0).header_read_timeout(Duration::from_millis(50));
        let (address, shutdown, run) = run_dashboard(server).await;

        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        stream.write_all(b"GET /health HTTP/1.1\r\nHost:").await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), stream.read_to_end(&mut response))
            .await
            .expect("partial header connection outlived its configured timeout")
            .unwrap();

        stop_run(&shutdown, run).await;
    }

    // 3. Caps accepted connections at max_connections(1).
    {
        let server = dashboard([db.queue.clone()])
            .serve_on("127.0.0.1", 0)
            .header_read_timeout(Duration::from_secs(5))
            .max_connections(1)
            .max_concurrent_requests(1);
        let (address, shutdown, run) = run_dashboard(server).await;

        let mut first = tokio::net::TcpStream::connect(address).await.unwrap();
        first.write_all(b"GET /health HTTP/1.1\r\nHost:").await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut second = tokio::net::TcpStream::connect(address).await.unwrap();
        second
            .write_all(format!("GET /health HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut byte = [0_u8; 1];
        assert!(
            tokio::time::timeout(Duration::from_millis(100), second.read(&mut byte)).await.is_err(),
            "a second connection was served while the only connection slot was occupied"
        );

        drop(first);
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(2), second.read_to_string(&mut response))
            .await
            .expect("second connection was not accepted after the slot opened")
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");

        stop_run(&shutdown, run).await;
    }

    // 4. Reports bind failure when port is already occupied.
    {
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = occupied.local_addr().unwrap();
        let server = dashboard([db.queue.clone()]).serve_on(address.ip().to_string(), address.port());
        let mut handle = server.server_handle();

        let error = server.run_until(CancellationToken::new()).await.unwrap_err();
        match error {
            Error::Dashboard(error) => assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse),
            other => panic!("expected dashboard bind error, got {other}"),
        }
        assert_eq!(handle.wait_until_ready().await, None);
    }

    // 5. Serves every bindable address `localhost` resolves to and rejects partial-family port conflict.
    {
        let mut families = Vec::new();
        for address in tokio::net::lookup_host(("localhost", 0)).await.unwrap() {
            if !families.contains(&address.ip()) && tokio::net::TcpListener::bind((address.ip(), 0)).await.is_ok() {
                families.push(address.ip());
            }
        }
        if families.len() >= 2 {
            let server = dashboard([db.queue.clone()]).serve_on("localhost", 0);
            let mut handle = server.server_handle();
            let shutdown = CancellationToken::new();
            let run = tokio::spawn(server.run_until(shutdown.clone()));
            let port =
                tokio::time::timeout(Duration::from_secs(5), handle.wait_until_ready()).await.unwrap().unwrap().port();
            for family in &families {
                let response = http_get(SocketAddr::new(*family, port), "/health", None).await;
                assert!(response.starts_with("HTTP/1.1 200"), "{family} was not served: {response}");
            }
            stop_run(&shutdown, run).await;

            let occupied = tokio::net::TcpListener::bind((families[1], 0)).await.unwrap();
            let conflicting =
                dashboard([db.queue.clone()]).serve_on("localhost", occupied.local_addr().unwrap().port());
            match conflicting.run_until(CancellationToken::new()).await.unwrap_err() {
                Error::Dashboard(error) => assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse),
                other => panic!("expected the bind to fail, got {other}"),
            }
        }
    }

    // 6. Dual-stack per-client login throttling charges each guess to the peer that made it.
    if let Some(port) = dual_stack_port().await {
        let served =
            dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").secure_cookies(false).serve_on("::", port);
        let (bound, shutdown, server) = run_dashboard(served).await;
        let attacker = SocketAddr::from(([127, 0, 0, 1], bound.port()));
        let operator = SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], bound.port()));

        let flooding = CancellationToken::new();
        let refused = Arc::new(AtomicUsize::new(0));
        let mut flood = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let stop = flooding.clone();
            let refused = refused.clone();
            flood.spawn(async move {
                while !stop.is_cancelled() {
                    let response = tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        response = http_login(attacker, "wrong") => response,
                    };
                    if response.starts_with("HTTP/1.1 429") {
                        refused.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });
        }
        wait_until(
            Duration::from_secs(10),
            Duration::from_millis(20),
            "the flooding client never ran out of budget",
            || async { refused.load(Ordering::SeqCst) > 0 },
        )
        .await;

        for attempt in 0..5 {
            let response = http_login(operator, "s3cretpw").await;
            assert!(
                response.starts_with("HTTP/1.1 303"),
                "attempt {attempt} was locked out by another client's flood: {response}"
            );
        }

        flooding.cancel();
        flood.join_all().await;
        stop_run(&shutdown, server).await;
    }
}

/// A client that slowly reads its response must lose the connection by a fixed deadline. A permit is acquired before
/// accepting each connection, so clients that pipeline a large public file and occasionally make write progress would
/// otherwise hold every slot forever. `/health` would then never be accepted, which is a restart for a worker that is
/// fine.
#[sqlx::test(migrations = "./migrations")]
async fn test_served_dashboard_drops_a_slow_reader_that_keeps_making_progress(pool: PgPool) {
    const CONNECTIONS: usize = 2;
    const CONNECTION_DEADLINE: Duration = Duration::from_millis(500);
    // The 81 KB static file, asked for enough times that socket buffers and the deliberately slow reads below cannot
    // finish all the responses before the assertion.
    const REQUESTS: usize = 64;
    let db = TestDb::new(pool.clone()).await;
    let server = dashboard([db.queue.clone()])
        .serve_on("127.0.0.1", 0)
        .max_connections(CONNECTIONS)
        // Longer than the connection deadline, so Hyper's keep-alive header timer cannot free these slots first.
        .header_read_timeout(Duration::from_secs(30))
        .request_timeout(CONNECTION_DEADLINE);
    let (address, shutdown, run) = run_dashboard(server).await;

    let stop_reading = CancellationToken::new();
    let readers_ready = Arc::new(tokio::sync::Barrier::new(CONNECTIONS + 1));
    let slow_read_started = tokio::time::Instant::now();
    let mut slow_readers = Vec::new();
    for _ in 0..CONNECTIONS {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(1024).unwrap();
        let mut stream = socket.connect(address).await.unwrap();
        let requests = format!("GET /static/pico.min.css HTTP/1.1\r\nHost: {address}\r\n\r\n").repeat(REQUESTS);
        stream.write_all(requests.as_bytes()).await.unwrap();
        let stop_reading = stop_reading.clone();
        let readers_ready = Arc::clone(&readers_ready);
        slow_readers.push(tokio::spawn(async move {
            let mut buffer = [0_u8; 1024];
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_millis(40)).await;
                let read = tokio::time::timeout(Duration::from_millis(100), stream.read(&mut buffer))
                    .await
                    .expect("a slow reader received no response bytes before the connection deadline")
                    .expect("a slow reader was disconnected before the connection deadline");
                assert!(read > 0, "a slow reader reached EOF before the connection deadline");
            }

            readers_ready.wait().await;
            loop {
                tokio::select! {
                    _ = stop_reading.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(40)) => {
                        match stream.read(&mut buffer).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                    }
                }
            }
        }));
    }

    tokio::time::timeout(Duration::from_secs(5), readers_ready.wait())
        .await
        .expect("a slow reader failed before reaching the barrier; see its panic above");
    assert!(
        slow_read_started.elapsed() + Duration::from_millis(80) < CONNECTION_DEADLINE,
        "the slow readers did not make progress early enough to check the pre-deadline connection state"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), http_get(address, "/health", None)).await.is_err(),
        "the server released a slow reader before its connection deadline"
    );

    // Unblocks immediately once the 500ms connection deadline fires.
    let response =
        tokio::time::timeout(CONNECTION_DEADLINE + Duration::from_secs(2), http_get(address, "/health", None))
            .await
            .expect("slow readers making progress kept every connection slot past the absolute deadline");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    stop_reading.cancel();
    for slow_reader in slow_readers {
        slow_reader.await.unwrap();
    }
    stop_run(&shutdown, run).await;
}

/// Reads one HTTP/1.1 response with a `Content-Length` body off a keep-alive connection, or `None` at EOF.
async fn read_keep_alive_response(stream: &mut tokio::net::TcpStream) -> Option<String> {
    let mut received = Vec::new();
    let mut buffer = [0_u8; 4096];
    loop {
        if let Some(end) = received.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&received[..end]).to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .map_or(0, |value| value.trim().parse::<usize>().unwrap());
            if received.len() >= end + 4 + length {
                return Some(String::from_utf8_lossy(&received[..end + 4 + length]).into_owned());
            }
        }
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => return None,
            Ok(read) => received.extend_from_slice(&buffer[..read]),
        }
    }
}

/// A request still executing when its keep-alive connection reaches the end of its lifetime must be answered, not cut
/// off. Dropping the connection cancelled the handler wherever it stood, so an abort or retry that had committed lost
/// its answer — and a browser resending the post read the operator's own committed action back as refused.
#[sqlx::test(migrations = "./migrations")]
async fn test_served_dashboard_answers_a_request_running_when_its_connection_expires(pool: PgPool) {
    // Both the per-request deadline and the connection's lifetime.
    const REQUEST_TIMEOUT: Duration = Duration::from_millis(4_500);
    let db = TestDb::new(pool.clone()).await;
    let job = db.queue.enqueue_raw(new_job("dashboard_lifetime", |_| {})).await.unwrap().job_id();
    let server = dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0).request_timeout(REQUEST_TIMEOUT);
    let (address, shutdown, run) = run_dashboard(server).await;

    // The first response starts the connection's lifetime.
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream.write_all(format!("GET /health HTTP/1.1\r\nHost: {address}\r\n\r\n").as_bytes()).await.unwrap();
    let health = read_keep_alive_response(&mut stream).await.expect("no /health response");
    let lifetime_started = tokio::time::Instant::now();
    assert!(health.starts_with("HTTP/1.1 200"), "{health}");

    // The abort is sent early enough to leave 3s of headroom before connection expiry, then parks on the row lock
    // until past the connection's lifetime while still well inside its own 4.5s request deadline.
    let row_lock = hold_row_lock(&pool, job).await;
    tokio::time::sleep_until(lifetime_started + Duration::from_millis(1_500)).await;
    let abort = format!(
        "POST /api/queues/{}/jobs/{job}/abort HTTP/1.1\r\nHost: {address}\r\nx-pgqueue-request: dashboard\r\n\
         Content-Length: 0\r\n\r\n",
        db.queue.name()
    );
    stream.write_all(abort.as_bytes()).await.unwrap();
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "the abort never reached the held row lock",
        || async { lock_waiters(&pool, None).await >= 1 },
    )
    .await;
    tokio::time::sleep_until(lifetime_started + Duration::from_millis(4_700)).await;
    row_lock.rollback().await.unwrap();

    let response = tokio::time::timeout(REQUEST_TIMEOUT * 3, read_keep_alive_response(&mut stream))
        .await
        .expect("the abort was never answered")
        .expect("the connection was cut off with the abort still running");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with(r#"{"aborted":true}"#), "{response}");
    assert_eq!(db.queue.fetch_job(job).await.unwrap().unwrap().status, JobStatus::Aborted);

    stop_run(&shutdown, run).await;
}

/// `max_concurrent_requests` and `request_timeout` only reach a router that a
/// `DashboardServer` builds for itself, so both are taken against a served
/// dashboard rather than a hand-built limiter: one permit lets one of four
/// concurrent requests reach the database at a time, and every one of them
/// answers instead of hanging on a database that never replies.
#[sqlx::test(migrations = "./migrations")]
async fn test_served_dashboard_bounds_concurrent_requests_and_times_them_out(pool: PgPool) {
    const REQUESTS: usize = 4;
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(4);
    // Room for every request to reach the database at once, which is exactly what the permit prevents.
    let db = TestDb::new(crate::pool_with_max(&pool, REQUESTS as u32).await).await;
    // Warm one pooled connection before locking so the first request reaches the table lock immediately.
    db.queue.counts().await.unwrap();
    // Past the request timeout, so that is what ends a request.
    pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_secs(30), Duration::from_secs(30));
    let server = dashboard([db.queue.clone()])
        .serve_on("127.0.0.1", 0)
        .max_concurrent_requests(1)
        .request_timeout(REQUEST_TIMEOUT);
    let (address, shutdown, run) = run_dashboard(server).await;

    let mut lock = pool.begin().await.unwrap();
    sqlx::raw_sql("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *lock).await.unwrap();
    let spawned = tokio::time::Instant::now();
    let mut requests = tokio::task::JoinSet::new();
    for _ in 0..REQUESTS {
        requests.spawn(http_get(address, "/api/queues/default/jobs", None));
    }
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "no dashboard request ever reached the database",
        || async { lock_waiters(&pool, None).await >= 1 },
    )
    .await;
    let window = spawned + REQUEST_TIMEOUT / 2;
    loop {
        assert!(
            lock_waiters(&pool, None).await <= 1,
            "a single request permit must let only one request at a time reach the database"
        );
        if tokio::time::Instant::now() >= window {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let responses = tokio::time::timeout(REQUEST_TIMEOUT * 3, requests.join_all())
        .await
        .expect("dashboard requests outlived the configured request timeout");
    for response in responses {
        assert!(response.starts_with("HTTP/1.1 504"), "{response}");
        assert!(response.contains("The request took too long"), "{response}");
    }

    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(20),
        "a timed-out dashboard request was still waiting for the table lock",
        || async { lock_waiters(&pool, None).await == 0 },
    )
    .await;
    lock.rollback().await.unwrap();
    stop_run(&shutdown, run).await;
}

/// Clicks `action` on `job` three times against a 2-connection pool while another transaction holds a lock the action
/// needs. Each click must be answered, and none may leave its statement waiting on the server.
async fn click_against_a_held_lock(address: SocketAddr, db: &TestDb, pool: &PgPool, job: Uuid, action: &str) {
    const CLICKS: usize = 3;
    let click = format!(
        "POST /api/queues/{}/jobs/{job}/{action} HTTP/1.1\r\nHost: {address}\r\nx-pgqueue-request: dashboard\r\n\
         Content-Length: 0\r\nConnection: close\r\n\r\n",
        db.queue.name()
    );
    for _ in 0..CLICKS {
        let response = tokio::time::timeout(Duration::from_secs(10), http_once(address, click.clone()))
            .await
            .expect("the action was never answered");
        assert!(response.starts_with("HTTP/1.1 503") || response.starts_with("HTTP/1.1 504"), "{response}");
    }
    tokio::time::timeout(Duration::from_secs(5), db.queue.counts())
        .await
        .expect("dashboard actions answered at their deadline still held the queue's pooled connections")
        .unwrap();
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "a dashboard action answered at its deadline kept waiting for the lock on the server",
        || async { lock_waiters(pool, None).await == 0 },
    )
    .await;
}

/// Served abort/retry actions give up held row and dedupe locks at their request
/// deadlines without leaking pooled connections, and embedded router actions
/// answer 503 with the job unchanged and succeed once released.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_actions_give_up_held_locks_at_their_deadlines(pool: PgPool) {
    let db = TestDb::new(crate::pool_with_max(&pool, 2).await).await;
    let server = dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0).request_timeout(Duration::from_millis(150));
    let (address, shutdown, run) = run_dashboard(server).await;

    // 1. Served abort gives up a held row lock at its deadline.
    let abort_job = db.queue.enqueue_raw(new_job("dashboard_locked_abort", |_| {})).await.unwrap().job_id();
    let row_lock = hold_row_lock(&pool, abort_job).await;
    click_against_a_held_lock(address, &db, &pool, abort_job, "abort").await;
    row_lock.rollback().await.unwrap();
    assert_eq!(
        db.queue.fetch_job(abort_job).await.unwrap().unwrap().status,
        JobStatus::Queued,
        "an abort answered as failed must not land once the lock is released"
    );

    // 2. Served retry gives up a held dedupe key at its deadline.
    let keyed = || new_job("dashboard_locked_retry", |job| job.dedupe_key = Some("held-served".into()));
    let retry_job = db.queue.enqueue_raw(keyed()).await.unwrap().job_id();
    assert!(db.queue.abort_job(retry_job, "operator").await.unwrap());
    let mut caller = pool.begin().await.unwrap();
    db.queue.enqueue_raw_in(&mut caller, keyed()).await.unwrap();
    click_against_a_held_lock(address, &db, &pool, retry_job, "retry").await;
    caller.rollback().await.unwrap();
    let retry_rows =
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE name = 'dashboard_locked_retry'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(retry_rows, 1, "a retry answered as failed must not create its occurrence once the lock is released");
    assert_eq!(db.queue.fetch_job(retry_job).await.unwrap().unwrap().retried_at, None);

    stop_run(&shutdown, run).await;

    // 3. Embedded router actions answer 503 with the job unchanged under held row/dedupe locks, then succeed once free.
    let router =
        pgqueue::__test_support::dashboard_action_lock_wait(dashboard([db.queue.clone()]), Duration::from_secs(1))
            .router()
            .unwrap();
    let keyed = || new_job("dashboard_locked_action", |job| job.dedupe_key = Some("held-embedded".into()));
    let job = db.queue.enqueue_raw(keyed()).await.unwrap().job_id();
    let action = |name: &str| format!("/api/queues/{}/jobs/{job}/{name}", db.queue.name());

    let row_lock = hold_row_lock(&pool, job).await;
    let (status, body) = tokio::time::timeout(Duration::from_secs(10), post_json(&router, &action("abort")))
        .await
        .expect("the abort waited for the row lock past its bound");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body, json!({ "error": "The job is locked by another transaction. Try again in a moment." }));
    row_lock.rollback().await.unwrap();
    assert_eq!(db.queue.fetch_job(job).await.unwrap().unwrap().status, JobStatus::Queued);

    assert!(db.queue.abort_job(job, "operator").await.unwrap());
    let mut caller = pool.begin().await.unwrap();
    db.queue.enqueue_raw_in(&mut caller, keyed()).await.unwrap();
    let (status, body) = tokio::time::timeout(Duration::from_secs(10), post_json(&router, &action("retry")))
        .await
        .expect("the retry waited for the dedupe key's lock past its bound");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(
        body,
        json!({ "error": "The job or its dedupe key is locked by another transaction. Try again in a moment." })
    );
    caller.rollback().await.unwrap();
    assert_eq!(db.queue.fetch_job(job).await.unwrap().unwrap().retried_at, None);

    let (status, body) = post_json(&router, &action("retry")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["retried"], json!(true));
}

/// Worker-hosted dashboard lifecycle: authenticated hosting, availability during
/// drain, bind failure, pre-cancelled skip, and burst completion stop.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_hosted_dashboard_lifecycle_drain_and_burst(pool: PgPool) {
    // 1. Hosts authenticated dashboard and stops it on worker shutdown.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("wh_auth")).await;
        let server = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").serve_on("127.0.0.1", 0);
        let mut handle = server.server_handle();
        let worker = Worker::builder(db.queue.clone()).register_job(dashboard_probe).dashboard(server).build().unwrap();
        let worker_id = worker.id();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        let address = tokio::time::timeout(Duration::from_secs(5), handle.wait_until_ready()).await.unwrap().unwrap();
        assert_eq!(handle.local_addr(), Some(address));

        assert!(http_get(address, "/api/queues", None).await.starts_with("HTTP/1.1 401"));
        let response = http_get(address, "/api/queues", Some("Basic YWRtaW46czNjcmV0cHc=")).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("\"name\":\"wh_auth\""), "{response}");
        let response = http_get(address, "/api/queues/wh_auth/workers", Some("Basic YWRtaW46czNjcmV0cHc=")).await;
        assert!(response.contains(&worker_id.to_string()), "{response}");

        stop_run(&shutdown, run).await;
        assert!(dashboard_stopped_serving(address).await, "the dashboard kept serving after its run returned");
    }

    // 2. Remains available while the worker drains an in-flight job.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("wh_drain")).await;
        let drain = HandlerGate::default();
        let job = db.queue.enqueue(dashboard_slow::job(())).await.unwrap().unwrap();
        let server = dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0);
        let mut handle = server.server_handle();
        let worker = Worker::builder(db.queue.clone())
            .register_job(dashboard_slow)
            .state(drain.clone())
            .dashboard(server)
            .shutdown_grace(Duration::from_secs(10))
            .build()
            .unwrap();
        let worker_id = worker.id();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        let address = tokio::time::timeout(Duration::from_secs(5), handle.wait_until_ready()).await.unwrap().unwrap();

        drain.started().await;
        assert_eq!(job.fetch_job().await.unwrap().status, JobStatus::Running);

        shutdown.cancel();
        wait_for_worker_intake_closed(&db, worker_id).await;
        assert!(http_get(address, "/health", None).await.starts_with("HTTP/1.1 200"));

        drain.release();
        tokio::time::timeout(Duration::from_secs(20), run).await.unwrap().unwrap().unwrap();
    }

    // 3. Bind failure prevents worker startup; pre-cancelled shutdown skips bind.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("wh_bind")).await;
        let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = occupied.local_addr().unwrap();

        let server = dashboard([db.queue.clone()]).serve_on(address.ip().to_string(), address.port());
        let mut handle = server.server_handle();
        let worker = Worker::builder(db.queue.clone()).register_job(dashboard_probe).dashboard(server).build().unwrap();
        match worker.run_until(CancellationToken::new()).await.unwrap_err() {
            Error::Dashboard(error) => assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse),
            other => panic!("expected dashboard bind error, got {other}"),
        }
        assert_eq!(handle.wait_until_ready().await, None);

        let server = dashboard([db.queue.clone()]).serve_on(address.ip().to_string(), address.port());
        let mut handle = server.server_handle();
        let worker = Worker::builder(db.queue.clone()).register_job(dashboard_probe).dashboard(server).build().unwrap();
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), worker.run_until(shutdown)).await.unwrap().unwrap();
        assert_eq!(handle.local_addr(), None);
        assert_eq!(handle.wait_until_ready().await, None);
    }

    // 4. Burst completion stops the worker-hosted dashboard.
    {
        let db = TestDb::with(pool, |b| b.name("wh_burst")).await;
        let server = dashboard([db.queue.clone()]).serve_on("127.0.0.1", 0);
        let mut handle = server.server_handle();
        let worker = Worker::builder(db.queue.clone())
            .register_job(dashboard_probe)
            .dashboard(server)
            .burst(true)
            // Long enough to ask the dashboard for something before the burst ends.
            .dequeue_timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let run = tokio::spawn(worker.run_until(CancellationToken::new()));
        let address = tokio::time::timeout(Duration::from_secs(5), handle.wait_until_ready()).await.unwrap().unwrap();

        assert!(http_get(address, "/health", None).await.starts_with("HTTP/1.1 200"));
        tokio::time::timeout(Duration::from_secs(10), run).await.unwrap().unwrap().unwrap();
        assert!(dashboard_stopped_serving(address).await, "the dashboard kept serving after its run returned");
    }
}

/// Job-name typeahead suggestions: rare names buried under newer rows, one name
/// dominating row counts, status filtering, and case folding within vs across
/// statuses.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_job_name_typeahead_suggestions(pool: PgPool) {
    // 1. Rare names buried under newer traffic are still suggested.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("typeahead_buried")).await;
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind, enqueued_at)
             VALUES ('typeahead_buried', 'nightly_report', 'complete', 'job', now() - interval '1 day')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind, enqueued_at)
             SELECT 'typeahead_buried', 'send_email', 'complete', 'job', now() - (g * interval '1 second')
             FROM generate_series(1, 1200) AS g",
        )
        .execute(&pool)
        .await
        .unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, "/api/queues/typeahead_buried/job-names?kind=job&prefix=night").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["names"], json!(["nightly_report"]));
        let (_, body) = get_json(&router, "/api/queues/typeahead_buried/job-names?kind=job&prefix=send").await;
        assert_eq!(body["names"], json!(["send_email"]));
    }

    // 2. Survives one alphabetically-first name dominating row counts.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("typeahead_dom")).await;
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind)
             SELECT 'typeahead_dom', 'report_00_busy', 'complete', 'job'
             FROM generate_series(1, 5000)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind)
             SELECT 'typeahead_dom', 'report_' || lpad(g::text, 2, '0') || '_rare', 'complete', 'job'
             FROM generate_series(1, 5) AS g",
        )
        .execute(&pool)
        .await
        .unwrap();

        let router = dashboard([db.queue.clone()]).router().unwrap();
        let (status, body) = get_json(&router, "/api/queues/typeahead_dom/job-names?kind=job&prefix=report").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["names"],
            json!([
                "report_00_busy",
                "report_01_rare",
                "report_02_rare",
                "report_03_rare",
                "report_04_rare",
                "report_05_rare",
            ])
        );
        let (_, body) = get_json(&router, "/api/queues/typeahead_dom/job-names?kind=job&prefix=REPORT_01").await;
        assert_eq!(body["names"], json!(["report_01_rare"]));
        let (_, body) = get_json(&router, "/api/queues/typeahead_dom/job-names?kind=job&prefix=report_99").await;
        assert_eq!(body["names"], json!([]));
    }

    // 3. Filtered by selected statuses and rejects bogus statuses.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("typeahead_status")).await;
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind) VALUES
                 ('typeahead_status', 'report_done', 'complete', 'job'),
                 ('typeahead_status', 'report_failed', 'failed', 'job')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let router = dashboard([db.queue.clone()]).router().unwrap();

        let (status, body) =
            get_json(&router, "/api/queues/typeahead_status/job-names?kind=job&prefix=report&status=failed").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["names"], json!(["report_failed"]));
        let (_, body) =
            get_json(&router, "/api/queues/typeahead_status/job-names?kind=job&prefix=report&status=complete,failed")
                .await;
        assert_eq!(body["names"], json!(["report_done", "report_failed"]));
        let (_, body) = get_json(&router, "/api/queues/typeahead_status/job-names?kind=job&prefix=report").await;
        assert_eq!(body["names"], json!(["report_done", "report_failed"]));
        assert_eq!(
            get_json(&router, "/api/queues/typeahead_status/job-names?kind=job&prefix=report&status=bogus").await.0,
            StatusCode::BAD_REQUEST
        );
    }

    // 4. Collapses case within one status but keeps variants across statuses.
    {
        let db = TestDb::with(pool.clone(), |b| b.name("typeahead_case")).await;
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, kind) VALUES
                 ('typeahead_case', 'Report', 'complete', 'job'),
                 ('typeahead_case', 'report', 'complete', 'job'),
                 ('typeahead_case', 'REPORT', 'failed', 'job')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let router = dashboard([db.queue.clone()]).router().unwrap();

        let (status, body) =
            get_json(&router, "/api/queues/typeahead_case/job-names?kind=job&prefix=rep&status=complete").await;
        assert_eq!(status, StatusCode::OK);
        let names = body["names"].as_array().unwrap();
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(names[0] == "Report" || names[0] == "report", "{names:?}");

        let (status, body) =
            get_json(&router, "/api/queues/typeahead_case/job-names?kind=job&prefix=rep&status=complete,failed").await;
        assert_eq!(status, StatusCode::OK);
        let names = body["names"].as_array().unwrap();
        assert_eq!(names.len(), 2, "{names:?}");
        assert!(names.contains(&json!("REPORT")), "{names:?}");
    }
}

/// How many backends are parked on a lock while running the `/health` probe.
async fn blocked_health_probes(pool: &PgPool) -> i64 {
    lock_waiters(pool, Some(pgqueue::__test_support::health_probe_sql())).await
}

/// `/health` and `/api/queues` share one in-flight round across concurrent
/// requests and serve subsequent requests from cache without taking pooled
/// connections.
#[sqlx::test(migrations = "./migrations")]
async fn test_health_and_queue_overview_share_one_round_and_cache_results(pool: PgPool) {
    const REQUESTS: usize = 8;
    // 1. `/health` caches its result on a 1-connection pool while the only connection is held.
    {
        let single = crate::pool_with_max(&pool, 1).await;
        let db = TestDb::new(single.clone()).await;
        let router = pgqueue::__test_support::dashboard_health_probe_ttl(
            dashboard([db.queue.clone()]),
            Duration::from_secs(300),
        )
        .router()
        .unwrap();
        assert_eq!(get_json(&router, "/health").await.0, StatusCode::OK);
        let held = single.acquire().await.unwrap();
        for _ in 0..25 {
            assert_eq!(get_json(&router, "/health").await.0, StatusCode::OK);
        }
        drop(held);
    }

    // 2. Concurrent `/health` and `/api/queues` requests each collapse to one blocked round under one lock,
    // and `/api/queues` then serves 25 subsequent polls from cache while every pooled connection is held.
    let db = TestDb::new(crate::pool_with_max(&pool, REQUESTS as u32).await).await;
    // The rounds have to outlast the wait for them below.
    let patient = Duration::from_secs(30);
    pgqueue::__test_support::set_lock_timeouts(&db.queue, patient, patient);
    let shared =
        pgqueue::__test_support::dashboard_queue_signals_ttl(dashboard([db.queue.clone()]), Duration::from_secs(300));
    let router = pgqueue::__test_support::dashboard_round_wait_timeout_override(shared, patient).router().unwrap();

    let mut lock = pool.begin().await.unwrap();
    sqlx::raw_sql("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *lock).await.unwrap();

    let spawned = tokio::time::Instant::now();
    let mut health_requests = tokio::task::JoinSet::new();
    let mut overview_requests = tokio::task::JoinSet::new();
    for _ in 0..REQUESTS {
        let r1 = router.clone();
        health_requests.spawn(async move {
            r1.oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap()).await.unwrap().status()
        });
        let r2 = router.clone();
        overview_requests.spawn(async move {
            r2.oneshot(Request::builder().uri("/api/queues").body(Body::empty()).unwrap()).await.unwrap().status()
        });
    }

    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "health and overview rounds never reached the database",
        || async { blocked_health_probes(&pool).await >= 1 && blocked_queue_signals(&pool).await >= 1 },
    )
    .await;

    let window = spawned + Duration::from_millis(150);
    loop {
        assert!(blocked_health_probes(&pool).await <= 1, "{REQUESTS} concurrent /health requests must share one probe");
        assert!(
            blocked_queue_signals(&pool).await <= 1,
            "{REQUESTS} concurrent overview requests must share one fan-out"
        );
        if tokio::time::Instant::now() >= window {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    lock.rollback().await.unwrap();
    while let Some(status) = health_requests.join_next().await {
        assert_eq!(status.unwrap(), StatusCode::OK);
    }
    while let Some(status) = overview_requests.join_next().await {
        assert_eq!(status.unwrap(), StatusCode::OK);
    }

    let mut held = Vec::new();
    for _ in 0..REQUESTS {
        held.push(db.queue.pool().acquire().await.unwrap());
    }
    for _ in 0..25 {
        let (status, body) = get_json(&router, "/api/queues").await;
        assert_eq!(status, StatusCode::OK, "a flood of overview polls must not each need a pooled connection");
        assert_eq!(body["queues"][0]["name"], "default");
    }
    drop(held);
}

// ---------------------------------------------------------------------------
// The unauthenticated probe and the 5s signal poll must stay O(1) even under a
// generic plan, where the planner knows none of the values
// ---------------------------------------------------------------------------

/// Retained history for a queue *other* than the one these plans are taken for,
/// and all of it `running`. One queue holding every row is what makes the
/// generic plan's average-rows-per-queue estimate for `queue = $1` wrong for a
/// queue that has none, and 500 rows is enough for an early-exit sequential scan
/// to out-cost an index on that estimate.
async fn seed_history_for_another_queue(pool: &PgPool) {
    sqlx::query(
        // `started_at`, because an active row has to carry the clock recovery
        // reads (`jobs_active_started_at_check`). Without it these decoys are
        // exactly the unrecoverable shape that check exists to refuse.
        "INSERT INTO pgqueue.jobs (queue, name, status, started_at)
         SELECT 'plan-decoy', 'seed', 'running', now() FROM generate_series(1, 500)",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::raw_sql("ANALYZE pgqueue.jobs").execute(pool).await.unwrap();
}

/// The generic plan of `sql`, the hardest one to keep on an index. Production
/// asks for custom plans, so this pins the statement's shape rather than the
/// plan it runs under. A generic plan costs `queue = $1` against the table-wide
/// average instead of this queue's real count, which is where an early-exit
/// sequential scan looks cheap, and it cannot fold a parameter into a constant,
/// which is what a prefix range needs. `types` declares the placeholders and
/// `args` supplies them as literals, because a generic plan is by definition
/// independent of their values.
pub(crate) async fn generic_plan_for(pool: &PgPool, sql: &str, types: &str, args: &str) -> String {
    let mut connection = pool.acquire().await.unwrap();
    sqlx::raw_sql("SET plan_cache_mode = force_generic_plan").execute(&mut *connection).await.unwrap();
    // The only interpolation is this crate's own statement text and this
    // function's own callers' literals.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("PREPARE plan_under_test({types}) AS {sql}")))
        .execute(&mut *connection)
        .await
        .unwrap();
    let plan = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (COSTS OFF) EXECUTE plan_under_test({args})"
    )))
    .fetch_all(&mut *connection)
    .await
    .unwrap()
    .join("\n");
    // Leave the session as it was found. Both statements are session-scoped and
    // sqlx runs no reset when a connection goes back to the pool, so a second
    // plan taken on the same connection would fail on `42P05 prepared statement
    // "plan_under_test" already exists` and every later user of it would inherit
    // `force_generic_plan`.
    sqlx::raw_sql("DEALLOCATE plan_under_test").execute(&mut *connection).await.unwrap();
    sqlx::raw_sql("RESET plan_cache_mode").execute(&mut *connection).await.unwrap();
    plan
}

/// Plan-shape checks for the `/health` probe and `/api/queues` signal poll when
/// retained history belongs to another queue.
#[sqlx::test(migrations = "./migrations")]
async fn test_health_and_signals_use_indexes_when_history_belongs_to_another_queue(pool: PgPool) {
    seed_history_for_another_queue(&pool).await;

    let health_plan =
        generic_plan_for(&pool, pgqueue::__test_support::health_probe_sql(), "text", "'plan-quiet'").await;
    assert!(
        !health_plan.contains("Seq Scan on jobs"),
        "the unauthenticated health probe must not read the whole jobs table: {health_plan}"
    );
    assert!(
        health_plan.contains("Index Only Scan using jobs_page_idx on jobs"),
        "the probe answers from the queue's own page index: {health_plan}"
    );

    let signals_plan =
        generic_plan_for(&pool, pgqueue::__test_support::dashboard_signals_sql(), "text", "'plan-quiet'").await;
    assert!(!signals_plan.contains("Seq Scan on jobs"), "no signal may read the whole jobs table: {signals_plan}");
    assert!(
        signals_plan.contains("Index Only Scan Backward using jobs_active_idx on jobs"),
        "the execution signal answers from one backward walk of the active index: {signals_plan}"
    );
    assert_eq!(
        signals_plan.matches("Index Only Scan using jobs_dashboard_terminal_idx on jobs").count(),
        2,
        "failed and aborted recency must each use the terminal index: {signals_plan}"
    );
}

/// Plan-shape checks for the dashboard's unfiltered page, name-filtered page,
/// cursor-seeking pages, and job-name typeahead over one compact 100k-row seed.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_listing_and_typeahead_generic_plans_use_their_indexes(pool: PgPool) {
    // Compact two-char names (`'aa'..'hq'`, 200 distinct names across 6 statuses) keep heap row width tight enough
    // that the unfiltered lookup must choose primary-key descents over a sequential scan.
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, status, kind, enqueued_at, started_at)
         SELECT 'default', chr(97 + ((g % 200) / 26)) || chr(97 + ((g % 200) % 26)),
                (ARRAY['queued','running','aborting','complete','failed','aborted'])[1 + (g % 6)],
                'job', now() - (g * interval '1 second'),
                CASE WHEN g % 6 IN (1, 2) THEN now() END
         FROM generate_series(1, 100000) AS g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::raw_sql("ANALYZE pgqueue.jobs").execute(&pool).await.unwrap();

    let statuses = "ARRAY['queued', 'running', 'complete', 'failed', 'aborting', 'aborted']";

    // 1. Unfiltered listing looks up rows by primary key and reads keys from status page index.
    let unfiltered = generic_plan_for(
        &pool,
        pgqueue::__test_support::job_page_sql(),
        "text, text[], text, timestamptz, uuid, bigint",
        &format!("'default', {statuses}, 'job', NULL, NULL, 51"),
    )
    .await;
    assert!(!unfiltered.contains("Seq Scan on jobs"), "default page scanned jobs: {unfiltered}");
    assert!(unfiltered.contains("Index Scan using jobs_pkey"), "default page skipped PK lookup: {unfiltered}");
    assert!(
        unfiltered.contains("Index Only Scan using jobs_dashboard_status_page_idx"),
        "default page skipped status page index: {unfiltered}"
    );

    // 2. Name-filtered listing rides `jobs_dashboard_name_page_idx` with name as index cond.
    let by_name = generic_plan_for(
        &pool,
        pgqueue::__test_support::job_page_by_name_sql(),
        "text, text[], text, text, timestamptz, uuid, bigint",
        &format!("'default', {statuses}, 'job', 'ab', NULL, NULL, 50"),
    )
    .await;
    assert!(by_name.contains("jobs_dashboard_name_page_idx"), "{by_name}");
    assert!(by_name.contains("(name = ANY (ARRAY[$4]))"), "{by_name}");
    assert!(!by_name.contains("jobs_dashboard_status_page_idx") && !by_name.contains("Seq Scan on jobs"), "{by_name}");

    // 3. Later pages (unfiltered and name-filtered) bound the index scan with the cursor.
    let cursor = "now() - interval '1 hour', '01890a5d-ac96-774b-bcce-b302099a8057'";
    for (label, sql, types, args) in [
        (
            "the unfiltered page",
            pgqueue::__test_support::job_page_sql(),
            "text, text[], text, timestamptz, uuid, bigint",
            format!("'default', {statuses}, 'job', {cursor}, 51"),
        ),
        (
            "the name-filtered page",
            pgqueue::__test_support::job_page_by_name_sql(),
            "text, text[], text, text, timestamptz, uuid, bigint",
            format!("'default', {statuses}, 'job', 'ab', {cursor}, 51"),
        ),
    ] {
        let plan = generic_plan_for(&pool, sql, types, &args).await;
        assert!(
            plan.lines().any(|line| line.contains("Index Cond:") && line.contains("ROW(enqueued_at, id) <")),
            "{label} must bound its index scan with the cursor: {plan}"
        );
        assert!(
            !plan.lines().any(|line| line.contains("Filter:") && line.contains("enqueued_at")),
            "{label} must not read and discard every row newer than its cursor: {plan}"
        );
    }

    // 4. Job-name typeahead uses `jobs_dashboard_name_prefix_idx` for both seed and recursive step.
    let typeahead = generic_plan_for(
        &pool,
        pgqueue::__test_support::job_name_typeahead_sql(),
        "text, text[], text, text, bigint",
        &format!("'default', {statuses}, 'job', 'a', 20"),
    )
    .await;
    assert!(typeahead.contains("Index Scan using jobs_dashboard_name_prefix_idx"), "{typeahead}");
    assert!(!typeahead.contains("jobs_page_idx") && !typeahead.contains("Seq Scan on jobs"), "{typeahead}");
    assert_eq!(typeahead.matches("Index Scan using jobs_dashboard_name_prefix_idx").count(), 2, "{typeahead}");
}

/// Name-filter generic plans across many queues/names, and single-job detail +
/// actions reaching the row by primary key when statistics miss a queue.
#[sqlx::test(migrations = "./migrations")]
async fn test_name_filter_and_single_job_lookups_avoid_scans_under_many_queues_or_stale_stats(pool: PgPool) {
    // One connection for everything: others report the index blocks they read when they please, which put those of the
    // rows inserted here on a request measured below.
    let connection = crate::pool_with_max(&pool, 1).await;

    // 1. Name filter across 300 queues and 1000 names reaches `jobs_dashboard_name_page_idx`.
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, status, kind, enqueued_at, started_at)
         SELECT CASE WHEN g % 10 = 0 THEN 'queue_' || (g / 10 % 300) ELSE 'default' END, 'job_' || (g % 1000),
                (ARRAY['queued','running','aborting','complete','failed','aborted'])[1 + (g % 6)],
                'job', now() - (g * interval '1 second'),
                CASE WHEN g % 6 IN (1, 2) THEN now() END
         FROM generate_series(1, 20000) AS g",
    )
    .execute(&connection)
    .await
    .unwrap();
    sqlx::raw_sql("ANALYZE pgqueue.jobs").execute(&connection).await.unwrap();

    let statuses = "ARRAY['queued', 'running', 'complete', 'failed', 'aborting', 'aborted']";
    for (label, sql, types, args) in [
        (
            "the dashboard's page",
            pgqueue::__test_support::job_page_by_name_sql(),
            "text, text[], text, text, timestamptz, uuid, bigint",
            format!("'default', {statuses}, 'job', 'job_7', NULL, NULL, 50"),
        ),
        (
            "the public page",
            pgqueue::__test_support::JOBS_BY_NAME_SQL,
            "text, timestamptz, uuid, bigint, text[], text",
            format!("'default', NULL, NULL, 50, {statuses}, 'job_7'"),
        ),
    ] {
        let plan = generic_plan_for(&connection, sql, types, &args).await;
        assert!(
            plan.contains("Index Only Scan using jobs_dashboard_name_page_idx"),
            "{label} must read only the rows its name matches: {plan}"
        );
    }

    // 2. Single-job page, abort, and retry look up by primary key even in a queue statistics missed.
    sqlx::raw_sql("TRUNCATE pgqueue.jobs").execute(&connection).await.unwrap();
    let insert_jobs = async |queue: &str, count: i32| {
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, enqueued_at, completed_at)
             SELECT $1, 'job-' || g, CASE WHEN g % 2 = 0 THEN 'queued' ELSE 'complete' END,
                    now() - g * interval '1 second', CASE WHEN g % 2 = 1 THEN now() END
             FROM generate_series(1, $2) AS g",
        )
        .bind(queue)
        .bind(count)
        .execute(&connection)
        .await
        .unwrap();
    };
    sqlx::raw_sql("ALTER TABLE pgqueue.jobs SET (autovacuum_enabled = false)").execute(&connection).await.unwrap();
    insert_jobs("sampled", 1_000).await;
    sqlx::raw_sql("ANALYZE pgqueue.jobs").execute(&connection).await.unwrap();
    insert_jobs("default", 20_000).await;
    let id_of = async |name: &str| {
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM pgqueue.jobs WHERE queue = 'default' AND name = $1")
            .bind(name)
            .fetch_one(&connection)
            .await
            .unwrap()
    };
    let (queued, complete) = (id_of("job-10000").await, id_of("job-10001").await);
    let db = TestDb::new(connection.clone()).await;
    let router = dashboard([db.queue.clone()]).router().unwrap();
    let index_blocks_read = async || {
        sqlx::query("SELECT pg_stat_force_next_flush()").execute(&connection).await.unwrap();
        sqlx::query_scalar::<_, i64>(
            "SELECT idx_blks_read + idx_blks_hit FROM pg_statio_user_tables WHERE relid = 'pgqueue.jobs'::regclass",
        )
        .fetch_one(&connection)
        .await
        .unwrap()
    };

    for (method, path, expected) in [
        ("GET", format!("{queued}"), None),
        ("POST", format!("{queued}/abort"), Some(json!({"aborted": true}))),
        ("POST", format!("{complete}/abort"), Some(json!({"aborted": false}))),
        ("POST", format!("{complete}/retry"), None),
    ] {
        let before = index_blocks_read().await;
        let (status, body) = request(&router, method, &format!("/api/queues/default/jobs/{path}"), None).await;
        let read = index_blocks_read().await - before;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(expected.is_none_or(|expected| expected == body), "{method} {path} answered {body}");
        assert!(read < 60, "{method} {path} read {read} index blocks");
    }
}

// ---------------------------------------------------------------------------
// A shared round must outlive the request that started it, and must not park
// the requests riding it forever
// ---------------------------------------------------------------------------

/// How many backends are parked on a lock while running the queue-signal poll.
///
/// Prefix-matched, unlike [`blocked_health_probes`]: `pg_stat_activity.query` is
/// truncated at `track_activity_query_size` (1024 bytes by default) and this
/// statement is longer than that, so its full text can never compare equal. The
/// prefix is still taken from the shipped statement rather than a copy of it.
async fn blocked_queue_signals(pool: &PgPool) -> i64 {
    let prefix = pgqueue::__test_support::dashboard_signals_sql().chars().take(200).collect::<String>();
    lock_waiters(pool, Some(&format!("{prefix}%"))).await
}

/// `/health` is unauthenticated, so a client this process does not control sets
/// its rate — and could set it by *leaving*. The probe round ran inside the
/// request future, so a `GET /health` followed by a connection reset dropped the
/// handler, aborted every `dashboard_probe()` in its `JoinSet`, and left the
/// cache empty. Repeated at line rate that kept one round permanently in flight
/// against the pool the worker dequeues, heartbeats and finalizes with, which is
/// exactly the load the cache exists to prevent.
#[sqlx::test(migrations = "./migrations")]
async fn test_health_probe_round_outlives_the_request_that_started_it(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    // The shipped 500ms probe TTL is a budget this test cannot hold to: between
    // observing that the round finished and asking the question that depends on
    // its result, it runs a `pg_stat_activity` query, opens a transaction, takes
    // an `ACCESS EXCLUSIVE` lock and issues a request — ~1.2ms of it measured,
    // and none of it bounded while 300-odd tests run beside it. Over the TTL the
    // value goes stale, the next request opens a round of its own, that round
    // blocks on this test's own lock, and both assertions below fail on a
    // schedule rather than on the behaviour they describe. Raised, they assert
    // *that* the cache answered.
    let router =
        pgqueue::__test_support::dashboard_health_probe_ttl(dashboard([db.queue.clone()]), Duration::from_secs(300))
            .router()
            .unwrap();

    // Parks the probe inside PostgreSQL, standing in for any slow probe.
    let mut lock = pool.begin().await.unwrap();
    sqlx::raw_sql("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *lock).await.unwrap();

    let abandoned = tokio::spawn({
        let router = router.clone();
        async move { router.oneshot(Request::builder().uri("/health").body(Body::empty()).unwrap()).await }
    });
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "the /health probe never reached the database",
        || async { blocked_health_probes(&pool).await >= 1 },
    )
    .await;

    // The client walks away mid-probe.
    abandoned.abort();
    let _ = abandoned.await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        blocked_health_probes(&pool).await,
        1,
        "the probe round must survive the request that started it, not be \
         aborted with it"
    );

    lock.rollback().await.unwrap();
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "the abandoned round never finished its probe",
        || async { blocked_health_probes(&pool).await == 0 },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    // With the table locked against every reader again, a prompt answer is only
    // possible from a value already in the cache — and only the abandoned
    // request's round can have written one. A round that died with its request
    // leaves this to open a probe of its own, which blocks on this lock and
    // answers 503.
    let mut lock = pool.begin().await.unwrap();
    sqlx::raw_sql("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *lock).await.unwrap();
    let (status, _) = get_json(&router, "/health").await;
    assert_eq!(status, StatusCode::OK, "the request was not answered from the abandoned round's published value");
    assert_eq!(
        blocked_health_probes(&pool).await,
        0,
        "the next request must be served from the cache the completed round wrote"
    );
    lock.rollback().await.unwrap();
}

/// Each queue may have a database of its own. One that was down or slow took the whole overview with it, and with that
/// the only links to the other queues.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_queue_that_cannot_report_does_not_hide_the_others(pool: PgPool) {
    // The queue that does answer has this long too, on a machine that may be busy.
    const ROUND_WAIT: Duration = Duration::from_millis(2_500);
    let db = TestDb::new(pool.clone()).await;
    let connect = async |name: &str| {
        let own_pool = crate::pool_with_max(&pool, 1).await;
        let queue = Queue::builder("postgres://unused").pool(own_pool.clone()).name(name).connect().await.unwrap();
        (queue, own_pool)
    };
    let (down, down_pool) = connect("down").await;
    down_pool.close().await;
    let mut queues = vec![down.clone(), db.queue.clone()];
    let mut held = Vec::new();
    for name in ["busy-1", "busy-2", "busy-3"] {
        let (busy, busy_pool) = connect(name).await;
        held.push(busy_pool.acquire().await.unwrap());
        queues.push(busy);
    }

    let router =
        pgqueue::__test_support::dashboard_round_wait_timeout_override(dashboard(queues), ROUND_WAIT).router().unwrap();
    let (recorded, recording) = crate::RecordedEvents::start("message");
    let started = std::time::Instant::now();
    let (status, body) = get_json(&router, "/api/queues").await;
    let took = started.elapsed();
    assert_eq!(status, StatusCode::OK);
    // One wait for all of them, not one after another.
    assert!(took < ROUND_WAIT * 3, "three queues that did not answer held the overview up for {took:?}");
    let failed = "Something went wrong on the dashboard server. Its log has the details.";
    assert_eq!(body["queues"][0], json!({ "name": "down", "execution": "unavailable", "error": failed }));
    assert_eq!(recorded.matching("dashboard api error").len(), 1, "the log has no details");
    drop(recording);
    assert_eq!((&body["queues"][1]["name"], &body["queues"][1]["execution"]), (&json!("default"), &json!("idle")));
    for (index, name) in [(2, "busy-1"), (3, "busy-2"), (4, "busy-3")] {
        let late = json!({
            "name": name,
            "execution": "unavailable",
            "error": "The database took too long to answer.",
        });
        assert_eq!(body["queues"][index], late);
    }

    drop(held);
    wait_until(Duration::from_secs(5), Duration::from_millis(20), "the busy queues never reported", || async {
        let (_, body) = get_json(&router, "/api/queues").await;
        (2..5).all(|index| body["queues"][index]["execution"] == "idle")
    })
    .await;

    let (status, body) = get_json(&dashboard([down]).router().unwrap(), "/api/queues").await;
    assert_eq!((status, body), (StatusCode::INTERNAL_SERVER_ERROR, json!({ "error": failed })));
}

/// The request limiter cut the overview off while it still waited for the queue that does not answer, so a request
/// timeout under that wait hid every other queue as well.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_short_request_timeout_leaves_the_overview_time_to_answer(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let stuck_pool = crate::pool_with_max(&pool, 1).await;
    let stuck = Queue::builder("postgres://unused").pool(stuck_pool.clone()).name("stuck").connect().await.unwrap();
    let _held = stuck_pool.acquire().await.unwrap();
    // Longer than the shipped wait for a queue, so that the request, which has to be shorter, has time on a busy
    // machine.
    let dashboard = pgqueue::__test_support::dashboard_round_wait_timeout_override(
        dashboard([db.queue.clone(), stuck]),
        Duration::from_secs(10),
    );
    let server = dashboard.serve_on("127.0.0.1", 0).request_timeout(Duration::from_secs(5));
    let (address, shutdown, run) = run_dashboard(server).await;
    let response = http_get(address, "/api/queues", None).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let body: Value = serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(body["queues"][0]["execution"], "idle", "{body}");
    let stuck = json!({
        "name": "stuck",
        "execution": "unavailable",
        "error": "The database took too long to answer.",
    });
    assert_eq!(body["queues"][1], stuck);

    // The page goes by it too.
    let page = http_get(address, "/", None).await;
    assert!(page.contains(r#"name="pgqueue-request-timeout-ms" content="5000""#), "{page}");
    stop_run(&shutdown, run).await;
}

/// Nothing ends the requests to an application's own router. One whose connection went silent was never answered, and
/// kept its place in the pool for as long.
#[sqlx::test(migrations = "./migrations")]
async fn test_embedded_router_gives_up_on_a_silent_connection(pool: PgPool) {
    const LOCK_WAIT: Duration = Duration::from_millis(500);
    let (relay, options) = SilenceableRelay::start(&pool).await;
    // Nothing prepared, so every statement carries its text for the relay to recognize.
    let options = options.statement_cache_capacity(0);
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed.clone()).connect().await.unwrap();
    pgqueue::__test_support::set_io_timeout(&queue, LOCK_WAIT);
    let id = queue.enqueue_raw(new_job("silent", |_| {})).await.unwrap().unwrap();
    let router = dashboard([queue.clone()]);
    let router = pgqueue::__test_support::dashboard_action_lock_wait(router, LOCK_WAIT).router().unwrap();

    let jobs = || "/api/queues/default/jobs".to_owned();
    // The outcome of an action that was cut off is unknown, so it must not read as a timeout that changed nothing.
    for (lock_timeout, statement, method, path, status) in [
        // Less time is left than a statement may otherwise wait for a lock.
        (LOCK_WAIT * 2, "WITH keys AS (", "GET", jobs(), StatusCode::GATEWAY_TIMEOUT),
        (LOCK_WAIT / 10, "WITH keys AS (", "GET", jobs(), StatusCode::GATEWAY_TIMEOUT),
        (
            LOCK_WAIT / 10,
            "AS notify_skipped",
            "POST",
            format!("/api/queues/default/jobs/{id}/abort"),
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
        (
            LOCK_WAIT / 10,
            "retried_at = now()",
            "POST",
            format!("/api/queues/default/jobs/{id}/retry"),
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ] {
        pgqueue::__test_support::set_lock_timeouts(&queue, lock_timeout, lock_timeout);
        relayed.acquire().await.unwrap().close().await.unwrap();
        relay.stall_statement(statement);
        // Only a connection opened by now is stalled, and the request has no time to wait for a slow one.
        drop(relayed.acquire().await.unwrap());
        let answer = tokio::time::timeout(Duration::from_secs(10), request(&router, method, &path, None)).await;
        let (answered, body) = answer.unwrap_or_else(|_| panic!("{method} {path} was never answered"));
        assert_eq!(answered, status, "{method} {path}: {body}");
        assert!(relay.has_stalled_the_statement(), "{method} {path} sent no {statement:?}");
    }
}

/// A request that finds every connection in use until its time is up is told to try again, as one that finds its job
/// locked is. By default, the pool's own limit runs out at the same time, and read as a fault of the server.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_request_without_a_free_connection_is_told_to_try_again(pool: PgPool) {
    const LIMIT: Duration = Duration::from_secs(2);
    for pool_limit in [LIMIT, LIMIT * 10] {
        let options = sqlx::postgres::PgPoolOptions::new().max_connections(1).acquire_timeout(pool_limit);
        let full = options.connect_with(pool.connect_options().as_ref().clone()).await.unwrap();
        let queue = Queue::builder("postgres://unused").pool(full.clone()).connect().await.unwrap();
        let router = pgqueue::__test_support::dashboard_action_lock_wait(dashboard([queue]), LIMIT).router().unwrap();
        let _in_use = full.acquire().await.unwrap();
        let ask = async |method: &str, path: &str, status: StatusCode| {
            let path = format!("/api/queues/default/jobs{path}");
            let answer = tokio::time::timeout(LIMIT * 5, request(&router, method, &path, None)).await;
            let (answered, body) = answer.unwrap_or_else(|_| panic!("{method} waited for the pool's {pool_limit:?}"));
            assert_eq!(answered, status, "{method}, with a limit of {pool_limit:?}: {body}");
            assert!(body.to_string().contains("Try again in a moment."), "{method}: {body}");
        };
        let abort = format!("/{}/abort", uuid::Uuid::nil());
        tokio::join!(ask("GET", "", StatusCode::GATEWAY_TIMEOUT), ask("POST", &abort, StatusCode::SERVICE_UNAVAILABLE));
    }
}

/// A failover can silence every idle connection of a pool at once. Each of them cost one read all the time it had.
#[sqlx::test(migrations = "./migrations")]
async fn test_reads_get_past_a_pool_of_silent_connections(pool: PgPool) {
    // Long enough to connect on a busy machine too.
    const LIMIT: Duration = Duration::from_secs(3);
    let (relay, options) = SilenceableRelay::start(&pool).await;
    let relayed = sqlx::postgres::PgPoolOptions::new().min_connections(4).max_connections(4);
    let relayed = relayed.connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap();
    let router = pgqueue::__test_support::dashboard_action_lock_wait(dashboard([queue]), LIMIT).router().unwrap();
    relay.silence_open_connections();
    for _ in 0..5 {
        let (answered, body) = request(&router, "GET", "/api/queues/default/jobs", None).await;
        assert_eq!(answered, StatusCode::OK, "{body}");
    }
}

/// Wedged probes, overview polls, listing reads, and `/health` outside the
/// request limiter under table locks all answer 503 promptly and recover once
/// the lock is released.
#[sqlx::test(migrations = "./migrations")]
async fn test_wedged_probes_reads_and_overview_handle_table_locks_cleanly(pool: PgPool) {
    // Both also bound the healthy answers at the end.
    const ROUND_WAIT: Duration = Duration::from_millis(1_000);
    const LOCK_WAIT: Duration = Duration::from_millis(1_250);

    // 1. Shortened round wait (1s) + shortened lock timeout (1.25s): wedged `/health` & `/api/queues`,
    // listing read outlasting server limit, and `/health` outside the request limiter all run under one lock.
    let db = TestDb::new(crate::pool_with_max(&pool, 6).await).await;
    pgqueue::__test_support::set_lock_timeouts(&db.queue, LOCK_WAIT, LOCK_WAIT);

    let uncached = pgqueue::__test_support::dashboard_health_probe_ttl(dashboard([db.queue.clone()]), Duration::ZERO);
    let uncached = pgqueue::__test_support::dashboard_queue_signals_ttl(uncached, Duration::ZERO);
    let uncached = pgqueue::__test_support::dashboard_round_wait_timeout_override(uncached, ROUND_WAIT);
    let router = uncached.router().unwrap();

    // The limited server gets a Queue handle of its own whose lock timeout is past every wait below, so the parked
    // request holds the only request permit until the lock is released.
    let limited_db = TestDb::new(crate::pool_with_max(&pool, 2).await).await;
    limited_db.queue.counts().await.unwrap();
    pgqueue::__test_support::set_lock_timeouts(&limited_db.queue, Duration::from_secs(30), Duration::from_secs(30));
    let limited =
        pgqueue::__test_support::dashboard_round_wait_timeout_override(dashboard([limited_db.queue]), ROUND_WAIT)
            .serve_on("127.0.0.1", 0)
            .max_concurrent_requests(1)
            .request_timeout(Duration::from_secs(30));
    let (address, shutdown, run) = run_dashboard(limited).await;

    // Overview router with a shorter session `lock_timeout` (100ms) so the query fails inside the caller's round wait.
    let short_opts = pool.connect_options().as_ref().clone().options([("lock_timeout", "100ms")]);
    let short_db =
        TestDb::new(sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(short_opts).await.unwrap())
            .await;
    let short_router = dashboard([short_db.queue]).router().unwrap();

    let mut lock = pool.begin().await.unwrap();
    sqlx::raw_sql("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *lock).await.unwrap();

    let parked = tokio::spawn(http_get(address, "/api/queues/default/jobs", None));
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "no dashboard request ever took the only request permit",
        || async { lock_waiters(&pool, None).await >= 1 },
    )
    .await;

    let (health_res, overview_res, read_res, limited_health, short_overview) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(5), get_json(&router, "/health")),
        tokio::time::timeout(Duration::from_secs(5), get_json(&router, "/api/queues")),
        tokio::time::timeout(Duration::from_secs(5), get_json(&router, "/api/queues/default/jobs")),
        tokio::time::timeout(Duration::from_secs(5), http_get(address, "/health", None)),
        short_router.oneshot(Request::builder().uri("/api/queues").body(Body::empty()).unwrap()),
    );

    assert_eq!(health_res.expect("/health parked on the round").0, StatusCode::SERVICE_UNAVAILABLE);
    let (overview_status, overview_body) = overview_res.expect("/api/queues parked on the round");
    assert_eq!(overview_status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(overview_body["error"], "The database took too long to answer.");
    assert_eq!(read_res.expect("read waited indefinitely").0, StatusCode::SERVICE_UNAVAILABLE);

    let limited_health = limited_health.expect("/health queued behind the request limiter");
    assert!(limited_health.starts_with("HTTP/1.1 503"), "{limited_health}");
    assert!(limited_health.contains("unavailable"), "{limited_health}");

    let short_overview = short_overview.unwrap();
    assert_eq!(short_overview.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(short_overview.headers()[header::RETRY_AFTER], "1");
    let body = axum::body::to_bytes(short_overview.into_body(), usize::MAX).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "error": "The database is locked by another transaction. Try again in a moment." })
    );

    // All but the limited server's parked request and `/health` round, which wait on.
    wait_until(Duration::from_secs(5), Duration::from_millis(10), "the rounds never gave up on the lock", || async {
        lock_waiters(&pool, None).await <= 2
    })
    .await;
    lock.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), parked).await.expect("the parked request never answered").unwrap();
    // Brief settle so the refused round tasks finish publishing before fresh requests run.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(get_json(&router, "/health").await.0, StatusCode::OK);
    assert_eq!(get_json(&router, "/api/queues").await.0, StatusCode::OK);
    assert_eq!(get_json(&router, "/api/queues/default/jobs").await.0, StatusCode::OK);

    stop_run(&shutdown, run).await;
}

/// The `Max-Age` seconds of a `Set-Cookie` header.
fn cookie_max_age(response: &Response) -> u64 {
    response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .map(str::trim)
        .find_map(|attribute| attribute.strip_prefix("Max-Age="))
        .expect("session cookie carries a Max-Age")
        .parse()
        .expect("Max-Age is a number of seconds")
}

// ---------------------------------------------------------------------------
// Login-form, session-cookie and authentication-budget hardening
// ---------------------------------------------------------------------------

async fn dashboard_login(router: &Router, password: &str) -> Response {
    send_login(router, login_request(), password).await
}

/// The peer address a served request would carry. `axum::serve` records it as a
/// `ConnectInfo` extension, so setting it here is what a real connection from
/// that address looks like to the router.
fn dashboard_peer(host: u8) -> ConnectInfo<SocketAddr> {
    ConnectInfo(SocketAddr::from(([10, 0, 0, host], 40_000 + u16::from(host))))
}

async fn dashboard_login_from(router: &Router, peer: Option<ConnectInfo<SocketAddr>>, password: &str) -> Response {
    let mut request = login_request();
    if let Some(peer) = peer {
        request = request.extension(peer);
    }
    send_login(router, request, password).await
}

/// The same form post with the `Sec-Fetch-Site` a browser attaches on its own.
/// `dashboard_login_from` is the header-less shape a curl or a script sends.
async fn dashboard_login_from_site(
    router: &Router,
    peer: Option<ConnectInfo<SocketAddr>>,
    site: &str,
    password: &str,
) -> Response {
    let mut request = login_request().header("sec-fetch-site", site);
    if let Some(peer) = peer {
        request = request.extension(peer);
    }
    send_login(router, request, password).await
}

/// Cross-site login guards (`Sec-Fetch-Site`, `Origin`, `Referrer-Policy`),
/// `allowed_hosts` DNS-rebinding defense (including unmatched paths), and
/// malformed/duplicate `Host`, `Origin`, and `Sec-Fetch-Site` rejections.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_cross_site_origin_and_allowed_hosts_guards(pool: PgPool) {
    let db = TestDb::new(pool).await;

    // 1. Cross-site POST flood is refused with 403 before spending the client's login budget.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let mut flood = tokio::task::JoinSet::new();
        for attempt in 0..64 {
            let router = router.clone();
            flood.spawn(async move {
                dashboard_login_from_site(&router, Some(dashboard_peer(1)), "cross-site", &format!("wrong-{attempt}"))
                    .await
                    .status()
            });
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let login = dashboard_login_from(&router, Some(dashboard_peer(1)), "s3cretpw").await;
        assert_eq!(login.status(), StatusCode::SEE_OTHER);
        assert!(login.headers().get(header::SET_COOKIE).is_some());

        let mut refused = 0;
        while let Some(status) = flood.join_next().await {
            refused += usize::from(status.unwrap() == StatusCode::FORBIDDEN);
        }
        assert_eq!(refused, 64, "every cross-site post must be refused");
    }

    // 2. Accepts `same-origin`, `none`, and absent `Sec-Fetch-Site`; refuses `same-site` with form message.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        for site in ["same-origin", "none"] {
            assert_eq!(
                dashboard_login_from_site(&router, None, site, "s3cretpw").await.status(),
                StatusCode::SEE_OTHER,
                "a {site} login must be accepted"
            );
        }
        assert_eq!(dashboard_login(&router, "s3cretpw").await.status(), StatusCode::SEE_OTHER);
        let refused = dashboard_login_from_site(&router, None, "same-site", "s3cretpw&next=/queues/default").await;
        assert_eq!(refused.status(), StatusCode::FORBIDDEN);
        let form = axum::body::to_bytes(refused.into_body(), usize::MAX).await.unwrap();
        let form = std::str::from_utf8(&form).unwrap();
        assert!(form.contains("Cross-site login posts are refused."));
        // Signing in again from the form still opens the page asked for.
        assert!(form.contains(r#"name="next" value="/queues/default""#), "{form}");
    }

    // 3. Origin fallback without Fetch Metadata; `Sec-Fetch-Site: same-origin` stays authoritative.
    {
        let router = dashboard([db.queue.clone()])
            .basic_auth("admin", "s3cretpw")
            .allowed_hosts(["dash.example", "elsewhere.example"])
            .router()
            .unwrap();
        for (origin, host) in [
            (Some("https://evil.example"), Some("dash.example")),
            (Some("null"), Some("dash.example")),
            (Some("https://dash.example:8443"), Some("dash.example")),
        ] {
            assert_eq!(
                dashboard_login_with_origin(&router, origin, host, "s3cretpw").await.status(),
                StatusCode::FORBIDDEN,
                "{origin:?} against {host:?}"
            );
        }
        for (origin, host) in [
            (Some("https://dash.example"), Some("dash.example")),
            (Some("https://dash.example"), Some("dash.example:443")),
            (Some("https://dash.example:8443"), Some("dash.example:8443")),
            (None, Some("dash.example")),
        ] {
            assert_eq!(
                dashboard_login_with_origin(&router, origin, host, "s3cretpw").await.status(),
                StatusCode::SEE_OTHER,
                "{origin:?} against {host:?}"
            );
        }
        let req = login_request()
            .header("sec-fetch-site", "same-origin")
            .header(header::ORIGIN, "https://dash.example")
            .header(header::HOST, "elsewhere.example")
            .extension(dashboard_peer(3));
        assert_eq!(send_login(&router, req, "s3cretpw").await.status(), StatusCode::SEE_OTHER);
    }

    // 4. Login page sends `Referrer-Policy: same-origin` so plain-HTTP LAN logins keep their `Origin`.
    {
        let router =
            Dashboard::new([db.queue.clone()]).basic_auth("admin", "s3cretpw").secure_cookies(false).router().unwrap();
        let page = router.clone().oneshot(Request::builder().uri("/login").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(page.status(), StatusCode::OK);
        assert_eq!(page.headers().get(header::REFERRER_POLICY).unwrap(), "same-origin");
        assert_eq!(
            dashboard_login_with_origin(&router, Some("http://10.0.0.5:8080"), Some("10.0.0.5:8080"), "s3cretpw")
                .await
                .status(),
            StatusCode::SEE_OTHER
        );
    }

    // 5. `allowed_hosts` enforcement on matched & unmatched paths, `/health` exemption, and invalid host config.
    {
        let open = dashboard([db.queue.clone()]).allowed_hosts(["dash.example"]).router().unwrap();
        let authed = dashboard([db.queue.clone()])
            .basic_auth("admin", "s3cretpw")
            .allowed_hosts(["dash.example"])
            .router()
            .unwrap();
        for host in [
            "127.0.0.1:8080",
            "10.1.2.3",
            "[::1]:8080",
            "localhost",
            "LOCALHOST.:8080",
            "dash.example",
            "Dash.Example.:443",
        ] {
            let status = open
                .clone()
                .oneshot(Request::builder().uri("/api/queues").header(header::HOST, host).body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status();
            assert_eq!(status, StatusCode::OK, "{host}");
        }
        for host in [
            "evil.example",
            "evil.example:8080",
            "dash.example.evil.example",
            "localhost.evil.example",
            "[not-an-ip]",
        ] {
            for path in ["/", "/api/queues"] {
                let status = open
                    .clone()
                    .oneshot(Request::builder().uri(path).header(header::HOST, host).body(Body::empty()).unwrap())
                    .await
                    .unwrap()
                    .status();
                assert_eq!(status, StatusCode::FORBIDDEN, "{host} {path}");
            }
            let health = open
                .clone()
                .oneshot(Request::builder().uri("/health").header(header::HOST, host).body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status();
            assert_eq!(health, StatusCode::OK, "{host} /health");
        }
        assert_eq!(get_json(&open, "/api/queues").await.0, StatusCode::OK);

        for router in [&open, &authed] {
            for path in ["/nonexistent", "/api/unknown"] {
                let refused = router
                    .clone()
                    .oneshot(
                        Request::builder().uri(path).header(header::HOST, "evil.example").body(Body::empty()).unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(refused.status(), StatusCode::FORBIDDEN, "{path}");
                let missing = router
                    .clone()
                    .oneshot(
                        Request::builder().uri(path).header(header::HOST, "dash.example").body(Body::empty()).unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(missing.status(), StatusCode::NOT_FOUND, "{path}");
            }
            let health = router
                .clone()
                .oneshot(
                    Request::builder().uri("/health").header(header::HOST, "evil.example").body(Body::empty()).unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(health.status(), StatusCode::OK);
        }

        for entry in ["dash.example:8443", "https://dash.example", "*.example", ""] {
            let error = dashboard([db.queue.clone()]).allowed_hosts([entry]).router().unwrap_err();
            assert!(matches!(&error, Error::Config(message) if message.contains("host")), "{entry:?}: {error}");
        }

        // 6. Malformed and duplicate Host, Origin, and Sec-Fetch-Site headers fail closed.
        let duplicate_host = authed
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/queues")
                    .header(header::HOST, "dash.example")
                    .header(header::HOST, "evil.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(duplicate_host.status(), StatusCode::BAD_REQUEST);
        assert_eq!(duplicate_host.headers().get(header::CONNECTION).unwrap(), "close");

        let conflicting_authority = authed
            .clone()
            .oneshot(
                Request::builder()
                    .uri("http://evil.example/api/queues")
                    .header(header::HOST, "dash.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(conflicting_authority.status(), StatusCode::FORBIDDEN);

        let non_utf8_origin = axum::http::HeaderValue::from_bytes(b"https://dash.example/\xff").unwrap();
        assert_eq!(
            send_login(
                &authed,
                login_request().header(header::HOST, "dash.example").header(header::ORIGIN, non_utf8_origin),
                "s3cretpw",
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send_login(
                &authed,
                login_request()
                    .header(header::HOST, "dash.example")
                    .header(header::ORIGIN, "https://dash.example")
                    .header(header::ORIGIN, "https://evil.example"),
                "s3cretpw",
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send_login(
                &authed,
                login_request()
                    .header(header::HOST, "dash.example")
                    .header("sec-fetch-site", "same-origin")
                    .header("sec-fetch-site", "cross-site"),
                "s3cretpw",
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
    }
}

/// Posts a password change as the browser does, authenticated by `cookie`.
async fn dashboard_change_password(router: &Router, cookie: &str, current: &str, new: &str) -> Response {
    router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/account/password")
                .header(header::COOKIE, cookie)
                .header("x-pgqueue-request", "dashboard")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({"current_password": current, "new_password": new}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

/// Authentication throttling across Basic auth, login form, password changes,
/// per-client and per-channel budgets, oversized credential bodies, and
/// `trusted_proxy_hops` (`X-Forwarded-For`) handling.
#[sqlx::test(migrations = "./migrations")]
async fn test_dashboard_authentication_throttling_and_trusted_proxy_hops(pool: PgPool) {
    let db = TestDb::new(pool).await;

    // 1. Valid Basic credentials succeed right after a failed attempt.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let invalid = router.clone().oneshot(
            Request::builder()
                .uri("/api/queues")
                .header(header::AUTHORIZATION, "Basic d3Jvbmc6Y3JlZHM=")
                .body(Body::empty())
                .unwrap(),
        );
        let valid = router.clone().oneshot(
            Request::builder()
                .uri("/api/queues")
                .header(header::AUTHORIZATION, "Basic YWRtaW46czNjcmV0cHc=")
                .body(Body::empty())
                .unwrap(),
        );
        let (invalid, valid) = tokio::join!(biased; invalid, valid);
        assert_eq!(invalid.unwrap().status(), StatusCode::UNAUTHORIZED);
        assert_eq!(valid.unwrap().status(), StatusCode::OK);
        assert_eq!(request(&router, "GET", "/api/queues", Some("Basic YWRtaW46czNjcmV0cHc=")).await.0, StatusCode::OK);
    }

    // 2. Basic auth attempt budget caps comparisons under a concurrent burst.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let mut guesses = tokio::task::JoinSet::new();
        for _ in 0..64 {
            let router = router.clone();
            guesses.spawn(async move {
                router
                    .oneshot(
                        Request::builder()
                            .uri("/api/queues")
                            .header(header::AUTHORIZATION, "Basic d3Jvbmc6Y3JlZHM=")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap()
            });
        }
        let mut compared = 0;
        let mut refused = 0;
        while let Some(response) = guesses.join_next().await {
            let response = response.unwrap();
            match response.status() {
                StatusCode::UNAUTHORIZED => compared += 1,
                StatusCode::TOO_MANY_REQUESTS => {
                    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
                    refused += 1;
                }
                other => panic!("unexpected status {other}"),
            }
        }
        assert!(compared > 0);
        assert!(compared <= 32, "{compared} compared, {refused} refused");
    }

    // 3. Password change throttles guessing. It and the sign-in form refuse oversized bodies with a 413 people can
    // read.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let cookie = login_cookie(&router).await;
        let oversized = "x".repeat(8 * 1024);
        let change = dashboard_change_password(&router, &cookie, "s3cretpw", &oversized).await;
        assert_eq!(change.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let answer = axum::body::to_bytes(change.into_body(), usize::MAX).await.unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&answer).unwrap(), json!({ "error": "The password is too long." }));
        let sign_in = send_login(&router, login_request(), &oversized).await;
        assert_eq!(sign_in.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let page = axum::body::to_bytes(sign_in.into_body(), usize::MAX).await.unwrap();
        let page = String::from_utf8_lossy(&page);
        assert!(page.contains("Invalid username or password.") && page.contains("<form"), "{page}");
        let mut refused = 0;
        for attempt in 0..40 {
            let response = dashboard_change_password(&router, &cookie, &format!("wrong-{attempt}"), "newsecret").await;
            match response.status() {
                StatusCode::FORBIDDEN => {}
                StatusCode::TOO_MANY_REQUESTS => {
                    assert!(response.headers().contains_key(header::RETRY_AFTER));
                    refused += 1;
                }
                status => panic!("unexpected {status}"),
            }
        }
        assert!(refused > 0, "guessing the current password was never throttled");
    }

    // 4. Spent budget refuses even the correct password (HTML 429 on login form), then refills.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let mut guesses = tokio::task::JoinSet::new();
        for attempt in 0..64 {
            let router = router.clone();
            guesses.spawn(async move { dashboard_login(&router, &format!("wrong-{attempt}")).await });
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let correct = dashboard_login(&router, "s3cretpw").await;
        assert_eq!(correct.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(correct.headers().get(header::SET_COOKIE).is_none());
        assert_eq!(correct.headers()[header::RETRY_AFTER], "1");
        assert!(correct.headers()[header::CONTENT_TYPE].to_str().unwrap().starts_with("text/html"));

        let mut refused = 0;
        while let Some(response) = guesses.join_next().await {
            refused += usize::from(response.unwrap().status() == StatusCode::TOO_MANY_REQUESTS);
        }
        assert!(refused > 0);

        wait_for_some(
            Duration::from_secs(10),
            Duration::from_millis(50),
            "the account never recovered after the guessing stopped",
            || async { (dashboard_login(&router, "s3cretpw").await.status() == StatusCode::SEE_OTHER).then_some(()) },
        )
        .await;
    }

    // 5. Login survives a guessing flood from another client IP, and survives a Basic auth flood on same client.
    {
        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let mut flood = tokio::task::JoinSet::new();
        for attempt in 0..64 {
            let router = router.clone();
            flood.spawn(async move {
                dashboard_login_from(&router, Some(dashboard_peer(1)), &format!("wrong-{attempt}")).await.status()
            });
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let login = dashboard_login_from(&router, Some(dashboard_peer(2)), "s3cretpw").await;
        assert_eq!(login.status(), StatusCode::SEE_OTHER);
        assert!(login.headers().get(header::SET_COOKIE).is_some());
        assert!(dashboard_flood_refusals(flood).await > 0);

        let router = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let mut flood = tokio::task::JoinSet::new();
        for _ in 0..64 {
            let router = router.clone();
            flood.spawn(async move {
                let req = Request::builder().uri("/api/queues").header(header::AUTHORIZATION, "Basic d3Jvbmc6Y3JlZHM=");
                router.oneshot(req.body(Body::empty()).unwrap()).await.unwrap().status()
            });
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(dashboard_login(&router, "s3cretpw").await.status(), StatusCode::SEE_OTHER);
        assert!(dashboard_flood_refusals(flood).await > 0);
    }

    // 6. Proxied floods: 0 hops shares proxy bucket; 1 hop isolates clients and ignores forged prefixes; 2 hops falls
    // back.
    {
        let proxy = dashboard_peer(1);
        let attacker = "203.0.113.5";
        let operator = "198.51.100.9";

        let shared = dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").router().unwrap();
        let flood = dashboard_forwarded_flood(&shared, proxy, |_| attacker.to_string()).await;
        assert_eq!(
            dashboard_login_forwarded(&shared, proxy, operator, "s3cretpw").await.status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert!(dashboard_flood_refusals(flood).await > 0);

        let proxied = dashboard([db.queue.clone()])
            .basic_auth("admin", "s3cretpw")
            .allowed_hosts(["queues.example.com"])
            .trusted_proxy_hops(1)
            .router()
            .unwrap();
        let flood = dashboard_forwarded_flood(&proxied, proxy, |_| attacker.to_string()).await;
        let login =
            dashboard_login_forwarded_to(&proxied, proxy, Some("queues.example.com"), operator, "s3cretpw").await;
        assert_eq!(login.status(), StatusCode::SEE_OTHER);
        assert!(login.headers().get(header::SET_COOKIE).is_some());
        assert!(dashboard_flood_refusals(flood).await > 0);

        let one_hop =
            dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").trusted_proxy_hops(1).router().unwrap();
        let flood =
            dashboard_forwarded_flood(&one_hop, proxy, |attempt| format!("192.0.2.{}, 203.0.113.5", attempt % 256))
                .await;
        assert_eq!(
            dashboard_login_forwarded(&one_hop, proxy, operator, "s3cretpw").await.status(),
            StatusCode::SEE_OTHER
        );
        assert!(dashboard_flood_refusals(flood).await > 0);

        let two_hops =
            dashboard([db.queue.clone()]).basic_auth("admin", "s3cretpw").trusted_proxy_hops(2).router().unwrap();
        let flood = dashboard_forwarded_flood(&two_hops, proxy, |attempt| format!("192.0.2.{}", attempt % 256)).await;
        assert_eq!(
            dashboard_login_forwarded(&two_hops, dashboard_peer(2), "192.0.2.1", "s3cretpw").await.status(),
            StatusCode::SEE_OTHER
        );
        assert!(dashboard_flood_refusals(flood).await > 0);
    }
}

/// Sends one request per connection and returns the whole response text.
async fn http_once(address: SocketAddr, request: String) -> String {
    let mut stream =
        tokio::net::TcpStream::connect(address).await.unwrap_or_else(|error| panic!("connect to {address}: {error}"));
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

async fn http_login(address: SocketAddr, password: &str) -> String {
    let body = format!("username=admin&password={password}");
    http_once(
        address,
        format!(
            "POST /login HTTP/1.1\r\nHost: {address}\r\n\
             Content-Type: application/x-www-form-urlencoded\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    )
    .await
}

/// A port on which a listener bound to `::` accepts IPv4 loopback connections too, which is how one process is reached
/// from two peer addresses. `None` on a host without such listeners.
async fn dual_stack_port() -> Option<u16> {
    loop {
        let listener = tokio::net::TcpListener::bind("[::]:0").await.ok()?;
        let port = listener.local_addr().ok()?.port();
        let connect = tokio::net::TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)));
        let _client = tokio::time::timeout(Duration::from_secs(2), connect).await.ok()?.ok()?;
        // Another program can listen on this port of 127.0.0.1 alone, and then it gets the connection.
        if let Ok(accepted) = tokio::time::timeout(Duration::from_secs(2), listener.accept()).await {
            return accepted.is_ok().then_some(port);
        }
    }
}

async fn dashboard_login_with_origin(
    router: &Router,
    origin: Option<&str>,
    host: Option<&str>,
    password: &str,
) -> Response {
    let mut request = login_request();
    if let Some(origin) = origin {
        request = request.header(header::ORIGIN, origin);
    }
    if let Some(host) = host {
        request = request.header(header::HOST, host);
    }
    send_login(router, request, password).await
}

// ---------------------------------------------------------------------------
// A proxied deployment can charge a guess to the client that made it
// ---------------------------------------------------------------------------

/// Posts the login form as a request that reached the dashboard through a
/// proxy: the socket peer is the proxy, and `forwarded` is the chain it appended
/// to.
async fn dashboard_login_forwarded(
    router: &Router,
    peer: ConnectInfo<SocketAddr>,
    forwarded: &str,
    password: &str,
) -> Response {
    dashboard_login_forwarded_to(router, peer, None, forwarded, password).await
}

/// [`dashboard_login_forwarded`], addressed to `host` when one is given, as a
/// proxy that forwards the client's `Host` header sends it.
async fn dashboard_login_forwarded_to(
    router: &Router,
    peer: ConnectInfo<SocketAddr>,
    host: Option<&str>,
    forwarded: &str,
    password: &str,
) -> Response {
    let mut request = login_request().header("x-forwarded-for", forwarded).extension(peer);
    if let Some(host) = host {
        request = request.header(header::HOST, host);
    }
    send_login(router, request, password).await
}

/// Starts a burst of wrong logins that all arrive through `peer`, each carrying
/// the chain `chain(attempt)`, and returns once they have spent what they can.
///
/// The guesses may still be in flight when it returns: a budget refills a
/// token every `AUTH_ATTEMPT_REFILL`, so what the caller is measuring has to
/// be measured now, before time hands any back.
async fn dashboard_forwarded_flood(
    router: &Router,
    peer: ConnectInfo<SocketAddr>,
    chain: impl Fn(usize) -> String,
) -> tokio::task::JoinSet<StatusCode> {
    let mut flood = tokio::task::JoinSet::new();
    for attempt in 0..64 {
        let router = router.clone();
        let forwarded = chain(attempt);
        flood.spawn(async move {
            dashboard_login_forwarded(&router, peer, &forwarded, &format!("wrong-{attempt}")).await.status()
        });
    }
    // Every guess is decided within its first poll, so a few scheduler turns
    // leave the state a concurrent burst leaves behind.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    flood
}

/// How many of a flood's guesses were refused without being compared.
async fn dashboard_flood_refusals(mut flood: tokio::task::JoinSet<StatusCode>) -> usize {
    let mut refused = 0;
    while let Some(status) = flood.join_next().await {
        refused += usize::from(status.unwrap() == StatusCode::TOO_MANY_REQUESTS);
    }
    refused
}

/// Readers copy the README's dashboard example, which sits behind a reverse proxy, and nothing at runtime explains a
/// login refused because the copy left the proxy out; the test above runs the example's builder chain. Keep the
/// setting, and what the proxy has to send for it, in the README.
#[test]
fn test_readme_dashboard_example_configures_its_proxy() {
    let readme = include_str!("../../README.md");
    let (_, section) = readme.split_once("## Dashboard").expect("the README has a Dashboard section");
    for required in [
        ".trusted_proxy_hops(1)",
        "$proxy_add_x_forwarded_for",
        "proxy_set_header Host $http_host;",
    ] {
        assert!(section.contains(required), "the README's dashboard example must show {required:?}");
    }
}
