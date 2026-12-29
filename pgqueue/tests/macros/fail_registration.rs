#[pgqueue::job]
async fn ordinary(_: ()) {}

#[pgqueue::cron("* * * * *")]
async fn scheduled() {}

// All three mismatched calls sit in one function so rustc type-checks them in source order instead of across parallel
// frontend threads.
fn mismatched_registrations(
    job_builder: pgqueue::WorkerBuilder,
    cron_builder: pgqueue::WorkerBuilder,
    schedule_builder: pgqueue::WorkerBuilder,
) {
    let _ = job_builder.register_job(scheduled);
    let _ = cron_builder.register_cron(ordinary);
    let _ = schedule_builder.schedule_cron("* * * * *", scheduled::job());
}

fn main() {}
