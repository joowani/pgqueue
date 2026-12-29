//! Compile-pass tests for `#[pgqueue::job]` and `#[pgqueue::cron]`.
//!
//! Kept in the `integration` test crate rather than `trybuild` so rustc checks them once alongside the suite (with
//! zero extra cargo invocations or link steps), while `trybuild` stays compile-fail-only and runs `cargo check --bins
//! --keep-going` in parallel. Every ancestor module down to the `missing_docs` sub-modules is `pub` so `missing_docs`
//! is actively enforced on publicly reachable items (verified by `pass_inner_lint_attrs::plain_expected`).

/// Basic job and cron expansions, negative priority edge case, and unit payload ergonomics.
pub mod pass_basic {
    use pgqueue::{CronDefinition, JobContext, JobState, JobType};

    #[derive(Clone)]
    struct Db;

    #[derive(serde::Serialize, serde::Deserialize)]
    struct Payload {
        value: u32,
    }

    #[pgqueue::job(max_attempts = 3, timeout_ms = 30_000, failed_ttl_ms = 86_400_000, priority = -1)]
    async fn work(args: Payload, db: JobState<Db>, ctx: JobContext) -> anyhow::Result<u32> {
        let (_, _) = (db, ctx);
        Ok(args.value)
    }

    /// `syn` only folds a leading `-` into a negative literal when the literal is the attribute's last token, so a
    /// negative priority written anywhere else arrives as a unary negation — and `-32768` has no positive counterpart
    /// to negate, which is the one magnitude that path has to special-case.
    #[pgqueue::job(priority = -32768, max_attempts = 2)]
    async fn lowest_priority(_: ()) {}

    #[pgqueue::cron("*/5 * * * *", max_attempts = 2, revision = 3)]
    async fn cleanup(db: JobState<Db>) {
        let _ = db;
    }

    /// `(): ()` is the empty payload `clippy::ignored_unit_patterns` accepts, and neither handler awaits anything:
    /// the expansion takes each as a value before calling it, which is what keeps `clippy::unused_async` quiet.
    #[pgqueue::job]
    async fn unit_payload((): ()) {}

    #[pgqueue::cron("0 * * * *")]
    async fn hourly() -> anyhow::Result<()> {
        Ok(())
    }

    /// A function that shares the generated constructor's name must not trip `clippy::self_named_constructors`.
    mod named_job {
        #[pgqueue::job]
        pub async fn job(_: ()) {}
    }

    #[test]
    fn test_macro_pass_basic_expansions() {
        let _ = named_job::job::job(());
        assert_eq!(work::NAME, "work");
        assert_eq!(cleanup::SCHEDULE, "*/5 * * * *");
        assert_eq!(cleanup::CRON_REVISION, 3);
        assert_eq!(lowest_priority::config().priority, i16::MIN);
        let _ = work::job(Payload { value: 1 });
        let _ = lowest_priority::job(());
        let _ = cleanup::job();
        let _ = unit_payload::job(());
        assert_eq!(hourly::SCHEDULE, "0 * * * *");
    }
}

/// `#[cfg]` and `#[cfg_attr]` evaluation ahead of macro expansion.
pub mod pass_cfg {
    #![deny(warnings)]

    #[pgqueue::job]
    #[cfg(any())]
    async fn configured_out(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::job]
    #[cfg(not(any()))]
    async fn configured_in(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::cron("*/5 * * * *")]
    #[cfg(any())]
    async fn cron_configured_out() -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::job]
    #[cfg_attr(any(), deprecated)]
    async fn conditionally_linted(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::job]
    #[cfg_attr(not(any()), allow(dead_code))]
    async fn conditionally_linted_enabled(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::job]
    #[cfg_attr(not(any()), cfg(any()))]
    async fn conditionally_configured_out(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::job]
    #[cfg_attr(any(), cfg(any()))]
    async fn conditionally_configured_in(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    #[test]
    fn test_macro_pass_cfg() {
        let _ = configured_in::job(());
        let _ = conditionally_linted::job(());
        let _ = conditionally_linted_enabled::job(());
        let _ = conditionally_configured_in::job(());
    }
}

/// Deprecated job compiles cleanly under `deny(warnings)`.
pub mod pass_deprecated {
    #![deny(warnings)]

    #[pgqueue::job]
    #[deprecated(note = "use replacement instead")]
    pub async fn legacy(_: ()) {}

    #[test]
    fn test_macro_pass_deprecated() {
        #[allow(deprecated)]
        let _ = legacy::job(());
    }
}

/// `forbid(nonstandard_style)` and non-ASCII function names.
pub mod pass_forbid_style {
    #![forbid(nonstandard_style)]
    #![deny(warnings)]

    #[pgqueue::job]
    async fn snake_case_job(_: ()) {}

    #[pgqueue::cron("* * * * *")]
    async fn snake_case_cron() {}

    mod forbidding_module {
        #![forbid(non_camel_case_types)]

        #[pgqueue::job]
        pub async fn inner_job(_: ()) {}
    }

    #[pgqueue::job]
    async fn émail(_: ()) {}

    #[pgqueue::cron("* * * * *")]
    async fn 日次() {}

    #[pgqueue::job]
    async fn r#émoi(_: ()) {}

    #[test]
    fn test_macro_pass_forbid_style_and_non_ascii_names() {
        let _ = snake_case_job::job(());
        let _ = snake_case_cron::job();
        let _ = forbidding_module::inner_job::job(());
        assert_eq!(<émail as pgqueue::JobType>::NAME, "émail");
        assert_eq!(<日次 as pgqueue::JobType>::NAME, "日次");
        assert_eq!(<émoi as pgqueue::JobType>::NAME, "émoi");
        let _ = émail::job(());
        let _ = 日次::job();
        let _ = r#émoi::job(());
    }
}

/// Hygiene, inner docs, and lint-attribute routing under `deny(missing_docs)` and `deny(warnings)`.
pub mod pass_hygiene {
    #![deny(missing_docs)]
    #![deny(warnings)]

    /// Jobs in a module that denies undocumented public items.
    pub mod documented {
        /// Carries its own documentation, so no lint attribute is needed.
        #[pgqueue::job]
        pub async fn described(_: ()) {}

        #[pgqueue::job]
        #[allow(missing_docs)]
        pub async fn allowed(_: ()) {}

        #[pgqueue::job]
        #[expect(missing_docs)]
        pub async fn expected(_: ()) {}

        #[pgqueue::job]
        pub async fn documented_inside(_: ()) {
            //! Documented from inside its body.
        }
    }

    /// Every path the expansion emits is absolute, so it compiles with neither the standard nor the extern prelude.
    #[no_implicit_prelude]
    pub mod noprelude {
        /// A job configured through the attribute.
        #[::pgqueue::job(max_attempts = 3, timeout_ms = 30_000, retry_delay_ms = 500, max_backoff_ms = 60_000)]
        pub async fn np_job(_: ()) {}

        /// The same, for the cron expansion.
        #[::pgqueue::cron("*/5 * * * *", revision = 2)]
        pub async fn np_cron() {}
    }

    /// In-scope consts/unit structs named `config` or `args` must not shadow generated bindings.
    pub mod hand_written_shadows {
        /// Shadows the former `config` binding.
        #[allow(non_upper_case_globals)]
        pub const config: u32 = 1;

        /// Shadows the former `args` binding.
        #[allow(non_camel_case_types)]
        pub struct args;

        /// Compiles only while the expansion binds neither name.
        #[pgqueue::job(max_attempts = 3, priority = 1)]
        pub async fn neighbour(_: u32) {
            let _ = (config, args);
        }

        /// The cron expansion binds the same names.
        #[::pgqueue::cron("* * * * *", max_attempts = 2)]
        pub async fn cron_neighbour() {}
    }

    /// Jobs themselves named `config` and `args` must not break neighbours in the same module.
    pub mod generated_shadows {
        /// Generates `struct config;`.
        #[pgqueue::job]
        pub async fn config(_: ()) {}

        /// Generates `struct args;`.
        #[pgqueue::job]
        pub async fn args(_: u32) {}

        /// Neighbour job.
        #[pgqueue::job(max_attempts = 2, timeout_ms = 1_000)]
        pub async fn neighbour(_: u32) {}

        /// Neighbour cron.
        #[::pgqueue::cron("* * * * *", max_attempts = 2)]
        pub async fn cron_neighbour() {}
    }

    /// `mut` is emitted only when an attribute mutates `__config`.
    #[forbid(unused_mut)]
    pub mod forbids_unused_mut {
        /// No attributes, so nothing assigns to the config binding.
        #[pgqueue::job]
        pub async fn bare(_: ()) {}

        /// Attributes, so the config binding has to be mutable.
        #[pgqueue::job(max_attempts = 2)]
        pub async fn configured(_: ()) {}
    }

    /// Inner lint levels and inner doc comments stay valid on the handler body and document the job.
    pub mod inner_attributes {
        /// Carries an inner lint level and inner documentation.
        #[pgqueue::job]
        pub async fn inner_attrs(_: ()) -> anyhow::Result<()> {
            #![allow(unused_variables)]
            //! Documents the job, as an inner doc comment documents any function.
            let unused = 1;
            Ok(())
        }

        /// The same for the cron expansion.
        #[::pgqueue::cron("* * * * *")]
        pub async fn inner_attrs_cron() {
            #![allow(unused_variables)]
            //! Documents the job, as an inner doc comment documents any function.
            let unused = 1;
        }
    }

    /// `#[forbid(...)]` on a job is lowered to `deny` on the generated items.
    pub mod forbidden_levels {
        /// Forbids `non_camel_case_types`.
        #[pgqueue::job]
        #[forbid(non_camel_case_types)]
        pub async fn forbidding(_: ()) {}

        /// The same for the cron expansion.
        #[::pgqueue::cron("* * * * *")]
        #[forbid(non_camel_case_types)]
        pub async fn forbidding_cron() {}

        /// A documented job with `#[forbid(missing_docs)]`.
        #[pgqueue::job]
        #[forbid(missing_docs)]
        pub async fn documented_by_forbid(_: ()) {}
    }

    /// Result binding ascription avoids `unit_bindings` under `deny(unit_bindings)`.
    #[deny(unit_bindings)]
    pub mod unit_results {
        /// Returns `()` implicitly.
        #[pgqueue::job]
        pub async fn implicit_unit(_: ()) {}

        /// Returns `()` explicitly.
        #[pgqueue::job]
        #[allow(clippy::unused_unit)]
        pub async fn explicit_unit(_: ()) -> () {}

        /// The same for the cron expansion.
        #[::pgqueue::cron("* * * * *")]
        pub async fn unit_cron() {}
    }

    /// Shadowed primitive names do not break generated `::core::primitive::*` paths.
    pub mod shadowed_primitives {
        /// Shadows `str`.
        #[allow(non_camel_case_types, dead_code)]
        pub struct str;

        /// Shadows `u64`.
        #[allow(non_camel_case_types, dead_code)]
        pub struct u64;

        /// A job, whose name is a `str`.
        #[pgqueue::job(max_attempts = 2, timeout_ms = 1_000)]
        pub async fn shadowed(_: ()) {}

        /// A cron, whose revision is a `u64` too.
        #[::pgqueue::cron("* * * * *", revision = 3)]
        pub async fn shadowed_cron() {}
    }

    #[test]
    fn test_macro_pass_hygiene() {
        let _ = shadowed_primitives::shadowed::job(());
        let _ = shadowed_primitives::shadowed_cron::job();
        let _ = unit_results::implicit_unit::job(());
        let _ = unit_results::explicit_unit::job(());
        let _ = unit_results::unit_cron::job();
        let _ = inner_attributes::inner_attrs::job(());
        let _ = inner_attributes::inner_attrs_cron::job();
        let _ = forbidden_levels::forbidding::job(());
        let _ = forbidden_levels::forbidding_cron::job();
        let _ = forbidden_levels::documented_by_forbid::job(());
        let _ = documented::allowed::job(());
        let _ = documented::described::job(());
        let _ = documented::expected::job(());
        let _ = documented::documented_inside::job(());
        let _ = noprelude::np_job::job(());
        let _ = noprelude::np_cron::job();
        let _ = hand_written_shadows::neighbour::job(1);
        let _ = hand_written_shadows::cron_neighbour::job();
        let _ = generated_shadows::config::job(());
        let _ = generated_shadows::args::job(1);
        let _ = generated_shadows::neighbour::job(1);
        let _ = generated_shadows::cron_neighbour::job();
        let _ = forbids_unused_mut::bare::job(());
        let _ = forbids_unused_mut::configured::job(());
    }
}

/// Inner lint attributes (`#![allow]`, `#![expect]`, `#![forbid]`, `#![deprecated]`) routed like outer ones.
///
/// `plain_expected` also acts as a live canary proving `missing_docs` is actively checked in `--test`: if
/// `missing_docs` were suppressed, `plain_expected` would fail to compile under
/// `forbid(unfulfilled_lint_expectations)`.
pub mod pass_inner_lint_attrs {
    #![deny(warnings)]
    #![deny(missing_docs)]
    #![forbid(unfulfilled_lint_expectations)]

    use pgqueue::JobState;

    /// A deprecated payload.
    #[deprecated(note = "use NewPayload")]
    #[derive(serde::Serialize, serde::Deserialize)]
    pub struct OldPayload;

    /// A deprecated output.
    #[deprecated(note = "use NewOutput")]
    #[derive(serde::Serialize, serde::Deserialize)]
    pub struct OldOutput;

    /// Deprecated worker state.
    #[deprecated(note = "use NewState")]
    #[derive(Clone)]
    pub struct OldState;

    pub async fn plain_allowed(_: ()) {
        #![allow(missing_docs)]
    }

    #[pgqueue::job]
    pub async fn allowed(_: ()) {
        #![allow(missing_docs)]
    }

    #[pgqueue::cron("* * * * *")]
    pub async fn allowed_cron() {
        #![allow(missing_docs)]
    }

    pub async fn plain_expected(_: ()) {
        #![expect(missing_docs)]
    }

    #[pgqueue::job]
    pub async fn expected(_: ()) {
        #![expect(missing_docs)]
    }

    /// The control: a plain function naming the deprecated types under the inner attribute.
    pub async fn plain_deprecated_types(_: OldPayload, state: JobState<OldState>) -> anyhow::Result<OldOutput> {
        #![allow(deprecated)]
        let _ = state;
        Ok(OldOutput)
    }

    /// Names the deprecated types in the signature the impls re-mention.
    #[pgqueue::job]
    pub async fn deprecated_types(_: OldPayload, state: JobState<OldState>) -> anyhow::Result<OldOutput> {
        #![allow(deprecated)]
        let _ = state;
        Ok(OldOutput)
    }

    /// The same for the cron expansion.
    #[pgqueue::cron("* * * * *")]
    pub async fn deprecated_types_cron(state: JobState<OldState>) -> anyhow::Result<OldOutput> {
        #![allow(deprecated)]
        let _ = state;
        Ok(OldOutput)
    }

    /// Forbids `deprecated` and is deprecated itself.
    #[pgqueue::job]
    pub async fn forbidding(_: ()) -> anyhow::Result<()> {
        #![forbid(deprecated)]
        #![deprecated(note = "use deprecated_types")]
        Ok(())
    }

    /// Deprecated from inside its body.
    #[pgqueue::job]
    pub async fn retired(_: ()) {
        #![deprecated(note = "use deprecated_types")]
    }

    /// The same for the cron expansion.
    #[pgqueue::cron("* * * * *")]
    pub async fn retired_cron() {
        #![deprecated(note = "use deprecated_types_cron")]
    }

    #[test]
    fn test_macro_pass_inner_lint_attrs() {
        let _ = (plain_allowed, plain_expected);
        let _ = allowed::job(());
        let _ = allowed_cron::job();
        let _ = expected::job(());
        #[allow(deprecated)]
        {
            let _ = plain_deprecated_types;
            let _ = deprecated_types::job(OldPayload);
            let _ = deprecated_types_cron::job();
            let _ = forbidding::job(());
            let _ = retired::job(());
            let _ = retired_cron::job();
        }
    }
}

/// Outer lint attributes (`#[allow]`, `#[expect]`, `#[forbid]`, `#[cfg_attr]`) reach generated impls.
pub mod pass_lint_attrs {
    #![deny(warnings)]
    #![forbid(unfulfilled_lint_expectations)]

    use pgqueue::JobState;

    #[deprecated(note = "use NewPayload")]
    #[derive(serde::Serialize, serde::Deserialize)]
    pub struct OldPayload;

    #[deprecated(note = "use NewOutput")]
    #[derive(serde::Serialize, serde::Deserialize)]
    pub struct OldOutput;

    #[deprecated(note = "use NewState")]
    #[derive(Clone)]
    pub struct OldState;

    #[allow(deprecated)]
    pub async fn plain(_: OldPayload, state: JobState<OldState>) -> anyhow::Result<OldOutput> {
        let _ = state;
        Ok(OldOutput)
    }

    #[pgqueue::job]
    #[allow(deprecated)]
    pub async fn as_job(_: OldPayload, state: JobState<OldState>) -> anyhow::Result<OldOutput> {
        let _ = state;
        Ok(OldOutput)
    }

    #[pgqueue::cron("* * * * *")]
    #[allow(deprecated)]
    pub async fn as_cron(state: JobState<OldState>) -> anyhow::Result<OldOutput> {
        let _ = state;
        Ok(OldOutput)
    }

    #[pgqueue::job]
    #[expect(deprecated)]
    pub async fn expecting(_: OldPayload) -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::job]
    #[forbid(deprecated)]
    #[deprecated(note = "use as_job")]
    pub async fn forbidding(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::job]
    #[deprecated(note = "use as_job")]
    #[allow(deprecated)]
    pub async fn legacy(_: OldPayload) -> anyhow::Result<()> {
        Ok(())
    }

    #[pgqueue::job]
    #[cfg_attr(not(any()), allow(deprecated))]
    pub async fn conditionally_allowed(_: OldPayload, state: JobState<OldState>) -> anyhow::Result<OldOutput> {
        let _ = state;
        Ok(OldOutput)
    }

    #[pgqueue::cron("* * * * *")]
    #[cfg_attr(not(any()), allow(deprecated))]
    pub async fn conditionally_allowed_cron(state: JobState<OldState>) -> anyhow::Result<OldOutput> {
        let _ = state;
        Ok(OldOutput)
    }

    #[test]
    fn test_macro_pass_lint_attrs() {
        #[allow(deprecated)]
        {
            let _ = plain;
            let _ = as_job::job(OldPayload);
            let _ = as_cron::job();
            let _ = expecting::job(OldPayload);
            let _ = forbidding::job(());
            let _ = legacy::job(OldPayload);
            let _ = conditionally_allowed::job(OldPayload);
            let _ = conditionally_allowed_cron::job();
        }
    }
}

/// Jobs and crons defined through `macro_rules!` wrappers (`Delimiter::None` groups and syntax contexts).
pub mod pass_macro_rules {
    use std::time::Duration;

    use pgqueue::{CronDefinition, JobType};

    #[rustfmt::skip]
    macro_rules! define_job {
        ($name:literal, $ms:literal, $priority:literal, $attempts:expr) => {
            #[pgqueue::job(
                timeout_ms = $ms,
                name = $name,
                priority = -$priority,
                max_attempts = $attempts,
                result_ttl_ms = $ms,
                retry_delay_ms = $ms,
                max_backoff_ms = $ms,
            )]
            async fn generated(_: ()) {}
        };
    }

    macro_rules! define_cron {
        ($schedule:literal, $revision:expr, $name:literal, $priority:expr) => {
            #[pgqueue::cron($schedule, revision = $revision, priority = $priority, name = $name)]
            async fn generated_cron() {}
        };
    }

    macro_rules! define_typed_job {
        ($payload:ty) => {
            #[pgqueue::job(name = "generated_typed", max_attempts = 2)]
            async fn generated_typed(value: $payload) {
                let _ = value;
            }
        };
    }

    macro_rules! define_returning_job {
        ($name:ident, $($ret:tt)+) => {
            #[pgqueue::job(name = "generated_returning", max_attempts = 2)]
            async fn $name(_: ()) -> $($ret)+ {
                Ok(1)
            }
        };
    }

    type AliasedResult = anyhow::Result<u32>;

    macro_rules! define_aliased_job {
        ($ret:ident) => {
            #[pgqueue::job(name = "generated_aliased", max_attempts = 2)]
            async fn generated_aliased(_: ()) -> $ret {
                Ok(2)
            }
        };
    }

    macro_rules! define_bounded_job {
        ($name:ident, $label:literal, $($ty:ty: $bound:path),*) => {
            #[pgqueue::job(name = $label, max_attempts = 2)]
            async fn $name(_: ()) where $($ty: $bound),* {}
        };
    }

    macro_rules! define_returning_cron {
        ($($ret:tt)+) => {
            #[pgqueue::cron("*/5 * * * *", name = "generated_returning_cron")]
            async fn generated_returning_cron() -> $($ret)+ {
                Ok(())
            }
        };
    }

    define_job!("generated_job", 30_000, 5, 3);
    define_cron!("*/5 * * * *", 7, "generated_cron", 9);
    define_typed_job!(u32);
    define_returning_job!(generated_returning, anyhow::Result<u32>);
    define_aliased_job!(AliasedResult);
    define_returning_cron!(anyhow::Result<()>);
    define_bounded_job!(generated_bounded, "generated_bounded",);

    #[test]
    fn test_macro_pass_macro_rules() {
        assert_eq!(generated::NAME, "generated_job");
        let config = generated::config();
        assert_eq!(config.timeout, Some(Duration::from_millis(30_000)));
        assert_eq!(config.retry_delay, Duration::from_millis(30_000));
        assert_eq!(config.priority, -5);
        assert_eq!(config.max_attempts, 3);

        assert_eq!(generated_cron::NAME, "generated_cron");
        assert_eq!(generated_cron::SCHEDULE, "*/5 * * * *");
        assert_eq!(generated_cron::CRON_REVISION, 7);
        assert_eq!(generated_cron::config().priority, 9);

        assert_eq!(generated_typed::NAME, "generated_typed");
        assert_eq!(generated_typed::config().max_attempts, 2);

        assert_eq!(generated_returning::NAME, "generated_returning");
        assert_eq!(generated_aliased::NAME, "generated_aliased");
        assert_eq!(generated_returning_cron::SCHEDULE, "*/5 * * * *");

        assert_eq!(generated_bounded::NAME, "generated_bounded");
    }
}

/// Borrowed `'static` extractors and `Cow<'static, str>` payloads.
pub mod pass_static_extractor {
    #![deny(warnings)]

    use std::borrow::Cow;

    use pgqueue::{FromJobContext, JobContext, JobError, JobState};

    pub struct AppConfig {
        pub name: &'static str,
    }

    static CONFIG: AppConfig = AppConfig { name: "app" };

    impl FromJobContext for &'static AppConfig {
        fn from_context(_: &JobContext) -> Result<Self, JobError> {
            Ok(&CONFIG)
        }
    }

    #[pgqueue::job]
    async fn uses_static(_: (), config: &'static AppConfig) {
        let _ = config.name;
    }

    #[pgqueue::job]
    async fn uses_elided(_: (), config: &AppConfig) {
        let _ = config.name;
    }

    #[pgqueue::cron("* * * * *")]
    async fn tick(config: &'static AppConfig) {
        let _ = config.name;
    }

    #[pgqueue::job]
    async fn state_of_a_reference(_: (), elided: JobState<&AppConfig>, explicit: JobState<&'static AppConfig>) {
        let _ = (elided.0.name, explicit.0.name);
    }

    #[pgqueue::job]
    async fn static_cow(text: Cow<'static, str>) -> anyhow::Result<Cow<'static, str>> {
        Ok(text)
    }

    #[allow(dead_code)]
    async fn register(queue: pgqueue::Queue) {
        let _ = pgqueue::Worker::builder(queue)
            .state::<&'static AppConfig>(&CONFIG)
            .register_job(uses_static)
            .register_job(uses_elided)
            .register_cron(tick)
            .register_job(state_of_a_reference)
            .register_job(static_cow);
        uses_static::call((), &CONFIG).await;
        uses_elided::call((), &CONFIG).await;
        tick::call(&CONFIG).await;
    }

    #[test]
    fn test_macro_pass_static_extractor() {
        let _ = uses_static::job(());
        let _ = uses_elided::job(());
        let _ = tick::job();
        let _ = state_of_a_reference::job(());
        let _ = static_cow::job(Cow::Borrowed("text"));
    }
}
