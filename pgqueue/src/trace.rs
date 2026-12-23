//! The trace context an enqueue saves in its job's `meta`, for each attempt's span to link back to.
//!
//! Without the `opentelemetry` feature nothing is saved or linked, but a context another build saved is still kept from
//! handlers.

use serde_json::Value;

use crate::job::validate_json_document;

/// The reserved key in a job's `meta`. Its value holds the W3C `traceparent`, and the `tracestate` if there is one.
const KEY: &str = "pgqueue:trace";

/// Removes and returns the context saved in `meta`.
pub(crate) fn take(meta: &mut Value) -> Option<Value> {
    meta.as_object_mut()?.remove(KEY)
}

/// Saves `context` in the valid `meta` of a job about to be enqueued, unless that is not an object or the context would
/// put it past what a job may store. A context already there came with `meta` copied from a stored job, and names the
/// request that enqueued that one, so it is removed either way.
pub(crate) fn save(meta: &mut Value, context: Option<&Value>) {
    take(meta);
    let (Some(context), Some(fields)) = (context, meta.as_object_mut()) else {
        return;
    };
    fields.insert(KEY.to_owned(), context.clone());
    if validate_json_document("job meta", meta).is_err() {
        take(meta);
    }
}

#[cfg(not(feature = "opentelemetry"))]
pub(crate) fn current() -> Option<Value> {
    None
}

#[cfg(not(feature = "opentelemetry"))]
pub(crate) fn link(_span: &tracing::Span, _saved: &Value) {}

#[cfg(feature = "opentelemetry")]
pub(crate) use propagation::{current, link};

#[cfg(feature = "opentelemetry")]
mod propagation {
    use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
    use serde_json::Value;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    /// The length W3C Trace Context asks every participant to carry. A longer state is dropped, as it allows.
    const MAX_TRACESTATE_BYTES: usize = 512;

    /// The current span's context as [`super::save`] stores it, or `None` without a valid one.
    pub(crate) fn current() -> Option<Value> {
        let context = tracing::Span::current().context();
        let span = context.span();
        let span = span.span_context();
        if !span.is_valid() {
            return None;
        }
        let traceparent = format!("00-{:032x}-{:016x}-{:02x}", span.trace_id(), span.span_id(), span.trace_flags());
        let tracestate = span.trace_state().header();
        Some(if tracestate.is_empty() || !is_portable(&tracestate) {
            serde_json::json!({ "traceparent": traceparent })
        } else {
            serde_json::json!({ "traceparent": traceparent, "tracestate": tracestate })
        })
    }

    /// Whether W3C Trace Context allows `tracestate` and asks every participant to carry it. The parser of
    /// `opentelemetry` accepts control characters, and PostgreSQL would refuse a NUL and with it the job.
    fn is_portable(tracestate: &str) -> bool {
        tracestate.len() <= MAX_TRACESTATE_BYTES && tracestate.bytes().all(|byte| (b' '..=b'~').contains(&byte))
    }

    /// Links `span` to a `saved` context. A link and not a parent, because the job can run long after the request that
    /// enqueued it, and more than once. Any SQL writer can have stored the value, so a malformed one is ignored.
    pub(crate) fn link(span: &tracing::Span, saved: &Value) {
        if let Some(context) = parse(saved) {
            span.add_link(context);
        }
    }

    fn parse(saved: &Value) -> Option<SpanContext> {
        let mut fields = saved.get("traceparent")?.as_str()?.split('-');
        let mut hex = |digits: usize| {
            let field = fields.next()?;
            let valid = field.len() == digits && field.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
            valid.then_some(field)
        };
        let (version, trace_id, span_id, flags) = (hex(2)?, hex(32)?, hex(16)?, hex(2)?);
        if version != "00" || fields.next().is_some() {
            return None;
        }
        // A `tracestate` that cannot be read does not invalidate the `traceparent`.
        let state = saved.get("tracestate").and_then(Value::as_str).filter(|state| is_portable(state));
        let state = state.and_then(|state| state.parse::<TraceState>().ok());
        let context = SpanContext::new(
            TraceId::from_hex(trace_id).ok()?,
            SpanId::from_hex(span_id).ok()?,
            TraceFlags::new(u8::from_str_radix(flags, 16).ok()?),
            true,
            state.unwrap_or_default(),
        );
        context.is_valid().then_some(context)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        const TRACEPARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

        #[test]
        fn test_parse_reads_a_saved_context() {
            let context =
                parse(&serde_json::json!({ "traceparent": TRACEPARENT, "tracestate": "vendor=a,other=b" })).unwrap();
            assert_eq!(context.trace_id().to_string(), "0af7651916cd43dd8448eb211c80319c");
            assert_eq!(context.span_id().to_string(), "b7ad6b7169203331");
            assert!(context.is_sampled() && context.is_remote());
            assert_eq!(context.trace_state().header(), "vendor=a,other=b");
        }

        #[test]
        fn test_parse_keeps_the_traceparent_of_an_unreadable_tracestate() {
            for tracestate in [
                serde_json::json!("no pairs"),
                serde_json::json!("vendor=a\nb"),
                serde_json::json!(format!("vendor={}", "a".repeat(MAX_TRACESTATE_BYTES))),
                serde_json::json!(7),
                Value::Null,
            ] {
                let context = parse(&serde_json::json!({ "traceparent": TRACEPARENT, "tracestate": tracestate }));
                assert_eq!(context.expect("the traceparent is valid").trace_state().header(), "");
            }
        }

        #[test]
        fn test_parse_refuses_malformed_contexts() {
            for traceparent in [
                "",
                "00",
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331",
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-more",
                "01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
                "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01",
                "00-+af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
                "00-0af7651916cd43dd8448eb211c80319-b7ad6b7169203331-01",
                "00-00000000000000000000000000000000-b7ad6b7169203331-01",
                "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-0g",
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b716920333é-01",
            ] {
                assert!(parse(&serde_json::json!({ "traceparent": traceparent })).is_none(), "{traceparent:?}");
            }
            for saved in [
                Value::Null,
                serde_json::json!(TRACEPARENT),
                serde_json::json!({ "traceparent": 1 }),
            ] {
                assert!(parse(&saved).is_none(), "{saved}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::MAX_JSON_DOCUMENT_BYTES;

    #[test]
    fn test_save_leaves_meta_without_room_or_fields_as_it_was() {
        let context = serde_json::json!({ "traceparent": "new" });
        let full = "x".repeat(MAX_JSON_DOCUMENT_BYTES - 40);
        for original in [
            Value::Null,
            serde_json::json!([1, 2]),
            serde_json::json!("text"),
            serde_json::json!({ "full": full }),
        ] {
            validate_json_document("job meta", &original).expect("the meta is valid without a context");
            let mut meta = original.clone();
            save(&mut meta, Some(&context));
            assert!(meta == original, "the meta changed");
        }
    }

    #[test]
    fn test_save_drops_a_copied_context_and_take_removes_a_saved_one() {
        let copied = serde_json::json!({ "tenant": 7, KEY: { "traceparent": "copied" } });
        let mut meta = copied.clone();
        save(&mut meta, None);
        assert_eq!(meta, serde_json::json!({ "tenant": 7 }));
        meta = copied;
        save(&mut meta, Some(&serde_json::json!({ "traceparent": "new" })));
        assert_eq!(take(&mut meta), Some(serde_json::json!({ "traceparent": "new" })));
        assert_eq!(meta, serde_json::json!({ "tenant": 7 }));
        assert_eq!(take(&mut meta), None);
    }
}
