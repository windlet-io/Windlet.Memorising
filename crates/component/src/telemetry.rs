//! Logs and traces. The console stays one readable line for people (`kubectl logs`, the testbed);
//! where `OTEL_EXPORTER_OTLP_ENDPOINT` is set (the IaC sets it, with `OTEL_SERVICE_NAME` and
//! `service.namespace` in `OTEL_RESOURCE_ATTRIBUTES`), the same lines leave over OTLP for the log
//! store, and each command is a trace span. Unset, nothing ships, so an image can ship ahead of its
//! configuration and the testbed needs nothing.
//!
//! A command's span is its log scope: every line written while it is handled, the error lines
//! included, carries `windlet.correlationId` and `windlet.commandType`, on the console and in the
//! log store.

use std::collections::HashMap;
use std::fmt;

use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
use opentelemetry_appender_tracing::layer::{OpenTelemetryTracingBridge, TracingSpanAttributes};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::Span;
use tracing::field::{Field, Visit};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::FormatFields;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

pub const CORRELATION_ID_FIELD: &str = "windlet.correlationId";
pub const COMMAND_TYPE_FIELD: &str = "windlet.commandType";
pub const CLOUD_EVENT_ID_FIELD: &str = "windlet.cloudEventId";

/// The dependencies' own lines are kept to their errors: what is written is the component's.
const FILTER: &str = "info,lapin=error,amq_protocol=error,kurrentdb=error,h2=error,hyper=error,hyper_util=error,tonic=error,tower=error,reqwest=error,opentelemetry=error,opentelemetry_sdk=error,opentelemetry_otlp=error";

/// The exporters, flushed when dropped.
pub struct Telemetry {
    logs: Option<SdkLoggerProvider>,
    traces: Option<SdkTracerProvider>,
}

impl Telemetry {
    /// Installs the console and, where configured, the OTLP exporters. `service` names the
    /// component where `OTEL_SERVICE_NAME` does not.
    pub fn init(service: &str) -> Self {
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(FILTER));
        let console = tracing_subscriber::fmt::layer()
            .with_target(false)
            .with_ansi(false)
            .fmt_fields(PeopleFields);
        let telemetry = if shipping() {
            Self::exporters(service)
        } else {
            Self {
                logs: None,
                traces: None,
            }
        };
        let logs = telemetry.logs.as_ref().map(|provider| {
            OpenTelemetryTracingBridge::builder(provider)
                .with_tracing_span_attributes(TracingSpanAttributes::allowlist([
                    CORRELATION_ID_FIELD,
                    COMMAND_TYPE_FIELD,
                    CLOUD_EVENT_ID_FIELD,
                ]))
                .build()
        });
        let traces = telemetry
            .traces
            .as_ref()
            .map(|provider| tracing_opentelemetry::layer().with_tracer(provider.tracer("windlet.commands")));
        let _ = tracing_subscriber::registry()
            .with(filter)
            .with(console)
            .with(logs)
            .with(traces)
            .try_init();
        telemetry
    }

    fn exporters(service: &str) -> Self {
        let mut resource = Resource::builder();
        if std::env::var("OTEL_SERVICE_NAME").map_or(true, |name| name.trim().is_empty()) {
            resource = resource.with_service_name(service.to_owned());
        }
        let resource = resource.build();
        let logs = opentelemetry_otlp::LogExporter::builder()
            .with_http()
            .build()
            .map_err(|e| eprintln!("logs will not ship: {e}"))
            .ok()
            .map(|exporter| {
                SdkLoggerProvider::builder()
                    .with_resource(resource.clone())
                    .with_batch_exporter(exporter)
                    .build()
            });
        let traces = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .build()
            .map_err(|e| eprintln!("traces will not ship: {e}"))
            .ok()
            .map(|exporter| {
                SdkTracerProvider::builder()
                    .with_resource(resource)
                    .with_batch_exporter(exporter)
                    .build()
            });
        Self { logs, traces }
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Some(logs) = &self.logs {
            let _ = logs.shutdown();
        }
        if let Some(traces) = &self.traces {
            let _ = traces.shutdown();
        }
    }
}

fn shipping() -> bool {
    std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok_and(|endpoint| !endpoint.trim().is_empty())
}

/// The span a command is handled in: its log scope and its trace, a child of the trace the
/// message names in `traceparent`, if any. Its correlation id is recorded once it is known, by
/// [`record_correlation_id`].
pub fn command_span(command_type: &str, cloud_event_id: &str, traceparent: Option<&str>) -> Span {
    let span = tracing::info_span!(
        "command",
        "windlet.correlationId" = tracing::field::Empty,
        "windlet.commandType" = %command_type,
        "windlet.cloudEventId" = %cloud_event_id,
        "otel.name" = %format!("command.process {command_type}"),
        "otel.kind" = "consumer",
    );
    if let Some(traceparent) = traceparent {
        let carrier = HashMap::from([("traceparent".to_owned(), traceparent.to_owned())]);
        let parent = TraceContextPropagator::new().extract(&carrier);
        if parent.span().span_context().is_valid() {
            let _ = span.set_parent(parent);
        }
    }
    span
}

/// Names the command's correlation id on its span, once: every line written for it after this
/// carries it.
pub fn record_correlation_id(correlation_id: &str) {
    Span::current().record(CORRELATION_ID_FIELD, crate::cloud_event::loggable(correlation_id));
}

/// The current span's W3C `traceparent`, when traces are on: stamped on a command's events, so an
/// event leads back to the trace that wrote it.
pub fn current_traceparent() -> Option<String> {
    let context = Span::current().context();
    let span = context.span();
    let span = span.span_context();
    span.is_valid().then(|| {
        format!(
            "00-{}-{}-{:02x}",
            span.trace_id(),
            span.span_id(),
            span.trace_flags().to_u8()
        )
    })
}

/// The console's fields, for people: what the trace exporter reads (`otel.*`) is left out, and a
/// line's message is written as it is.
struct PeopleFields;

impl<'w> FormatFields<'w> for PeopleFields {
    fn format_fields<R: RecordFields>(&self, mut writer: Writer<'w>, fields: R) -> fmt::Result {
        let mut visitor = PeopleVisitor {
            writer: &mut writer,
            first: true,
            result: Ok(()),
        };
        fields.record(&mut visitor);
        visitor.result
    }
}

struct PeopleVisitor<'a, 'w> {
    writer: &'a mut Writer<'w>,
    first: bool,
    result: fmt::Result,
}

impl Visit for PeopleVisitor<'_, '_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_debug(field, &format_args!("{value}"));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if self.result.is_err() || field.name().starts_with("otel.") {
            return;
        }
        let separator = if self.first { "" } else { " " };
        self.first = false;
        self.result = if field.name() == "message" {
            write!(self.writer, "{separator}{value:?}")
        } else {
            write!(self.writer, "{separator}{}={value:?}", field.name())
        };
    }
}
