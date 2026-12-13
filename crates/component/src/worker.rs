use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use evento_kurrent::{
    Aggregate, AggregateRoot, CORRELATION_ID_KEY, DomainEvent, DomainRepository, Metadata, RepositoryError,
};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::cloud_event::{CloudEventRequest, correlation_id_of, loggable};
use crate::fault::Fault;
use crate::schemas::SchemaCatalogue;
use crate::sender::Sender;
use crate::telemetry::record_correlation_id;

const CONTENT_TYPES: [&str; 2] = ["application/json", "application/cloudevents+json"];

/// One command a component takes: its schema, how its payload reads, which aggregate decides it
/// and how. Registering it on the [`Worker`] is all it takes for the Worker to validate, map,
/// load, decide, save and log it.
pub trait Command: DeserializeOwned + Send + Sync + 'static {
    /// `name/version`, as the CloudEvent's `DataSchema` names it, e.g. `remember/1.0`.
    const SCHEMA: &'static str;
    /// The command's JSON Schema, the same file the edge serves and validates with.
    const SCHEMA_JSON: &'static str;

    type Aggregate: Aggregate;

    /// The tenant the command was sent on, as the edge stamped it.
    fn tenant_id(&self) -> &str;

    /// The id of the aggregate that decides it: its stream's key and the events' `$correlationId`.
    fn aggregate_id(&self) -> String;

    /// Whether the command may start the aggregate's stream. One that may not, on a stream that is
    /// not there, is acknowledged with nothing written.
    fn starts_stream(&self) -> bool {
        true
    }

    /// Decides the command on the aggregate: raises what happened, raises nothing for a no-op,
    /// or refuses a command it can never take (dead-lettered, as a schema refuses).
    fn handle(&self, root: &mut AggregateRoot<Self::Aggregate>, metadata: &Metadata) -> Result<(), Refused>;
}

/// A command its aggregate can never take, which no client waits to hear of: dead-lettered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused(pub String);

/// What handling a command wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handled {
    pub aggregate_id: Option<String>,
    pub events: Vec<&'static str>,
}

type HandlerFuture = Pin<Box<dyn Future<Output = Result<Handled, Fault>> + Send>>;
type Handler<R> = Box<dyn Fn(Arc<R>, Value, Metadata, bool) -> HandlerFuture + Send + Sync>;

/// Turns a CloudEvent into a decided, saved command: the one routine every command runs through.
pub struct Worker<R> {
    source: String,
    repository: Arc<R>,
    schemas: SchemaCatalogue,
    handlers: HashMap<&'static str, Handler<R>>,
}

impl<R: DomainRepository + 'static> Worker<R> {
    /// A Worker for commands whose CloudEvent `Source` is `source` (the edge's `x-source`).
    pub fn new(source: impl Into<String>, repository: Arc<R>) -> Self {
        Self {
            source: source.into(),
            repository,
            schemas: SchemaCatalogue::default(),
            handlers: HashMap::new(),
        }
    }

    /// Registers a command. A schema that does not compile, or one registered twice, stops the
    /// component before it takes a message.
    pub fn on<C: Command>(mut self) -> Self {
        if let Err(e) = self.schemas.add(C::SCHEMA, C::SCHEMA_JSON) {
            panic!("{e}");
        }
        let handler: Handler<R> = Box::new(|repository, payload, metadata, correlated| {
            Box::pin(run::<C, R>(repository, payload, metadata, correlated))
        });
        assert!(
            self.handlers.insert(C::SCHEMA, handler).is_none(),
            "{} is registered twice",
            C::SCHEMA
        );
        self
    }

    /// The schemas this Worker takes.
    pub fn schemas(&self) -> Vec<&'static str> {
        let mut schemas: Vec<_> = self.handlers.keys().copied().collect();
        schemas.sort_unstable();
        schemas
    }

    /// Validates, maps, loads, decides and saves one command. A dead-letter reason names what
    /// the sender sent only where it is an id or a name the edge would write (`loggable`): it is
    /// logged, and the rest may be content.
    pub async fn process(&self, request: &CloudEventRequest) -> Result<Handled, Fault> {
        let refused = |why: String| Fault::Message(why);
        let request_id = loggable(request.id());
        let Some(schema) = request.data_schema.as_deref() else {
            return Err(refused(format!(
                "CloudRequest '{request_id}' has no DataSchema: send '<command>/<version>'"
            )));
        };
        if request.source.as_deref() != Some(self.source.as_str()) {
            return Err(refused(format!(
                "CloudRequest '{request_id}' has Source '{}': send '{}'",
                loggable(request.source.as_deref().unwrap_or_default()),
                self.source
            )));
        }
        let Some(handler) = self.handlers.get(schema) else {
            return Err(refused(format!(
                "I can't find a mapper for schema:'{}' source:'{}'",
                loggable(schema),
                self.source
            )));
        };
        let content_type = request.data_content_type.as_deref().unwrap_or_default();
        if !CONTENT_TYPES.contains(&content_type) {
            return Err(refused(format!(
                "'{schema}' cannot read DataContentType '{}': send application/json",
                loggable(content_type)
            )));
        }
        let mut payload = request.payload().map_err(|_| {
            refused(format!(
                "CloudRequest '{request_id}' has no Data that reads as a JSON object"
            ))
        })?;
        // The id a client named for its command, as the C# scope reads it; else the stream's, once known.
        let named = correlation_id_of(Some(&payload));
        let correlated = named != "unknown";
        if correlated {
            record_correlation_id(&named);
        }
        let sender = Sender::lift(&mut payload).map_err(|why| {
            refused(format!(
                "'{schema}' refused the sender of CloudRequest '{request_id}': {why}"
            ))
        })?;
        if let Some(refusal) = self.schemas.validate(schema, &payload) {
            return Err(refused(format!(
                "'{schema}' refused the payload of CloudRequest '{request_id}': {refusal}"
            )));
        }

        let mut metadata = Metadata::new();
        metadata.insert("source".into(), self.source.clone());
        metadata.insert("$applies".into(), request.time.clone().unwrap_or_default());
        metadata.insert("cloudrequest-id".into(), request.id().to_owned());
        metadata.insert("schema".into(), schema.to_owned());
        metadata.insert("content-type".into(), content_type.to_owned());
        metadata.insert("command-type".into(), request.command_type().to_owned());
        if let Some(sender) = sender {
            sender.record(&mut metadata);
        }
        handler(self.repository.clone(), payload, metadata, correlated).await
    }
}

async fn run<C: Command, R: DomainRepository>(
    repository: Arc<R>,
    payload: Value,
    mut metadata: Metadata,
    correlated: bool,
) -> Result<Handled, Fault> {
    // What the schema let through reads; serde's own message would repeat a value.
    let command: C = serde_json::from_value(payload)
        .map_err(|_| Fault::Message(format!("'{}' could not read a payload its schema allowed", C::SCHEMA)))?;
    let id = command.aggregate_id();
    if !correlated {
        record_correlation_id(&id);
    }
    // The envelope as the C# mappers stamp it, the stream's key first.
    let mut stamped = Metadata::new();
    stamped.insert(CORRELATION_ID_KEY.into(), id.clone());
    stamped.extend(metadata.drain(..));
    stamped.insert("tenant-id".into(), command.tenant_id().to_owned());
    if let Some(traceparent) = crate::telemetry::current_traceparent() {
        stamped.insert("traceparent".into(), traceparent);
    }

    // A deleted stream reads as one that is not there, as the C# components' store reads it; only
    // a write to it is refused.
    let found = match repository.find_by_id::<C::Aggregate>(&id).await {
        Err(RepositoryError::StreamDeleted(_)) => None,
        found => found?,
    };
    let mut root = match found {
        Some(root) => root,
        None if command.starts_stream() => AggregateRoot::new(),
        None => {
            tracing::info!("{} for an aggregate that is not there: nothing to do", C::SCHEMA);
            return Ok(Handled {
                aggregate_id: None,
                events: Vec::new(),
            });
        }
    };
    command
        .handle(&mut root, &stamped)
        .map_err(|Refused(why)| Fault::Message(format!("'{}' refused: {why}", C::SCHEMA)))?;
    let saved = repository.save(&mut root).await?;
    let events: Vec<&'static str> = saved.iter().map(|e| e.event.event_type()).collect();
    if events.is_empty() {
        tracing::info!("Handled '{}' with no events to save", C::SCHEMA);
    }
    for event in &events {
        tracing::info!("Handled '{}' AggregateId:'{id}' resulted in '{event}'", C::SCHEMA);
    }
    Ok(Handled {
        aggregate_id: Some(id),
        events,
    })
}
