//! What every Windlet processing component written in Rust runs on, the shape of the C# ones
//! (Windlet.Fleet): a [`Command`] per command, registered on a [`Worker`] that validates it
//! against its schema, lifts its sender into the metadata, maps, loads, decides, saves and logs
//! it; a [`host`] that consumes the queue and settles each message by the [`Fault`] it met; and
//! [`telemetry`]: console lines, and where configured OTLP logs and traces.
//!
//! It is kept free of any component's domain, to become a shared crate when a second component
//! needs it.

pub mod cloud_event;
pub mod fault;
pub mod host;
pub mod schemas;
pub mod sender;
pub mod settings;
pub mod store;
pub mod telemetry;
pub mod worker;

pub use cloud_event::CloudEventRequest;
pub use fault::Fault;
pub use settings::{Defaults, Settings};
pub use telemetry::Telemetry;
pub use worker::{Command, Handled, Refused, Worker};
