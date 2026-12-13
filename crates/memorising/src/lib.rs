//! Windlet.Memorising: the reasoning, dropped approaches, review findings and lessons behind each
//! issue's change, recorded by agents as immutable memories in a workspace (Windlet.Ui#277). It only
//! records: no clock, no model call, no search. The Synchroniser projects the memories, and the
//! edge's `recall-memories` reads them back.

use std::sync::Arc;

use evento_kurrent::DomainRepository;
use windlet_component::{Defaults, Worker};

pub mod commands;
pub mod domain;

pub const DEFAULTS: Defaults = Defaults {
    queue_name: "sbq-windlet-memorising",
    event_category: "WindletMemorising",
    cloud_request_source: "memorising",
};

/// The Worker with every command this component takes.
pub fn worker<R: DomainRepository + 'static>(source: &str, repository: Arc<R>) -> Worker<R> {
    Worker::new(source, repository)
        .on::<commands::Remember>()
        .on::<commands::Forget>()
}
