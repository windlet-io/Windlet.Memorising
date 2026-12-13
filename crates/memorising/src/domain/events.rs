//! What happened to a workspace's memories of one issue. The JSON is PascalCase and each event
//! carries a C# type name, so the Synchroniser reads them as it reads any C# component's events.
//! Who sent the command is in the metadata (`sender-id`, `sender-kind`, `sender-key-label`), never
//! in an event's field.

use evento_kurrent::domain_events;
use serde::{Deserialize, Serialize};

/// A memory was recorded: what was reasoned, dropped, found in review or learnt on one issue's
/// change. Immutable: a correction is a new memory that names this one in `Supersedes`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct MemoryRememberedV1 {
    pub memory_id: String,
    pub project: String,
    pub issue: String,
    pub change: Vec<String>,
    pub kind: String,
    pub content: String,
    pub tags: Vec<String>,
    pub supersedes: Option<String>,
}

/// A memory was retired: recall stops returning it. The supersession chain closes over the gap:
/// `Supersedes` is the memory the forgotten one had retired, `SupersededBy` the one that had
/// retired it. The first now names the second as its successor (none: it is live again), and the
/// second now supersedes the first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct MemoryForgottenV1 {
    pub memory_id: String,
    pub issue: String,
    pub reason: String,
    pub supersedes: Option<String>,
    pub superseded_by: Option<String>,
}

/// A command the issue's memories could not take, told back to whoever sent it: recall returns it,
/// because only this aggregate could see what was wrong (the schema refuses every shape first).
/// `Subject` is the memory the command named, `Command` which one it was, `Field` what was wrong and
/// `Reason` what to do instead. `Attempt` fingerprints the refused command, never its content: the
/// same attempt is told once. At most ten are told between two accepted commands, the tenth saying
/// it is the last.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct MemoryRefusedV1 {
    pub subject: String,
    pub issue: String,
    pub command: String,
    pub field: String,
    pub reason: String,
    pub attempt: String,
}

domain_events! {
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum MemorisingEvent {
        clr_type_name = "Domain.Events.{}, Domain";
        Remembered(MemoryRememberedV1),
        Forgotten(MemoryForgottenV1),
        Refused(MemoryRefusedV1),
    }
}
