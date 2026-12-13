//! The memories of one issue in one workspace: one stream, keyed by both, so a memory and the one
//! it supersedes are always decided together, and no workspace ever reads another's.

use std::collections::{HashMap, HashSet};

use evento_kurrent::{Aggregate, CORRELATION_ID_KEY, Metadata};
use sha2::{Digest, Sha256};

use super::events::{MemorisingEvent, MemoryForgottenV1, MemoryRefusedV1, MemoryRememberedV1};
use super::text;

/// At most this many text elements in a memory's content.
pub const MAX_CONTENT: usize = 4_000;
/// At most this many text elements in the reason a memory is forgotten.
pub const MAX_REASON: usize = 280;

/// A refusal is told back once per attempt, and at most this many between two accepted commands:
/// an agent stuck in a loop appends a bounded number of events, then silence until something it
/// sends is taken.
pub const MAX_REFUSALS_TOLD: usize = 10;
const FIELD_SEPARATOR: char = '\u{1f}';

#[derive(Debug, Default)]
pub struct Memorising {
    key: Option<String>,
    memories: HashMap<String, Memory>,
    refused_attempts: HashSet<String>,
    refusals_since_accepted: usize,
}

#[derive(Debug)]
struct Memory {
    fingerprint: String,
    supersedes: Option<String>,
    superseded_by: Option<String>,
    forgotten: bool,
}

/// What a `remember` says, as it was sent, without the issue the stream is keyed by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Memo {
    pub memory_id: String,
    pub project: String,
    pub change: Vec<String>,
    pub kind: String,
    pub content: String,
    pub tags: Vec<String>,
    pub supersedes: Option<String>,
}

impl Memo {
    fn fingerprint(&self) -> String {
        [
            self.project.as_str(),
            &self.change.join(","),
            &self.kind,
            &self.content,
            &self.tags.join(","),
            self.supersedes.as_deref().unwrap_or_default(),
        ]
        .join(&FIELD_SEPARATOR.to_string())
    }
}

impl Aggregate for Memorising {
    const TYPE_NAME: &'static str = "Memorising";
    const CLR_NAME: &'static str = "Domain.Aggregates.Memorising";
    type Event = MemorisingEvent;

    fn aggregate_id(&self) -> Option<String> {
        self.key.clone()
    }

    fn apply(&mut self, event: &MemorisingEvent, metadata: &Metadata) {
        if let Some(key) = metadata.get(CORRELATION_ID_KEY) {
            self.key = Some(key.clone());
        }
        match event {
            MemorisingEvent::Remembered(e) => {
                self.accepted();
                let memo = Memo {
                    memory_id: e.memory_id.clone(),
                    project: e.project.clone(),
                    change: e.change.clone(),
                    kind: e.kind.clone(),
                    content: e.content.clone(),
                    tags: e.tags.clone(),
                    supersedes: e.supersedes.clone(),
                };
                self.memories.insert(
                    e.memory_id.clone(),
                    Memory {
                        fingerprint: memo.fingerprint(),
                        supersedes: e.supersedes.clone(),
                        superseded_by: None,
                        forgotten: false,
                    },
                );
                if let Some(older) = e.supersedes.as_ref().and_then(|id| self.memories.get_mut(id)) {
                    older.superseded_by = Some(e.memory_id.clone());
                }
            }
            MemorisingEvent::Forgotten(e) => {
                self.accepted();
                if let Some(memory) = self.memories.get_mut(&e.memory_id) {
                    memory.forgotten = true;
                    memory.supersedes = None;
                    memory.superseded_by = None;
                }
                if let Some(older) = e.supersedes.as_ref().and_then(|id| self.memories.get_mut(id)) {
                    older.superseded_by.clone_from(&e.superseded_by);
                }
                if let Some(newer) = e.superseded_by.as_ref().and_then(|id| self.memories.get_mut(id)) {
                    newer.supersedes.clone_from(&e.supersedes);
                }
            }
            MemorisingEvent::Refused(e) => {
                self.refused_attempts.insert(e.attempt.clone());
                self.refusals_since_accepted += 1;
            }
        }
    }
}

impl Memorising {
    /// Records a memory on `issue`, its content cleaned as text an agent wrote. Nothing for the
    /// same memory sent again (a redelivery, a retried call); a refusal told back for one that
    /// cannot be taken.
    pub fn remember(&self, issue: &str, mut memo: Memo) -> Option<MemorisingEvent> {
        memo.content = text::content(&memo.content);
        let fingerprint = memo.fingerprint();
        let attempt = format!(
            "remember{FIELD_SEPARATOR}{}{FIELD_SEPARATOR}{fingerprint}",
            memo.memory_id
        );
        let refuse =
            |field: &str, reason: String| self.refuse(&memo.memory_id, issue, "remember", field, reason, &attempt);
        let length = text::characters(&memo.content);
        if memo.content.is_empty() {
            return refuse(
                "Content",
                "Content is empty once control characters are dropped; write the memory in words.".to_owned(),
            );
        }
        if text::is_date_only(&memo.content) {
            return refuse(
                "Content",
                "Content is only a date; write the memory in words.".to_owned(),
            );
        }
        if length > MAX_CONTENT {
            return refuse(
                "Content",
                format!(
                    "Content is {length} characters; at most {MAX_CONTENT}. Split it into memories that supersede nothing, one a point."
                ),
            );
        }
        if let Some(known) = self.memories.get(&memo.memory_id) {
            if known.fingerprint == fingerprint {
                return None;
            }
            return refuse(
                "MemoryId",
                if known.forgotten {
                    "This MemoryId was forgotten, and a forgotten id is never used again. Remember the memory under a new MemoryId.".to_owned()
                } else {
                    "A memory is immutable: this MemoryId is already remembered with other content. Remember a new MemoryId with Supersedes set to this one.".to_owned()
                },
            );
        }
        if let Some(supersedes) = &memo.supersedes {
            let older = self.memories.get(supersedes).filter(|m| !m.forgotten);
            let refusal = if *supersedes == memo.memory_id {
                Some("A memory cannot supersede itself; name the memory it replaces.".to_owned())
            } else if let Some(older) = older {
                older.superseded_by.as_ref().map(|newer| {
                    format!("Supersedes names a memory already superseded by {newer}; supersede that one instead.")
                })
            } else {
                Some("Supersedes names no live memory of this issue (never remembered here, or forgotten); recall the issue's memories and name one of them.".to_owned())
            };
            if let Some(reason) = refusal {
                return refuse("Supersedes", reason);
            }
        }
        Some(MemorisingEvent::Remembered(MemoryRememberedV1 {
            memory_id: memo.memory_id,
            project: memo.project,
            issue: issue.to_owned(),
            change: memo.change,
            kind: memo.kind,
            content: memo.content,
            tags: memo.tags,
            supersedes: memo.supersedes,
        }))
    }

    /// Retires a memory, its reason cleaned to one line. Nothing for one already forgotten (a
    /// redelivery, or a second reason for what is gone already); a refusal told back for a reason
    /// out of bounds or a memory this issue never had, so a forget that missed is never taken for
    /// one that landed.
    pub fn forget(&self, issue: &str, memory_id: &str, reason: &str) -> Option<MemorisingEvent> {
        let reason = text::line(reason);
        let attempt = format!("forget{FIELD_SEPARATOR}{memory_id}{FIELD_SEPARATOR}{reason}");
        let refuse = |field: &str, why: String| self.refuse(memory_id, issue, "forget", field, why, &attempt);
        let length = text::characters(&reason);
        if reason.is_empty() || length > MAX_REASON {
            return refuse(
                "Reason",
                format!("Reason is {length} characters once control characters are dropped; write 1 to {MAX_REASON}."),
            );
        }
        let Some(memory) = self.memories.get(memory_id) else {
            return refuse(
                "MemoryId",
                "MemoryId names no memory of this issue: recall-memories with this Issue lists them, and a memory is forgotten on the Issue it was remembered on, its URL as it was sent.".to_owned(),
            );
        };
        if memory.forgotten {
            return None;
        }
        Some(MemorisingEvent::Forgotten(MemoryForgottenV1 {
            memory_id: memory_id.to_owned(),
            issue: issue.to_owned(),
            reason,
            supersedes: memory.supersedes.clone(),
            superseded_by: memory.superseded_by.clone(),
        }))
    }

    /// Tells a refusal back once per attempt, at most [`MAX_REFUSALS_TOLD`] between two accepted
    /// commands, the last saying so. The attempt is kept as a hash: refused content never lands on
    /// the stream.
    fn refuse(
        &self,
        subject: &str,
        issue: &str,
        command: &str,
        field: &str,
        mut reason: String,
        attempt: &str,
    ) -> Option<MemorisingEvent> {
        let attempt = hex(&Sha256::digest(attempt.as_bytes()));
        if self.refused_attempts.contains(&attempt) || self.refusals_since_accepted >= MAX_REFUSALS_TOLD {
            return None;
        }
        if self.refusals_since_accepted == MAX_REFUSALS_TOLD - 1 {
            reason.push_str(&format!(
                " This is the last refusal told back ({MAX_REFUSALS_TOLD} since a command was last taken) until one is taken."
            ));
        }
        Some(MemorisingEvent::Refused(MemoryRefusedV1 {
            subject: subject.to_owned(),
            issue: issue.to_owned(),
            command: command.to_owned(),
            field: field.to_owned(),
            reason,
            attempt,
        }))
    }

    /// A command taken opens the count again, and an attempt refused before it is told again if it
    /// is sent again: the state that refused it may have changed.
    fn accepted(&mut self) {
        self.refusals_since_accepted = 0;
        self.refused_attempts.clear();
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
