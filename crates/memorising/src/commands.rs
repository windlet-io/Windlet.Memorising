//! The commands, as the edge sends them on a workspace's route. Their shape is the schema's
//! (`schemas/<name>/1.0/schema.json`, the same files the edge serves); what only the issue's
//! memories can see is the aggregate's.

use evento_kurrent::{AggregateRoot, Metadata};
use serde::Deserialize;
use uuid::Uuid;
use windlet_component::{Command, Refused};

use crate::domain::aggregate::{Memo, Memorising};
use crate::domain::text;

/// At most this many text elements in a memory's content.
pub const MAX_CONTENT: usize = 4_000;
/// At most this many text elements in the reason a memory is forgotten.
pub const MAX_REASON: usize = 280;

/// Windlet's namespace for ids derived from a command (Windlet.Fleet's `Deterministic.Namespaces.Commands`).
const COMMANDS_NAMESPACE: Uuid = Uuid::from_u128(0xb8bfc711_ee0b_4151_a4fd_26a749825f7b);

/// The stream of a workspace's memories of one issue: a name-based UUID (v5) of both, the issue's
/// URL read without regard to case, as its host reads it.
pub fn memories_key(workspace: &str, issue: &str) -> String {
    let name = format!("memorising\n{}\n{}", workspace.to_lowercase(), issue.to_lowercase());
    Uuid::new_v5(&COMMANDS_NAMESPACE, name.as_bytes()).to_string()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Remember {
    pub tenant_id: String,
    pub memory_id: String,
    pub project: String,
    pub issue: String,
    #[serde(default)]
    pub change: Vec<String>,
    pub kind: String,
    pub content: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub supersedes: Option<String>,
}

impl Command for Remember {
    const SCHEMA: &'static str = "remember/1.0";
    const SCHEMA_JSON: &'static str = include_str!("../schemas/remember/1.0/schema.json");
    type Aggregate = Memorising;

    fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    fn aggregate_id(&self) -> String {
        memories_key(&self.tenant_id, &self.issue)
    }

    fn handle(&self, root: &mut AggregateRoot<Memorising>, metadata: &Metadata) -> Result<(), Refused> {
        let memo = Memo {
            memory_id: self.memory_id.clone(),
            project: self.project.clone(),
            change: self.change.clone(),
            kind: self.kind.clone(),
            content: text::content(&self.content),
            tags: self.tags.clone(),
            supersedes: self.supersedes.clone(),
        };
        let length = text::characters(&memo.content);
        let refusal = if memo.content.is_empty() {
            Some("Content is empty once control characters are dropped; write the memory in words.".to_owned())
        } else if text::is_date_only(&memo.content) {
            Some("Content is only a date; write the memory in words.".to_owned())
        } else if length > MAX_CONTENT {
            Some(format!(
                "Content is {length} characters; at most {MAX_CONTENT}. Split it into memories that supersede nothing, one a point."
            ))
        } else {
            None
        };
        let state = root.state();
        let decided = match refusal {
            Some(reason) => state.refuse_remember(&self.issue, &memo, "Content", reason),
            None => state.remember(&self.issue, memo),
        };
        if let Some(event) = decided {
            root.raise(event, metadata.clone());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Forget {
    pub tenant_id: String,
    pub issue: String,
    pub memory_id: String,
    pub reason: String,
}

impl Command for Forget {
    const SCHEMA: &'static str = "forget/1.0";
    const SCHEMA_JSON: &'static str = include_str!("../schemas/forget/1.0/schema.json");
    type Aggregate = Memorising;

    fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    fn aggregate_id(&self) -> String {
        memories_key(&self.tenant_id, &self.issue)
    }

    /// An issue nobody remembered anything on has nothing to forget.
    fn starts_stream(&self) -> bool {
        false
    }

    fn handle(&self, root: &mut AggregateRoot<Memorising>, metadata: &Metadata) -> Result<(), Refused> {
        let reason = text::line(&self.reason);
        let length = text::characters(&reason);
        if reason.is_empty() || length > MAX_REASON {
            return Err(Refused(format!(
                "Reason must be 1 to {MAX_REASON} characters once control characters are dropped"
            )));
        }
        if let Some(event) = root.state().forget(&self.issue, &self.memory_id, reason) {
            root.raise(event, metadata.clone());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_issue_s_memories_are_one_stream_per_workspace() {
        let issue = "https://git.dotquant.io/Amarcode-Studios/Windlet.Ui/issues/277";
        let key = memories_key("w-1", issue);
        assert_eq!(key, memories_key("W-1", &issue.to_lowercase()));
        assert_ne!(key, memories_key("w-2", issue));
        assert_ne!(key, memories_key("w-1", &issue.replace("277", "278")));
        assert_eq!(Uuid::parse_str(&key).unwrap().get_version_num(), 5);
    }
}
