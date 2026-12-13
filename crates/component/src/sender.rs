//! Who sent a command (Windlet.Ui#48, #184). The edge writes it on every command's payload from the
//! credential, and no schema declares it: `SenderId`, `SenderKind` (person, agent, node, admin,
//! system), and for an agent the key it was sent with, `SenderKey` and `SenderKeyLabel`. The
//! Worker lifts it off the payload before the schema reads it, into the command's metadata, which
//! every event of that command carries: the one record of who did it, never an event's field.

use evento_kurrent::Metadata;
use serde_json::{Map, Value};
use unicode_segmentation::UnicodeSegmentation;

pub const ID_FIELD: &str = "SenderId";
pub const KIND_FIELD: &str = "SenderKind";
pub const KEY_FIELD: &str = "SenderKey";
pub const KEY_LABEL_FIELD: &str = "SenderKeyLabel";
pub const ID_KEY: &str = "sender-id";
pub const KIND_KEY: &str = "sender-kind";
pub const KEY_KEY: &str = "sender-key";
pub const KEY_LABEL_KEY: &str = "sender-key-label";
pub const MAX_LENGTH: usize = 256;
pub const KINDS: [&str; 5] = ["person", "agent", "node", "admin", "system"];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Sender {
    pub id: String,
    pub kind: String,
    pub key: Option<(String, String)>,
}

impl Sender {
    /// Takes the sender off `payload`. A command that names none (one a testbed or a component
    /// put on the queue) has none; one that names a sender the edge never writes is refused by
    /// the field's name, as a schema refuses.
    pub fn lift(payload: &mut Value) -> Result<Option<Sender>, String> {
        let Some(data) = payload.as_object_mut() else {
            return Ok(None);
        };
        let fields = [ID_FIELD, KIND_FIELD, KEY_FIELD, KEY_LABEL_FIELD];
        if !fields.iter().any(|f| data.contains_key(*f)) {
            return Ok(None);
        }
        let id = text(data, ID_FIELD);
        let kind = text(data, KIND_FIELD);
        let named_key = data.contains_key(KEY_FIELD) || data.contains_key(KEY_LABEL_FIELD);
        let key = text(data, KEY_FIELD);
        let label = text(data, KEY_LABEL_FIELD);
        for field in fields {
            data.remove(field);
        }

        let id = id.filter(|id| !id.trim().is_empty() && id.graphemes(true).count() <= MAX_LENGTH);
        let Some(id) = id else {
            return Err(format!(
                "{ID_FIELD} must be the sender's id as the edge read it, text of 1 to {MAX_LENGTH} characters"
            ));
        };
        let Some(kind) = kind.filter(|k| KINDS.contains(&k.as_str())) else {
            return Err(format!("{KIND_FIELD} must be one of {}", KINDS.join(", ")));
        };
        let key = if named_key {
            if kind != "agent" {
                return Err(format!(
                    "{KEY_FIELD} is named only on an agent's command, as the edge writes it for the key that sent it"
                ));
            }
            let Some(key) = key.filter(|k| !k.trim().is_empty() && k.graphemes(true).count() <= MAX_LENGTH) else {
                return Err(format!(
                    "{KEY_FIELD} must be the key's id as the edge read it, text of 1 to {MAX_LENGTH} characters"
                ));
            };
            let Some(label) = label.filter(|l| l.graphemes(true).count() <= MAX_LENGTH) else {
                return Err(format!(
                    "{KEY_LABEL_FIELD} must be the key's label as the edge read it, text of at most {MAX_LENGTH} characters"
                ));
            };
            Some((key, label))
        } else {
            None
        };
        Ok(Some(Sender { id, kind, key }))
    }

    pub fn record(&self, metadata: &mut Metadata) {
        metadata.insert(ID_KEY.to_owned(), self.id.clone());
        metadata.insert(KIND_KEY.to_owned(), self.kind.clone());
        if let Some((key, label)) = &self.key {
            metadata.insert(KEY_KEY.to_owned(), key.clone());
            metadata.insert(KEY_LABEL_KEY.to_owned(), label.clone());
        }
    }
}

fn text(data: &Map<String, Value>, name: &str) -> Option<String> {
    data.get(name).and_then(Value::as_str).map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_command_with_no_sender_has_none_and_keeps_its_payload() {
        let mut payload = json!({"A": 1});
        assert_eq!(Sender::lift(&mut payload).unwrap(), None);
        assert_eq!(payload, json!({"A": 1}));
    }

    #[test]
    fn an_agent_s_sender_and_key_are_lifted_into_the_metadata() {
        let mut payload =
            json!({"A": 1, "SenderId": "u-1", "SenderKind": "agent", "SenderKey": "k-1", "SenderKeyLabel": "ci"});
        let sender = Sender::lift(&mut payload).unwrap().unwrap();
        assert_eq!(payload, json!({"A": 1}), "no schema declares the sender");
        let mut metadata = Metadata::new();
        sender.record(&mut metadata);
        assert_eq!(metadata["sender-id"], "u-1");
        assert_eq!(metadata["sender-kind"], "agent");
        assert_eq!(metadata["sender-key"], "k-1");
        assert_eq!(metadata["sender-key-label"], "ci");
    }

    #[test]
    fn a_key_label_is_counted_in_text_elements_as_the_edge_counts_it() {
        let label = "\u{1f468}\u{200d}\u{1f469}\u{200d}\u{1f467}".repeat(60);
        let mut payload = json!({"SenderId": "u", "SenderKind": "agent", "SenderKey": "k", "SenderKeyLabel": label});
        assert!(
            Sender::lift(&mut payload).is_ok(),
            "60 text elements, though 300 code points"
        );
    }

    #[test]
    fn a_sender_the_edge_never_writes_is_refused_by_the_field_s_name() {
        for (payload, field) in [
            (json!({"SenderKind": "person"}), "SenderId"),
            (json!({"SenderId": " ", "SenderKind": "person"}), "SenderId"),
            (json!({"SenderId": "x".repeat(257), "SenderKind": "person"}), "SenderId"),
            (json!({"SenderId": "u", "SenderKind": "robot"}), "SenderKind"),
            (
                json!({"SenderId": "u", "SenderKind": "person", "SenderKey": "k", "SenderKeyLabel": "l"}),
                "SenderKey",
            ),
            (
                json!({"SenderId": "u", "SenderKind": "agent", "SenderKeyLabel": "l"}),
                "SenderKey",
            ),
            (
                json!({"SenderId": "u", "SenderKind": "agent", "SenderKey": "k"}),
                "SenderKeyLabel",
            ),
        ] {
            let mut payload = payload;
            let refusal = Sender::lift(&mut payload).unwrap_err();
            assert!(refusal.starts_with(field), "{refusal}");
        }
    }
}
