use std::collections::HashMap;

use jsonschema::Validator;
use serde_json::Value;

/// The commands a component takes, one JSON Schema (2020-12) each, in the shape of Windlet.Api's
/// catalogue (`x-source`, `x-scope`). The edge validates against the same files before a command
/// is queued; the Worker validates again, so a payload that reaches a stream is one the schema
/// allowed, whatever queued it.
#[derive(Default)]
pub struct SchemaCatalogue {
    validators: HashMap<String, Validator>,
}

impl SchemaCatalogue {
    /// Adds a command's schema. A schema that does not compile is the component's own fault,
    /// found when the Worker is built, never by a message.
    pub fn add(&mut self, id: &str, schema: &str) -> Result<(), String> {
        let schema: Value = serde_json::from_str(schema).map_err(|e| format!("schema {id} is not JSON: {e}"))?;
        let validator = jsonschema::options()
            .should_validate_formats(true)
            .build(&schema)
            .map_err(|e| format!("schema {id} does not compile: {e}"))?;
        self.validators.insert(id.to_owned(), validator);
        Ok(())
    }

    /// `None` when the payload is what the schema allows; otherwise every refusal, one a line,
    /// naming the field and never its value: a refusal is logged, and a value may be content.
    pub fn validate(&self, id: &str, payload: &Value) -> Option<String> {
        let validator = self.validators.get(id)?;
        let refusals: Vec<String> = validator
            .iter_errors(payload)
            .map(|e| {
                let at = e.instance_path().to_string();
                let why = e.masked();
                if at.is_empty() {
                    why.to_string()
                } else {
                    format!("{at}: {why}")
                }
            })
            .collect();
        (!refusals.is_empty()).then(|| refusals.join("\n"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SCHEMA: &str = r#"{
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "required": ["Name"],
        "properties": {"Name": {"type": "string", "maxLength": 3}, "At": {"type": "string", "format": "date-time"}},
        "additionalProperties": false
    }"#;

    #[test]
    fn refusals_name_the_field() {
        let mut catalogue = SchemaCatalogue::default();
        catalogue.add("thing/1.0", SCHEMA).unwrap();
        assert_eq!(catalogue.validate("thing/1.0", &json!({"Name": "abc"})), None);
        let refusal = catalogue.validate("thing/1.0", &json!({"Name": "abcd"})).unwrap();
        assert!(refusal.starts_with("/Name"), "{refusal}");
        assert!(!refusal.contains("abcd"), "a value may be content: {refusal}");
        assert!(
            catalogue
                .validate("thing/1.0", &json!({"Name": "a", "At": "yesterday"}))
                .unwrap()
                .starts_with("/At"),
            "formats are checked"
        );
        assert!(catalogue.validate("thing/1.0", &json!({})).is_some());
    }

    #[test]
    fn a_schema_that_does_not_compile_is_refused_when_added() {
        let mut catalogue = SchemaCatalogue::default();
        assert!(catalogue.add("bad/1.0", "{").is_err());
        assert!(catalogue.add("bad/1.0", r#"{"type": 3}"#).is_err());
    }
}
