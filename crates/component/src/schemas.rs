use std::collections::HashMap;

use jsonschema::error::ValidationErrorKind;
use jsonschema::paths::Location;
use jsonschema::{Keyword, ValidationError, Validator};
use serde_json::{Map, Value};
use unicode_segmentation::UnicodeSegmentation;

/// The commands a component takes, one JSON Schema (2020-12) each, in the shape of Windlet.Api's
/// catalogue (`x-source`, `x-scope`). The edge validates against the same files before a command
/// is queued; the Worker validates again, so a payload that reaches a stream is one the schema
/// allowed, whatever queued it. A string's length is counted in text elements, as the edge counts
/// it, so the Worker never refuses what the edge took.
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
            .with_keyword("minLength", min_length)
            .with_keyword("maxLength", max_length)
            .build(&schema)
            .map_err(|e| format!("schema {id} does not compile: {e}"))?;
        self.validators.insert(id.to_owned(), validator);
        Ok(())
    }

    /// `None` when the payload is what the schema allows; otherwise every refusal, one a line,
    /// naming the field and never its value, nor a property the schema does not name: a refusal
    /// is logged, and what the sender wrote may be content.
    pub fn validate(&self, id: &str, payload: &Value) -> Option<String> {
        let validator = self.validators.get(id)?;
        let refusals: Vec<String> = validator
            .iter_errors(payload)
            .map(|e| {
                let at = e.instance_path().to_string();
                let why = match e.kind() {
                    ValidationErrorKind::AdditionalProperties { .. } => {
                        "has a property the schema does not name".to_owned()
                    }
                    _ => e.masked().to_string(),
                };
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

/// `minLength` or `maxLength`, in text elements.
struct TextLength {
    limit: usize,
    at_most: bool,
}

impl<'i> Keyword<'i> for TextLength {
    fn validate(&self, instance: &'i Value) -> Result<(), ValidationError<'i>> {
        if self.is_valid(instance) {
            return Ok(());
        }
        let bound = if self.at_most { "more" } else { "fewer" };
        Err(ValidationError::custom(format!(
            "has {bound} than {} characters",
            self.limit
        )))
    }

    fn is_valid(&self, instance: &'i Value) -> bool {
        let Some(text) = instance.as_str() else { return true };
        let length = text.graphemes(true).count();
        if self.at_most {
            length <= self.limit
        } else {
            length >= self.limit
        }
    }
}

fn limit(value: &Value) -> Result<usize, ValidationError<'static>> {
    value
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| ValidationError::custom("a length bound is a non-negative integer"))
}

fn min_length<'a>(
    _: &'a Map<String, Value>,
    value: &'a Value,
    _: Location,
) -> Result<Box<dyn for<'i> Keyword<'i>>, ValidationError<'a>> {
    Ok(Box::new(TextLength {
        limit: limit(value)?,
        at_most: false,
    }))
}

fn max_length<'a>(
    _: &'a Map<String, Value>,
    value: &'a Value,
    _: Location,
) -> Result<Box<dyn for<'i> Keyword<'i>>, ValidationError<'a>> {
    Ok(Box::new(TextLength {
        limit: limit(value)?,
        at_most: true,
    }))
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
    fn a_length_is_counted_in_text_elements_as_the_edge_counts_it() {
        let mut catalogue = SchemaCatalogue::default();
        catalogue.add("thing/1.0", SCHEMA).unwrap();
        let family = "\u{1f468}\u{200d}\u{1f469}\u{200d}\u{1f467}";
        assert_eq!(
            catalogue.validate("thing/1.0", &json!({"Name": family.repeat(3)})),
            None,
            "three, though fifteen code points"
        );
        assert!(
            catalogue
                .validate("thing/1.0", &json!({"Name": "e\u{301}".repeat(4)}))
                .is_some()
        );
        let mut bounded = SchemaCatalogue::default();
        bounded
            .add(
                "short/1.0",
                r#"{"type": "object", "properties": {"Name": {"type": "string", "minLength": 2}}}"#,
            )
            .unwrap();
        assert!(
            bounded.validate("short/1.0", &json!({"Name": family})).is_some(),
            "one text element is fewer than two"
        );
    }

    #[test]
    fn a_property_the_schema_does_not_name_is_refused_without_its_name() {
        let mut catalogue = SchemaCatalogue::default();
        catalogue.add("thing/1.0", SCHEMA).unwrap();
        let refusal = catalogue
            .validate(
                "thing/1.0",
                &json!({"Name": "a", "my password is hunter2\nINFO forged": 1}),
            )
            .unwrap();
        assert!(!refusal.contains("hunter2") && !refusal.contains("forged"), "{refusal}");
    }

    #[test]
    fn a_schema_that_does_not_compile_is_refused_when_added() {
        let mut catalogue = SchemaCatalogue::default();
        assert!(catalogue.add("bad/1.0", "{").is_err());
        assert!(catalogue.add("bad/1.0", r#"{"type": 3}"#).is_err());
    }
}
