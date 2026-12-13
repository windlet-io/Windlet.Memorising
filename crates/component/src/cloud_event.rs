use serde::Deserialize;
use serde_json::Value;

/// A command as the edge puts it on a component's queue: `CloudEventData.CloudEventRequest`
/// serialised by System.Text.Json, so its keys are PascalCase.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct CloudEventRequest {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub r#type: Option<String>,
    #[serde(default)]
    pub data_content_type: Option<String>,
    #[serde(default)]
    pub data_schema: Option<String>,
    #[serde(default)]
    pub time: Option<String>,
    #[serde(default)]
    pub data: Option<Value>,
}

impl CloudEventRequest {
    pub fn from_json(body: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(body)
    }

    /// The payload: a JSON string holding it is read as the JSON it holds, as the C# hosts read
    /// `request.Data.ToString()`.
    pub fn payload(&self) -> Result<Value, String> {
        match &self.data {
            None | Some(Value::Null) => Err("the CloudEvent has no Data".to_owned()),
            Some(Value::String(text)) => serde_json::from_str(text).map_err(|e| format!("Data is not JSON: {e}")),
            Some(other) => Ok(other.clone()),
        }
    }

    pub fn id(&self) -> &str {
        self.id.as_deref().unwrap_or_default()
    }

    pub fn command_type(&self) -> &str {
        self.r#type.as_deref().unwrap_or_default()
    }
}

/// The `CorrelationId` a payload names, when it reads as an id a log can be filtered by; else
/// `unknown`. A client wrote it and a console prints it as it is, so nothing else is written.
pub fn correlation_id_of(payload: Option<&Value>) -> String {
    payload
        .and_then(Value::as_object)
        .and_then(|data| {
            data.iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("CorrelationId"))
                .and_then(|(_, value)| value.as_str())
        })
        .map_or_else(|| "unknown".to_owned(), loggable)
}

/// `value` when it reads as an id or a type a log can be filtered by, else `unknown`.
pub fn loggable(value: &str) -> String {
    let fits = !value.is_empty()
        && value.len() <= 128
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "._:/=+-".contains(c));
    if fits { value.to_owned() } else { "unknown".to_owned() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reads_the_edge_s_pascal_case_envelope() {
        let request = CloudEventRequest::from_json(
            br#"{"Id":"c-1","Source":"memorising","Type":"remember","DataContentType":"application/json","DataSchema":"remember/1.0","Time":"2026-12-13T10:00:00Z","Data":{"A":1}}"#,
        )
        .unwrap();
        assert_eq!(request.id(), "c-1");
        assert_eq!(request.data_schema.as_deref(), Some("remember/1.0"));
        assert_eq!(request.payload().unwrap(), json!({"A": 1}));
    }

    #[test]
    fn a_payload_sent_as_a_string_is_read_as_the_json_it_holds() {
        let request = CloudEventRequest {
            data: Some(json!(r#"{"A":1}"#)),
            ..Default::default()
        };
        assert_eq!(request.payload().unwrap(), json!({"A": 1}));
        assert!(CloudEventRequest::default().payload().is_err());
    }

    #[test]
    fn only_an_id_a_log_can_filter_by_is_written() {
        assert_eq!(correlation_id_of(Some(&json!({"correlationId": "w-1:abc"}))), "w-1:abc");
        assert_eq!(correlation_id_of(Some(&json!({"CorrelationId": "a b"}))), "unknown");
        assert_eq!(correlation_id_of(None), "unknown");
        assert_eq!(loggable(&"x".repeat(129)), "unknown");
    }
}
