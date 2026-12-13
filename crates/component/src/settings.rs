use std::fmt;

/// What a component reads from its environment, by the keys every Windlet component uses. The
/// links are required: a component without one stops at start, naming it. The others default to
/// the component's own names.
#[derive(Clone)]
pub struct Settings {
    /// `EVENTSTORE_LINK`: the KurrentDB connection string. A client certificate goes in it, as
    /// `userCertFile` and `userKeyFile`.
    pub eventstore_link: String,
    /// `BUS_LINK`: the RabbitMQ link.
    pub bus_link: String,
    /// `QUEUE_NAME`: the queue the edge routes the component's commands to.
    pub queue_name: String,
    /// `EVENT_CATEGORY`: the category of the component's streams.
    pub event_category: String,
    /// `CLOUD_REQUEST_SOURCE`: the CloudEvent `Source` the component takes, the edge's `x-source`.
    pub cloud_request_source: String,
}

/// The names a component's settings default to.
pub struct Defaults {
    pub queue_name: &'static str,
    pub event_category: &'static str,
    pub cloud_request_source: &'static str,
}

impl Settings {
    pub fn from_env(defaults: &Defaults) -> Result<Self, String> {
        Self::from_lookup(defaults, |key| std::env::var(key).ok())
    }

    pub fn from_lookup(defaults: &Defaults, lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let value = |key: &str| lookup(key).filter(|v| !v.trim().is_empty());
        let required = |key: &str| value(key).ok_or_else(|| format!("{key} is not set"));
        let or = |key: &str, default: &str| value(key).unwrap_or_else(|| default.to_owned());
        Ok(Self {
            eventstore_link: required("EVENTSTORE_LINK")?,
            bus_link: required("BUS_LINK")?,
            queue_name: or("QUEUE_NAME", defaults.queue_name),
            event_category: or("EVENT_CATEGORY", defaults.event_category),
            cloud_request_source: or("CLOUD_REQUEST_SOURCE", defaults.cloud_request_source),
        })
    }
}

/// The settings as a log may show them: a link's scheme, host and port, never its user, password
/// or certificate.
impl fmt::Display for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "store {}, bus {}, queue '{}', category '{}', source '{}'",
            host_of(&self.eventstore_link),
            host_of(&self.bus_link),
            self.queue_name,
            self.event_category,
            self.cloud_request_source
        )
    }
}

impl fmt::Debug for Settings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// `scheme://host[:port]` of a link, never what is before the `@` or after the address.
pub fn host_of(link: &str) -> String {
    let Some((scheme, rest)) = link.split_once("://") else {
        return "(not a link)".to_owned();
    };
    let address = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let address = address.rsplit_once('@').map_or(address, |(_, host)| host);
    format!("{scheme}://{address}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    const DEFAULTS: Defaults = Defaults {
        queue_name: "sbq-windlet-thing",
        event_category: "WindletThing",
        cloud_request_source: "thing",
    };

    #[test]
    fn a_missing_link_is_named_and_the_rest_default() {
        let env = HashMap::from([("BUS_LINK", "amqp://127.0.0.1")]);
        let refused = Settings::from_lookup(&DEFAULTS, |k| env.get(k).map(|v| v.to_string()));
        assert_eq!(refused.unwrap_err(), "EVENTSTORE_LINK is not set");

        let env = HashMap::from([
            ("BUS_LINK", "amqp://u:secret@rabbit:5672/vhost"),
            ("EVENTSTORE_LINK", "esdb://admin:changeit@127.0.0.1:2113?tls=false"),
            ("QUEUE_NAME", " "),
        ]);
        let settings = Settings::from_lookup(&DEFAULTS, |k| env.get(k).map(|v| v.to_string())).unwrap();
        assert_eq!(settings.queue_name, "sbq-windlet-thing");
        let shown = settings.to_string();
        assert!(!shown.contains("secret") && !shown.contains("changeit"), "{shown}");
        assert!(shown.contains("amqp://rabbit:5672") && shown.contains("esdb://127.0.0.1:2113"));
    }
}
