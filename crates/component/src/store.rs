use evento_kurrent::kurrentdb::{Client, ClientSettings};

/// The KurrentDB client of `EVENTSTORE_LINK`. A link that does not parse stops the component at
/// start; a store that does not answer is found by the first command, a host fault.
pub fn connect(link: &str) -> Result<Client, String> {
    let settings: ClientSettings = link
        .parse()
        // The parser's own message repeats the whole link, its password included: never logged.
        .map_err(|_| {
            "EVENTSTORE_LINK is not a KurrentDB connection string (esdb://user:password@host:2113?tls=false)".to_owned()
        })?;
    Client::new(settings).map_err(|_| "could not make the KurrentDB client of EVENTSTORE_LINK".to_owned())
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_link_that_does_not_parse_is_refused_without_repeating_it() {
        let Err(why) = super::connect("esdb://admin:changeit@127.0.0.1:99999?tls=false") else {
            panic!("the port is out of range")
        };
        assert!(!why.contains("changeit"), "{why}");
    }
}
