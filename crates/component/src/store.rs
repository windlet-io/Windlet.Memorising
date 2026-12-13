use evento_kurrent::kurrentdb::{Client, ClientSettings};

/// The KurrentDB client of `EVENTSTORE_LINK`. A link that does not parse stops the component at
/// start; a store that does not answer is found by the first command, a host fault.
pub fn connect(link: &str) -> Result<Client, String> {
    let settings: ClientSettings = link
        .parse()
        .map_err(|e| format!("EVENTSTORE_LINK is not a KurrentDB connection string: {e}"))?;
    Client::new(settings).map_err(|e| format!("could not make the KurrentDB client: {e}"))
}
