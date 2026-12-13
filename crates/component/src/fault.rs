use evento_kurrent::RepositoryError;

/// Why a command was not handled, which decides what becomes of its message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Fault {
    /// The message is at fault: it does not parse, no mapper knows it, its schema refuses it, or
    /// its aggregate cannot take it. It is dead-lettered, and a dead-lettered message is never
    /// replayed.
    #[error("{0}")]
    Message(String),
    /// The host is at fault: its store does not answer or refuses its credentials, or it cannot
    /// read what it wrote. The message is innocent: it stays queued, no message after it is
    /// handled, and the host stops, so the restarted host handles it.
    #[error("{0}")]
    Host(String),
}

impl Fault {
    pub fn is_host(&self) -> bool {
        matches!(self, Fault::Host(_))
    }
}

impl From<RepositoryError> for Fault {
    fn from(e: RepositoryError) -> Self {
        match e {
            // No replay can land a write on a deleted stream: the store's answer is the command's.
            RepositoryError::StreamDeleted(_) | RepositoryError::NotFound { .. } => Fault::Message(e.to_string()),
            // The store, the moment, or the host's own code and keys: never the message's fault.
            RepositoryError::Store(_)
            | RepositoryError::Conflict(_)
            | RepositoryError::Decode(_)
            | RepositoryError::Encryption(_)
            | RepositoryError::Encode(_)
            | RepositoryError::MissingCorrelationId
            | RepositoryError::NoAggregateId(_) => Fault::Host(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_that_does_not_answer_is_the_host_s_fault() {
        let e = RepositoryError::Store("deadline exceeded".into());
        assert!(Fault::from(e).is_host());
        assert!(Fault::from(RepositoryError::Conflict("s".into())).is_host());
    }

    #[test]
    fn a_deleted_stream_is_the_command_s_answer() {
        let e = RepositoryError::StreamDeleted("s".into());
        assert!(!Fault::from(e).is_host());
    }
}
