//! Binding failures, classified so every language maps them to the same kinds.

use ozzy::TopicReaderError;

/// A failure each binding maps to its own error types.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// The handle or its client is closed.
    Closed(&'static str),
    /// The caller passed an argument the operation refuses.
    Invalid(String),
    /// The SDK failed; the text is its error's.
    Sdk(String),
}

impl Error {
    /// An SDK failure from any SDK error.
    pub fn sdk(error: impl std::fmt::Display) -> Self {
        Self::Sdk(error.to_string())
    }
}

impl From<TopicReaderError> for Error {
    fn from(error: TopicReaderError) -> Self {
        match error {
            TopicReaderError::Closed => Self::Closed("consumer is closed"),
            error => Self::sdk(error),
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed(text) => f.write_str(text),
            Self::Invalid(text) | Self::Sdk(text) => f.write_str(text),
        }
    }
}

impl std::error::Error for Error {}
