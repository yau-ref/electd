use std::str::FromStr;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum KvCommand {
    Set { key: String, value: String },
    Delete { key: String },
}

/// A command as it is stored in the Raft log
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KvRequest {
    // a request with a key that is already applied is skipped
    pub idempotency_key: Option<IdempotencyKey>,
    pub command: KvCommand,
}

/// Longest idempotency key in bytes, a UUID (36 bytes) fits
const MAX_IDEMPOTENCY_KEY_LEN: usize = 64;

/// Picked by the client, so a retried request is applied only once
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
pub enum IdempotencyKeyError {
    #[error("idempotency key is empty")]
    Empty,
    #[error("idempotency key is longer than {max} bytes", max = MAX_IDEMPOTENCY_KEY_LEN)]
    TooLong,
}

impl FromStr for IdempotencyKey {
    type Err = IdempotencyKeyError;

    fn from_str(key: &str) -> Result<Self, Self::Err> {
        if key.is_empty() {
            Err(IdempotencyKeyError::Empty)
        } else if key.len() > MAX_IDEMPOTENCY_KEY_LEN {
            Err(IdempotencyKeyError::TooLong)
        } else {
            Ok(IdempotencyKey(key.to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{IdempotencyKey, IdempotencyKeyError, MAX_IDEMPOTENCY_KEY_LEN};

    #[test]
    fn idempotency_key_length_is_checked() {
        let uuid = "67e55044-10b1-426f-9247-bb680e5fe0c8";
        assert_eq!(uuid.parse::<IdempotencyKey>().unwrap().as_str(), uuid);

        let longest = "k".repeat(MAX_IDEMPOTENCY_KEY_LEN);
        assert!(longest.parse::<IdempotencyKey>().is_ok());

        let too_long = "k".repeat(MAX_IDEMPOTENCY_KEY_LEN + 1);
        let result = too_long.parse::<IdempotencyKey>();
        assert_eq!(result, Err(IdempotencyKeyError::TooLong));

        let result = "".parse::<IdempotencyKey>();
        assert_eq!(result, Err(IdempotencyKeyError::Empty));
    }
}
