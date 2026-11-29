use super::error::TimeoutsError;
use std::ops::RangeInclusive;
use tokio::time::Duration;

#[derive(Debug, Clone, Copy)]
pub struct Timeouts {
    /// Starts an election when no heartbeat comes from the leader,
    /// and restarts an ongoing election that takes too long.
    /// The caller picks it at random, so nodes don't time out together
    /// (the paper uses a value between 150ms and 300ms)
    pub election: Duration,
    /// Interval between ticks - the leader sends a heartbeat on each tick.
    /// Should be about 1/10 of the election timeout
    pub heartbeat: Duration,
}

impl Timeouts {
    pub const ELECTION_MIN_MS: u64 = 150;
    pub const ELECTION_MAX_MS: u64 = 300;
    pub const HEARTBEAT_MS: u64 = 50;

    pub fn default_randomized() -> Self {
        Timeouts {
            election: Duration::from_millis(rand::random_range(
                Self::ELECTION_MIN_MS..=Self::ELECTION_MAX_MS,
            )),
            heartbeat: Duration::from_millis(Self::HEARTBEAT_MS),
        }
    }

    pub fn new(election_ms: RangeInclusive<u64>, heartbeat_ms: u64) -> Result<Self, TimeoutsError> {
        if heartbeat_ms == 0 {
            return Err(TimeoutsError::ZeroHeartbeat);
        }
        if election_ms.is_empty() {
            return Err(TimeoutsError::EmptyElectionRange {
                min: *election_ms.start(),
                max: *election_ms.end(),
            });
        }
        Ok(Timeouts {
            election: Duration::from_millis(rand::random_range(election_ms)),
            heartbeat: Duration::from_millis(heartbeat_ms),
        })
    }
}
