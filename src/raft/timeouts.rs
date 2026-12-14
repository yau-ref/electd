use super::error::TimeoutsError;
use std::ops::RangeInclusive;
use tokio::time::Duration;

#[derive(Debug, Clone)]
pub struct Timeouts {
    /// Starts an election when no heartbeat comes from the leader,
    /// and restarts an ongoing election that takes too long.
    /// A new value is picked from this range on every reset of the timer,
    /// so nodes don't time out together (the paper uses 150ms to 300ms)
    pub election: RangeInclusive<Duration>,
    /// Interval between ticks - the leader sends a heartbeat on each tick.
    /// Should be about 1/10 of the election timeout
    pub heartbeat: Duration,
}

impl Timeouts {
    pub const ELECTION_MIN_MS: u64 = 150;
    pub const ELECTION_MAX_MS: u64 = 300;
    pub const HEARTBEAT_MS: u64 = 50;

    pub fn default_randomized() -> Self {
        let min = Duration::from_millis(Self::ELECTION_MIN_MS);
        let max = Duration::from_millis(Self::ELECTION_MAX_MS);
        Timeouts {
            election: min..=max,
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
        let (min, max) = election_ms.into_inner();
        Ok(Timeouts {
            election: Duration::from_millis(min)..=Duration::from_millis(max),
            heartbeat: Duration::from_millis(heartbeat_ms),
        })
    }

    pub(super) fn random_election(&self) -> Duration {
        rand::random_range(self.election.clone())
    }
}
