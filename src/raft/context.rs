use std::time::{Duration, Instant};

use super::log_storage::LogStorage;
use super::{LogIndex, NodeId};

pub(super) struct Context<'a, C> {
    pub(super) own_id: &'a NodeId,
    pub(super) peers: &'a [NodeId],
    pub(super) election_timeout: Duration,
    pub(super) commit_len: LogIndex,
    pub(super) log: &'a mut dyn LogStorage<C>,
}

impl<C> Context<'_, C> {
    pub(super) fn election_deadline(&self, now: Instant) -> Instant {
        now + self.election_timeout
    }
}
