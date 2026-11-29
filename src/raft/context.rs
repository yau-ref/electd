use super::log_storage::LogStorage;
use super::{LogIndex, NodeId, Timeouts};

pub(super) struct Context<'a, C> {
    pub(super) own_id: &'a NodeId,
    pub(super) peers: &'a [NodeId],
    pub(super) timeouts: Timeouts,
    pub(super) commit_len: LogIndex,
    pub(super) log: &'a mut dyn LogStorage<C>,
}
