use futures::stream::BoxStream;
use tokio::sync::oneshot;

use super::messages::RaftMsg;
use super::proposal::WriteResult;

#[derive(Debug)]
pub(super) enum Event<C> {
    Tick,
    Msg(RaftMsg<C>),
    // Command from a client to append to the log
    Command(C),
}

/// each command comes with the channel for its result
pub(super) type EventStream<C> =
    BoxStream<'static, (Event<C>, Option<oneshot::Sender<WriteResult>>)>;
