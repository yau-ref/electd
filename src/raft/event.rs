use futures::stream::BoxStream;

use super::messages::RaftMsg;

#[derive(Debug)]
pub(super) enum Event<C> {
    Tick,
    Msg(RaftMsg<C>),
    // Command from a client to append to the log
    Command(C),
}

pub(super) type EventStream<C> = BoxStream<'static, Event<C>>;
