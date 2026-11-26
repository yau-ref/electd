pub mod udp;
pub mod util;

use crate::raft::{NodeOutput, RaftMsg};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

pub type TransportTask = BoxFuture<'static, Result<(), std::io::Error>>;

pub struct Transport<C> {
    /// messages from peers
    pub inbox: BoxStream<'static, RaftMsg<C>>,
    /// messages to peers
    pub outbox: mpsc::Sender<NodeOutput<C>>,
    /// inbox handler
    pub recv_loop: TransportTask,
    /// outbox handler
    pub send_loop: TransportTask,
}

pub fn event_stream<S: Send>() -> (mpsc::Sender<S>, ReceiverStream<S>) {
    // todo: replace magic number
    // todo: handle what happens when its empty
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}
