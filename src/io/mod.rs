pub mod udp;
pub mod util;

use crate::raft::PeerChannels;
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

pub type TransportTask = BoxFuture<'static, Result<(), std::io::Error>>;

pub struct Transport<C> {
    /// messages from and to peers
    pub channels: PeerChannels<C>,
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
