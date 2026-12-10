pub mod udp;
pub mod util;

use crate::raft::{NodeId, PeerChannels};
use futures::future::BoxFuture;
use std::net::SocketAddr;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use util::{AddrError, parse_node_addr};

pub type TransportTask = BoxFuture<'static, Result<(), std::io::Error>>;

pub struct Transport<C> {
    /// messages from and to peers
    pub channels: PeerChannels<C>,
    /// inbox handler
    pub recv_loop: TransportTask,
    /// outbox handler
    pub send_loop: TransportTask,
}

pub struct Peer {
    pub id: NodeId,
    pub addr: SocketAddr,
}

impl Peer {
    pub fn new(id: &str, addr: &str) -> Result<Self, AddrError> {
        Ok(Peer {
            id: NodeId::from(id),
            addr: parse_node_addr(addr)?,
        })
    }
}

/// How many events a stream can hold before `send` has to wait for the reader.
const EVENT_STREAM_CAPACITY: usize = 128;

pub fn event_stream<S: Send>() -> (mpsc::Sender<S>, ReceiverStream<S>) {
    // todo: handle what happens when its empty
    let (sender, receiver) = mpsc::channel(EVENT_STREAM_CAPACITY);
    (sender, ReceiverStream::new(receiver))
}
