use super::Peer;
use crate::io::event_stream;
use crate::raft::NodeOutput;
use crate::types::Command;
use futures::StreamExt;
use log::{debug, error};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

pub fn node_udp_output<C: Command>(
    socket: Arc<UdpSocket>,
    peers: Vec<Peer>,
) -> (
    mpsc::Sender<NodeOutput<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (node_output, node_output_stream) = event_stream::<NodeOutput<C>>();
    let out_hanlder = handle_node_output(socket, peers, node_output_stream);
    (node_output, out_hanlder)
}

async fn handle_node_output<C: Command>(
    socket: Arc<UdpSocket>,
    peers: Vec<Peer>,
    mut node_output_stream: ReceiverStream<NodeOutput<C>>,
) -> Result<(), std::io::Error> {
    while let Some(out) = node_output_stream.next().await {
        let (msg, targets) = match out {
            NodeOutput::All(msg) => (msg, peers.as_slice()),
            NodeOutput::One((node_id, msg)) => match peers.iter().find(|peer| peer.id == node_id) {
                Some(peer) => (msg, std::slice::from_ref(peer)),
                None => {
                    error!("Cannot send msg to unknown node {}", node_id);
                    continue;
                }
            },
        };
        // Serialize once, even when sending to all peers.
        // Only bytes are borrowed across `.await`: a `&RaftMsg<C>` there
        // would need `C: Sync` for this future to be Send.
        // todo: handle err
        let bytes = serde_json::to_vec(&msg).unwrap();
        for peer in targets {
            debug!("Sending msg {} to {}", msg, peer.addr);
            send_to_peer(&socket, &bytes, peer.addr).await;
        }
    }

    Ok(())
}

async fn send_to_peer(socket: &UdpSocket, bytes: &[u8], addr: SocketAddr) {
    socket
        .send_to(bytes, addr)
        .await
        .expect("msg should be sent");
}
