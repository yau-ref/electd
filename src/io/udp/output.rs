use super::Peer;
use crate::io::event_stream;
use crate::raft::NodeOutput;
use crate::types::Command;
use futures::StreamExt;
use log::{debug, error, warn};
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
        let bytes = match serde_json::to_vec(&msg) {
            Ok(bytes) => bytes,
            Err(err) => {
                // one bad msg must not stop the node
                error!("cannot serialize msg {}: {}", msg, err);
                continue;
            }
        };
        for peer in targets {
            debug!("Sending msg {} to {}", msg, peer.addr);
            send_to_peer(&socket, &bytes, peer.addr).await;
        }
    }

    Ok(())
}

async fn send_to_peer(socket: &UdpSocket, bytes: &[u8], addr: SocketAddr) {
    // raft resends on the next tick anyway
    if let Err(err) = socket.send_to(bytes, addr).await {
        warn!("cannot send {} bytes to {}: {}", bytes.len(), addr, err);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::net::UdpSocket;

    use super::node_udp_output;
    use crate::io::udp::Peer;
    use crate::kv::KvCommand;
    use crate::raft::NodeOutput;
    use crate::types::RaftMsg;

    #[tokio::test]
    async fn failed_send_is_skipped() -> std::io::Result<()> {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
        let peer_socket = UdpSocket::bind("127.0.0.1:0").await?;
        let peer = Peer {
            id: "node1".into(),
            addr: peer_socket.local_addr()?,
        };
        let (outbox, send_loop) = node_udp_output::<KvCommand>(socket, vec![peer]);
        let send_loop = tokio::spawn(send_loop);

        // too big for one UDP datagram, so send_to fails with "message too long"
        let too_big = RaftMsg::VoteRequest {
            candidate_id: "x".repeat(70_000).into(),
            term: 1,
            log_length: 0,
            log_term: 0,
        };
        let small = RaftMsg::VoteResponse {
            sender: "node0".into(),
            term: 1,
            granted: true,
        };
        outbox
            .send(NodeOutput::One(("node1".into(), too_big)))
            .await
            .unwrap();
        outbox
            .send(NodeOutput::One(("node1".into(), small)))
            .await
            .unwrap();

        // before the fix, the failed send made the loop panic and nothing more was sent
        let mut buf = vec![0u8; 1024];
        let receive = peer_socket.recv_from(&mut buf);
        let (len, _) = tokio::time::timeout(Duration::from_secs(5), receive)
            .await
            .expect("no msg received in time")?;
        let received: RaftMsg<KvCommand> = serde_json::from_slice(&buf[..len]).unwrap();
        assert!(
            matches!(
                received,
                RaftMsg::VoteResponse {
                    term: 1,
                    granted: true,
                    ..
                }
            ),
            "unexpected msg: {:?}",
            received
        );
        assert!(!send_loop.is_finished(), "the send loop stopped");
        Ok(())
    }
}
