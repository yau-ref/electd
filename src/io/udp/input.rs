use crate::io::event_stream;
use crate::types::{Command, RaftMsg};
use log::warn;
use std::io::ErrorKind;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

/// the largest payload one datagram can carry over ip4
const MAX_DATAGRAM_SIZE: usize = 65507;

pub fn node_events_stream<C: Command>(
    socket: Arc<UdpSocket>,
) -> (
    ReceiverStream<RaftMsg<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (sender, node_msgs) = event_stream::<RaftMsg<C>>();
    let events_future = route_node_events(sender, socket);
    (node_msgs, events_future)
}

async fn route_node_events<C: Command>(
    sender: mpsc::Sender<RaftMsg<C>>,
    socket: Arc<UdpSocket>,
) -> Result<(), std::io::Error> {
    // todo: make buffer configurable
    // a Vec, so the 64 KB buffer is not part of this future's state
    let mut buf = vec![0u8; MAX_DATAGRAM_SIZE];
    loop {
        let (len, from) = match socket.recv_from(&mut buf).await {
            Ok(res) => res,
            Err(err)
                if matches!(
                    err.kind(),
                    // udp receive can report network errors (icmp)
                    ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionRefused
                        | ErrorKind::Interrupted
                ) =>
            {
                warn!("ignoring receive error: {}", err);
                continue;
            }
            Err(err) => return Err(err),
        };
        let msg: RaftMsg<C> = match serde_json::from_slice(&buf[..len]) {
            Ok(msg) => msg,
            Err(err) => {
                warn!(
                    "dropping bad packet of {} bytes from {}: {}",
                    len, from, err
                );
                if len == buf.len() {
                    // todo: need to make a leader to send a send large log piecies in smaller parts
                    warn!("buffer overflow!");
                }
                continue;
            }
        };
        if sender.send(msg).await.is_err() {
            // nobody reads the messages anymore
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures::StreamExt;
    use tokio::net::UdpSocket;

    use super::node_events_stream;
    use crate::kv::KvCommand;
    use crate::types::RaftMsg;

    #[tokio::test]
    async fn bad_packet_is_skipped() -> std::io::Result<()> {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
        let addr = socket.local_addr()?;
        let (mut msgs, recv_loop) = node_events_stream::<KvCommand>(socket);
        let recv_loop = tokio::spawn(recv_loop);
        let peer = UdpSocket::bind("127.0.0.1:0").await?;

        peer.send_to(b"not a msg", addr).await?;
        let msg = RaftMsg::<KvCommand>::VoteResponse {
            sender: "node0".into(),
            term: 1,
            granted: true,
        };
        peer.send_to(&serde_json::to_vec(&msg).unwrap(), addr)
            .await?;

        // before the fix, the bad packet made the loop panic and the stream ended with None
        let received = tokio::time::timeout(Duration::from_secs(5), msgs.next())
            .await
            .expect("no msg received in time");
        assert!(
            matches!(
                received,
                Some(RaftMsg::VoteResponse {
                    term: 1,
                    granted: true,
                    ..
                })
            ),
            "unexpected msg: {:?}",
            received
        );
        assert!(!recv_loop.is_finished(), "the receive loop stopped");
        Ok(())
    }
}
