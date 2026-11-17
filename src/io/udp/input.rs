use crate::io::event_stream;
use crate::types::{Command, Event, RaftMsg};
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

pub fn node_events_stream<C: Command>(
    socket: Arc<UdpSocket>,
    shutdown: CancellationToken,
) -> (
    ReceiverStream<Event<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (sender, node_msgs) = event_stream::<Event<C>>();
    let events_future = async move {
        shutdown
            .run_until_cancelled(route_node_events(sender, socket))
            .await
            .unwrap_or(Ok(()))
    };
    (node_msgs, events_future)
}

async fn route_node_events<C: Command>(
    sender: mpsc::Sender<Event<C>>,
    socket: Arc<UdpSocket>,
) -> Result<(), std::io::Error> {
    // todo: make buffer configurable
    let mut buf: [u8; 4096] = [0; 4096];
    while let Ok(len) = socket.recv(&mut buf).await {
        // todo: err handle
        let msg: RaftMsg<C> = serde_json::from_slice(&buf[..len]).unwrap();
        if sender.send(Event::Msg(msg)).await.is_err() {
            // nobody reads the messages anymore
            break;
        }
    }
    Ok(())
}
