use futures::{Stream, StreamExt, stream::BoxStream};
use log::{error, info};
use std::fmt::Debug;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

const DEFAULT_INTERVAL_MILLIS: u64 = 2000;

#[derive(Debug)]
pub enum Event<Context> {
    Tick,
    Msg(Context),
}

struct Node {
    addr: SocketAddr,
    last_seen: Instant,
    leader: bool,
}

fn tick_stream() -> IntervalStream {
    let interval = interval(Duration::from_millis(DEFAULT_INTERVAL_MILLIS));
    IntervalStream::new(interval)
}

pub type EventStream = BoxStream<'static, Event<()>>;

pub fn event_stream<S: Send>() -> (mpsc::Sender<Event<S>>, ReceiverStream<Event<S>>) {
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

pub async fn act<Context, Events>(
    msgs: Events,
    cfg: &crate::conf::ElectdConfig,
) -> Result<(), std::io::Error>
where
    Context: Debug,
    Events: Stream<Item = Event<Context>> + Unpin,
{
    let now = Instant::now();
    let nodes: Vec<Node> = cfg
        .nodes
        .iter()
        .flat_map(|node_addr| node_addr.to_socket_addrs())
        .flatten()
        .map(|addr| Node {
            addr: addr,
            last_seen: now,
            leader: false,
        })
        .collect();

    let udp = tokio::net::UdpSocket::bind("127.0.0.1:8888").await.unwrap();

    // let mut buf = [0; 1024];
    info!("UDP socket bound to {}", udp.local_addr().unwrap());
    // loop {
    // let (len, _) = udp.recv_from(&mut buf).await.unwrap();
    // let msg = String::from_utf8(buf[0..len].to_vec()).unwrap();
    // println!("msg = {}", &msg);
    // for node in &nodes {
    //     info!("Sending msg {:?} to {:?}", msg, node.addr);
    //     let res = udp.send_to(&buf[0..len], node.addr).await;
    //     info!("Err sending = {:?}", res);
    // }
    // }

    let ticks = tick_stream().map(|_| Event::Tick);
    let mut events = futures::stream::select(ticks, msgs);
    while let Some(event) = events.next().await {
        println!("Event = {:?}", event);
        let msg_text = format!("{:?}", event);
        for node in &nodes {
            info!("Sending msg {:?} to {:?}", msg_text, node.addr);
            let res = udp.send_to(msg_text.as_bytes(), node.addr).await;
        }
    }
    // todo: add proper error handling
    Ok(())
}
