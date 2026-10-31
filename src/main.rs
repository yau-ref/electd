mod api;
mod conf;
mod logger;
mod raft;
mod stm;

use crate::api::http::start_http_api;
use crate::conf::ElectdConfig;
use crate::logger::init_logger;
use crate::raft::{act, event_stream};
use config::Config;
use log::{error, info};
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::time::Instant;
use tokio;
use tokio::net::UdpSocket;

// Client address and endpoint
//
struct RaftState {
    socket: UdpSocket,
    nodes: Vec<SocketAddr>,
    epoch: i32,
}

struct Node {
    addr: SocketAddr,
    last_seen: Instant,
    leader: bool,
}

// TODO:hm, maybe make it stream-like?
//
// stm is needed
//
//

#[tokio::main]
async fn main() {
    init_logger();
    info!("starting node");
    let cfg: ElectdConfig = Config::builder()
        .add_source(::config::File::with_name("config"))
        .build()
        .expect("failed to find config file")
        .try_deserialize()
        .expect("failed to parse config file");

    info!("list of nodes: {:?}", cfg.nodes);
    info!("starting api on {}:{}", cfg.address, cfg.port);

    let (sender, msgs) = event_stream::<String>();

    let udp = tokio::net::UdpSocket::bind("127.0.0.1:8888").await.unwrap();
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

    let mut buf = [0; 1024];
    info!("UDP socket bound to {}", udp.local_addr().unwrap());
    loop {
        let (len, _) = udp.recv_from(&mut buf).await.unwrap();
        let msg = String::from_utf8(buf[0..len].to_vec()).unwrap();
        println!("msg = {}", &msg);
        for node in &nodes {
            info!("Sending msg {:?} to {:?}", msg, node.addr);
            let res = udp.send_to(&buf[0..len], node.addr).await;
            info!("Err sending = {:?}", res);
        }
    }

    let result = tokio::try_join!(act(msgs), start_http_api(&cfg.address, cfg.port, sender));
    result.expect("failed");
    // match result {
    // Ok(_) => info!("http api stopped"),
    // Err(err) => error!("http api failed: {}", err),
    // }
}
