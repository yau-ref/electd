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
use log::info;
use std::net::SocketAddr;
use tokio;
use tokio::net::UdpSocket;

// Client address and endpoint
//
struct RaftState {
    socket: UdpSocket,
    nodes: Vec<SocketAddr>,
    epoch: i32,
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

    let result = tokio::try_join!(
        act(msgs, &cfg),
        start_http_api(&cfg.address, cfg.port, sender)
    );
    result.expect("failed");
}
