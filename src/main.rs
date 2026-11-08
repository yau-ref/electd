mod api;
mod conf;
mod logger;
mod raft;
mod stm;
mod types;

use std::sync::Arc;
use std::time::Instant;

use crate::conf::ElectdConfig;
use crate::logger::init_logger;
use crate::raft::{
    Node, Raft, event_stream, node_events_stream, node_socket, node_udp_output, parse_node_addr,
};
use crate::types::Event;
use config::Config;
use futures::StreamExt;
use log::info;
use tokio;

#[tokio::main]
async fn main() {
    init_logger();
    info!("starting node");
    let cfg: ElectdConfig = Config::builder()
        .add_source(::config::File::with_name("config"))
        .add_source(::config::Environment::with_prefix("ELECTD").separator("_"))
        .build()
        .expect("failed to find config file")
        .try_deserialize()
        .expect("failed to parse config file");

    info!("list of nodes: {:?}", cfg.nodes);
    info!("starting api on {}:{}", cfg.address, cfg.port);

    let (app_sender, app_msgs) = event_stream::<Event>();

    let node_socket = Arc::new(node_socket(&cfg).await);

    let (node_msgs, node_input_handler) = node_events_stream(node_socket.clone());

    let nodes: Vec<Node> = cfg
        .nodes
        .iter()
        .filter(|(node_id, _)| **node_id != cfg.id)
        .map(|(node_id, node_address)| Node {
            id: node_id.clone(),
            addr: parse_node_addr(node_address),
            last_seen: Instant::now(),
            leader: false,
        })
        .collect();

    let (output_sender, node_output_handler) = node_udp_output(node_socket, &nodes);

    let mut raft = Raft::new(&cfg, app_msgs.boxed(), node_msgs.boxed(), output_sender).await;

    let result = tokio::try_join!(
        raft.act(),
        node_output_handler,
        node_input_handler // start_http_api(&cfg.address, cfg.port, sender)
    );
    result.expect("failed");
}
