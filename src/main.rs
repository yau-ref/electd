use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use config::Config;
use electd::api::http::start_http_api;
use electd::conf::{ElectdConfig, LogStorageKind};
use electd::io::udp::{Node, node_events_stream, node_socket, node_udp_output, parse_node_addr};
use electd::io::{event_stream, state_machine_output};
use electd::kv::KvCommand;
use electd::logger::init_logger;
use electd::raft::Raft;
use electd::raft::log_storage::{LogStorage, MemLogStorage, RocksDbLogStorage};
use electd::types::Event;
use futures::StreamExt;
use log::info;
use tokio;

#[tokio::main]
async fn main() {
    init_logger();
    info!("starting node");
    let cfg: ElectdConfig = Config::builder()
        .add_source(::config::File::with_name("config"))
        .add_source(::config::Environment::with_prefix("ELECTD"))
        .build()
        .expect("failed to find config file")
        .try_deserialize()
        .expect("failed to parse config file");

    info!("log storage type: {:?}", cfg.log_storage);

    let storage: Box<dyn LogStorage<KvCommand>> = match cfg.log_storage {
        LogStorageKind::Mem => Box::new(MemLogStorage::<KvCommand>::new()),
        LogStorageKind::RocksDb => {
            let log_path = Path::new(&cfg.data_dir).join(&cfg.id).join("log");
            let storage = RocksDbLogStorage::<KvCommand>::open(&log_path)
                .expect("failed to open log storage");
            Box::new(storage)
        }
    };

    info!("list of nodes: {:?}", cfg.nodes);
    let own_addr = parse_node_addr(
        cfg.nodes
            .get(&cfg.id)
            .expect("node id should be in the list of nodes"),
    );
    let http_addr = SocketAddr::new(own_addr.ip(), cfg.http_api_port);
    info!("starting api on {}", http_addr);

    let (app_sender, app_msgs) = event_stream::<Event<KvCommand>>();

    let node_socket = Arc::new(node_socket(&cfg).await);

    let (node_msgs, node_input_handler) = node_events_stream::<KvCommand>(node_socket.clone());

    let nodes: Vec<Node> = cfg
        .nodes
        .iter()
        .filter(|(node_id, _)| **node_id != cfg.id)
        .map(|(node_id, node_address)| Node {
            id: node_id.clone(),
            addr: parse_node_addr(node_address),
        })
        .collect();

    let (output_sender, node_output_handler) = node_udp_output::<KvCommand>(node_socket, &nodes);
    let (stm_sender, stm_output_handler) = state_machine_output::<KvCommand>();

    let mut raft = Raft::new(
        &cfg,
        app_msgs.boxed(),
        node_msgs.boxed(),
        output_sender,
        stm_sender,
        storage,
    )
    .await;

    let result = tokio::try_join!(
        raft.act(),
        node_output_handler,
        stm_output_handler,
        node_input_handler,
        async {
            if cfg.id == "node0" {
                start_http_api(http_addr, app_sender).await
            } else {
                Ok(())
            }
        },
    );

    result.expect("failed");
}
