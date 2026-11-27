use std::net::SocketAddr;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use config::Config;
use electd::api::http::start_http_api;
use electd::conf::{ElectdConfig, LogStorageKind};
use electd::io::util::{parse_node_addr, peers};
use electd::io::{event_stream, udp};
use electd::kv::KvCommand;
use electd::logger::init_logger;
use electd::node::Node;
use electd::raft::{NodeId, Timeouts};
use electd::raft::log_storage::{LogStorage, LogStorageError, MemLogStorage, RocksDbLogStorage};
use futures::StreamExt;
use log::{error, info, warn};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

/// How long a shutdown may take before the process is ended anyway
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

#[tokio::main]
async fn main() -> ExitCode {
    init_logger();
    info!("starting node");
    let cfg: ElectdConfig = Config::builder()
        .add_source(::config::File::with_name("config"))
        .add_source(::config::Environment::with_prefix("ELECTD"))
        .build()
        .expect("failed to find config file")
        .try_deserialize()
        .expect("failed to parse config file");

    let own_addr = parse_node_addr(
        cfg.nodes
            .get(&cfg.id)
            .expect("node id should be in the list of nodes"),
    );
    let http_addr = SocketAddr::new(own_addr.ip(), cfg.http_api_port);

    let socket = match udp::node_socket(&cfg).await {
        Ok(socket) => socket,
        Err(err) => {
            error!("failed to bind to {}: {}", own_addr, err);
            return ExitCode::FAILURE;
        }
    };
    info!("list of nodes: {:?}", cfg.nodes);
    let peers = peers(&cfg);
    let peer_ids: Vec<NodeId> = peers.iter().map(|peer| peer.id.clone()).collect();
    let transport = udp::transport::<KvCommand>(socket, peers);

    let storage = match open_storage(&cfg) {
        Ok(storage) => storage,
        Err(err) => {
            error!("failed to open log storage: {}", err);
            return ExitCode::FAILURE;
        }
    };
    let (committed, committed_stream) = event_stream::<Vec<KvCommand>>();
    let own_id = NodeId::from(cfg.id.as_str());
    let timeouts = match raft_timeouts(&cfg) {
        Ok(timeouts) => timeouts,
        Err(err) => {
            error!("invalid raft timeouts: {}", err);
            return ExitCode::FAILURE;
        }
    };
    let node = Node::new(own_id, peer_ids, storage, transport, committed, timeouts);
    let node_shutdown = node.cancellation_token();

    tokio::spawn(handle_signals(node_shutdown.clone()));

    let commands = node.commands();
    let http = async {
        if cfg.id != "node0" {
            // this is just for simplicity purposes
            return Ok(());
        }
        info!("starting api on {}", http_addr);
        let result =
            start_http_api(http_addr, commands, node_shutdown.clone().cancelled_owned()).await;
        node_shutdown.cancel();
        result
    };

    let committed_log = log_committed(committed_stream);
    let (node_result, http_result, ()) = tokio::join!(node.run(), http, committed_log);

    if let Err(err) = node_result {
        error!("node failed: {}", err);
        return ExitCode::FAILURE;
    }
    if let Err(err) = http_result {
        error!("http api failed: {}", err);
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn log_committed(mut committed: ReceiverStream<Vec<KvCommand>>) {
    while let Some(cmds) = committed.next().await {
        // todo: apply to the state machine
        info!("\x1b[32mCommitted {:?}\x1b[0m", cmds);
    }
}

fn raft_timeouts(cfg: &ElectdConfig) -> Result<Timeouts, String> {
    let (min, max) = (cfg.election_timeout_min_ms, cfg.election_timeout_max_ms);
    // both would panic later: random_range on an empty range, interval on a zero period
    if min > max {
        return Err(format!(
            "election_timeout_min_ms ({}) is greater than election_timeout_max_ms ({})",
            min, max
        ));
    }
    if cfg.heartbeat_ms == 0 {
        return Err("heartbeat_ms must be greater than 0".to_string());
    }
    let timeouts = Timeouts {
        election: Duration::from_millis(rand::random_range(min..=max)),
        heartbeat: Duration::from_millis(cfg.heartbeat_ms),
    };
    info!("raft timeouts: {:?}", timeouts);
    Ok(timeouts)
}

fn open_storage(cfg: &ElectdConfig) -> Result<Box<dyn LogStorage<KvCommand>>, LogStorageError> {
    info!("log storage type: {:?}", cfg.log_storage);
    let storage: Box<dyn LogStorage<KvCommand>> = match cfg.log_storage {
        LogStorageKind::Mem => Box::new(MemLogStorage::<KvCommand>::new()),
        LogStorageKind::RocksDb => {
            let log_path = Path::new(&cfg.data_dir).join(&cfg.id).join("log");
            let storage = RocksDbLogStorage::<KvCommand>::open(&log_path)?;
            Box::new(storage)
        }
    };
    Ok(storage)
}

async fn handle_signals(shutdown: CancellationToken) {
    wait_for_signal().await;
    info!("stopping node");
    shutdown.cancel();

    tokio::select! {
        _ = wait_for_signal() => warn!("second signal received, forcing exit"),
        _ = tokio::time::sleep(SHUTDOWN_TIMEOUT) => {
            warn!("shutdown took longer than {:?}, forcing exit", SHUTDOWN_TIMEOUT)
        }
    }
    std::process::exit(1);
}

async fn wait_for_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to listen for Ctrl+C");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to listen for SIGTERM")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
