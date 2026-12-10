use std::collections::HashMap;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use config::Config;
use electd::api::http::start_http_api;
use electd::conf::{ElectdConfig, LogStorageKind, StmBackend};
use electd::io::util::parse_node_addr;
use electd::io::{Peer, event_stream, udp};
use electd::logger::init_logger;
use electd::node::Node;
use electd::raft::log_storage::{LogStorage, LogStorageError, MemLogStorage, RocksDbLogStorage};
use electd::raft::{Committed, LogIndex, NodeId, Timeouts};
use electd::stm::{KvCommand, LoggingStm, RocksDbKvReader, RocksDbKvStm, StmError};
use log::{error, info, warn};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

/// How long a shutdown may take before the process is ended anyway
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

#[tokio::main]
async fn main() -> ExitCode {
    init_logger();
    let cfg: ElectdConfig = Config::builder()
        .add_source(::config::File::with_name("config"))
        .add_source(::config::Environment::with_prefix("ELECTD"))
        .build()
        .expect("failed to find config file")
        .try_deserialize()
        .expect("failed to parse config file");

    info!("starting electd node {}", cfg.id);

    let own_addrs = cfg
        .nodes
        .get(&cfg.id)
        .expect("node id should be in the list of nodes");
    let node_addr = match parse_node_addr(&own_addrs.raft_addr()) {
        Ok(addr) => addr,
        Err(err) => {
            error!("invalid raft address: {}", err);
            return ExitCode::FAILURE;
        }
    };
    let http_api_addr = match parse_node_addr(&own_addrs.http_addr()) {
        Ok(addr) => addr,
        Err(err) => {
            error!("invalid http address: {}", err);
            return ExitCode::FAILURE;
        }
    };

    let socket = match udp::node_socket(node_addr).await {
        Ok(socket) => socket,
        Err(err) => {
            error!("failed to bind to {}: {}", node_addr, err);
            return ExitCode::FAILURE;
        }
    };
    info!("list of nodes: {:?}", cfg.nodes);
    let peers = match cfg
        .peers()
        .map(|(id, addrs)| Peer::new(id, &addrs.raft_addr()))
        .collect::<Result<Vec<Peer>, _>>()
    {
        Ok(peers) => peers,
        Err(err) => {
            error!("invalid peer address: {}", err);
            return ExitCode::FAILURE;
        }
    };
    let peer_ids: Vec<NodeId> = peers.iter().map(|peer| peer.id.clone()).collect();
    let transport = udp::transport::<KvCommand>(socket, peers);

    let storage = match open_storage(&cfg) {
        Ok(storage) => storage,
        Err(err) => {
            error!("failed to open log storage: {}", err);
            return ExitCode::FAILURE;
        }
    };
    let (committed, committed_stream) = event_stream::<Committed<KvCommand>>();
    let (stm, kv_reader, applied_len) = match spawn_stm(&cfg, committed_stream) {
        Ok(stm) => stm,
        Err(err) => {
            error!("failed to open state machine: {}", err);
            return ExitCode::FAILURE;
        }
    };
    // e.g. a mem log after a restart: the log history is gone
    let commit_len = if applied_len > storage.len() {
        warn!(
            "state machine applied {} log entries, but the log has only {}: starting from 0",
            applied_len,
            storage.len()
        );
        0
    } else {
        applied_len
    };
    info!("starting with commit length {}", commit_len);
    let own_id = NodeId::from(cfg.id.as_str());
    let timeouts = match Timeouts::new(
        cfg.election_timeout_min_ms..=cfg.election_timeout_max_ms,
        cfg.heartbeat_ms,
    ) {
        Ok(timeouts) => timeouts,
        Err(err) => {
            error!("invalid raft timeouts: {}", err);
            return ExitCode::FAILURE;
        }
    };
    info!("raft timeouts: {:?}", timeouts);
    let node = Node::new(
        own_id.clone(),
        peer_ids,
        storage,
        transport,
        committed,
        commit_len,
        timeouts,
    );
    let node_shutdown = node.cancellation_token();

    tokio::spawn(handle_signals(node_shutdown.clone()));

    let commands = node.commands();
    let leader = node.leader();
    let http_addrs: HashMap<NodeId, String> = cfg
        .nodes
        .iter()
        .map(|(id, addrs)| (NodeId::from(id.as_str()), addrs.http_addr()))
        .collect();
    let http = async {
        info!("starting api on {}", http_api_addr);
        let result = start_http_api(
            http_api_addr,
            commands,
            kv_reader,
            leader,
            own_id,
            http_addrs,
            node_shutdown.clone().cancelled_owned(),
        )
        .await;
        node_shutdown.cancel();
        result
    };

    let (node_result, http_result) = tokio::join!(node.run(), http);

    // the node is stopped, so the committed stream ends and the stm finishes
    match stm.await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            error!("state machine failed: {}", err);
            return ExitCode::FAILURE;
        }
        // the task panicked or was cancelled
        Err(err) => {
            error!("state machine task failed: {}", err);
            return ExitCode::FAILURE;
        }
    }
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

type StmTask = JoinHandle<Result<(), StmError>>;

fn spawn_stm(
    cfg: &ElectdConfig,
    committed: ReceiverStream<Committed<KvCommand>>,
) -> Result<(StmTask, Option<RocksDbKvReader>, LogIndex), StmError> {
    info!("state machine backend: {:?}", cfg.stm_backend);
    let stm = match cfg.stm_backend {
        // keeps nothing, so Raft replays the log from the start
        StmBackend::Log => (LoggingStm::new(committed).spawn(), None, 0),
        StmBackend::RocksDb => {
            let kv_path = Path::new(&cfg.data_dir).join(&cfg.id).join("kv");
            let stm = RocksDbKvStm::open(&kv_path, committed)?;
            let reader = stm.reader();
            let applied_len = stm.applied_len()?;
            (stm.spawn(), Some(reader), applied_len)
        }
    };
    Ok(stm)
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
