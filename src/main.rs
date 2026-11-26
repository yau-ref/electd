use std::net::SocketAddr;
use std::process::ExitCode;
use std::time::Duration;

use config::Config;
use electd::api::http::start_http_api;
use electd::conf::ElectdConfig;
use electd::io::util::{parse_node_addr, peers};
use electd::io::{event_stream, udp};
use electd::kv::KvCommand;
use electd::logger::init_logger;
use electd::node::Node;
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
    let transport = udp::transport::<KvCommand>(socket, peers(&cfg));
    let (committed, committed_stream) = event_stream::<Vec<KvCommand>>();
    let node = match Node::new(&cfg, transport, committed) {
        Ok(node) => node,
        Err(err) => {
            error!("failed to start node: {}", err);
            return ExitCode::FAILURE;
        }
    };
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
