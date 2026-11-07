mod api;
mod conf;
mod logger;
mod raft;
mod stm;
mod types;

use crate::api::http::start_http_api;
use crate::conf::ElectdConfig;
use crate::logger::init_logger;
use crate::raft::{Raft, event_stream};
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
    let (sender, msgs) = event_stream::<String>();

    let mut raft = Raft::new(&cfg).await;

    let result = tokio::try_join!(
        raft.act(msgs.boxed()),
        // start_http_api(&cfg.address, cfg.port, sender)
    );
    result.expect("failed");
}
