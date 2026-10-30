mod api;
mod conf;
mod logger;
mod raft;
mod stm;

use crate::api::http::start_http_api;
use crate::conf::ElectdConfig;
use crate::logger::init_logger;
use crate::raft::{Event, act, event_stream};
use config::Config;
use log::{error, info};
use tokio;

// Client address and endpoint
//
struct SharedState {}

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

    let (sender, msgs) = event_stream();

    // Any task that owns `sender` can put events into the stream.
    sender
        .send(Event::Msg(()))
        .await
        .expect("event stream receiver stopped");

    act(msgs).await;

    match start_http_api(&cfg.address, cfg.port).await {
        Ok(_) => info!("http api stopped"),
        Err(err) => error!("http api failed: {}", err),
    }
}
