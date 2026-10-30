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

    let (sender, msgs) = event_stream::<String>();

    let udp = tokio::net::UdpSocket::bind("localhost:8888").await.unwrap();

    let mut buf = [0; 1024];
    loop {
        let (len, addr) = udp.recv_from(&mut buf).await.unwrap();
        let buf = buf[0..len].to_vec();
        println!("msg = {}", String::from_utf8(buf).unwrap());
        udp.send_to("hi!".as_bytes(), addr).await.unwrap();
    }

    let result = tokio::try_join!(act(msgs), start_http_api(&cfg.address, cfg.port, sender));
    result.expect("failed");
    // match result {
    // Ok(_) => info!("http api stopped"),
    // Err(err) => error!("http api failed: {}", err),
    // }
}
