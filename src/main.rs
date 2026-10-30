mod conf;

use crate::conf::ElectdConfig;
use config::Config;

fn main() {
    let cfg: ElectdConfig = Config::builder()
        .add_source(::config::File::with_name("config"))
        .build()
        .expect("failed to find config file")
        .try_deserialize()
        .expect("failed to parse config file");

    println!("list of nodes: {:?}", cfg.nodes);
    println!("starting api on {}:{}", cfg.address, cfg.port);
}
