use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct ElectdConfig {
    pub address: String,
    pub port: u16,
    pub nodes: Vec<String>,
}
