use std::collections::HashMap;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct ElectdConfig {
    pub address: String,
    pub port: u16,
    pub id: String,
    pub nodes: HashMap<String, String>,
}
