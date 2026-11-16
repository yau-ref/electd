use std::collections::HashMap;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct ElectdConfig {
    // each node keeps its data in `<data_dir>/<id>`
    pub data_dir: String,
    pub http_api_port: u16,
    pub id: String,
    pub nodes: HashMap<String, String>,
}
