use std::collections::HashMap;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct ElectdConfig {
    pub http_api_port: u16,
    pub id: String,
    pub nodes: HashMap<String, String>,
}
