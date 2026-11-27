mod logging;
mod rocks_kv;

pub use logging::LoggingStm;
pub use rocks_kv::RocksDbKvStm;

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Debug, thiserror::Error)]
pub enum StmError {
    #[error("state machine backend failed: {0}")]
    Backend(BoxError),
}
