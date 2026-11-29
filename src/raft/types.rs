use std::fmt::Debug;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::Serialize;

pub type Term = u32;
pub type LogIndex = u64;
pub type NodeId = Arc<str>;

pub trait Command: Clone + Debug + Serialize + DeserializeOwned + Send + 'static {}

// Blanket impl: any type with these traits is a Command automatically.
impl<T> Command for T where T: Clone + Debug + Serialize + DeserializeOwned + Send + 'static {}

/// newly committed commands sent to the state machine
#[derive(Clone, Debug, PartialEq)]
pub struct Committed<C> {
    pub commit_len: LogIndex,
    pub commands: Vec<C>,
}
