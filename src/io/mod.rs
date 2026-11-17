pub mod udp;
pub mod util;

use crate::raft::NodeOutput;
use crate::types::{Command, RaftMsg};
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use log::info;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

pub type TransportTask = BoxFuture<'static, Result<(), std::io::Error>>;

pub struct Transport<C> {
    /// nessages from peers
    pub inbox: BoxStream<'static, RaftMsg<C>>,
    /// nessages to peers
    pub outbox: mpsc::Sender<NodeOutput<C>>,
    /// inbox handler
    pub recv_loop: TransportTask,
    /// outbox handler
    pub send_loop: TransportTask,
}

pub fn event_stream<S: Send>() -> (mpsc::Sender<S>, ReceiverStream<S>) {
    // todo: replace magic number
    // todo: handle what happens when its empty
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

// todo: state machine output and handler should be somewhere else, not in io module
pub fn state_machine_output<C: Command>() -> (
    mpsc::Sender<Vec<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (stm_output, stm_output_stream) = event_stream::<Vec<C>>();
    let out_handler = handle_state_machine_output(stm_output_stream);
    (stm_output, out_handler)
}

async fn handle_state_machine_output<C: Command>(
    mut stm_output_stream: ReceiverStream<Vec<C>>,
) -> Result<(), std::io::Error> {
    while let Some(cmds) = stm_output_stream.next().await {
        // todo: apply to the state machine
        info!("\x1b[32mCommitted {:?}\x1b[0m", cmds);
    }

    Ok(())
}
