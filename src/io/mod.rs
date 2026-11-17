pub mod udp;

use crate::types::Command;
use futures::StreamExt;
use log::info;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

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
