use futures::{Stream, StreamExt, stream::BoxStream};
use std::fmt::Debug;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

const DEFAULT_INTERVAL_MILLIS: u64 = 2000;

#[derive(Debug)]
pub enum Event<Context> {
    Tick,
    Msg(Context),
}

fn tick_stream() -> IntervalStream {
    let interval = interval(Duration::from_millis(DEFAULT_INTERVAL_MILLIS));
    IntervalStream::new(interval)
}

pub type EventStream = BoxStream<'static, Event<()>>;

pub fn event_stream<S: Send>() -> (mpsc::Sender<Event<S>>, ReceiverStream<Event<S>>) {
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

pub async fn act<Context, Events>(msgs: Events) -> Result<(), std::io::Error>
where
    Context: Debug,
    Events: Stream<Item = Event<Context>> + Unpin,
{
    let ticks = tick_stream().map(|_| Event::Tick);
    let mut events = futures::stream::select(ticks, msgs);
    while let Some(event) = events.next().await {
        println!("Event = {:?}", event);
    }
    // todo: add proper error handling
    Ok(())
}
