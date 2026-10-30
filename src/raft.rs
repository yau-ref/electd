use futures;
use futures::Stream;
use tokio::time::{Duration, Instant, interval};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::IntervalStream;

const DEFAULT_INTERVAL_MILLIS: u64 = 2000;

#[derive(Debug)]
enum Event {
    Tick,
    Msg,
}

fn tick_stream() -> IntervalStream {
    let interval = interval(Duration::from_millis(DEFAULT_INTERVAL_MILLIS));
    let x: IntervalStream = IntervalStream::new(interval);
    // x.map(|z| Event::Tick);
    x
}

pub async fn act() {
    let ticks = tick_stream().map(|_| Event::Tick);
    let remote = tick_stream().map(|_| Event::Msg);

    let mut events = futures::stream::select(ticks, remote);

    loop {
        if let Some(x) = events.next().await {
            println!("Event = {:?}", x);
        }
    }
}
