use super::*;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::Notify;

/// Records what the driver called, in order.
#[derive(Default)]
struct Recorder {
    calls: Vec<String>,
    timers: Vec<Timer>,
    leave_after_frames: usize,
}

impl SessionHandler for Recorder {
    type Message = Vec<u8>;
    type MapEvent = u32;
    type MapEvents = broadcast::Receiver<u32>;
    type Event = &'static str;

    async fn before_event(
        &mut self,
        _io: &mut Io<'_, Vec<u8>, broadcast::Receiver<u32>>,
    ) -> Result<()> {
        Ok(())
    }

    async fn timers(&mut self) -> Vec<Timer> {
        self.timers.clone()
    }

    async fn on_takeover(&mut self, _io: &mut Io<'_, Vec<u8>, broadcast::Receiver<u32>>) -> Flow {
        self.calls.push("takeover".into());
        Flow::Leave
    }

    async fn on_frame(
        &mut self,
        io: &mut Io<'_, Vec<u8>, broadcast::Receiver<u32>>,
        frame: Vec<u8>,
    ) -> Flow {
        io.send.push(frame.clone());
        self.calls.push(format!("frame {}", frame[0]));
        let frames = self
            .calls
            .iter()
            .filter(|call| call.starts_with("frame"))
            .count();
        if frames >= self.leave_after_frames {
            Flow::Leave
        } else {
            Flow::Continue
        }
    }

    async fn on_event(
        &mut self,
        _io: &mut Io<'_, Vec<u8>, broadcast::Receiver<u32>>,
        event: &'static str,
    ) -> Flow {
        self.calls.push(format!("event {event}"));
        Flow::Continue
    }

    async fn on_map_event(
        &mut self,
        _io: &mut Io<'_, Vec<u8>, broadcast::Receiver<u32>>,
        event: u32,
    ) -> Flow {
        self.calls.push(format!("map {event}"));
        Flow::Continue
    }

    async fn on_timer(
        &mut self,
        _io: &mut Io<'_, Vec<u8>, broadcast::Receiver<u32>>,
        index: usize,
    ) -> Flow {
        self.calls.push(format!("timer {index}"));
        self.timers[index].at = None;
        if self.timers.iter().all(|timer| timer.at.is_none()) {
            Flow::Leave
        } else {
            Flow::Continue
        }
    }

    fn on_idle(&mut self, idle: Duration) {
        self.calls.push(format!("idle {}", idle.as_secs()));
    }

    async fn on_heartbeat(
        &mut self,
        _io: &mut Io<'_, Vec<u8>, broadcast::Receiver<u32>>,
        _sequence: u32,
    ) -> Flow {
        self.calls.push("heartbeat".into());
        Flow::Continue
    }
}

struct Mailbox(mpsc::UnboundedReceiver<&'static str>);

impl EventSource for Mailbox {
    type Event = &'static str;

    async fn recv(&mut self) -> Option<&'static str> {
        self.0.recv().await
    }
}

#[derive(Default, Clone)]
struct Takeover(Arc<Notify>);

impl Signal for Takeover {
    async fn wait(&self) {
        self.0.notified().await
    }
}

fn mailbox() -> (mpsc::UnboundedSender<&'static str>, Mailbox) {
    let (tx, rx) = mpsc::unbounded_channel();
    (tx, Mailbox(rx))
}

#[tokio::test]
async fn frames_are_handled_in_order_and_leave_ends_the_loop() {
    // Arrange
    let (frame_tx, mut frames) = mpsc::channel(8);
    for byte in [1u8, 2, 3] {
        frame_tx.send(Ok(vec![byte])).await.unwrap();
    }
    let (_events_tx, mut events) = mailbox();
    let takeover = Takeover::default();
    let clock = engine_clock::system_clock();
    let mut handler = Recorder {
        leave_after_frames: 3,
        ..Default::default()
    };
    let mut send = Vec::new();
    let mut map_events = None;

    // Act
    let result = drive(
        &mut handler,
        &mut send,
        &mut map_events,
        Sources {
            frames: &mut frames,
            events: &mut events,
            takeover: &takeover,
            clock: clock.as_ref(),
            idle: Duration::from_secs(60),
        },
    )
    .await;

    // Assert
    assert!(result.is_ok());
    let frames: Vec<&str> = handler
        .calls
        .iter()
        .map(String::as_str)
        .filter(|call| call.starts_with("frame"))
        .collect();
    assert_eq!(frames, ["frame 1", "frame 2", "frame 3"]);
    assert_eq!(send, [1, 2, 3]);
}

#[tokio::test]
async fn a_pending_takeover_wins_over_a_waiting_frame() {
    // Arrange
    let (frame_tx, mut frames) = mpsc::channel(8);
    frame_tx.send(Ok(vec![9])).await.unwrap();
    let (_events_tx, mut events) = mailbox();
    let takeover = Takeover::default();
    takeover.0.notify_one();
    let clock = engine_clock::system_clock();
    let mut handler = Recorder::default();
    let mut send = Vec::new();
    let mut map_events = None;

    // Act
    drive(
        &mut handler,
        &mut send,
        &mut map_events,
        Sources {
            frames: &mut frames,
            events: &mut events,
            takeover: &takeover,
            clock: clock.as_ref(),
            idle: Duration::from_secs(60),
        },
    )
    .await
    .unwrap();

    // Assert
    assert_eq!(handler.calls.first().map(String::as_str), Some("takeover"));
    assert!(!handler.calls.iter().any(|call| call.starts_with("frame")));
}

#[tokio::test]
async fn when_several_timers_are_due_the_first_listed_fires_first() {
    // Arrange: both deadlines have passed; the later deadline is listed first.
    let clock = engine_clock::controlled_clock_start_paused(Some(1_000));
    let now = clock.now();
    let (_frame_tx, mut frames) = mpsc::channel(8);
    let (_events_tx, mut events) = mailbox();
    let takeover = Takeover::default();
    let mut handler = Recorder {
        timers: vec![
            Timer::simulation(Some(now)),
            Timer::simulation(Some(now - Duration::from_millis(5))),
        ],
        ..Default::default()
    };
    let mut send = Vec::new();
    let mut map_events = None;

    // Act
    drive(
        &mut handler,
        &mut send,
        &mut map_events,
        Sources {
            frames: &mut frames,
            events: &mut events,
            takeover: &takeover,
            clock: clock.as_ref(),
            idle: Duration::from_secs(60),
        },
    )
    .await
    .unwrap();

    // Assert
    let timers: Vec<&str> = handler
        .calls
        .iter()
        .map(String::as_str)
        .filter(|call| call.starts_with("timer"))
        .collect();
    assert_eq!(timers, ["timer 0", "timer 1"]);
}

#[tokio::test]
async fn mailbox_and_map_events_reach_the_handler() {
    // Arrange
    let (frame_tx, mut frames) = mpsc::channel(8);
    let (events_tx, mut events) = mailbox();
    events_tx.send("hello").unwrap();
    let (map_tx, map_rx) = broadcast::channel(4);
    map_tx.send(7).unwrap();
    let takeover = Takeover::default();
    let clock = engine_clock::system_clock();
    let mut handler = Recorder {
        leave_after_frames: 1,
        ..Default::default()
    };
    let mut send = Vec::new();
    let mut map_events = Some(map_rx);
    let ender = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        frame_tx.send(Ok(vec![1])).await.unwrap();
    });

    // Act
    drive(
        &mut handler,
        &mut send,
        &mut map_events,
        Sources {
            frames: &mut frames,
            events: &mut events,
            takeover: &takeover,
            clock: clock.as_ref(),
            idle: Duration::from_secs(60),
        },
    )
    .await
    .unwrap();
    ender.await.unwrap();

    // Assert
    let event_index = handler.calls.iter().position(|call| call == "event hello");
    let map_index = handler.calls.iter().position(|call| call == "map 7");
    assert!(
        event_index.is_some() && map_index.is_some(),
        "{:?}",
        handler.calls
    );
    assert!(event_index < map_index, "the mailbox outranks map events");
}

#[tokio::test(start_paused = true)]
async fn a_silent_client_hits_the_idle_limit() {
    // Arrange
    let (_frame_tx, mut frames) = mpsc::channel::<std::result::Result<Vec<u8>, String>>(8);
    let (_events_tx, mut events) = mailbox();
    let takeover = Takeover::default();
    let clock = engine_clock::system_clock();
    let mut handler = Recorder::default();
    let mut send = Vec::new();
    let mut map_events = None;

    // Act
    drive(
        &mut handler,
        &mut send,
        &mut map_events,
        Sources {
            frames: &mut frames,
            events: &mut events,
            takeover: &takeover,
            clock: clock.as_ref(),
            idle: Duration::from_secs(5),
        },
    )
    .await
    .unwrap();

    // Assert
    assert_eq!(handler.calls.last().map(String::as_str), Some("idle 5"));
    let heartbeats = handler
        .calls
        .iter()
        .filter(|call| *call == "heartbeat")
        .count();
    assert!(
        (5..=6).contains(&heartbeats),
        "one heartbeat per second: {heartbeats}"
    );
}

/// Records each `write` call separately, like a message-per-write transport.
#[derive(Default)]
struct MessageWriter(Vec<Vec<u8>>);

impl tokio::io::AsyncWrite for MessageWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.0.push(buf.to_vec());
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn each_queued_frame_reaches_the_transport_as_its_own_write() {
    // Arrange: a handler that queues two frames per client frame.
    let (frame_tx, mut frames) = mpsc::channel(8);
    frame_tx.send(Ok(vec![1, 1])).await.unwrap();
    frame_tx.send(Ok(vec![2, 2])).await.unwrap();
    let (_events_tx, mut events) = mailbox();
    let takeover = Takeover::default();
    let clock = engine_clock::system_clock();
    let mut handler = Recorder {
        leave_after_frames: 2,
        ..Default::default()
    };
    let mut send = MessageWriter::default();
    let mut map_events = None;

    // Act
    drive(
        &mut handler,
        &mut send,
        &mut map_events,
        Sources {
            frames: &mut frames,
            events: &mut events,
            takeover: &takeover,
            clock: clock.as_ref(),
            idle: Duration::from_secs(60),
        },
    )
    .await
    .unwrap();

    // Assert: one write per frame, in order, never merged.
    assert_eq!(send.0, [vec![1, 1], vec![2, 2]]);
}

/// Encodes to `[tag, tag]`, so the test sees what the driver encoded.
struct Tagged(u8);

impl Encode for Tagged {
    fn encode(self) -> Vec<u8> {
        vec![self.0, self.0]
    }
}

#[test]
fn an_outbox_encodes_each_message_into_its_own_write() {
    // Arrange
    let mut outbox = Outbox::new();
    outbox.push(Tagged(1));
    outbox.push(Tagged(2));
    let mut writer = MessageWriter(Vec::new());

    // Act
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(outbox.deliver(&mut writer))
        .unwrap();

    // Assert
    assert_eq!(writer.0, [vec![1, 1], vec![2, 2]]);
    assert!(outbox.is_empty());
}

#[test]
fn appending_an_outbox_keeps_both_orders_and_empties_the_source() {
    // Arrange
    let mut first = Outbox::new();
    first.push(1);
    let mut second = Outbox::new();
    second.push(2);
    second.push(3);

    // Act
    first.append(&mut second);

    // Assert
    assert_eq!(first.messages(), [1, 2, 3]);
    assert!(second.is_empty());
}

#[tokio::test]
async fn a_lagging_map_subscriber_skips_what_it_lost() {
    // Arrange: a two-event channel that four events overran.
    let (map_tx, mut map_rx) = broadcast::channel(2);
    for event in 1..=4u32 {
        map_tx.send(event).unwrap();
    }

    // Act
    let first = EventSource::recv(&mut map_rx).await;
    drop(map_tx);
    let rest = (
        EventSource::recv(&mut map_rx).await,
        EventSource::recv(&mut map_rx).await,
    );

    // Assert: 1 and 2 were lost; a closed channel ends the source.
    assert_eq!(first, Some(3));
    assert_eq!(rest, (Some(4), None));
}

/// A map whose next event is always ready: a map busier than its session.
struct Flood(u32);

impl EventSource for Flood {
    type Event = u32;

    async fn recv(&mut self) -> Option<u32> {
        self.0 += 1;
        Some(self.0)
    }
}

/// Counts what runs while the map floods; leaves after `leave_after` events.
#[derive(Default)]
struct Flooded {
    events: u32,
    ticks: u32,
    heartbeats: u32,
    /// The timer never catches up: it is due again at once.
    timer_always_due: bool,
    timer_at: Option<Instant>,
    leave_after: u32,
    longest_timer_run: u32,
    timer_run: u32,
}

impl SessionHandler for Flooded {
    type Message = Vec<u8>;
    type MapEvent = u32;
    type MapEvents = Flood;
    type Event = &'static str;

    async fn before_event(&mut self, _io: &mut HandlerIo<'_, Self>) -> Result<()> {
        Ok(())
    }

    async fn timers(&mut self) -> Vec<Timer> {
        vec![Timer::wall(self.timer_at)]
    }

    async fn on_takeover(&mut self, _io: &mut HandlerIo<'_, Self>) -> Flow {
        Flow::Leave
    }

    async fn on_frame(&mut self, _io: &mut HandlerIo<'_, Self>, _frame: Vec<u8>) -> Flow {
        Flow::Continue
    }

    async fn on_event(&mut self, _io: &mut HandlerIo<'_, Self>, _event: &'static str) -> Flow {
        Flow::Continue
    }

    async fn on_map_event(&mut self, _io: &mut HandlerIo<'_, Self>, _event: u32) -> Flow {
        self.events += 1;
        self.timer_run = 0;
        // Each event costs real time, as a busy game's does.
        tokio::time::sleep(Duration::from_millis(1)).await;
        if self.events >= self.leave_after {
            Flow::Leave
        } else {
            Flow::Continue
        }
    }

    async fn on_timer(&mut self, _io: &mut HandlerIo<'_, Self>, _index: usize) -> Flow {
        self.ticks += 1;
        self.timer_run += 1;
        self.longest_timer_run = self.longest_timer_run.max(self.timer_run);
        if !self.timer_always_due {
            self.timer_at = None;
        }
        Flow::Continue
    }

    fn on_idle(&mut self, _idle: Duration) {}

    async fn on_heartbeat(&mut self, _io: &mut HandlerIo<'_, Self>, _sequence: u32) -> Flow {
        self.heartbeats += 1;
        Flow::Continue
    }
}

async fn drive_flooded(handler: &mut Flooded) {
    let (_frame_tx, mut frames) = mpsc::channel(8);
    let (_events_tx, mut events) = mailbox();
    let takeover = Takeover::default();
    let clock = engine_clock::system_clock();
    let mut send = Vec::new();
    let mut map_events = Some(Flood(0));
    drive(
        handler,
        &mut send,
        &mut map_events,
        Sources {
            frames: &mut frames,
            events: &mut events,
            takeover: &takeover,
            clock: clock.as_ref(),
            idle: Duration::from_secs(60),
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_map_that_never_goes_quiet_does_not_stop_the_timers() {
    // Arrange
    let mut handler = Flooded {
        timer_at: Some(Instant::now()),
        leave_after: 100,
        ..Default::default()
    };

    // Act
    drive_flooded(&mut handler).await;

    // Assert
    assert_eq!(handler.ticks, 1);
}

#[tokio::test]
async fn a_map_that_never_goes_quiet_does_not_stop_the_heartbeat() {
    // Arrange
    let mut handler = Flooded {
        leave_after: 1_300,
        ..Default::default()
    };

    // Act
    drive_flooded(&mut handler).await;

    // Assert
    assert!(handler.heartbeats >= 1);
}

#[tokio::test]
async fn a_timer_that_never_catches_up_does_not_stop_the_events() {
    // Arrange
    let mut handler = Flooded {
        timer_at: Some(Instant::now()),
        timer_always_due: true,
        leave_after: 100,
        ..Default::default()
    };

    // Act
    drive_flooded(&mut handler).await;

    // Assert
    assert_eq!(handler.events, 100);
    assert!(handler.longest_timer_run <= MAX_TIMER_TURNS);
}
