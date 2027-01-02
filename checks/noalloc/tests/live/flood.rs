//! The runner under a socket that always has a packet: its ping timer and its command queue still
//! get their turn. The network is in memory, its flood is counted in packets, and its clock rings
//! by that count.

use core::cell::Cell;
use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex};

use embedded_io_async::{ErrorType, Read, Write};
use futures::{StreamExt, poll};
use ruststream::{Broker, Settle, Subscriber, SubscriptionSource};
use ruststream_rust_mqtt::{MqttBroker, MqttConfig, MqttTopic, Network};

use super::waits::STEPS;
use crate::support::{publish_packet, state};

const PINGREQ: u8 = 0xC0;
const PUBACK: u8 = 0x40;
const SUBSCRIBE: u8 = 0x82;

/// How many packets one flood holds.
const FLOOD: usize = 2_000;

thread_local! {
    /// Whether a timer of the network is due. Each test runs its runner on its own thread.
    static DUE: Cell<bool> = const { Cell::new(false) };
    /// The flood packet after which they are.
    static DUE_AFTER: Cell<usize> = const { Cell::new(usize::MAX) };
}

/// What the server holds for the client, and what it heard.
#[derive(Default)]
struct Server {
    inbox: VecDeque<u8>,
    /// The flood packets still to come.
    left: usize,
    /// The flood packets read.
    read: usize,
    /// The type of each packet written, with the flood packets read by then.
    heard: Vec<(u8, usize)>,
}

#[derive(Clone, Default)]
struct Socket(Arc<Mutex<Server>>);

impl Socket {
    fn server<Output>(&self, act: impl FnOnce(&mut Server) -> Output) -> Output {
        act(&mut self.0.lock().expect("the server"))
    }

    /// The flood packets read before the client wrote its first packet of `kind`.
    fn first(&self, kind: u8) -> Option<usize> {
        self.server(|server| {
            let found = server.heard.iter().find(|(heard, _)| *heard == kind);
            found.map(|(_, read)| *read)
        })
    }
}

impl ErrorType for Socket {
    type Error = io::Error;
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>> {
        poll_fn(move |_| {
            self.server(|server| {
                if server.inbox.is_empty() && server.left > 0 {
                    server.left -= 1;
                    server.read += 1;
                    if server.read == DUE_AFTER.get() {
                        DUE.set(true);
                    }
                    // A `QoS` 0 PUBLISH to a topic nothing is subscribed to.
                    server.inbox.extend([0x30, 5, 0, 1, b'x', 0, 7]);
                }
                let len = buf.len().min(server.inbox.len());
                for (to, from) in buf.iter_mut().zip(server.inbox.drain(..len)) {
                    *to = from;
                }
                if len == 0 {
                    Poll::Pending
                } else {
                    Poll::Ready(Ok(len))
                }
            })
        })
    }
}

impl Write for Socket {
    async fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.server(|server| server.heard.push((buf[0], server.read)));
        Ok(buf.len())
    }

    async fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Flooded(Option<Socket>);

impl Network for Flooded {
    type Stream<'net> = Socket;
    type Error = io::Error;

    async fn connect(&mut self, _: &str, _: u16) -> io::Result<Socket> {
        self.0
            .take()
            .ok_or_else(|| io::ErrorKind::ConnectionRefused.into())
    }

    fn sleep(_: Duration) -> impl Future<Output = ()> {
        // One timer rings for one ring: the next one waits for the count again.
        poll_fn(|_| {
            if DUE.replace(false) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
    }
}

/// A server whose CONNACK waits to be read.
fn server() -> Socket {
    let socket = Socket::default();
    socket.server(|server| server.inbox.extend([0x20, 3, 0, 0, 0]));
    socket
}

/// Polls the runner until the whole flood is read.
macro_rules! flood {
    ($runner:ident, $socket:ident) => {{
        $socket.server(|server| server.left = FLOOD);
        let mut steps = 0;
        while $socket.server(|server| server.left > 0) {
            assert!(poll!(&mut $runner).is_pending());
            steps += 1;
            assert!(steps < STEPS, "the flood is never read");
        }
        for _ in 0..4 {
            assert!(poll!(&mut $runner).is_pending());
        }
    }};
}

/// The server closes a session it hears nothing from, however much it is sending itself.
#[tokio::test]
async fn a_ping_goes_out_under_an_unbroken_flood() {
    let socket = server();
    let (broker, runner) =
        MqttBroker::new(state::<4, 128, 4>(), MqttConfig::new("mqtt://server:1883"));
    let mut runner = pin!(runner.run(Flooded(Some(socket.clone()))));
    let _connected = drive!(runner, broker.connect(), "the broker connects").expect("it connects");

    // The keep-alive timer comes due a hundred packets into the flood.
    DUE_AFTER.set(100);
    flood!(runner, socket);
    let read = socket.first(PINGREQ).expect("a PINGREQ");
    assert!(
        read < 200,
        "the PINGREQ left after {read} packets of the flood"
    );
}

/// A handler's acknowledgement is a command of the runner, and the flood must not outlast it.
#[tokio::test]
async fn an_acknowledgement_goes_out_under_an_unbroken_flood() {
    let socket = server();
    let (broker, runner) =
        MqttBroker::new(state::<4, 128, 4>(), MqttConfig::new("mqtt://server:1883"));
    let mut runner = pin!(runner.run(Flooded(Some(socket.clone()))));
    let connected = drive!(runner, broker.connect(), "the broker connects").expect("it connects");

    let mut opening = pin!(MqttTopic::new("jobs").subscribe(&connected));
    let mut steps = 0;
    while socket.first(SUBSCRIBE).is_none() {
        assert!(poll!(&mut opening).is_pending());
        assert!(poll!(&mut runner).is_pending());
        steps += 1;
        assert!(steps < STEPS, "no SUBSCRIBE");
    }
    // The first identifiers of a session are the first of the client: 1 for the packet and 1 for
    // the subscription.
    socket.server(|server| {
        server.inbox.extend([0x90, 4, 0, 1, 0, 1]);
        server
            .inbox
            .extend(publish_packet("jobs", &[1], Some(1), &[0]));
    });
    let mut subscriber = drive!(runner, opening, "the subscription opens").expect("it opens");
    let mut deliveries = pin!(subscriber.stream());
    let delivery = drive!(runner, deliveries.next(), "the delivery arrives")
        .expect("the stream is open")
        .expect("the delivery");

    let mut ack = pin!(delivery.ack());
    assert!(poll!(&mut ack).is_ready(), "the command queue takes it");
    flood!(runner, socket);
    let read = socket.first(PUBACK).expect("a PUBACK");
    assert!(
        read < 100,
        "the PUBACK left after {read} packets of the flood"
    );
}
