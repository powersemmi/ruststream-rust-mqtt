//! The live tests of the protocol the device variant speaks itself, against the stand.

mod buffers;
mod edges;
mod flow;
mod held;
mod roundtrip;
mod routing;
mod session;
mod shared_packet;
mod stalls;
mod told;

#[macro_use]
mod waits;

mod deadline;
mod ended;
mod flood;
