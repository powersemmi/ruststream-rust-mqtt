---
sidebar_position: 3
title: MqttState
description: "MqttState is the memory of a device broker: three numbers fix how many deliveries are held at once, the largest packet and how many subscriptions are open."
---

# MqttState

[`MqttState`](api:ruststream_rust_mqtt::MqttState) is the memory a broker of the device variant owns: the receive buffers a delivery borrows from, the send buffers a publish is encoded into, the table of subscriptions and the channels between the handles and the runner.
It is one value of known size that the board declares as a `static`, so nothing is allocated, at startup or per message.

Three numbers fix its size, and they are the type's parameters: `MqttState<MESSAGES, PACKET, SUBSCRIPTIONS>` with the defaults 4, 1024 and 8.
The broker, its runner and its deliveries carry the same three numbers, and a broker over the defaults is named `MqttBroker` alone.

`MESSAGES` is the number of receive buffers.
A delivery holds one from its arrival until its handler settles it or drops it, so this is how many deliveries wait or are in hand at once.
The connection is always read, also while every buffer is held.
A `QoS` 0 delivery that finds no buffer is dropped, and a `QoS` 1 or 2 one takes the buffer of a queued `QoS` 0 delivery, which is dropped.
`QoS` 1 and 2 are never dropped, because the receive maximum bounds them.
A server that sends more of them than that ends the session with [`MqttError::ReceiveMaximumExceeded`](api:ruststream_rust_mqtt::MqttError::ReceiveMaximumExceeded).
The log reports the first drop with the subscription, the size and `MESSAGES`, and the total as it grows.
A device whose handlers are slow, or that acknowledge late, takes more buffers.
[Queue size](../subscriptions/buffer.md#how-much-room) gives the calculation.

One buffer is always the runner's, to read the next packet into, and the rest are halved between the server and the handlers:

`1 + receive maximum + QoS 0 in handlers = MESSAGES`

The receive maximum is how many `QoS` 1 and 2 deliveries the session lets the server keep in flight.
`QoS` 0 in handlers is `(MESSAGES - 1) / 2`, rounded down, and the receive maximum is the rest.

| `MESSAGES` | receive maximum | `QoS` 0 in handlers |
|---|---|---|
| 3 | 1 | 1 |
| 4 | 2 | 1 |
| 8 | 4 | 3 |

With four buffers, `QoS` 0 is handled one at a time, however many handlers there are.
So with three or four buffers, a handler of a `QoS` 0 message that waits for a `QoS` 0 message of another subscription never gets it.
Five buffers are enough for that, and so are three when the handler's own message is `QoS` 1.
A service that needs more names a larger `MESSAGES`.
The minimum is three: one buffer to read into, one for the server and one for a handler.

`PACKET` is the size in bytes of each receive buffer and each send buffer, so it is the largest packet in either direction.
The session announces it to the server as its maximum packet size, and the server never sends a larger one.
A publish that does not fit is refused before it is sent, and the message is handed back to the caller.
The packet holds the fixed header, the topic and the properties besides the payload, so the largest payload is smaller than `PACKET`.
The minimum is 64.

`SUBSCRIPTIONS` is how many subscriptions are open at once, one for each mounted descriptor.
The minimum is one.

A PUBLISH that reaches several subscriptions takes one receive buffer, whatever their number, and each of them reads it.
The memory it takes is about `(MESSAGES + 2) * PACKET` bytes, the two being the send buffers, plus a small part for each subscription and each message.
The numbers are checked when the state is built, in a `const` context, so a value below a minimum does not compile.

## Example

Six deliveries of up to 512 bytes and four subscriptions, about 4 KiB of the board's RAM.
More frames than buffers pass through it, because a settled buffer returns to the broker.

{/* single-form: the memory is a type and a static, which have no macro form */}
```rust reference="examples/device/device_memory.rs#state"
```
