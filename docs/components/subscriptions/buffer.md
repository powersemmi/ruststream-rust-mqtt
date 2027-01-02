---
sidebar_position: 5
title: Queue size
description: "How many messages wait for a handler, how to make room for more, and what happens to a QoS 0 message that finds none."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Queue size

The connection is always read: a `QoS` 0 message that finds no room is dropped, and a `QoS` 1 or 2 one is never dropped.

With a heap, the room is the queue of the subscription: 16 deliveries wait while the handler has not taken them.
[`buffer`](api:ruststream_rust_mqtt::MqttFilter::buffer) on the descriptor sets another number, and the room is taken when the subscription opens.
[`MqttTopic`](api:ruststream_rust_mqtt::MqttTopic::buffer) has the same step.
A `QoS` 1 or 2 delivery enters a full queue too, and the receive maximum of 32 that the session announces bounds how many do.

Without a heap, the room is the receive buffers of [`MqttState`](../broker/memory.md), shared by all subscriptions.
Their number is the `MESSAGES` of the type, 4 by default.

## How much room

Take room for as many messages as arrive while the handler works.

A subscription on a wildcard gets the retained value of every matching topic at once when it opens, and needs room for all of them.
Take twenty sensors under `sensors/+`, each with a retained value at `QoS` 0.

- With a heap, the subscription takes `.buffer(nonzero!(20))`.
  A handler that has already taken the first value leaves 19 places enough.
  A handler that has taken nothing yet loses one with 19, so 20 is the number to take.
- Without a heap, the broker takes `MqttState<21, 1024, 8>`: one buffer for each value and one the runner reads into.
  With `MqttState<20, 1024, 8>` a handler still busy with the first value loses one.

The rule without a heap is `MESSAGES` = retained values + 1, for a handler that is still busy with the first.
A quick handler may manage with fewer, and how many fewer depends on timing.
The retained values of all subscriptions add up, and so does every other delivery that waits or is in a handler's hand at the same time.

What is over the room is lost when it is `QoS` 0.
The log reports the first drop of a session with the subscription and the size, and then the total as it grows.
A message that has to arrive is published and read at [`QoS` 1](./qos.md).

## Example

The server keeps twenty settings of a valve retained under `valve-7/config/`.
The service has a heap and takes `.buffer(nonzero!(20))`; a device without one declares `MqttState<21, 1024, 8>` for the same settings.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/mqtt_subscriptions_buffer.rs#descriptor"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/mqtt_subscriptions_buffer.rs#descriptor"
```

</TabItem>
</Tabs>
