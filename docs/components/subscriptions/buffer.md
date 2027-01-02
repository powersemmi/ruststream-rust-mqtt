---
sidebar_position: 5
title: Queue size
description: "buffer sets how many deliveries a subscription holds while its handler has not taken them: 16 by default."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Queue size

A subscription holds 16 deliveries while its handler has not taken them.
[`buffer`](api:ruststream_rust_mqtt::MqttFilter::buffer) on the descriptor sets another number, and the room is taken when the subscription opens.
[`MqttTopic`](api:ruststream_rust_mqtt::MqttTopic::buffer) has the same step.

A full queue stops the reading of the connection until the handler takes a delivery.
While the server's answer is awaited, which is the case while the app opens its later subscriptions, the reading goes on.
A delivery of QoS 0 that does not fit is then dropped and logged.

A subscription that receives retained messages needs one place for each of them at QoS 0.
The other way is to publish and read them at [QoS 1](./qos.md), where what does not fit waits its turn.

## Example

The server keeps twenty settings of a valve retained under `valve-7/config/`.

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
