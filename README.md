# ebus-sdk

[![PyPI](https://img.shields.io/pypi/v/ebus-sdk)](https://pypi.org/project/ebus-sdk/)
[![CI](https://github.com/electrification-bus/python-sdk/actions/workflows/lint.yml/badge.svg)](https://github.com/electrification-bus/python-sdk/actions/workflows/lint.yml)
[![Python versions](https://img.shields.io/pypi/pyversions/ebus-sdk.svg)](https://pypi.org/project/ebus-sdk/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Python SDK for the [Electrification Bus (eBus)](https://ebus.energy) integration framework, which adopts and supports the [Homie Convention](https://homieiot.github.io).

## Installation

```bash
pip install ebus-sdk
```

## Quick Start

### Device Role

Create a Homie device that publishes sensor data:

```python
from ebus_sdk import Device, Node, PropertyDatatype, Unit

# Create device
device = Device('my-device-id', name='My Sensor', mqtt_cfg={
    'host': 'mqtt.example.com',
    'port': 1883
})

# Add a node with properties
node = device.add_node_from_dict({
    'id': 'sensors',
    'name': 'Sensors',
    'type': 'sensor'
})

# Add a temperature property
temp = node.add_property_from_dict({
    'id': 'temperature',
    'name': 'Temperature',
    'datatype': PropertyDatatype.FLOAT,
    'unit': Unit.DEGREE_CELSIUS
})

# Start and publish
device.start_mqtt_client()
temp.set_value(23.5)
```

#### Resilient connect

Constructing a `Device` never blocks or fails just because the broker is momentarily unreachable (startup, restart, a network blip). The connection is opened asynchronously on the network loop that `start_mqtt_client()` starts, and retried with backoff until the broker appears; when it connects, the SDK publishes the device's complete state (`$state`, `$description`, nodes, and property values), so a device built against a down broker comes up fully published rather than half-published. That connect-time republish is never gated by the unchanged-value skip described below: it forces every property value, so a broker whose retained store is empty is fully repopulated. You can publish before the link is up (values are retained and re-published on connect), or gate on `device.is_connected()` if you must not publish until connected. A genuinely bad configuration (a malformed `mqtt_cfg` or an unreadable TLS certificate) still fails fast: it raises out of the `Device(...)` constructor rather than leaving a silent, dead publisher.

#### Transport-free construction

A `Device` tree can also be built with no transport at all: pass `mqtt_cfg=None` (the default) and the tree composes `$description`, resolves ids and topics, and holds property values without opening a socket: useful for tests and for deriving the wire schema offline. (A host that wants to *publish* an eBus tree through its own connected client uses bring-your-own-transport, below, not this.) `mqtt_cfg={}` still connects on the transport's defaults; only `None` skips the connection. Children attach to a transport-free root exactly as they do to a connected one.

#### Bring-your-own-transport

A host that already owns its MQTT connection can publish an eBus device tree through it instead of letting the SDK open its own: pass a pre-built client as `Device(..., mqttc=client)` (root-only, mutually exclusive with `mqtt_cfg=`). The SDK uses the client as-is and never `start()`s or `stop()`s it: the caller owns its lifecycle and event loop. This is the producer-side mirror of `Controller(mqttc=...)`, and the case it exists for is a host like Home Assistant, whose MQTT integration is `single_config_entry` (a second SDK-owned connection is not an option) and forbids background threads.

Inject the client before it connects, then wire the two Homie-correctness pieces the SDK can only set through its own connect path: the Last Will, and the whole-tree republish on (re)connect.

```python
client = my_host_mqtt_client()                 # created, not yet connected
device = Device('panel-1', type='...', mqttc=client)

client.set_will(**device.will())               # LWT ($state=lost, tree QoS, retained); must precede connect
client.on_connect(device.refresh_tree)         # re-announce the retained tree on every (re)connect
client.connect()                               # host connects on its own loop
```

`device.will()` returns the tree's Last Will descriptor and `device.refresh_tree()` republishes the whole tree; the `set_will` / `on_connect` / `connect` calls above are illustrative of your host's own MQTT API. Property values publish once the client is connected (the SDK gates on `is_connected()`, not on its own `start()`, which a caller-driven client never calls). `device.stop()` publishes a final retained `$state=disconnected` for every device in the tree through the client and returns immediately, without flushing or closing it; `device.stop(announce=False)` publishes nothing, for a caller that published its own final state first (see `declare_lost()` below), and that caller then drops the connection without a clean DISCONNECT so the will fires. `on_disconnect=` is inert for an injected client; register disconnect handling on your own client.

For the inbound direction, if the tree has settable properties whose callbacks are async coroutines, pass `Device(async_loop=<your event loop>)`: inbound `/set` arrives on the transport's network thread, and this schedules the callback onto your loop (set once for the whole tree, not per property). A synchronous callback runs inline and needs no loop.

**Running the transport on your own event loop.** Injecting a client answers *which* connection to publish through, but paho's network loop still has to be pumped somewhere, and by default that is a background thread. For a host that forbids one, `ebus-mqtt-client` 0.4.0 provides a loop-native alternative: `MqttClient.asyncio_driver(loop=None)` returns a driver that pumps the network loop on your asyncio loop (paho socket hooks plus a periodic `loop_misc`) rather than paho's thread, so all MQTT I/O runs on the host's loop. Use it instead of `start()`, not alongside it: the two are mutually exclusive per client.

```python
client = MqttClient.from_config(mqtt_cfg)
driver = client.asyncio_driver()               # call from within a running loop, or pass loop=
await driver.start()                           # connects and pumps on your loop
device = Device('panel-1', type='...', mqttc=client)
...
await driver.stop()
```

The driver module loads lazily and imports only the standard library plus paho, so a thread-mode consumer (or a constrained build such as a Yocto image) never loads it.

**A transport must preserve publish order.** `MqttDeviceTransport` says nothing about ordering, because the two transports the SDK ships with cannot violate it: paho's own thread and `asyncio_driver` both pump one client, so publishes reach the wire in the order they were made. A transport written against the protocol directly need not. In particular, one that starts a task per `publish()` hands ordering to the scheduler.

That matters because ordering is a guarantee the SDK maintains on your behalf. A device publishes its `$description` before the `$state=ready` that vouches for it, and `refresh_tree()` publishes a device's own `$state` after the children it announces (this is what 0.18.1 fixed). Those orderings are quality-of-implementation, not protocol: a consumer must never *depend* on them, and [`doc/consuming-a-homie-tree.md`](doc/consuming-a-homie-tree.md) says so at length, because publish order does not survive retention. But a consumer that is already subscribed does see them, and dropping them silently makes a producer worse for no benefit.

So if your transport hands work onward rather than publishing inline (an `MqttDeviceTransport` over a natively-async client, say, where `publish()` enqueues and returns), **drain a single queue in order** rather than dispatching each publish independently. The failure is invisible in testing: it holds by luck under a fast broker and breaks under a slow first publish.

`publish()` returning without having reached the wire is otherwise entirely legitimate: the protocol types every return as `object` precisely because the SDK discards them. It does mean teardown needs a drain point of your own, because `Device.stop()` publishes the final `$state` and returns without flushing. Close the queue before closing the client, or that last message is lost behind it. The same obligation applies to `declare_lost()`, which queues the `lost` and returns; its `True` return means "queued, now drain", `False` means "already lost, nothing to wait for".

**A producer should own its MQTT connection.** The example above owns a *dedicated* client and connects it itself, so the SDK's Last Will (`$state=lost` on an ungraceful death) works normally: prefer this for any producer whose liveness matters. A *shared* connection owned by a host (Home Assistant is the archetype: one connection, up before your code loads, its single will already spent on the host's own) **cannot carry an eBus will**, because MQTT allows one will per connection. A producer publishing through such a connection therefore never signals ungraceful death: a crash leaves a stale retained `$state=ready`, and consumers render a dead device as alive. Reconnect is still handled (wire `refresh_tree()` to the host's reconnect callback and gate on `is_connected()`), but permanent death is not, and there is no portable substitute (a host that owns the connection also will not forward the MQTT 5 publish properties that would let `$state` expire). So do not publish a liveness-bearing device through a connection you do not own: if a host environment forbids a dedicated connection, run the producer as a **separate adapter** with its own connection rather than borrowing the host's. (The injected-client seam is still the right tool for the *consumer* role, `Controller(mqttc=...)`, which has no `$state` and no will to lose, and for tests.)

#### Announcing death: the three teardowns

A device has three ways to stop, and they mean different things to a consumer rendering `$state` into availability:

| Teardown | `$state` left retained | How |
| --- | --- | --- |
| Graceful shutdown | `disconnected` on every device in the tree | `device.stop()` |
| Ungraceful death (crash, power loss) | `lost` | the Last Will, which fires only on an *unclean* disconnect |
| Deliberate death | `lost` | `device.declare_lost()` |

The third is for a producer that knows it is failing: a fatal error handler, a supervisor about to kill it, hardware that has gone away, or a simulator acting the part. `disconnected` would tell consumers the shutdown was orderly and expected, which is a lie.

```python
device.declare_lost()          # root's $state=lost, published and (owned path) flushed
device.stop(announce=False)    # drop the connection without a clean DISCONNECT; the will re-asserts `lost`
```

`declare_lost()` is **tree-level**, like `will()` and `stop()`: it publishes the *root's* `$state`, which per the Homie 5 effective-state rule makes every descendant lost too, and it publishes exactly the topic and payload `will()` describes so the two paths cannot drift. To mark one device lost (a proxy whose single upstream vanished), use `set_state(DeviceState.LOST)` on that device instead.

It moves the state and publishes it together, and the move is unconditional: publishing a state the `Device` does not hold is how a later `refresh_tree()` silently republishes `ready` over it. It returns whether `$state` actually moved, the same convention as `set_state`: on an injected transport, a `True` from a connected tree is your cue to drain, and `False` means the root was already lost. It is not a delivery signal and cannot be one there. Publishing is skipped entirely when the broker is unreachable (the state still moves, and the next connect republishes it), so `True` does not by itself prove anything was queued. It does not stop the client.

`stop()` publishes `disconnected` for every device in the tree, descendants first and the root last, before its clean disconnect: Homie 5 requires each device to send `disconnected` before cleanly disconnecting, and the root-to-child cascade covers only `lost`. `stop(announce=False)` publishes nothing, so it does not disconnect cleanly either: on an SDK-owned client it ends the connection without an MQTT DISCONNECT and the broker publishes the Last Will (`lost`). Paired with `declare_lost()` that re-asserts the same retained payload; unpaired, the will replaces the stale `ready` the clean disconnect used to leave behind. On an injected client the SDK closes nothing, so drop your connection without a clean DISCONNECT to get the same result. After `delete()` on the root, `stop()` announces nothing in either mode and disconnects cleanly, since any later `$state` would re-create the deleted device, so `announce=False` is inert there. Neither call substitutes for the will, because a crashed process calls nothing.

`stop()` returns whether what it needed to put on the wire got there: `True` confirmed, `False` not, `None` nothing to land or not the SDK's to confirm (no client, a connected injected transport, `announce=False` on a live tree). Test `stop() is False` to warn. It publishes the root's `$state` last and then waits, within `flush_timeout` (default 5.0, a deadline rather than a sleep), for the transport to drain everything already published: the hold empty, every QoS 1 or 2 message acknowledged, paho's byte deque written. Because the root goes last, that covers every descendant's `$state` ahead of it and anything a `delete()` left queued, however deep. `declare_lost()` drains the same way, and it matters more there: a caller that disconnects cleanly afterwards has no will to fall back on, so a `lost` left behind a backlog leaves the tree claiming `ready`. On an injected transport a `False` is information rather than a fault, since it may be a host stopping inside a reconnect window and draining is the host's obligation anyway.

#### Clearing a value vs. an empty-string value

Homie 5 distinguishes two things that both look "empty" on the wire, and the SDK handles each automatically:

- **Clearing (retracting) a retained value** — set the property to `None`. Once it has been published, this emits a zero-length `retain=True` payload, which MQTT/Homie treats as "delete the retained topic", so a subscriber that connects later sees no stale value. (`clear_value()` does the same explicitly; `Node.delete_property()` clears on removal.) A `None` that was never published is a silent no-op — no phantom topic is created.
- **An actual empty-string value** — set a `string` property to `""`. This is published as a single null byte (`0x00`), the Homie 5 encoding that keeps `""` distinct from a topic-clear. Only `string` has an empty value: `""` on any other datatype is refused like any other invalid value (see below). Inbound `0x00` payloads are decoded back to `""` on the controller and, for a `string` property, on `/set`. Helpers `encode_empty_string()` / `decode_empty_string()` and the constant `HOMIE_EMPTY_STRING_PAYLOAD` are exported for consumers that need them directly.

```python
temp.set_value(None)     # retracts the retained topic (subscribers see nothing)
label.set_value("")      # publishes an empty-string VALUE (0x00 on the wire)
```

#### Invalid declarations raise

A property or device declaration that Homie 5 rejects raises `ValueError` before anything is published, with a `reason=` naming the problem: a property with no `datatype` or an unknown one, `retained=None`, an `enum` or `color` with no `format`, an enum `format` with an empty or duplicate value, a `color` `format` listing anything but `rgb`, `hsv`, `xyz`, and `description_extras` that set a core `$description` field. This applies to `homie.Property(...)`, `add_property_from_dict()`, `Property.set_format()`, `PropertySpec` and `Device(description_extras=...)`.

#### Values the datatype cannot represent are refused

A value is encoded for its property's datatype before it is published (convention.md:74-150 at [homieiot/convention@7edc221](https://github.com/homieiot/convention/blob/7edc221336f1644a9f04445cbc50c5af695bb047/convention.md)). A value the datatype cannot represent is refused: nothing is published, the retained topic keeps the last good value, `set_value()` returns `False`, and a `reason=propertyValueRefused` warning names the problem. Refused: NaN and infinities on `float`, a `bool` on `integer` or `float`, an `integer` that is not whole or does not fit in 64 bits, an `enum` value not in its `format`, a `float` beyond the 64-bit float range, a `json` value that is not an array or object or contains NaN, and `""` on anything but `string`. Floats are written without `+` in the exponent (`1e20`, not `1e+20`).

Native values are encoded for you: `datetime`/`date` as ISO 8601 (`2026-10-08T12:00:00+00:00`), `timedelta` as `PTxHxMxS` (`PT12H5M46S`; days fold into hours), and a color tuple as the property's first `format` color type plus its components (`(255, 0, 0)` with `format="rgb,hsv"` publishes `rgb,255,0,0`). A string is checked against the datatype's payload grammar and published as given; for `datetime` that is ISO 8601 (calendar, ordinal or week date, extended or basic form, with an optional time and zone), so `2026-10-08 12:00` is refused. Payload digits are ASCII `0-9`.

#### Event (non-retained) properties

A property with `retained=False` publishes non-retained at QoS 0, as Homie 5 requires for events: a subscriber gets the event now or not at all. A reconnect's `refresh_tree()` and a structural change (`add_node`, `add_property`) never replay an event's last value, and setting it to `None` publishes nothing, since the broker holds nothing to retract.

#### Alerts

`device.publish_alert("battery", "Battery is low, at 8%")` raises a retained alert at `$alert/battery`; `device.clear_alert("battery")` deletes it. Alerts are republished on reconnect and cleared by `delete()`. `publish("$alert", ...)` without an alert id publishes nothing and logs a warning. An alert id outside `a-z`, `0-9`, `-`, or an empty message, raises `ValueError`.

#### Inbound `/set` is validated

A `/set` payload is checked against the property's datatype before its `set_callback` runs, and an invalid one is dropped with a `reason=propertySetRejected` warning: `json` must be an array or object (and match a `$format` JSONschema when one can be checked), `integer` and `float` must follow the payload grammar, `boolean` must be `true` or `false`, an `enum` value must be in its `format`, and a `datetime` must be ISO 8601. A number is rounded to its format's step and then checked against min/max (convention.md:397-413): the callback receives the payload as sent, or its rounded form if rounding changed it (`5` on `0:10:2` arrives as `6`).

A `set_callback` refuses a valid value by raising `ebus_sdk.SetRefused` (from the callback, or from the coroutine an async callback returns); it is logged as `reason=propertySetRefused` at info level, not as a callback exception. Its return value is not a refusal.

A `/set` the broker delivers with the retain flag set is a stale command replayed at subscribe time, since controllers publish `/set` non-retained only; it is ignored with a `reason=propertySetRetainedIgnored` warning. That needs ebus-mqtt-client 0.7.0 or later, whose `subscribe(..., with_retain=True)` delivers the flag. With an older client, or an injected transport whose `subscribe` has no `with_retain` parameter, the check is skipped and a debug line says so.

`supports_target=True` is inert: `$target` is not implemented, so the property logs one warning at construction and never publishes `$target`.

#### Unchanged values are not republished

Setting a retained property to a value whose wire payload is byte-identical to the one it last published is a no-op: the broker's retained store already holds that payload, every subscriber already has it, and the publish carries no information. The comparison is on the **final** payload, after rounding, datatype coercion and empty-string encoding, which is why the SDK does this rather than leaving it to the caller: a caller holding a raw reading cannot know whether it will change the payload, since `round_to` and the coercion live inside the property. Two readings of `0.14494210481643677` and `0.14501120000000001` are genuinely different values that any caller-side change check calls "changed", and both publish `0.1`.

Three carve-outs, each deliberate:

- **A non-retained (event) property is never gated.** The broker stores nothing for it, so an identical consecutive payload is a second real event, not a redundant write.
- **Retraction always publishes.** `set_value(None)` / `clear_value()` must reach the broker to delete the topic.
- **Every whole-tree republish forces.** `refresh_tree()`, and the reconnect that calls it, republish every retained property value regardless. That is what repopulates a broker whose retained store is empty (restarted without persistence, or a fresh one); a gated refresh would find every payload equal to what it last published and send nothing.

The retained state left on the broker is identical either way: strictly fewer messages, same truth. `Property.get_last_published_value()` returns the memoized wire payload, and `Property.invalidate_publish_cache()` forgets it, which is what you call if something deletes a retained value topic behind the SDK's back.

Liveness is `$state`, never message arrival: a consumer counting messages sees a steady value's topic go quiet, and quiet is indistinguishable from dead if you are counting. See [`doc/consuming-a-homie-tree.md`](doc/consuming-a-homie-tree.md).

### Device Trees (parent / child)

Build a tree of devices that share a single MQTT connection. The root device owns the connection (and the Last Will), every child borrows it via the `parent=` constructor arg, and `$description` `root` / `parent` / `children` fields are kept in sync automatically. The tree can be any depth.

```python
panel = Device('panel-1', type='energy.ebus.device.electrical-panel', mqtt_cfg={...})
panel.start_mqtt_client()

# Add 32 circuit children inside one state transition — the broker sees
# exactly one INIT→READY cycle on the panel, not 32.
with panel.state_transition():
    for cid in commissioned_circuits:
        Device(id=cid, type='energy.ebus.device.circuit', parent=panel)

# Three-level tree: panel → BESS child → MID grandchild
bess = Device(id='bess-1', type='...battery-storage', parent=panel)
Device(id='mid-1', type='...metering', parent=bess)

# Remove a child at runtime (runs the Homie remove-child protocol)
panel.children()[0].delete()
```

Children may have children of their own. A single Last Will registered on the root marks the entire tree `lost` if the publisher process dies, and `root.declare_lost()` publishes the same thing deliberately when the publisher knows it is dying — controllers compute effective state per the Homie 5 rule that a lost root makes every descendant lost (see [`HOMIE_EFFECTIVE_STATE_TABLE`](src/ebus_sdk/homie.py)).

`$description` republishes are minimized: structural changes made inside one `state_transition()` collapse to a single consolidated publish at exit (not one per `add_node`), and `publish_description()` is a no-op when the description content is unchanged — so a `state_transition()` that changes nothing structural does not re-emit the (potentially multi-KB) `$description`. A reconnect always republishes regardless, to restore retained state. Note this suppresses the redundant `$description` payload, not the `$state` `init`→`ready` edge of an empty transition. Property *values* are minimized the same way and with the same reconnect carve-out (see [Unchanged values are not republished](#unchanged-values-are-not-republished)). The document's `version` is derived from its content (the top 52 bits of a SHA-256 of the document without `version`), so an unchanged document keeps its version across reconnects and restarts, and any change gets a new one. Homie 5 lets `$description` change only while the device is `init`, `disconnected` or `lost`: a structural change made outside a `state_transition()` on a `ready` or `sleeping` device is published as `init`, the changed values, the new `$description`, then the state the device was in. A change that leaves the document as last published (a property added to a node not yet attached to its device, or an identical re-declaration) publishes only its values.

### Publishing under a different Homie domain

Every topic is prefixed by a *domain*: `ebus/5/...`. The eBus specification mandates `ebus` for energy devices, and that is the default, so an eBus publisher never has to think about this.

A publisher that also speaks for non-energy devices can put a tree under the standard `homie` domain, or any other, by passing `homie_domain=` to the **root**:

```python
lamp = Device('lamp-1', type='...', mqtt_cfg={...}, homie_domain='homie')
lamp.start_mqtt_client()
# -> homie/5/lamp-1/$state, homie/5/lamp-1/light/brightness, and a
#    Last Will on homie/5/lamp-1/$state
```

The domain covers everything the tree derives: property values, `/set` subscriptions, `$state`, `$description`, the retraction topics `delete()` clears, and the Last Will. An inbound `/set` is accepted on the tree's own domain and ignored on any other.

It is a property of the **tree**, not of a device. Children inherit the root's domain, and a child passing its own is refused the same way a child passing its own `mqtt_cfg` is, because a tree shares one connection and one prefix. Read it back with `device.homie_domain()` from any handle in the tree.

The consumer side has always been configurable: `Controller(homie_domain=...)` monitors one domain, so watching both trees means two `Controller`s.

### Building a Proxy or Adapter

To publish a device whose state changes over time (a proxy for a non-eBus device, an adapter for a local device, a gateway/bridge), use the **observable-model pattern**: keep the device's live state in a `GroupedPropertyDict` of observable `Property` objects, and mirror each change onto the Homie tree with a per-property on-change callback. Your acquisition code only updates the model; publishing to MQTT is an automatic side-effect.

```python
from ebus_sdk import (
    Device, PropertyDatatype, Unit,
    GroupedPropertyDict, ObservableProperty, bind_property_to_homie,
)

# Observable model (Homie-agnostic)
model = GroupedPropertyDict()
model.add_property('meter', ObservableProperty(id='active-power', type=float))

# Homie device + property
device = Device('my-meter', type='energy.ebus.device.submeter', mqtt_cfg={...})
device.start_mqtt_client()
with device.state_transition():
    node = device.add_node_from_dict({'id': 'meter', 'type': 'energy.ebus.capability.meter'})
    homie_prop = node.add_property_from_dict(
        {'id': 'active-power', 'datatype': PropertyDatatype.FLOAT, 'unit': Unit.WATT})

# Bind: a model change now publishes to MQTT automatically
bind_property_to_homie(model, 'meter', 'active-power', homie_prop)
model.set_value('meter', 'active-power', 1850.0)
```

**If you are building a proxy, read [`doc/building-a-proxy.md`](doc/building-a-proxy.md) first.** It is the comprehensive guide: declarative property definitions, the bridge-root plus proxied-children topology, dynamic device shapes, settable/bidirectional properties, and the anti-pattern to avoid (driving `homie.Device` directly from your data path). `examples/utility-meter` is the fullest worked example.

**If you are writing a controller or any subscriber, read [`doc/consuming-a-homie-tree.md`](doc/consuming-a-homie-tree.md) first.** It states the producer/consumer asymmetry the convention relies on (a producer SHOULD minimize `$state` and `$description` transitions; a consumer MUST react to every one of them unconditionally), what `$state = ready` does and does not promise, and the three ways consumers get this wrong. If you are about to gate on a root's `$state`, that document is the one you need.

**Home Assistant interop** is covered by two `ebus_sdk.ha` guides: [`doc/ha-mqtt-discovery.md`](doc/ha-mqtt-discovery.md) parses HA MQTT discovery INTO eBus, and [`doc/ha-discovery-bridge.md`](doc/ha-discovery-bridge.md) emits eBus OUT to HA via `HaDiscoveryBridge` (per-device mapping, an eBus-aware customizer, and HA <-> eBus loop-avoidance guards). `examples/ha-discovery-bridge` is a live-broker, no-HASS-needed demo.

### Controller Role

Discover and monitor Homie devices:

```python
from ebus_sdk import Controller, DiscoveredDevice

def on_device_discovered(device: DiscoveredDevice):
    print(f'Found: {device.device_id}')

def on_property_changed(device_id, node_id, prop_id, new_val, old_val):
    print(f'{device_id}/{node_id}/{prop_id} = {new_val}')

controller = Controller(mqtt_cfg={'host': 'mqtt.example.com', 'port': 1883})
controller.set_on_device_discovered_callback(on_device_discovered)
controller.set_on_property_changed_callback(on_property_changed)
controller.start_discovery()
```

Controllers can also navigate device hierarchies and compute effective state:

```python
# Walk the tree
roots = controller.get_root_devices()
for root in roots:
    for descendant in controller.get_descendants(root.device_id):
        # When the root is lost, every descendant is effectively lost
        # regardless of its own reported $state.
        print(f'{descendant.device_id}: {controller.get_effective_state(descendant.device_id)}')
```

Three controller discovery modes select what the controller listens for:

```python
# Wildcard (default) — every device on the broker
Controller(mqtt_cfg=cfg)

# Single-device — subscribe to exactly one device, no children, no wildcards
Controller(mqtt_cfg=cfg, device_id='panel-1')

# Tree-rooted — subscribe to a root and auto-subscribe to its descendants
# as they're announced; subscription changes are gated on the parent's
# $state init→ready edge per the Homie 5 spec.
Controller(mqtt_cfg=cfg, root_device_id='panel-1')
```

Tree-rooted mode is the right pick for consumers that want exactly one
device's tree on a multi-publisher broker — wildcard would re-introduce
multi-panel scope creep at the application layer, and single-device would
see the root and none of its children. As the publisher mutates the tree
(`Device(parent=...)` to add, `child.delete()` to remove), descendants are
subscribed or dropped on the parent's next init→ready transition.

#### Paced subscriptions and stuck devices

A broker queues every retained message matching a new subscription for that one client and drops what exceeds its per-client limit (mosquitto: `max_queued_messages` 1000). Retained messages are sent only at subscribe time, so a device whose `$state`, `$description` or property values were dropped never receives them. The Controller therefore subscribes each device in two stages (tree-rooted descendants and wildcard-discovered devices). Its `$state` and `$description` are subscribed as soon as the device is known. Once both have arrived, its property filters are subscribed, at most `subscription_batch_size` devices (default 8) and `subscription_batch_values` retained messages (default 500, counting a value and a possible `$target` for each retained property its `$description` declares) at a time. A device larger than `subscription_batch_values` on its own is subscribed node by node, in chunks that fit. A device keeps its slot until its `$description`, resubscribed behind its property filters, arrives again, or until every value and `$target` it can owe has arrived. A device that never publishes holds no slot, so it delays no other device, and if it publishes later it gets its property filters then.

Pacing is on by default for a client the Controller builds from `mqtt_cfg` and off for an injected `mqttc`. Pass `subscription_batch_size` to pace an injected transport only if subscribing a filter again makes it deliver the retained messages again, as a broker connection does.

`on_tree_ready` and `is_tree_complete()` mean every declared device has published its `$description`. With pacing, descendants' retained property values arrive after that, through `on_property_changed`.

A device still lacking `$state` or `$description` after `stuck_device_timeout` seconds (default 10) has those two filters unsubscribed and resubscribed, so the broker resends them. A device still holding a slot after that long gives it up and rejoins the end of the queue. Each is retried up to `max_resubscribe_attempts` times (default 3); a slot holder whose retry received no more than the attempt before it is not retried again. Message handling runs this check at most once a second, and so does a daemon thread named `ebus-controller-stuck-check` when the Controller built the client. `stuck_check_thread=True` starts that thread for an injected `mqttc` too, and `stuck_check_thread=False` never starts it; `stop()` ends it. With an injected client on a connection that goes quiet and no thread, call it yourself:

```python
controller = Controller(mqtt_cfg=cfg, root_device_id='panel-1',
                        subscription_batch_size=8, stuck_device_timeout=10.0)
...
healed = controller.check_stuck_children()  # or check_stuck_children(timeout=30)
```

`subscription_batch_size=None` subscribes all of every device's filters at once; `subscription_batch_values=None` counts devices only; `stuck_device_timeout=None` turns off the automatic check.

## Module Structure

```
src/ebus_sdk/
├── __init__.py     # Package exports
├── homie.py        # Homie convention implementation (Device, Node, Property, Controller, ...)
├── property.py     # Observable application-state model (Property, GroupedPropertyDict)
├── adapter.py      # Proxy/adapter helpers that mirror the model onto Homie
├── declaration.py  # Declarative PropertySpec + build_from_declarations + resolve
├── topology.py     # Consumer-side site-topology assembler (SiteTopology)
├── testing.py      # Broker-free RecordingTransport + pytest fixture
└── ha/             # Home Assistant MQTT discovery interop (parse in, emit out)
```

MQTT transport lives in the separate [`ebus-mqtt-client`](https://github.com/electrification-bus/ebus-mqtt-client) package; this SDK depends on it.

mDNS broker discovery and `_ebus._tcp` / `_device-info._tcp` advertising live in the separate [`ebus-service-discovery`](https://github.com/electrification-bus/python-service-discovery) package (`find_broker`, `Advertiser`); the examples use it through the `mdns` extra.

### homie.py

Core Homie convention implementation:

- **Device** - Represents a Homie device; pass `parent=` to build a child in a tree, `homie_domain=` on a root to publish under a domain other than `ebus`, or `on_disconnect=` for a push disconnect hook (`clean: bool`); `declare_lost()` announces deliberate death and `stop(announce=False)` tears down without announcing
- **Node** - Groups related properties within a device
- **Property** - Individual data points (sensors, controls)
- **Controller** - Discovers and monitors Homie devices on a broker; navigates trees and computes effective state; `set_on_disconnect_callback` for push disconnect notification
- **DiscoveredDevice** - Represents a device found by the controller; exposes `root_id`, `parent_id`, `children_ids`, `is_root`
- **DeviceState** - Enum: `init`, `ready`, `disconnected`, `sleeping`, `lost`
- **HOMIE_EFFECTIVE_STATE_TABLE** - Homie 5 state-precedence table used by `Controller.get_effective_state()`
- **PropertyDatatype** - Enum: `STRING`, `INTEGER`, `FLOAT`, `BOOLEAN`, `ENUM`, `COLOR`, `DATETIME`, `DURATION`, `JSON`
- **Unit** - Common units: `DEGREE_CELSIUS`, `PERCENT`, `WATT`, `KILOWATT_HOUR`, etc.

### property.py

The observable application-state model used to build proxies and adapters (see [`doc/building-a-proxy.md`](doc/building-a-proxy.md)):

- **Property** - Thread-safe observable property with change callbacks
- **GroupedPropertyDict** - Two-level dictionary organizing properties by group (one group per Homie node)
- **PropertyDict** - Simple property dictionary
- **ChangeEvent** - Enum for property change event types

### adapter.py

Helpers that mirror the observable model onto the Homie tree, so you never hand-roll the bridge:

- **set_homie_property_from_python_property** - callback that copies an observable property's value to its Homie twin
- **bind_property_to_homie** - one-call convenience that registers that callback for a `(group, property_id)`, on-change for a retained twin and on-set for a non-retained (event) one

### declaration.py

The declarative "schema" layer for proxies (see [`doc/building-a-proxy.md`](doc/building-a-proxy.md)):

- **PropertySpec** - declares one eBus property (capability/node, id, datatype, unit, scale, settable, plus `round_to`, `initial_value`, `retained`, `internal_only`, `conditionally_settable`, and the `source_id` / `model_group` model-identity splits)
- **build_from_declarations** - materializes a set of specs into Homie nodes/properties, the observable model, and their bindings in one call (one device)
- **DeviceSpec** - declares one device in a tree (class, id or late-bound id resolver, parent, model group, `on_created` hook)
- **DeviceTreeBuilder** - materializes a set of `DeviceSpec`s into a parent/child tree over an externally-owned model: late-bound ids, idempotent `add()`, depth-first `remove()`
- **resolve** / **specs_and_values** / **ResolvedProperty** - the two-tier mapping (hand-authored `mapping` first, generic `fallback` for the rest) that turns source fields into specs and scaled values

### topology.py

Consumer-side **site-topology assembler** for the `connection` capability. eBus records site wiring as distributed per-device edges (`feeds-*` / `fed-by-*`) with no central authority; `SiteTopology.assemble(devices)` / `SiteTopology.from_controller(controller)` reconstructs the graph once so every consumer gets a resolved, queryable view:

- **`root()`**, **`parents`** / **`children`** / **`what_feeds`**, **`ancestors`** / **`descendants`** (cycle-safe) - traverse the assembled graph
- **`connection_points_feeding(id)`** + **`aggregate(id, value_fn)`** - the multi-source case (e.g. a multi-unit BESS on several circuits); sum a caller-supplied metric across them
- **`backed_up_loads()`**, **`completeness()`** - which paths survive an outage; surveyed-vs-unknown coverage
- **`to_dot()`** / **`to_mermaid()`** - render the graph to Graphviz DOT / Mermaid source (pure text, no dependency; you render it, e.g. `dot -Tsvg`), with confirmed vs one-sided edges, the service-entrance root, and backed-up / undiscovered nodes visually distinguished
- Robust to partial data: dangling references become `undiscovered()` placeholders, cycles terminate, and the graph is explicitly a view (never a source of truth)

### ha/

Home Assistant MQTT discovery interop, both directions (see [`doc/ha-mqtt-discovery.md`](doc/ha-mqtt-discovery.md) and [`doc/ha-discovery-bridge.md`](doc/ha-discovery-bridge.md)):

- **Parse (HA -> eBus)** - `parse_device_config` into the neutral `HADevice` / `HAComponent` model; `derive_spec` / `unit_for` map a component's `device_class` / `unit` to an eBus `PropertySpec`
- **Emit (eBus -> HA)** - `homie_description_to_ha` / `homie_device_to_ha` / `to_config` serialize a Homie device into HA discovery config; `ebus_default_override` adds eBus-capability-aware metadata; a typed `default_entity_id` on a component preserves an entity's id (and its recorded history) when the bridge replaces an existing HA integration
- **HaDiscoveryBridge** - controller-role runtime that discovers eBus devices and publishes/clears their HA discovery topics, with per-device mapping and graceful `stop()` vs permanent `clear_all()`
- **Loop avoidance** - `is_ebus_sdk_origin` (origin self-echo) and the `energy.ebus.imported` extension + `imported-from` attribute (`is_imported` / `imported_source`) to prevent a HA <-> eBus round-trip echo

## Testing against the SDK

`ebus_sdk.testing.RecordingTransport` is a broker-free transport to inject in place of an MQTT client, so a device or controller can be tested with no broker and no mock.

```python
from ebus_sdk import Device, Node, Property, PropertyDatatype
from ebus_sdk.testing import RecordingTransport

transport = RecordingTransport()
device = Device(id="dev", mqttc=transport)
with device.state_transition():
    node = Node(id="n")
    device.add_node(node)
    node.add_property(Property(id="p", datatype=PropertyDatatype.INTEGER))

node.properties()["p"].set_value(42)
assert transport.retained["ebus/5/dev/n/p"] == "42"

node.properties()["p"].set_value(None)
assert "ebus/5/dev/n/p" not in transport.retained   # a retained value is retracted
```

`retained` is what a broker would hold, honoring the zero-length-payload retraction; `published` is the ordered log including non-retained events; `deliver()` feeds an inbound message to whichever subscription matches, wildcards included. Anything the SDK never calls on an injected transport, such as `stop()` or `publish_and_flush()`, raises `AttributeError` with the reason rather than being silently accepted as a `MagicMock` would.

For the pytest fixture, import it into a `conftest.py`:

```python
from ebus_sdk.testing import recording_transport  # noqa: F401
```

It is not registered as a plugin, so it stays out of the fixture namespace of projects that merely depend on the SDK. The SDK does not depend on pytest.

`Device.stop()`, `declare_lost()` and the flush barrier resolve on the client the SDK builds rather than on an injected transport, so testing a teardown needs a double at the client or paho level instead.

## Examples

See [`examples/README.md`](examples/README.md) for example scripts demonstrating device and controller usage.

## Requirements

- Python 3.10+
- [`ebus-mqtt-client`](https://github.com/electrification-bus/ebus-mqtt-client) >= 0.10.0 (the MQTT transport layer; it pins `paho-mqtt`, so the SDK does not depend on paho directly. 0.10.0 makes a duplicate `start()` a no-op, where it had briefly disabled a healthy connected client, so `start_mqtt_client()` no longer guards with a racy check-then-act; 0.9.0 adds `wait_until_drained()`, the bounded barrier `stop()` and `declare_lost()` wait on, replacing a heuristic that sized a flush from a tally of retractions. Earlier floors, still relied on: 0.8.0 takes back the messages paho kept from a dropped link and sends them before `on_connect`, where paho replayed them afterwards, so an older retained value overwrote the tree the SDK republishes on connect; 0.7.0 exposes the MQTT retain flag, so a device ignores a retained `/set` replayed at resubscribe; 0.6.0 holds every publish issued while the link is down and flushes it before `on_connect`, where 0.5.0 left QoS 1 and 2 to paho, whose replay landed after the SDK's on-connect republish and could exceed the broker's receive quota, leaving a root's retained `$state` on `init`; 0.5.0 holds retained QoS 0 publishes issued before the link is up and flushes them on connect, rather than dropping them and warning about each: a root built with `mqtt_cfg=` connects asynchronously, so the SDK itself creates that window whenever a construction-time `state_transition()` publishes before CONNACK; 0.4.0 provides `MqttClient.asyncio_driver()`, the loop-native alternative to paho's background thread; 0.3.0 ships the `py.typed` marker, so a downstream type checker resolves the re-exported `MqttClient` to the concrete class rather than `Any`; 0.2.0 adds the `on_disconnect_callback` the SDK's disconnect hook adopts; and, since 0.1.8, it carries the asynchronous, down-broker-tolerant connect the resilient-connect behavior relies on)

Optional extras:

- `mdns` (`ebus-service-discovery[zeroconf]`): mDNS broker discovery and advertising, used by the SPAN Panel controller example, by `utility-meter --discover`, and by `utility-meter`'s `_ebus._tcp` / `_device-info._tcp` advertisement
- `validation` (`jsonschema`) — `$format` JSONSchema validation for `json`-datatype properties; absent it, validation is gracefully skipped

## Releases

See [CHANGELOG.md](CHANGELOG.md). 0.2.0 introduces parent/child device trees and contains breaking changes to the `Device` constructor — see the changelog entry before upgrading from 0.1.x.

## Releasing

The version has a single source of truth: `__version__` in `src/ebus_sdk/__init__.py`. `pyproject.toml` reads it dynamically and the `setup.py` shim (Yocto/kirkstone path) parses the same literal, so they cannot drift. To cut a release:

1. Bump `__version__` in `src/ebus_sdk/__init__.py` (the only place), and finalize the `CHANGELOG.md` entry.
2. Commit it: `git commit -am "Release X.Y.Z"`.
3. Tag it to match, `v`-prefixed: `git tag vX.Y.Z`.
4. Push the tag: `git push GitHub vX.Y.Z` (a plain `git push` does not trigger a release).

Pushing a `v*` tag runs the publish workflow, which verifies the tag equals `v` + `__version__` (a mismatch fails the run before anything is published), builds the sdist and wheel, and publishes to PyPI via Trusted Publishing. See the [version single-source-of-truth convention](https://github.com/electrification-bus/specification/blob/main/conventions/version-single-source.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for how to file Discussions, Issues, and pull requests. Pure MQTT-transport changes (TLS, auth, paho upgrades) belong in [`ebus-mqtt-client`](https://github.com/electrification-bus/ebus-mqtt-client), not here. Normative behavior tracks the [Electrification Bus specification](https://github.com/electrification-bus/specification).

## License

[MIT License](LICENSE) — Copyright (c) 2026 Clark Communications Corporation
