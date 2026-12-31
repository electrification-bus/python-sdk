"""``Device.stop()``'s drain barrier and its delivery result (GH #124).

The double models the owned ``MqttClient`` as a queue in front of a broker, because
the distinction that matters is between what was handed to the transport and what the
broker ended up holding. It attaches where this suite already patches
``MqttClient.from_config``, which is ABOVE the pre-CONNACK hold: a publish issued
while the link is down never reaches paho at all, so a double attached at
``paho.publish`` cannot see the state the disconnected exits describe. Exercising the
real hold and barrier is ``ebus-mqtt-client``'s own job (CONTRIBUTING.md:38).

Its cost model is deliberately its OWN, unrelated to anything in the SDK. The SDK no
longer computes a bound, it hands a deadline to the transport, so a test can assert
what the broker holds under a short deadline versus a generous one without either
side agreeing on arithmetic that a shared error could hide.
"""

from typing import Any
from unittest.mock import patch


from ebus_sdk import Device, Node, Property, PropertyDatatype
from ebus_sdk.homie import DeviceState

MQTT_CFG = {"host": "localhost", "port": 1883}

# The double's own notion of what one message costs to land. Nothing in the SDK knows
# or cares; it exists only so a deadline can be too short or long enough.
_COST_PER_MESSAGE_S = 0.01


class _DrainingClient:
    """An owned ``MqttClient`` whose queue drains only as far as a deadline allows.

    ``publish()`` joins an outgoing queue; nothing lands until a drain.
    ``wait_until_drained(timeout)`` lands as many queued messages as the deadline
    affords and reports whether everything outstanding when it was called got there,
    which is the real barrier's contract. ``stop()`` drops whatever is still queued,
    as a clean DISCONNECT does and as discarding the hold does.

    Landing depends on the deadline deliberately: a double whose outcome is
    independent of it cannot test a change whose subject IS the deadline.
    ``land_everything_queued()`` is the escape hatch for arrangement, so a test whose
    subject is the return value cannot fail because its setup did not finish landing
    a tree.
    """

    def __init__(self, *, connected: bool = True) -> None:
        self.is_running = True
        self._connected = connected
        self._queued: list[tuple[str, str, int, bool]] = []
        self._landed = 0
        self._delivering = True
        self.drain_deadlines: list[float] = []
        self.stopped = False

    # The surface Device reaches on a client it owns.

    def publish(self, topic: str, data: str, qos: int = 1, retain: bool = False) -> None:
        self._queued.append((topic, data, qos, retain))

    def wait_until_drained(self, timeout: float = 5.0) -> bool:
        self.drain_deadlines.append(timeout)
        if not self._connected:
            return False
        outstanding = len(self._queued)
        if self._delivering:
            affordable = self._landed + int(timeout / _COST_PER_MESSAGE_S)
            self._landed = max(self._landed, min(outstanding, affordable))
        return self._landed >= outstanding

    def subscribe(self, sub: str, param: Any, qos: int = 1) -> None:
        pass

    def is_connected(self) -> bool:
        return self._connected

    def start(self) -> None:
        pass

    def stop(self, timeout: float = 2.0) -> None:
        self.stopped = True
        self._delivering = False
        del self._queued[self._landed :]

    # Test affordances.

    def land_everything_queued(self) -> None:
        """Arrangement only: the network catching up, with no reference to time."""
        self._landed = len(self._queued)

    def stall(self) -> None:
        """A broker that has stopped acknowledging: nothing more lands."""
        self._delivering = False

    @property
    def retained(self) -> dict[str, str]:
        held: dict[str, str] = {}
        for topic, data, _qos, retain in self._queued[: self._landed]:
            if not retain:
                continue
            if data == "":
                held.pop(topic, None)
            else:
                held[topic] = data
        return held


def _tree(client: _DrainingClient, *, properties: int = 1) -> Device:
    """A root with ``properties`` published retained values, all landed."""
    node = Node(id="n", name="N", type="t")
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG, nodes=[node])
    for index in range(properties):
        node.add_property(Property(id=f"p{index}", value=index, datatype=PropertyDatatype.INTEGER))
    client.land_everything_queued()
    return device


def _injected_tree(client: _DrainingClient) -> Device:
    node = Node(id="n", name="N", type="t")
    device = Device(id="root", name="Root", type="dev.test", mqttc=client, nodes=[node])
    node.add_property(Property(id="p0", value=0, datatype=PropertyDatatype.INTEGER))
    client.land_everything_queued()
    return device


# The deadline reaches the barrier


def test_stop_hands_its_deadline_to_the_barrier():
    client = _DrainingClient()
    device = _tree(client)
    device.stop(flush_timeout=3.5)
    assert client.drain_deadlines == [3.5]


def test_declare_lost_hands_its_deadline_to_the_barrier():
    client = _DrainingClient()
    device = _tree(client)
    device.declare_lost(flush_timeout=2.5)
    assert client.drain_deadlines == [2.5]


def test_a_deleted_tree_drains_before_disconnecting():
    client = _DrainingClient()
    device = _tree(client, properties=3)
    device.delete()
    assert device.stop() is True
    assert client.retained == {}  # every retained topic retracted


# A deadline too short loses the tail, on both teardown paths


def test_a_backlog_larger_than_the_deadline_affords_loses_its_tail():
    short = _DrainingClient()
    short_device = _tree(short, properties=340)
    short_device.delete()
    assert short_device.stop(flush_timeout=_COST_PER_MESSAGE_S) is False
    assert short.retained  # a prefix landed; the tail did not

    generous = _DrainingClient()
    generous_device = _tree(generous, properties=340)
    generous_device.delete()
    assert generous_device.stop(flush_timeout=60.0) is True
    assert generous.retained == {}


def test_declare_lost_lands_only_under_a_deadline_that_covers_the_backlog():
    def built(client: _DrainingClient) -> Device:
        device = _tree(client, properties=60)
        device.delete()
        return device

    short = _DrainingClient()
    built(short).declare_lost(flush_timeout=_COST_PER_MESSAGE_S)
    assert short.retained.get("ebus/5/root/$state") != DeviceState.LOST.value

    generous = _DrainingClient()
    built(generous).declare_lost(flush_timeout=60.0)
    assert generous.retained["ebus/5/root/$state"] == DeviceState.LOST.value


def test_a_graceful_stop_of_a_wide_tree_needs_a_deadline_for_its_descendants():
    def built(client: _DrainingClient) -> Device:
        root = _tree(client)
        with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
            for index in range(60):
                child = Device(id=f"c{index}", name="C", type="dev.test", parent=root)
                with child.state_transition():
                    pass
        client.land_everything_queued()
        return root

    short = _DrainingClient()
    assert built(short).stop(flush_timeout=_COST_PER_MESSAGE_S) is False
    assert short.retained["ebus/5/c59/$state"] == DeviceState.READY.value  # never moved

    generous = _DrainingClient()
    assert built(generous).stop(flush_timeout=60.0) is True
    assert generous.retained["ebus/5/c59/$state"] == DeviceState.DISCONNECTED.value


# The result, exit by exit


def test_a_confirmed_graceful_stop_returns_true():
    client = _DrainingClient()
    device = _tree(client)
    assert device.stop() is True
    assert client.retained["ebus/5/root/$state"] == DeviceState.DISCONNECTED.value


def test_an_undrained_stop_returns_false():
    client = _DrainingClient()
    device = _tree(client)
    client.stall()
    assert device.stop() is False


def test_a_deleted_tree_with_the_link_down_reports_its_clears_did_not_land():
    client = _DrainingClient()
    device = _tree(client, properties=3)
    client._connected = False
    device.delete()
    assert device.stop() is False


def test_even_a_bare_deleted_tree_has_clears_that_did_not_land():
    """delete() clears $state and $description unconditionally, published or not."""
    client = _DrainingClient()
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG)
    client._connected = False
    device.delete()
    assert device.stop() is False


def test_no_client_returns_none():
    device = Device(id="root", name="Root", type="dev.test")
    assert device.stop() is None


def test_announce_false_on_a_live_tree_returns_none():
    client = _DrainingClient()
    device = _tree(client)
    assert device.stop(announce=False) is None
    assert client.drain_deadlines == []


def test_an_injected_transport_returns_none():
    client = _DrainingClient()
    device = _injected_tree(client)
    assert device.stop() is None
    assert client.drain_deadlines == []
    assert not client.stopped


def test_a_deleted_tree_on_an_injected_transport_returns_none():
    client = _DrainingClient()
    device = _injected_tree(client)
    device.delete()
    assert device.stop() is None
    assert client.drain_deadlines == []


def test_an_unreachable_broker_reports_the_skipped_disconnected():
    client = _DrainingClient()
    device = _tree(client)
    client._connected = False
    assert device.stop() is False


def test_an_unreachable_broker_with_nothing_announced_returns_none():
    client = _DrainingClient()
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG)
    client._connected = False
    assert device.stop() is None


def test_a_connected_tree_with_nothing_announced_returns_none():
    client = _DrainingClient()
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG)
    assert device.stop() is None
    assert client.drain_deadlines == []


def test_a_descendant_whose_publish_failed_is_reported():
    """The root's own drain cannot speak for a child whose $state never went out."""

    class _RefusingChild(_DrainingClient):
        refusing = False

        def publish(self, topic: str, data: str, qos: int = 1, retain: bool = False) -> None:
            if self.refusing and topic == "ebus/5/c0/$state":
                raise RuntimeError("topic refused")
            super().publish(topic, data, qos, retain)

    client = _RefusingChild()
    root = _tree(client)
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        child = Device(id="c0", name="C", type="dev.test", parent=root)
        with child.state_transition():
            pass
    client.land_everything_queued()
    client.refusing = True  # the child announced; only its teardown is refused
    assert root.stop() is False
    assert client.retained["ebus/5/c0/$state"] == DeviceState.READY.value


def test_declare_lost_still_returns_whether_the_state_moved():
    """Its bool is set_state's `changed`, deliberately not a delivery signal."""
    client = _DrainingClient()
    device = _tree(client)
    client.stall()
    assert device.declare_lost() is True  # undrained, but the state moved
    assert device.declare_lost() is False  # already lost


def test_a_duplicate_start_is_safe():
    """start_mqtt_client() is unconditional: the transport makes a second start() a
    no-op, where testing is_running first raced two callers into the pair that used to
    disable a healthy connected client."""
    client = _DrainingClient()
    device = _tree(client)
    device.start_mqtt_client()
    device.start_mqtt_client()
    assert device.is_connected()
    # Still publishes after the duplicate start, which is what the transport bug broke.
    node = device.get_node("n")
    node.add_property(Property(id="after", value=7, datatype=PropertyDatatype.INTEGER))
    client.land_everything_queued()
    assert client.retained["ebus/5/root/n/after"] == "7"
