"""``Device.stop()``'s derived flush bound and its delivery result (GH #124).

The double below models the owned ``MqttClient`` as a queue in front of a broker,
because the distinction that matters here is between what was handed to the
transport and what the broker ended up holding. It attaches where this suite
already patches ``MqttClient.from_config``, which is ABOVE the pre-CONNACK hold: a
publish issued while the link is down never reaches paho at all, so a double
attached at ``paho.publish`` cannot see the state the disconnected exits describe.
Exercising the real hold and flush is ``ebus-mqtt-client``'s own job
(CONTRIBUTING.md:38).
"""

import math
from typing import Any, Optional
from unittest.mock import patch

import pytest

from ebus_sdk import Device, Node, Property, PropertyDatatype
from ebus_sdk.homie import (
    _FLUSH_DERIVED_CAP_S,
    _FLUSH_FLOOR_S,
    _FLUSH_PER_WINDOW_S,
    _PAHO_INFLIGHT_WINDOW,
    DeviceState,
    _derived_flush_timeout,
)

MQTT_CFG = {"host": "localhost", "port": 1883}


class _FlushingClient:
    """An owned ``MqttClient`` whose queue drains only as fast as a flush pays for.

    ``publish()`` joins an outgoing queue; nothing lands until a flush. A flush
    lands as many queued messages as its timeout affords, one in-flight window per
    QoS round trip, so a bound that is too short lands a prefix and reports False
    for its own message. ``stop()`` drops whatever is still queued, as a clean
    DISCONNECT does and as discarding the hold does.

    Landing depends on the timeout deliberately: a double whose outcome is
    independent of the bound cannot test a change whose subject IS the bound.
    ``land_everything_queued()`` is the escape hatch for arrangement, so a test
    whose subject is the return value cannot fail because its setup did not finish
    landing a tree.
    """

    def __init__(self, *, connected: bool = True) -> None:
        self.is_running = True
        self._connected = connected
        self._queued: list[tuple[str, str, int, bool]] = []
        self._landed = 0
        self._delivering = True
        self.flush_bounds: list[float] = []
        self.stopped = False

    # The surface Device reaches on a client it owns.

    def publish(self, topic: str, data: str, qos: int = 1, retain: bool = False) -> None:
        self._queued.append((topic, data, qos, retain))

    def publish_and_flush(
        self, topic: str, data: str, qos: int = 1, retain: bool = False, timeout: float = 1.0
    ) -> bool:
        self.flush_bounds.append(timeout)
        if not self._connected:
            return False
        self._queued.append((topic, data, qos, retain))
        position = len(self._queued)
        if self._delivering:
            affordable = self._landed + self._affordable(timeout, qos)
            self._landed = max(self._landed, min(position, affordable))
        return position <= self._landed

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

    @staticmethod
    def _affordable(timeout: float, qos: int) -> int:
        """How many UNLANDED messages a flush of ``timeout`` can land at ``qos``.

        Mirrors the SDK's own derivation so that a derived bound is exactly
        sufficient for the backlog it was derived from, and the floor is headroom.
        """
        if qos <= 0:
            return 1 << 30
        return _PAHO_INFLIGHT_WINDOW * int(timeout // (qos * _FLUSH_PER_WINDOW_S))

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


def _tree(client: _FlushingClient, *, properties: int = 1, qos: Optional[int] = None) -> Device:
    """A root with ``properties`` published retained values, all landed."""
    node = Node(id="n", name="N", type="t")
    kwargs: dict[str, Any] = {"mqtt_cfg": MQTT_CFG}
    if qos is not None:
        kwargs["qos"] = qos
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", nodes=[node], **kwargs)
    for index in range(properties):
        node.add_property(Property(id=f"p{index}", value=index, datatype=PropertyDatatype.INTEGER))
    client.land_everything_queued()
    return device


def _injected_tree(client: _FlushingClient) -> Device:
    node = Node(id="n", name="N", type="t")
    device = Device(id="root", name="Root", type="dev.test", mqttc=client, nodes=[node])
    node.add_property(Property(id="p0", value=0, datatype=PropertyDatatype.INTEGER))
    client.land_everything_queued()
    return device


# The bound


# Counts chosen so an off-by-one CROSSES a ceil() boundary instead of being swallowed
# by it. Three consecutive integers span at most two windows, so one count can only
# catch one direction: ahead=200 catches an over-count, ahead=201 an under-count. An
# earlier revision of this branch shipped an over-count on every path, so the class is
# pinned from both sides rather than from the side that happened to go wrong.
@pytest.mark.parametrize(("properties", "ahead"), [(198, 200), (199, 201)])
def test_a_deleted_tree_sizes_its_flush_from_the_clears_it_queued(properties, ahead):
    client = _FlushingClient()
    device = _tree(client, properties=properties)
    device.delete()
    assert device.stop() is True
    (bound,) = client.flush_bounds
    # Ahead of stop()'s own re-clear: the values, plus $state and $description.
    expected_windows = math.ceil(ahead / _PAHO_INFLIGHT_WINDOW)
    assert bound == pytest.approx(_FLUSH_FLOOR_S + expected_windows * 2 * _FLUSH_PER_WINDOW_S)
    assert bound > _FLUSH_FLOOR_S


def test_a_tree_too_large_for_the_flat_bound_lands_under_the_derived_one():
    flat = _FlushingClient()
    flat_device = _tree(flat, properties=340)
    flat_device.delete()
    assert flat_device.stop(flush_timeout=_FLUSH_FLOOR_S) is False
    assert flat.retained  # a prefix landed; the tail did not

    derived = _FlushingClient()
    derived_device = _tree(derived, properties=340)
    derived_device.delete()
    assert derived_device.stop() is True
    assert derived.retained == {}  # every retained topic retracted


def test_an_explicit_flush_timeout_wins_and_is_not_capped():
    client = _FlushingClient()
    device = _tree(client, properties=200)
    device.delete()
    device.stop(flush_timeout=_FLUSH_DERIVED_CAP_S * 3)
    assert client.flush_bounds == [_FLUSH_DERIVED_CAP_S * 3]


def test_the_derivation_floors_scales_and_caps():
    """The pure derivation, so the integration tests above can stay small."""
    assert _derived_flush_timeout(0, 2) == _FLUSH_FLOOR_S
    assert _derived_flush_timeout(200, 0) == _FLUSH_FLOOR_S  # QoS 0 needs no round trip
    one_window = _FLUSH_FLOOR_S + 1 * 2 * _FLUSH_PER_WINDOW_S
    assert _derived_flush_timeout(1, 2) == pytest.approx(one_window)
    assert _derived_flush_timeout(_PAHO_INFLIGHT_WINDOW, 2) == pytest.approx(one_window)
    assert _derived_flush_timeout(_PAHO_INFLIGHT_WINDOW + 1, 2) > one_window
    assert _derived_flush_timeout(1_000_000, 2) == _FLUSH_DERIVED_CAP_S


def test_qos_0_stays_at_the_floor_however_deep_the_queue():
    client = _FlushingClient()
    device = _tree(client, properties=200, qos=0)
    device.delete()
    assert device.stop() is True
    assert client.flush_bounds == [_FLUSH_FLOOR_S]


@pytest.mark.parametrize(("children", "ahead"), [(20, 20), (21, 21)])
def test_a_graceful_stop_sizes_its_flush_from_the_tree_it_announces(children, ahead):
    client = _FlushingClient()
    root = _tree(client, properties=1)
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        for index in range(children):
            child = Device(id=f"c{index}", name="C", type="dev.test", parent=root)
            with child.state_transition():
                pass
    client.land_everything_queued()
    assert root.stop() is True
    (bound,) = client.flush_bounds
    # The root is flushed last, so what is ahead of it is every other announced device.
    expected_windows = math.ceil(ahead / _PAHO_INFLIGHT_WINDOW)
    assert bound == pytest.approx(_FLUSH_FLOOR_S + expected_windows * 2 * _FLUSH_PER_WINDOW_S)


# The result


def test_a_confirmed_graceful_stop_returns_true():
    client = _FlushingClient()
    device = _tree(client)
    assert device.stop() is True
    assert client.retained["ebus/5/root/$state"] == DeviceState.DISCONNECTED.value


def test_an_unconfirmed_flush_returns_false():
    client = _FlushingClient()
    device = _tree(client)
    client.stall()
    assert device.stop() is False


def test_a_deleted_tree_with_the_link_down_reports_its_clears_did_not_land():
    client = _FlushingClient()
    device = _tree(client, properties=3)
    client._connected = False
    device.delete()
    assert device.stop() is False


def test_even_a_bare_deleted_tree_has_clears_that_did_not_land():
    """delete() clears $state and $description unconditionally, published or not."""
    client = _FlushingClient()
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG)
    client._connected = False
    device.delete()
    assert device.stop() is False


def test_no_client_returns_none():
    device = Device(id="root", name="Root", type="dev.test")
    assert device.stop() is None


def test_announce_false_on_a_live_tree_returns_none():
    client = _FlushingClient()
    device = _tree(client)
    assert device.stop(announce=False) is None
    assert client.flush_bounds == []


def test_an_injected_transport_returns_none():
    client = _FlushingClient()
    device = _injected_tree(client)
    assert device.stop() is None
    assert client.flush_bounds == []
    assert not client.stopped


def test_an_unreachable_broker_reports_the_skipped_disconnected():
    client = _FlushingClient()
    device = _tree(client)
    client._connected = False
    assert device.stop() is False


def test_an_unreachable_broker_with_nothing_announced_returns_none():
    client = _FlushingClient()
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG)
    client._connected = False
    assert device.stop() is None


# The count


def test_delete_all_from_mqtt_counts_only_the_clears_it_published():
    client = _FlushingClient()
    node = Node(id="n", name="N", type="t")
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG, nodes=[node])
    node.add_property(Property(id="kept", value=1, datatype=PropertyDatatype.INTEGER))
    node.add_property(Property(id="event", value=1, datatype=PropertyDatatype.INTEGER, retained=False))
    node.add_property(Property(id="never", value=None, datatype=PropertyDatatype.INTEGER))
    device.publish_alert("a1", "something")
    # One retained value, one $description, one alert. The event property has no
    # retained topic and the never-published one has nothing to retract.
    assert device.delete_all_from_mqtt() == 3


def test_a_descendant_whose_publish_failed_is_reported():
    """The root's own flush cannot speak for a child whose $state never went out."""

    class _RefusingChild(_FlushingClient):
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


def test_a_graceful_stop_of_a_wide_tree_lands_only_under_the_derived_bound():
    def built(client: _FlushingClient) -> Device:
        root = _tree(client)
        with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
            for index in range(60):
                child = Device(id=f"c{index}", name="C", type="dev.test", parent=root)
                with child.state_transition():
                    pass
        client.land_everything_queued()
        return root

    flat = _FlushingClient()
    assert built(flat).stop(flush_timeout=_FLUSH_FLOOR_S) is False
    assert flat.retained["ebus/5/c59/$state"] == DeviceState.READY.value  # never retracted

    derived = _FlushingClient()
    assert built(derived).stop() is True
    assert derived.retained["ebus/5/c59/$state"] == DeviceState.DISCONNECTED.value


def test_a_deleted_tree_on_an_injected_transport_returns_none():
    client = _FlushingClient()
    device = _injected_tree(client)
    device.delete()
    assert device.stop() is None
    assert client.flush_bounds == []


def test_a_connected_tree_with_nothing_announced_returns_none():
    client = _FlushingClient()
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG)
    assert device.stop() is None
    assert client.flush_bounds == []


def test_retracting_a_value_outside_delete_also_sizes_the_flush():
    """set_value(None), delete_property() and delete_node() all retract through
    clear_value(), which is where the tally is taken."""
    client = _FlushingClient()
    node = Node(id="n", name="N", type="t")
    with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
        device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG, nodes=[node])
    properties = [Property(id=f"p{i}", value=i, datatype=PropertyDatatype.INTEGER) for i in range(60)]
    for prop in properties:
        node.add_property(prop)
    client.land_everything_queued()
    for prop in properties:
        prop.set_value(None)
    assert device._unflushed_clears == 60
    device.stop()
    (bound,) = client.flush_bounds
    assert bound > _FLUSH_FLOOR_S
    assert device._unflushed_clears == 0


def test_a_confirmed_declare_lost_clears_the_backlog():
    client = _FlushingClient()
    device = _tree(client, properties=3)
    device.delete()
    queued = device._unflushed_clears
    assert queued
    assert device.declare_lost() is True
    assert device._unflushed_clears == 0


def test_declare_lost_sizes_its_flush_from_the_backlog():
    """A flat bound loses the `lost` behind an ordinary tree's traffic, and a caller
    that disconnects cleanly afterwards has no will to fall back on."""
    flat = _FlushingClient()
    flat_device = _tree(flat, properties=340)
    flat_device.delete()
    assert flat_device.declare_lost() is True
    assert flat.flush_bounds == [_FLUSH_DERIVED_CAP_S]

    explicit = _FlushingClient()
    explicit_device = _tree(explicit, properties=340)
    explicit_device.delete()
    explicit_device.declare_lost(flush_timeout=_FLUSH_FLOOR_S)
    assert explicit.flush_bounds == [_FLUSH_FLOOR_S]


def test_declare_lost_lands_only_under_the_sized_bound():
    def built(client: _FlushingClient) -> Device:
        node = Node(id="n", name="N", type="t")
        with patch("ebus_sdk.homie.MqttClient.from_config", return_value=client):
            device = Device(id="root", name="Root", type="dev.test", mqtt_cfg=MQTT_CFG, nodes=[node])
        for index in range(60):
            node.add_property(Property(id=f"p{index}", value=index, datatype=PropertyDatatype.INTEGER))
        client.land_everything_queued()
        for prop in list(node._properties.values()):
            prop.set_value(None)
        return device

    flat = _FlushingClient()
    built(flat).declare_lost(flush_timeout=_FLUSH_FLOOR_S)
    assert flat.retained["ebus/5/root/$state"] == DeviceState.READY.value  # the lost never landed

    sized = _FlushingClient()
    built(sized).declare_lost()
    assert sized.retained["ebus/5/root/$state"] == DeviceState.LOST.value
