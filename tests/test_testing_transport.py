"""The broker-free transport the SDK exports for consumers to test against (SDK-l6t)."""

from __future__ import annotations

import pytest

from ebus_sdk import Device, Node, Property, PropertyDatatype
from ebus_sdk.testing import PublishedMessage, RecordingTransport, recording_transport  # noqa: F401
from ebus_sdk.transport import MqttControllerTransport, MqttDeviceTransport


def _device(transport, device_id="dev"):
    device = Device(id=device_id, mqttc=transport)
    with device.state_transition():
        node = Node(id="n")
        device.add_node(node)
        node.add_property(Property(id="p", datatype=PropertyDatatype.INTEGER))
    return device, node.properties()["p"]


class TestItSatisfiesTheDeclaredContracts:
    def test_it_satisfies_both_role_protocols(self):
        """The point of exporting it: a consumer who can name the protocol no longer has
        to hand-roll something that satisfies it."""
        transport = RecordingTransport()
        assert isinstance(transport, MqttDeviceTransport)
        assert isinstance(transport, MqttControllerTransport)

    def test_subscribe_accepts_with_retain_so_the_sdk_probe_succeeds(self):
        """The SDK inspects the signature. A fake omitting the parameter is taken for an
        older transport and silently tested on the other path."""
        from ebus_sdk.homie import _subscribe_supports_with_retain

        assert _subscribe_supports_with_retain(RecordingTransport())


class TestTheRetainedStore:
    def test_it_holds_what_a_broker_would_hold(self):
        transport = RecordingTransport()
        _device(transport)[1].set_value(42)
        assert transport.retained["ebus/5/dev/n/p"] == "42"
        assert transport.retained["ebus/5/dev/$state"] == "ready"

    def test_a_zero_length_retained_payload_retracts_the_topic(self):
        """The rule every hand-rolled fake rediscovers, usually after asserting a topic is
        present where a real broker would have dropped it."""
        transport = RecordingTransport()
        prop = _device(transport)[1]
        prop.set_value(42)
        assert "ebus/5/dev/n/p" in transport.retained
        prop.set_value(None)
        assert "ebus/5/dev/n/p" not in transport.retained
        assert transport.published[-1] == PublishedMessage("ebus/5/dev/n/p", "", 2, True)

    def test_a_non_retained_publish_never_enters_the_store(self):
        transport = RecordingTransport()
        transport.publish("t", "event", retain=False)
        assert transport.retained == {}
        assert transport.published[-1].payload == "event"

    def test_the_state_payload_is_a_string_not_an_enum(self):
        """`$state` is published as a DeviceState, which is a StrEnum and so reaches the
        wire correctly; a broker holds a string, so the store does too."""
        transport = RecordingTransport()
        _device(transport)
        assert type(transport.retained["ebus/5/dev/$state"]) is str

    def test_a_pre_311_str_enum_stores_its_value_not_its_name(self):
        """Pinned against the `(str, Enum)` shape `StrEnum` falls back to before Python
        3.11, whose `__str__` gives `Shape.READY`. paho encodes the str VALUE, so a
        `str()` here would make the double disagree with the wire on 3.10 alone. CI
        caught exactly that; this asserts it on every version."""
        from enum import Enum

        class Shape(str, Enum):
            READY = "ready"

        assert str(Shape.READY) != "ready"  # the trap itself
        transport = RecordingTransport()
        transport.publish("t", Shape.READY, retain=True)
        assert transport.retained["t"] == "ready"
        assert type(transport.retained["t"]) is str

    def test_bytes_are_decoded_as_a_broker_would_hold_them(self):
        transport = RecordingTransport()
        transport.publish("t", b"42", retain=True)
        assert transport.retained["t"] == "42"

    def test_topics_lists_the_store_sorted_and_filtered(self):
        transport = RecordingTransport()
        _device(transport)[1].set_value(1)
        assert transport.topics() == sorted(transport.topics())
        assert transport.topics("ebus/5/dev/n/") == ["ebus/5/dev/n/p"]


class TestStrictness:
    @pytest.mark.parametrize("member", ["start", "stop", "publish_and_flush", "wait_until_drained"])
    def test_an_owned_only_member_raises_with_the_reason(self, member):
        """A MagicMock answers these silently and the test passes while asserting nothing."""
        transport = RecordingTransport()
        with pytest.raises(AttributeError, match="transportMemberOwnedOnly"):
            getattr(transport, member)

    def test_it_stays_absent_rather_than_merely_raising(self):
        """`hasattr` must report False: a consumer probing for the member should conclude
        it is not there, which is what the protocol guarantees."""
        assert not hasattr(RecordingTransport(), "stop")

    def test_an_unknown_attribute_raises_the_ordinary_error(self):
        with pytest.raises(AttributeError, match="no attribute 'nonsense'"):
            RecordingTransport().nonsense


class TestLinkStateVersusLifecycle:
    def test_is_running_survives_a_disconnect(self):
        """The trap the protocol docstring names: the publish path gates on
        `is_running or is_connected()`, so a fake tracking the link in both closes that
        gate for the whole of an outage."""
        transport = RecordingTransport()
        transport.disconnect()
        assert transport.is_running is True
        assert transport.is_connected() is False

    def test_a_device_still_publishes_while_the_link_is_down(self):
        transport = RecordingTransport()
        _, prop = _device(transport)
        transport.disconnect()
        transport.clear()
        assert prop.set_value(7) is not False
        assert transport.retained["ebus/5/dev/n/p"] == "7"

    def test_is_running_false_closes_the_gate(self):
        transport = RecordingTransport(is_running=False, connected=False)
        _, prop = _device(transport)
        transport.clear()
        prop.set_value(9)
        assert transport.published == []


class TestDelivery:
    def test_it_delivers_a_set_to_the_property(self):
        """A str payload is encoded, because the SDK's /set path decodes what it is
        handed; a fake passing str makes every inbound /set throw."""
        received = []
        transport = RecordingTransport()
        device = Device(id="dev", mqttc=transport)
        with device.state_transition():
            node = Node(id="n")
            device.add_node(node)
            node.add_property(
                Property(
                    id="p",
                    datatype=PropertyDatatype.INTEGER,
                    settable=True,
                    set_callback=received.append,
                )
            )
        assert transport.deliver("ebus/5/dev/n/p/set", "5") is True
        assert received == ["5"]

    def test_a_retained_set_is_ignored(self):
        """Reaches the SDK only because subscribe took `with_retain`; a controller
        publishes /set non-retained, so a retained one is a stale replay."""
        received = []
        transport = RecordingTransport()
        device = Device(id="dev", mqttc=transport)
        with device.state_transition():
            node = Node(id="n")
            device.add_node(node)
            node.add_property(
                Property(
                    id="p",
                    datatype=PropertyDatatype.INTEGER,
                    settable=True,
                    set_callback=received.append,
                )
            )
        transport.deliver("ebus/5/dev/n/p/set", "5", retain=True)
        assert received == []

    def test_delivery_to_nothing_reports_it(self):
        assert RecordingTransport().deliver("no/subscriber", "x") is False

    @pytest.mark.parametrize(
        "filter_, topic, matches",
        [
            ("a/b/c", "a/b/c", True),
            ("a/+/c", "a/x/c", True),
            ("a/+/c", "a/x/y", False),
            ("a/#", "a/b/c/d", True),
            ("+/5/+/$state", "ebus/5/dev/$state", True),
            ("a/b", "a/b/c", False),
            ("a/b/c", "a/b", False),
        ],
    )
    def test_it_matches_mqtt_wildcards(self, filter_, topic, matches):
        from ebus_sdk.testing import _topic_matches

        assert _topic_matches(filter_, topic) is matches


class TestTheFixtureAndEmptyStrings:
    def test_the_fixture_yields_a_fresh_transport(self, recording_transport):  # noqa: F811
        assert isinstance(recording_transport, RecordingTransport)
        assert recording_transport.published == []

    def test_value_decodes_the_empty_string_encoding(self):
        """convention.md encodes an empty string as one null byte, distinct from the
        zero-length payload that retracts. `payload` keeps the wire bytes; `value` decodes."""
        transport = RecordingTransport()
        device = Device(id="dev", mqttc=transport)
        with device.state_transition():
            node = Node(id="n")
            device.add_node(node)
            node.add_property(Property(id="p", datatype=PropertyDatatype.STRING))
        transport.clear()
        node.properties()["p"].set_value("")
        message = transport.published[-1]
        assert message.payload == "\x00"
        assert message.value == ""

    def test_unsubscribe_is_recorded(self):
        transport = RecordingTransport()
        transport.subscribe("a/b", param=lambda *a: None)
        transport.unsubscribe("a/b")
        assert transport.unsubscribed == ["a/b"]
        assert transport.deliver("a/b", "x") is False


class TestInboundPayloadTypes:
    """A caller-supplied transport may deliver bytes, bytearray or str (GH #149)."""

    @staticmethod
    def _settable(transport):
        received = []
        device = Device(id="dev", mqttc=transport)
        with device.state_transition():
            node = Node(id="n")
            device.add_node(node)
            node.add_property(
                Property(
                    id="p",
                    datatype=PropertyDatatype.STRING,
                    settable=True,
                    set_callback=received.append,
                )
            )
        return received

    @pytest.mark.parametrize("payload", [b"hello", bytearray(b"hello"), "hello"], ids=["bytes", "bytearray", "str"])
    def test_every_payload_type_reaches_the_callback(self, payload):
        """paho delivers bytes, but nothing in the transport contract obliges a
        caller-supplied transport to match it."""
        transport = RecordingTransport()
        received = self._settable(transport)
        transport.subscriptions["ebus/5/dev/n/p/set"]("ebus/5/dev/n/p/set", payload, False)
        assert received == ["hello"]

    def test_undecodable_bytes_are_reported_as_a_payload_fault(self, caplog):
        """Not as propertySetCallbackException, which named the callback for a fault in
        the payload and told a reader to look in the wrong place."""
        transport = RecordingTransport()
        received = self._settable(transport)
        with caplog.at_level("WARNING"):
            transport.subscriptions["ebus/5/dev/n/p/set"]("ebus/5/dev/n/p/set", b"\xff\xfe", False)
        assert received == []
        assert "reason=payloadNotUtf8" in caplog.text
        assert "propertySetCallbackException" not in caplog.text
