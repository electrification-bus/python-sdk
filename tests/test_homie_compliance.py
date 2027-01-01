"""Homie 5 convention compliance of the device role (issue #95).

Line numbers in docstrings refer to homieiot/convention@7edc221 convention.md.
"""

import datetime
import decimal
import enum
from fractions import Fraction
import inspect
import hashlib
import json
import logging
import socket
import time
from unittest.mock import MagicMock, patch

import pytest
from ebus_mqtt_client import MqttClient

from ebus_sdk.homie import (
    description_content_hash,
    enum_format_values,
    description_version,
    property_description_problem,
    EBUS_HOMIE_DOMAIN,
    EBUS_HOMIE_VERSION_MAJOR,
    Device,
    DeviceState,
    Node,
    Property,
    PropertyDatatype,
    _exact_number,
    _has_iso_week_53,
    _numeric_format,
    _parse_set_payload,
    _warn_invalid_once,
)

BASE = f"{EBUS_HOMIE_DOMAIN}/{EBUS_HOMIE_VERSION_MAJOR}"


def _mock_mqtt_client():
    mock = MagicMock()
    mock.is_running = True
    mock.is_connected.return_value = True
    mock.publish.return_value = MagicMock(rc=0)
    mock.subscribe.return_value = (0, 1)
    return mock


def _make_root(device_id="root", **kwargs):
    with patch("ebus_sdk.homie.MqttClient.from_config") as from_config:
        client = _mock_mqtt_client()
        from_config.return_value = client
        device = Device(id=device_id, mqtt_cfg={"host": "localhost", "port": 1883}, **kwargs)
        # A device built without nodes publishes nothing until its first transition.
        with device.state_transition():
            pass
        return device, client


def _announced(device):
    """Run the device's first transition, as a caller populating it does."""
    with device.state_transition():
        pass
    return device


def _publishes(client):
    """(topic, payload) for every plain publish, in order."""
    return [(c.args[0], c.args[1]) for c in client.publish.call_args_list]


# ── A. Lifecycle and teardown ────────────────────────────────────────────


class TestStopAnnouncesEveryDevice:
    """:280-281: every device sends `disconnected` before the clean disconnect."""

    def test_owned_stop_publishes_disconnected_descendants_first_root_last(self):
        root, client = _make_root()
        child = _announced(Device(id="child", parent=root))
        _announced(Device(id="grandchild", parent=child))
        client.publish.reset_mock()

        root.stop()

        states = [(t, p) for t, p in _publishes(client) if t.endswith("/$state")]
        # One list, in order: the root rides the same publish() as its descendants and
        # goes last, so the barrier that follows it covers theirs too.
        assert states == [
            (f"{BASE}/grandchild/$state", "disconnected"),
            (f"{BASE}/child/$state", "disconnected"),
            (f"{BASE}/root/$state", "disconnected"),
        ]
        client.wait_until_drained.assert_called_once()
        client.stop.assert_called_once()
        assert root.state() == child.state() == DeviceState.DISCONNECTED

    def test_stop_from_a_child_announces_the_whole_tree(self):
        root, client = _make_root()
        child = _announced(Device(id="child", parent=root))
        client.publish.reset_mock()

        child.stop()

        assert (f"{BASE}/child/$state", "disconnected") in _publishes(client)
        assert _publishes(client)[-1][0] == f"{BASE}/root/$state"

    def test_injected_stop_publishes_disconnected_for_every_device(self):
        client = _mock_mqtt_client()
        root = _announced(Device(id="root", mqttc=client))
        _announced(Device(id="child", parent=root))
        client.reset_mock()

        root.stop()

        assert _publishes(client) == [
            (f"{BASE}/child/$state", "disconnected"),
            (f"{BASE}/root/$state", "disconnected"),
        ]
        client.wait_until_drained.assert_not_called()
        client.stop.assert_not_called()


class TestSilentStopIsABadDisconnect:
    """:281 and :284: a teardown that announced nothing must not disconnect cleanly."""

    def _recorder(self, client):
        order = MagicMock()
        order.attach_mock(client.mqttc.loop_stop, "loop_stop")
        order.attach_mock(client.mqttc.socket.return_value.shutdown, "shutdown")
        order.attach_mock(client.stop, "stop")
        return order

    def test_announce_false_drops_the_socket_before_the_client_stop(self):
        root, client = _make_root()
        order = self._recorder(client)

        root.stop(announce=False)

        names = [c[0] for c in order.mock_calls]
        assert names.index("loop_stop") < names.index("shutdown") < names.index("stop")
        client.mqttc.socket.return_value.shutdown.assert_called_once_with(socket.SHUT_RDWR)
        client.wait_until_drained.assert_not_called()

    def test_declare_lost_then_silent_stop_publishes_lost_and_lets_the_will_fire(self):
        root, client = _make_root()
        Device(id="child", parent=root)
        client.publish.reset_mock()

        root.declare_lost()
        root.stop(announce=False)

        assert (f"{BASE}/root/$state", "lost") in _publishes(client)
        assert all(p != "disconnected" for _, p in _publishes(client))
        client.mqttc.socket.return_value.shutdown.assert_called_once()

    def test_default_stop_disconnects_cleanly(self):
        root, client = _make_root()
        root.stop()
        client.mqttc.socket.return_value.shutdown.assert_not_called()
        client.stop.assert_called_once()


class TestWill:
    """:45-47 and :689-691: the will carries the tree's QoS and is retained."""

    def test_will_carries_qos_and_retain(self):
        root, _ = _make_root(qos=1)
        will = root.will()
        assert will["qos"] == 1
        assert will["retain"] is True

    def test_owned_client_is_built_with_the_full_will(self):
        with patch("ebus_sdk.homie.MqttClient.from_config") as from_config:
            from_config.return_value = _mock_mqtt_client()
            root = Device(id="root", mqtt_cfg={"host": "localhost"})
            assert from_config.call_args.kwargs["lwt"]["qos"] == root.qos


class TestChildRemovalOrder:
    """:635-641: update the parent first, then clear the child starting with `$state`."""

    def test_parent_reannounces_before_the_child_is_cleared(self):
        root, client = _make_root()
        child = Device(id="child", parent=root)
        child.add_node(child.new_node("n"))
        client.publish.reset_mock()

        child.delete()

        events = _publishes(client)
        parent_init = events.index((f"{BASE}/root/$state", "init"))
        parent_desc = next(i for i, (t, _) in enumerate(events) if t == f"{BASE}/root/$description")
        parent_ready = events.index((f"{BASE}/root/$state", "ready"))
        child_state = events.index((f"{BASE}/child/$state", ""))
        child_desc = events.index((f"{BASE}/child/$description", ""))
        assert parent_init < parent_desc < parent_ready < child_state < child_desc
        assert "child" not in json.loads(events[parent_desc][1])["children"]

    def test_batched_removal_defers_the_parent_update(self):
        root, client = _make_root()
        children = [Device(id=f"c{i}", parent=root) for i in range(3)]
        client.publish.reset_mock()

        with root.state_transition():
            for child in children:
                child.delete()

        root_states = [p for t, p in _publishes(client) if t == f"{BASE}/root/$state"]
        assert root_states == ["init", "ready"]


class TestDeletedDeviceStaysDeleted:
    """:272 and :288: a device without `$state` does not exist; nothing may re-create it."""

    def test_delete_then_stop_publishes_no_state(self):
        root, client = _make_root()
        Device(id="child", parent=root)
        root.delete()
        client.publish.reset_mock()

        root.stop()

        assert not [t for t, _ in _publishes(client) if t.endswith("/$state")]
        # Nothing is announced, but the barrier waits for delete()'s queued clears to
        # reach the broker before the disconnect.
        client.wait_until_drained.assert_called_once()
        client.stop.assert_called_once()

    def test_delete_then_silent_stop_disconnects_cleanly(self):
        """A bad disconnect would fire the will and re-create the device as `lost`."""
        root, client = _make_root()
        root.delete()

        root.stop(announce=False)

        client.mqttc.socket.return_value.shutdown.assert_not_called()
        client.stop.assert_called_once()

    def test_a_reconnect_after_delete_republishes_nothing(self):
        root, client = _make_root()
        root.add_node(root.new_node("n"))
        root.delete()
        client.publish.reset_mock()

        root.on_connect()

        assert client.publish.call_args_list == []


def _populate(device, value=1.5):
    node = device.new_node("n")
    device.add_node(node)
    node.add_property(Property(id="p", value=value, datatype=PropertyDatatype.FLOAT))
    return node


def _wire(client):
    """Each publish as (topic, payload), with a $description reduced to its `children`."""
    out = []
    for topic, payload in _publishes(client):
        topic = topic[len(BASE) + 1 :]
        if topic.endswith("/$description") and payload:
            payload = ("children", json.loads(payload)["children"])
        out.append((topic, payload))
    return out


class TestConstructionWithoutNodes:
    """:279 and :620-629: a device announces itself once, in the caller's first transition,
    and its parent's add-child update follows the child's first `ready`."""

    def test_a_child_populated_in_one_transition_announces_once_then_the_parent(self):
        client = _mock_mqtt_client()
        root = _announced(Device(id="root", mqttc=client))
        client.reset_mock()

        child = Device(id="child", parent=root)
        assert _publishes(client) == []
        assert root.description()["children"] == []

        with child.state_transition():
            _populate(child)

        assert _wire(client) == [
            ("child/$state", "init"),
            ("child/n/p", "1.5"),
            ("child/$description", ("children", [])),
            ("child/$state", "ready"),
            ("root/$state", "init"),
            ("root/$description", ("children", ["child"])),
            ("root/$state", "ready"),
        ]

    def test_a_root_built_without_nodes_publishes_nothing_until_populated(self):
        client = _mock_mqtt_client()
        root = Device(id="root", mqttc=client)
        assert _publishes(client) == []
        assert root.state() is None

        with root.state_transition():
            _populate(root)

        assert _wire(client) == [
            ("root/$state", "init"),
            ("root/n/p", "1.5"),
            ("root/$description", ("children", [])),
            ("root/$state", "ready"),
        ]

    def test_an_owned_root_on_connect_before_populating_publishes_nothing(self):
        with patch("ebus_sdk.homie.MqttClient.from_config") as from_config:
            client = _mock_mqtt_client()
            from_config.return_value = client
            root = Device(id="root", mqtt_cfg={"host": "localhost", "port": 1883})

        root.on_connect()

        assert _publishes(client) == []

    def test_add_node_outside_a_transition_is_the_first_announcement(self):
        client = _mock_mqtt_client()
        root = Device(id="root", mqttc=client)

        root.add_node(root.new_node("n"))

        assert _wire(client) == [
            ("root/$state", "init"),
            ("root/$description", ("children", [])),
            ("root/$state", "ready"),
        ]

    def test_a_device_built_with_nodes_announces_at_construction(self):
        client = _mock_mqtt_client()
        root = _announced(Device(id="root", mqttc=client))
        client.reset_mock()
        prop = Property(id="p", value=1.5, datatype=PropertyDatatype.FLOAT)
        node = Node(id="n", properties={"p": prop})
        prop.set_node(node)

        Device(id="child", parent=root, nodes=[node])

        assert _wire(client) == [
            ("child/$state", "init"),
            ("child/n/p", "1.5"),
            ("child/$description", ("children", [])),
            ("child/$state", "ready"),
            ("root/$state", "init"),
            ("root/$description", ("children", ["child"])),
            ("root/$state", "ready"),
        ]

    def test_refresh_tree_before_the_first_transition_publishes_nothing(self):
        client = _mock_mqtt_client()
        root = Device(id="root", mqttc=client)
        Device(id="child", parent=root)

        root.refresh_tree()

        assert _publishes(client) == []

    def test_refresh_tree_skips_a_child_not_yet_announced(self):
        client = _mock_mqtt_client()
        root = _announced(Device(id="root", mqttc=client))
        Device(id="child", parent=root)
        client.reset_mock()

        root.refresh_tree()

        assert _wire(client) == [
            ("root/$description", ("children", [])),
            ("root/$state", "ready"),
        ]

    def test_a_childless_child_built_inside_the_parent_transition_is_announced_at_its_exit(self):
        client = _mock_mqtt_client()
        root = _announced(Device(id="root", mqttc=client))
        client.reset_mock()

        with root.state_transition():
            bess = Device(id="bess", parent=root)
            Device(id="mid", parent=bess)

        assert _wire(client) == [
            ("root/$state", "init"),
            ("bess/$state", "init"),
            ("mid/$state", "init"),
            ("mid/$description", ("children", [])),
            ("mid/$state", "ready"),
            ("bess/$description", ("children", ["mid"])),
            ("bess/$state", "ready"),
            ("root/$description", ("children", ["bess"])),
            ("root/$state", "ready"),
        ]

    def test_stop_announces_nothing_for_a_device_never_announced(self):
        client = _mock_mqtt_client()
        root = _announced(Device(id="root", mqttc=client))
        Device(id="child", parent=root)
        client.reset_mock()

        root.stop()

        assert _wire(client) == [("root/$state", "disconnected")]

    def test_deleting_a_child_never_announced_leaves_the_parent_alone(self):
        client = _mock_mqtt_client()
        root = _announced(Device(id="root", mqttc=client))
        child = Device(id="child", parent=root)
        client.reset_mock()

        child.delete()

        assert not [t for t, _ in _publishes(client) if t.startswith(f"{BASE}/root/")]


# ── B. $description ──────────────────────────────────────────────────────


def _descriptions(client, device_id):
    return [json.loads(p) for t, p in _publishes(client) if t == f"{BASE}/{device_id}/$description" and p]


def _states(client, device_id):
    return [p for t, p in _publishes(client) if t == f"{BASE}/{device_id}/$state"]


def _invalid_input_warnings(caplog):
    return [r for r in caplog.records if r.getMessage().startswith("reason=p")]


class TestWarnInvalidOnce:
    """Once per object and problem, for the checks that deliberately stay warnings."""

    def test_once_per_owner_and_problem(self, caplog):
        a, b = Device(id="a"), Device(id="b")
        with caplog.at_level(logging.WARNING, logger="homie"):
            _warn_invalid_once(a, "p1", "reason=p1,id=a")
            _warn_invalid_once(a, "p1", "reason=p1,id=a")
            _warn_invalid_once(a, "p2", "reason=p2,id=a")
            _warn_invalid_once(b, "p1", "reason=p1,id=b")
        messages = [r.getMessage() for r in _invalid_input_warnings(caplog)]
        assert messages == ["reason=p1,id=a", "reason=p2,id=a", "reason=p1,id=b"]

    def test_it_no_longer_promises_a_raise(self, caplog):
        """The hint belonged to the categories that now raise. A duplicate node or
        property id is deliberately a warning, since the convention sanctions
        replacement, so it must not carry a promise nothing intends to keep."""
        device = Device(id="a")
        with caplog.at_level(logging.WARNING, logger="homie"):
            _warn_invalid_once(device, "p1", "reason=p1,id=a")
        assert "will raise" not in caplog.text


class TestPropertyDescriptionPredicate:
    """The predicate beside the raising mutators (GH #142)."""

    @pytest.mark.parametrize(
        "datatype, fmt, problem",
        [
            (PropertyDatatype.INTEGER, None, None),
            (PropertyDatatype.ENUM, "a,b", None),
            (PropertyDatatype.ENUM, "a,,b", "propertyEnumFormatEmptyValue"),
            (PropertyDatatype.ENUM, "a,a", "propertyEnumFormatDuplicate"),
            (PropertyDatatype.ENUM, None, "propertyFormatMissing"),
            (PropertyDatatype.COLOR, "rgb,cmyk", "propertyColorFormatInvalid"),
            ("bogus", None, "propertyDatatypeUnknown"),
            (None, None, "propertyDatatypeMissing"),
        ],
    )
    def test_it_reports_the_reason_code(self, datatype, fmt, problem):
        assert property_description_problem(datatype, fmt) == problem

    def test_retained_none_is_reported_and_defaults_true(self):
        assert property_description_problem(PropertyDatatype.INTEGER, None, None) == "propertyRetainedNull"
        assert property_description_problem(PropertyDatatype.INTEGER) is None

    @pytest.mark.parametrize(
        "datatype, fmt",
        [
            (PropertyDatatype.ENUM, "a,,b"),
            (PropertyDatatype.ENUM, "a,a"),
            (PropertyDatatype.COLOR, "cmyk"),
            (PropertyDatatype.ENUM, "a,b"),
            (PropertyDatatype.INTEGER, None),
        ],
    )
    def test_it_agrees_with_the_constructor(self, datatype, fmt):
        """Promoted rather than copied: the raise derives its reason from the predicate,
        so they cannot describe different rules."""
        predicted = property_description_problem(datatype, fmt)
        try:
            Property(id="p", datatype=datatype, format=fmt)
            raised = None
        except ValueError as e:
            raised = str(e).split(",")[0].removeprefix("reason=")
        assert predicted == raised


class TestEnumFormatValues:
    """The enum format parser, sibling to the exported json ones (GH #142)."""

    def test_it_splits_literally(self):
        """convention.md:392 makes surrounding whitespace significant, so the split is
        literal rather than stripped."""
        assert enum_format_values("on,off") == ["on", "off"]
        assert enum_format_values(" a,b ") == [" a", "b "]

    @pytest.mark.parametrize("value", ["", None, 5])
    def test_it_reports_no_values_rather_than_an_empty_list(self, value):
        assert enum_format_values(value) is None

    def test_a_malformed_format_is_the_predicate_s_job(self):
        """It splits; whether the result is legal is property_description_problem's."""
        assert enum_format_values("a,,b") == ["a", "", "b"]
        assert property_description_problem(PropertyDatatype.ENUM, "a,,b") == "propertyEnumFormatEmptyValue"


class TestDescriptionHashExports:
    """The pair rust-sdk was reaching into the private method for (GH #142)."""

    def _described(self):
        node = Node(id="n", name="N", type="t")
        device = Device(id="root", name="R", type="dev.test", nodes=[node])
        node.add_property(Property(id="p", value=1, datatype=PropertyDatatype.INTEGER))
        return device.description()

    def test_the_version_in_the_document_is_the_exported_derivation(self):
        description = self._described()
        assert description["version"] == description_version(description)

    def test_the_version_is_the_top_52_bits_of_the_digest(self):
        description = self._described()
        assert description_version(description) == int(description_content_hash(description)[:13], 16)
        assert 0 <= description_version(description) < 2**52

    def test_the_private_alias_still_agrees(self):
        """Kept until rust-sdk's vector generator moves off it."""
        description = self._described()
        assert Device._description_content_hash(description) == description_content_hash(description)

    def test_hashing_the_published_bytes_does_not_reproduce_it(self):
        """The trap the docstring names: the canonical form is sorted and the published
        document is not, so a consumer must reparse rather than hash the payload."""
        description = self._described()
        published = json.dumps(description)
        assert hashlib.sha256(published.encode()).hexdigest() != description_content_hash(description)

    def test_it_ignores_the_version_key(self):
        description = self._described()
        without = {k: v for k, v in description.items() if k != "version"}
        assert description_content_hash(without) == description_content_hash(description)


class TestDescriptionVersion:
    """:215: a new version whenever the document changes, and only then."""

    def test_version_is_a_52_bit_integer(self):
        root, _ = _make_root()
        version = root.description()["version"]
        assert isinstance(version, int)
        assert 0 <= version < 2**52

    def test_equal_content_has_equal_version(self):
        a = Device(id="same")
        b = Device(id="same")
        assert a.description()["version"] == b.description()["version"]

    def test_a_content_change_changes_the_version(self):
        root, _ = _make_root()
        before = root.description()["version"]
        root.add_node(root.new_node("n"))
        assert root.description()["version"] != before

    def test_reconnect_republishes_the_same_document_without_init(self):
        root, client = _make_root()
        root.add_node(root.new_node("n"))
        published = _descriptions(client, "root")[-1]
        client.publish.reset_mock()

        root.on_connect()

        assert _descriptions(client, "root") == [published]
        assert _states(client, "root") == ["ready"]


class TestDescriptionChangesOnlyInPermittedStates:
    """:207: `$description` may change only in `init`, `disconnected` or `lost`."""

    def test_a_change_while_sleeping_is_wrapped_in_init_and_returns_to_sleeping(self):
        root, client = _make_root()
        root.set_state(DeviceState.SLEEPING)
        client.publish.reset_mock()

        root.add_node(root.new_node("n"))

        events = [(t.rsplit("/", 1)[1], p) for t, p in _publishes(client)]
        assert events[0] == ("$state", "init")
        assert [e for e in events if e[0] == "$description"]
        assert events[-1] == ("$state", "sleeping")
        assert root.state() == DeviceState.SLEEPING

    def test_a_child_added_to_a_sleeping_parent_wraps_the_parent(self):
        root, client = _make_root()
        root.set_state(DeviceState.SLEEPING)
        client.publish.reset_mock()

        _announced(Device(id="child", parent=root))

        assert _states(client, "root") == ["init", "sleeping"]

    def test_publish_description_while_ready_wraps_only_a_change(self):
        root, client = _make_root()
        client.publish.reset_mock()
        root.publish_description()
        assert client.publish.call_args_list == []


class TestDescriptionFields:
    def test_unset_device_and_node_type_are_omitted(self):
        """:218 and :305: `type` is not nullable."""
        device = Device(id="d")
        device.add_node(Node(id="n"))
        description = device.description()
        assert "type" not in description
        assert "type" not in description["nodes"]["n"]

    def test_set_types_are_kept(self):
        device = Device(id="d", type="t")
        device.add_node(Node(id="n", type="nt"))
        assert device.description()["type"] == "t"
        assert device.description()["nodes"]["n"]["type"] == "nt"

    def test_json_format_dict_is_published_as_a_string(self):
        """:395: the JSONschema is a string, not a nested object."""
        schema = {"type": "object"}
        prop = Property(id="j", datatype=PropertyDatatype.JSON, format=schema)
        assert prop.description()["format"] == json.dumps(schema)

    def test_extras_cannot_add_root_or_parent_to_a_root(self):
        """:220: `root` MUST be omitted on the root device."""
        with pytest.raises(ValueError, match=r"reason=deviceDescriptionExtrasCoreFieldDropped,id=r,field=parent,root"):
            Device(id="r", description_extras={"root": "x", "parent": "y", "imported-from": "z"})

    @pytest.mark.parametrize("field", ["homie", "version", "nodes", "name", "type", "children", "extensions"])
    def test_extras_cannot_set_any_core_field(self, field):
        with pytest.raises(ValueError, match=rf"reason=deviceDescriptionExtrasCoreFieldDropped,id=r,field={field}\b"):
            Device(id="r", description_extras={field: "x"})

    def test_a_child_with_core_extras_is_not_attached_and_publishes_nothing(self):
        root, client = _make_root()
        client.publish.reset_mock()
        with pytest.raises(ValueError, match="reason=deviceDescriptionExtrasCoreFieldDropped,id=child"):
            Device(id="child", parent=root, description_extras={"root": "elsewhere"})
        assert root.children() == []
        assert client.publish.call_args_list == []

    def test_extension_extras_are_kept(self):
        device = Device(id="r", description_extras={"imported-from": "z"})
        assert device.description()["imported-from"] == "z"


# Invalid property $description input (#91): (kwargs, reason). Each raises ValueError.
_INVALID_PROPERTY_INPUT = [
    ({"datatype": PropertyDatatype.FLOAT, "retained": None}, "propertyRetainedNull"),  # :343
    ({}, "propertyDatatypeMissing"),  # :340
    ({"datatype": "decimal"}, "propertyDatatypeUnknown"),
    ({"datatype": PropertyDatatype.ENUM}, "propertyFormatMissing"),  # :392
    ({"datatype": PropertyDatatype.COLOR}, "propertyFormatMissing"),  # :393
    ({"datatype": PropertyDatatype.ENUM, "format": "a,,b"}, "propertyEnumFormatEmptyValue"),  # :392
    ({"datatype": PropertyDatatype.ENUM, "format": "a,b,a"}, "propertyEnumFormatDuplicate"),  # :392
    ({"datatype": PropertyDatatype.COLOR, "format": "rgb,cmyk"}, "propertyColorFormatInvalid"),  # :393
]
_INVALID_IDS = [f"{reason}-{kwargs.get('datatype')}" for kwargs, reason in _INVALID_PROPERTY_INPUT]


class TestInvalidPropertyInputRaises:
    """Invalid producer input raises at every entry point, before anything is published (#91)."""

    @pytest.mark.parametrize(("kwargs", "reason"), _INVALID_PROPERTY_INPUT, ids=_INVALID_IDS)
    def test_constructor(self, kwargs, reason):
        with pytest.raises(ValueError, match=rf"reason={reason},propertyID=p\b"):
            Property(id="p", **kwargs)

    @pytest.mark.parametrize(("kwargs", "reason"), _INVALID_PROPERTY_INPUT, ids=_INVALID_IDS)
    def test_from_dict(self, kwargs, reason):
        with pytest.raises(ValueError, match=rf"reason={reason},propertyID=p\b"):
            Property(from_dict={"id": "p", **kwargs})

    @pytest.mark.parametrize(("kwargs", "reason"), _INVALID_PROPERTY_INPUT, ids=_INVALID_IDS)
    def test_add_property_from_dict_publishes_and_adds_nothing(self, kwargs, reason):
        root, client = _make_root()
        node = root.new_node("n")
        root.add_node(node)
        client.publish.reset_mock()

        with pytest.raises(ValueError, match=rf"reason={reason},propertyID=p\b"):
            node.add_property_from_dict({"id": "p", **kwargs})

        assert node.get_property("p") is None
        assert client.publish.call_args_list == []
        assert root.state() == DeviceState.READY

    @pytest.mark.parametrize(
        ("fmt", "reason"),
        [(None, "propertyFormatMissing"), ("", "propertyFormatMissing"), ("a,a", "propertyEnumFormatDuplicate")],
    )
    def test_set_format_raises_and_keeps_the_old_format(self, fmt, reason):
        prop = Property(id="e", datatype=PropertyDatatype.ENUM, format="a,b")
        with pytest.raises(ValueError, match=rf"reason={reason},propertyID=e\b"):
            prop.set_format(fmt)
        assert prop.format() == "a,b"

    def test_valid_input_still_constructs(self):
        Property(id="e", datatype=PropertyDatatype.ENUM, format="a,b")
        Property(id="c", datatype=PropertyDatatype.COLOR, format="rgb,hsv,xyz")
        Property(id="j", datatype=PropertyDatatype.JSON)
        Property(id="f", datatype="float", retained=False)


class TestNewValuesPrecedeReady:
    """:279: `ready` follows every value it vouches for."""

    def test_add_property_on_a_ready_device(self):
        root, client = _make_root()
        node = root.new_node("n")
        root.add_node(node)
        client.publish.reset_mock()

        node.add_property(Property(id="p", value=5, datatype=PropertyDatatype.INTEGER))

        events = [(t.rsplit("/", 1)[1], p) for t, p in _publishes(client)]
        kinds = [e[0] if e[0].startswith("$") else "value" for e in events]
        assert kinds == ["$state", "value", "$description", "$state"]
        assert events[0][1] == "init" and events[-1][1] == "ready"

    def test_add_node_on_a_ready_device(self):
        root, client = _make_root()
        node = Node(id="n")
        node._properties["p"] = Property(id="p", value=1.5, datatype=PropertyDatatype.FLOAT, node=node)
        client.publish.reset_mock()

        root.add_node(node)

        events = [(t.rsplit("/", 1)[1], p) for t, p in _publishes(client)]
        kinds = [e[0] if e[0].startswith("$") else "value" for e in events]
        assert kinds == ["$state", "value", "$description", "$state"]

    def test_add_property_on_a_detached_node_publishes_only_the_value(self):
        """:616: no init/ready flap when the $description does not change."""
        root, client = _make_root()
        node = root.new_node("n")
        client.publish.reset_mock()

        node.add_property(Property(id="a", value=1, datatype=PropertyDatatype.INTEGER))
        node.add_property(Property(id="b", value=2, datatype=PropertyDatatype.INTEGER))

        assert _publishes(client) == [(f"{BASE}/root/n/a", "1"), (f"{BASE}/root/n/b", "2")]

        root.add_node(node)
        assert _states(client, "root") == ["init", "ready"]

    def test_re_adding_an_identical_property_publishes_only_the_value(self):
        root, client = _make_root()
        node = root.new_node("n")
        root.add_node(node)
        node.add_property(Property(id="a", value=1, datatype=PropertyDatatype.INTEGER))
        client.publish.reset_mock()

        node.add_property(Property(id="a", value=1, datatype=PropertyDatatype.INTEGER))

        assert _publishes(client) == [(f"{BASE}/root/n/a", "1")]

    def test_inside_a_transition_nothing_extra_is_published(self):
        root, client = _make_root()
        client.publish.reset_mock()
        with root.state_transition():
            root.add_node(root.new_node("a"))
            root.add_node(root.new_node("b"))
        assert _states(client, "root") == ["init", "ready"]
        assert len(_descriptions(client, "root")) == 1


class TestDescriptionCacheInvalidation:
    def test_clearing_the_description_topic_lets_the_next_publish_through(self):
        root, client = _make_root()
        root.clear_retained_topic(f"{BASE}/root/$description")
        client.publish.reset_mock()

        root.publish_description()

        assert len(_descriptions(client, "root")) == 1

    def test_refresh_after_invalidation_publishes_ready_once_and_last(self):
        """:207 and :279: init first, then the document, values and children, then ready."""
        root, client = _make_root()
        node = root.new_node("n")
        root.add_node(node)
        node.add_property(Property(id="p", value=1.5, datatype=PropertyDatatype.FLOAT))
        _announced(Device(id="kid", parent=root))
        root.clear_retained_topic(f"{BASE}/root/$description")
        client.publish.reset_mock()

        root.refresh_tree()

        events = [(t.split("/", 2)[2], p) for t, p in _publishes(client)]
        topics = [t for t, _ in events]
        assert _states(client, "root") == ["init", "ready"]
        assert events[0] == ("root/$state", "init") and events[-1] == ("root/$state", "ready")
        assert topics.index("root/$description") < topics.index("root/n/p") < topics.index("kid/$state")


# ── C. Property values ───────────────────────────────────────────────────


def _wired(datatype, **kwargs):
    """A property on a node on a READY root with a mock client."""
    root, client = _make_root()
    node = root.new_node("n")
    root.add_node(node)
    prop = Property(id="p", datatype=datatype, **kwargs)
    node.add_property(prop)
    client.publish.reset_mock()
    return prop, client, root


def _value_publishes(client):
    return [c for c in client.publish.call_args_list if c.args[0] == f"{BASE}/root/n/p"]


def _published(datatype, value, **kwargs):
    """The payload set_value(value) puts on the wire, or None if it publishes nothing."""
    prop, client, _ = _wired(datatype, **kwargs)
    ok = prop.set_value(value)
    calls = _value_publishes(client)
    assert ok == bool(calls)
    return calls[-1].args[1] if calls else None


class TestOutboundNumbers:
    """:85-101: integer and float payload grammar."""

    def test_non_finite_floats_are_refused(self):
        for value in (float("nan"), float("inf"), float("-inf"), "1e999"):
            assert _published(PropertyDatatype.FLOAT, value) is None

    def test_float_exponent_has_no_plus(self):
        """:97: only digits, `-`, `e`/`E` and `.`."""
        assert _published(PropertyDatatype.FLOAT, 1e20) == "1e20"
        assert _published(PropertyDatatype.FLOAT, 1.5e-7) == "1.5e-07"
        assert _published(PropertyDatatype.FLOAT, "1e+5") is None

    def test_floats_and_ints_on_a_float_property(self):
        assert _published(PropertyDatatype.FLOAT, 21.5) == "21.5"
        assert _published(PropertyDatatype.FLOAT, 5) == "5"
        assert _published(PropertyDatatype.FLOAT, "-3.25") == "-3.25"

    def test_non_ascii_digits_are_refused(self):
        """:89 and :97: payload digits are 0-9."""
        assert _published(PropertyDatatype.INTEGER, "\u0661\u0662") is None
        assert _published(PropertyDatatype.FLOAT, "\u0663") is None
        assert _published(PropertyDatatype.DURATION, "PT\u0661S") is None

    def test_decimal_on_a_float_property(self):
        assert _published(PropertyDatatype.FLOAT, decimal.Decimal("1.5")) == "1.5"
        assert _published(PropertyDatatype.FLOAT, decimal.Decimal("1E+5")) == "1E5"
        assert _published(PropertyDatatype.FLOAT, decimal.Decimal("NaN")) is None
        assert _published(PropertyDatatype.FLOAT, decimal.Decimal("1E+400")) is None

    def test_float_range_applies_to_integers(self):
        """:95-96."""
        assert _published(PropertyDatatype.FLOAT, 10**300) == str(10**300)
        assert _published(PropertyDatatype.FLOAT, 10**400) is None

    def test_numpy_float32_keeps_its_rounded_text(self):
        np = pytest.importorskip("numpy")
        assert _published(PropertyDatatype.FLOAT, np.float32(0.14494), round_to=1) == "0.1"

    def test_booleans_are_refused_on_numeric_properties(self):
        assert _published(PropertyDatatype.FLOAT, True) is None
        assert _published(PropertyDatatype.INTEGER, False) is None

    def test_integers_must_be_whole_and_64_bit(self):
        """:87-90."""
        assert _published(PropertyDatatype.INTEGER, 5.0) == "5"
        assert _published(PropertyDatatype.INTEGER, 5.5) is None
        assert _published(PropertyDatatype.INTEGER, 2**63 - 1) == str(2**63 - 1)
        assert _published(PropertyDatatype.INTEGER, 2**63) is None
        assert _published(PropertyDatatype.INTEGER, -(2**63) - 1) is None
        assert _published(PropertyDatatype.INTEGER, "-") is None
        assert _published(PropertyDatatype.INTEGER, "12") == "12"

    def test_a_refused_value_leaves_the_last_good_one_on_the_broker(self):
        prop, client, _ = _wired(PropertyDatatype.FLOAT)
        prop.set_value(1.0)
        client.publish.reset_mock()
        assert prop.set_value(float("nan")) is False
        assert client.publish.call_args_list == []
        assert prop.get_last_published_value() == "1.0"


class TestOutboundEnumAndEmptyStrings:
    def test_enum_values_must_be_in_the_format(self):
        """:111."""

        class Mode(str, enum.Enum):
            AUTO = "auto"

        assert _published(PropertyDatatype.ENUM, "auto", format="auto,off") == "auto"
        assert _published(PropertyDatatype.ENUM, Mode.AUTO, format="auto,off") == "auto"
        assert _published(PropertyDatatype.ENUM, "Auto", format="auto,off") is None

    def test_empty_string_is_0x00_only_for_string(self):
        """:65-67: the empty string is valid only for string properties."""
        assert _published(PropertyDatatype.STRING, "") == "\x00"
        assert _published(PropertyDatatype.ENUM, "", format="a,b") is None
        assert _published(PropertyDatatype.INTEGER, "") is None
        assert _published(PropertyDatatype.JSON, "") is None
        assert _published(PropertyDatatype.DATETIME, "") is None


class TestOutboundEncoders:
    def test_datetime_is_iso_8601(self):
        """:132."""
        stamp = datetime.datetime(2026, 10, 8, 12, 0, tzinfo=datetime.timezone.utc)
        assert _published(PropertyDatatype.DATETIME, stamp) == "2026-10-08T12:00:00+00:00"
        assert _published(PropertyDatatype.DATETIME, datetime.date(2026, 10, 8)) == "2026-10-08"

    def test_datetime_strings_are_checked(self):
        """:132: calendar, ordinal and week dates, extended or basic, with optional time."""
        for good in ("2026-10-08T12:00:00+00:00", "2026-10-08T12:00Z", "20261008T120000Z", "2026-281", "2026-W41-4"):
            assert _published(PropertyDatatype.DATETIME, good) == good, good
        for bad in ("garbage", "2026-10-08 12:00", "2026-13-01", "2026-02-30", "2026-10-08T25:00", "\u0662026-10-08"):
            assert _published(PropertyDatatype.DATETIME, bad) is None, bad

    def test_datetime_hour_24_ordinal_366_and_week_53_limits(self):
        """:132 (ISO 8601): 24 only as 24:00[:00], day 366 in leap years, week 53 in 53-week years."""
        for good in ("2024-01-01T24:00", "2024-01-01T24:00:00", "2024-01-01T24:00:00.000", "2024-366", "2020-W53"):
            assert _published(PropertyDatatype.DATETIME, good) == good, good
        for bad in ("2024-01-01T24:30", "2024-01-01T24:00:01", "2024-01-01T24:00:00.5", "2023-366", "2021-W53"):
            assert _published(PropertyDatatype.DATETIME, bad) is None, bad

    def test_week_53_years_match_the_calendar(self):
        for year in range(1, 3000):
            assert _has_iso_week_53(year) == (datetime.date(year, 12, 28).isocalendar()[1] == 53), year

    def test_duration_is_ptxhxmxs(self):
        """:137-144."""
        timedelta = datetime.timedelta
        assert _published(PropertyDatatype.DURATION, timedelta(hours=12, minutes=5, seconds=46)) == "PT12H5M46S"
        assert _published(PropertyDatatype.DURATION, timedelta(minutes=5)) == "PT5M"
        assert _published(PropertyDatatype.DURATION, timedelta(0)) == "PT0S"
        assert _published(PropertyDatatype.DURATION, timedelta(days=2)) == "PT48H"
        assert _published(PropertyDatatype.DURATION, timedelta(seconds=1.5)) == "PT1.5S"
        assert _published(PropertyDatatype.DURATION, timedelta(seconds=-1)) is None
        assert _published(PropertyDatatype.DURATION, "PT5M") == "PT5M"
        assert _published(PropertyDatatype.DURATION, "PT") is None
        assert _published(PropertyDatatype.DURATION, "5 minutes") is None

    def test_color_tuple_uses_the_preferred_format(self):
        """:118-123 and :393."""
        assert _published(PropertyDatatype.COLOR, (255, 0, 0), format="rgb,hsv") == "rgb,255,0,0"
        assert _published(PropertyDatatype.COLOR, (300, 50, 75.5), format="hsv") == "hsv,300,50,75.5"
        assert _published(PropertyDatatype.COLOR, (0.25, 0.34), format="xyz") == "xyz,0.25,0.34"

    def test_color_payloads_are_checked(self):
        assert _published(PropertyDatatype.COLOR, "hsv,300,50,75", format="rgb,hsv") == "hsv,300,50,75"
        assert _published(PropertyDatatype.COLOR, "rgb,256,0,0", format="rgb") is None
        assert _published(PropertyDatatype.COLOR, "rgb, 1,2,3", format="rgb") is None
        assert _published(PropertyDatatype.COLOR, "xyz,0.2,0.3", format="rgb") is None
        assert _published(PropertyDatatype.COLOR, (1, 2), format="rgb") is None

    def test_json_must_be_an_array_or_object_without_nan(self):
        """:150."""
        assert _published(PropertyDatatype.JSON, {"a": 1}) == '{"a": 1}'
        assert _published(PropertyDatatype.JSON, [1, 2]) == "[1, 2]"
        assert _published(PropertyDatatype.JSON, '{"a":1}') == '{"a":1}'
        assert _published(PropertyDatatype.JSON, "hello") is None
        assert _published(PropertyDatatype.JSON, 5) is None
        assert _published(PropertyDatatype.JSON, '"text"') is None
        assert _published(PropertyDatatype.JSON, {"a": float("nan")}) is None
        assert _published(PropertyDatatype.JSON, '{"a": NaN}') is None

    def test_json_rejects_overflowing_numbers_and_lone_surrogates(self):
        """:150: no inf from an out-of-range number, no string that is not Unicode scalar values."""
        assert _published(PropertyDatatype.JSON, "[1e400]") is None
        assert _published(PropertyDatatype.JSON, '["\\ud800"]') is None
        assert _published(PropertyDatatype.JSON, ["\ud800"]) is None
        assert _published(PropertyDatatype.JSON, {"\udfff": 1}) is None
        assert _published(PropertyDatatype.JSON, '["\\ud83d\\ude00"]') == '["\\ud83d\\ude00"]'


class TestEventProperties:
    """:50 and :695: non-retained properties publish at QoS 0 and are never replayed."""

    def test_an_event_publishes_non_retained_at_qos_0(self):
        prop, client, _ = _wired(PropertyDatatype.STRING, retained=False)
        prop.set_value("pressed")
        (published,) = _value_publishes(client)
        assert published.kwargs == {"retain": False, "qos": 0}

    def test_a_reconnect_does_not_replay_the_last_event(self):
        prop, client, root = _wired(PropertyDatatype.STRING, retained=False)
        prop.set_value("pressed")
        client.publish.reset_mock()
        root.on_connect()
        assert _value_publishes(client) == []

    def test_adding_a_valued_event_property_publishes_no_event(self):
        root, client = _make_root()
        node = root.new_node("n")
        root.add_node(node)
        client.publish.reset_mock()
        node.add_property(Property(id="p", value="x", datatype=PropertyDatatype.STRING, retained=False))
        assert _value_publishes(client) == []

    def test_clearing_an_event_publishes_nothing(self):
        prop, client, root = _wired(PropertyDatatype.STRING, retained=False)
        prop.set_value("pressed")
        client.publish.reset_mock()
        prop.set_value(None)
        root.delete_node("n")
        assert _value_publishes(client) == []


class TestAlerts:
    """:512-527 and :289."""

    def test_publish_alert_uses_the_alert_id_level(self):
        root, client = _make_root()
        client.publish.reset_mock()
        assert root.publish_alert("battery", "Battery is low, at 8%") is True
        (published,) = client.publish.call_args_list
        assert published.args == (f"{BASE}/root/$alert/battery", "Battery is low, at 8%")
        assert published.kwargs["retain"] is True

    def test_clear_alert_deletes_the_topic(self):
        root, client = _make_root()
        root.publish_alert("battery", "low")
        client.publish.reset_mock()
        assert root.clear_alert("battery") is True
        assert _publishes(client) == [(f"{BASE}/root/$alert/battery", "")]
        assert root.alerts() == {}

    def test_delete_clears_raised_alerts(self):
        root, client = _make_root()
        child = Device(id="child", parent=root)
        child.publish_alert("childlost", "gone")
        client.publish.reset_mock()
        child.delete()
        assert (f"{BASE}/child/$alert/childlost", "") in _publishes(client)

    def test_a_reconnect_republishes_raised_alerts(self):
        root, client = _make_root()
        root.publish_alert("battery", "low")
        client.publish.reset_mock()
        root.on_connect()
        assert (f"{BASE}/root/$alert/battery", "low") in _publishes(client)

    def test_bare_alert_and_bad_input_publish_nothing(self):
        root, client = _make_root()
        client.publish.reset_mock()
        root.publish("$alert", "no id")
        assert root.publish_alert("a/b", "x") is False
        assert root.publish_alert("", "x") is False
        assert client.publish.call_args_list == []

    @pytest.mark.parametrize(
        ("alert_id", "message", "reason"),
        [
            ("Battery_Low", "low", "devicePublishAlertIdFormat"),
            ("battery", "", "devicePublishAlertEmptyMessage"),
            ("battery", None, "devicePublishAlertEmptyMessage"),
        ],
    )
    def test_invalid_alert_raises_and_records_nothing(self, alert_id, message, reason):
        """:517 (alert ids follow the ID format); an empty payload deletes the topic."""
        root, client = _make_root()
        client.publish.reset_mock()
        with pytest.raises(ValueError, match=rf"reason={reason},id=root,alertId={alert_id}"):
            root.publish_alert(alert_id, message)
        assert client.publish.call_args_list == []
        assert root.alerts() == {}


# ── D. /set on the device ────────────────────────────────────────────────


def _settable(datatype, **kwargs):
    """A settable property with a recording callback, on a root with a mock client."""
    received = []
    prop, client, root = _wired(datatype, settable=True, set_callback=received.append, **kwargs)
    return prop, received


def _send(prop, payload, retained=None):
    topic = f"{BASE}/root/n/p/set"
    data = payload.encode() if isinstance(payload, str) else payload
    if retained is None:
        prop._settable_callback(topic, data)
    else:
        prop._settable_callback(topic, data, retained)


def _accepts(datatype, payload, **kwargs):
    """What the set callback receives for ``payload``, or the string REJECTED."""
    prop, received = _settable(datatype, **kwargs)
    _send(prop, payload)
    return received[0] if received else "REJECTED"


class TestInboundValidation:
    """Invalid /set payloads are dropped before the callback."""

    def test_integer_grammar_and_range(self):
        assert _accepts(PropertyDatatype.INTEGER, "42") == "42"
        assert _accepts(PropertyDatatype.INTEGER, "-7") == "-7"
        for bad in ("1.5", "abc", "-", "", " 1", "\x00", str(2**63)):
            assert _accepts(PropertyDatatype.INTEGER, bad) == "REJECTED", bad

    def test_float_grammar(self):
        assert _accepts(PropertyDatatype.FLOAT, "21.5") == "21.5"
        assert _accepts(PropertyDatatype.FLOAT, "1e5") == "1e5"
        for bad in ("NaN", "Infinity", "1e+5", "1,5", "", "1e999"):
            assert _accepts(PropertyDatatype.FLOAT, bad) == "REJECTED", bad

    def test_numbers_round_to_the_step_then_check_min_max(self):
        """:397-413, with floor(x + 0.5) rounding."""
        assert _accepts(PropertyDatatype.INTEGER, "5", format="0:10:2") == "6"
        assert _accepts(PropertyDatatype.INTEGER, "5", format=":10:2") == "6"
        assert _accepts(PropertyDatatype.INTEGER, "4", format="0:10:2") == "4"
        # 11 rounds to 12, which is outside the range: checked after rounding.
        assert _accepts(PropertyDatatype.INTEGER, "11", format="0:10:2") == "REJECTED"
        assert _accepts(PropertyDatatype.FLOAT, "0.25", format="0:1:0.1") == "0.3"
        assert _accepts(PropertyDatatype.FLOAT, "101", format="0:100") == "REJECTED"
        assert _accepts(PropertyDatatype.FLOAT, "-0.5", format="0:") == "REJECTED"

    def test_the_current_value_is_the_step_base_without_min_or_max(self):
        assert _accepts(PropertyDatatype.INTEGER, "6", format="::4", value=1) == "5"

    def test_an_integer_rounded_past_int64_is_rejected(self):
        """:87-88: the 64-bit range applies after step rounding too."""
        integer = PropertyDatatype.INTEGER
        assert _parse_set_payload(str(2**63 - 1), integer, "0::2", None) == (None, "integerOutOf64Bit")
        assert _parse_set_payload(str(-(2**63)), integer, ":0:3", None) == (None, "integerOutOf64Bit")
        assert _parse_set_payload(str(2**63 - 2), integer, "0::2", None) == (str(2**63 - 2), None)

    def test_a_float_rounded_past_the_float_range_is_rejected(self):
        assert _parse_set_payload("1.7e308", PropertyDatatype.FLOAT, "0::1e308", None) == (None, "floatOutOfRange")

    def test_over_4300_digits_is_a_rejection_not_an_exception(self):
        """Python's int string conversion limit must not escape as ValueError."""
        digits = "1" * 5000
        assert _parse_set_payload(digits, PropertyDatatype.INTEGER, None, None) == (None, "integerGrammar")
        assert _parse_set_payload("0." + digits, PropertyDatatype.FLOAT, "0:1", None) == (None, "floatGrammar")
        assert _numeric_format(f"0:{digits}") == (0, None, None)
        assert _parse_set_payload("1.5", PropertyDatatype.FLOAT, f"0:{digits}:0.5", None) == ("1.5", None)
        assert _published(PropertyDatatype.INTEGER, digits) is None

    def test_a_huge_exponent_costs_no_huge_power(self):
        """`1e-100000000` must not compute 10**100000000 on the /set path or in `$format`."""
        float_ = PropertyDatatype.FLOAT
        start = time.monotonic()
        assert _parse_set_payload("1e-100000000", float_, None, None) == ("1e-100000000", None)
        assert _parse_set_payload("-1e-100000000", float_, "0:", None) == (None, "belowMin")
        assert _parse_set_payload("0e999999999999", float_, "0:1", None) == ("0e999999999999", None)
        assert _parse_set_payload("5", float_, "1e-99999999999:1e99999999999", None) == ("5", None)
        assert _parse_set_payload("5", float_, "1e99999999999:", None) == (None, "belowMin")
        assert time.monotonic() - start < 1.0

    def test_exact_number_matches_fraction_in_range(self):
        for text in ("0", "-0", "1.5", "-.25", "5.", "1e308", "-4.9e-324", "0.000123e-5", "12.5E3", "1e-1000"):
            assert _exact_number(text) == Fraction(text), text

    def test_non_ascii_digits_are_rejected(self):
        assert _accepts(PropertyDatatype.INTEGER, "\u0661") == "REJECTED"
        assert _accepts(PropertyDatatype.FLOAT, "\u0663.5") == "REJECTED"
        assert _accepts(PropertyDatatype.DURATION, "PT\u0661S") == "REJECTED"

    def test_datetime_must_be_iso_8601(self):
        assert _accepts(PropertyDatatype.DATETIME, "2026-10-08T12:00:00Z") == "2026-10-08T12:00:00Z"
        for bad in ("banana", "2026-10-08 12:00", "", "2024-01-01T24:30", "2023-366", "2021-W53"):
            assert _accepts(PropertyDatatype.DATETIME, bad) == "REJECTED", bad

    def test_boolean_is_case_sensitive(self):
        assert _accepts(PropertyDatatype.BOOLEAN, "true") == "true"
        for bad in ("TRUE", "1", "yes", ""):
            assert _accepts(PropertyDatatype.BOOLEAN, bad) == "REJECTED", bad

    def test_enum_membership(self):
        assert _accepts(PropertyDatatype.ENUM, "auto", format="auto,off") == "auto"
        assert _accepts(PropertyDatatype.ENUM, "Auto", format="auto,off") == "REJECTED"

    def test_json_must_be_an_array_or_object(self):
        assert _accepts(PropertyDatatype.JSON, "[1, 2]") == [1, 2]
        for bad in ("5", '"s"', "null", "{", '{"a": NaN}', "[Infinity]", "[1e400]", '["\\ud800"]', "[" * 100000):
            assert _accepts(PropertyDatatype.JSON, bad) == "REJECTED", bad

    def test_empty_string_decoding_is_for_string_only(self):
        assert _accepts(PropertyDatatype.STRING, "\x00") == ""
        assert _accepts(PropertyDatatype.ENUM, "\x00", format="a,b") == "REJECTED"

    def test_a_rejection_is_a_warning(self, caplog):
        prop, _ = _settable(PropertyDatatype.INTEGER)
        with caplog.at_level(logging.WARNING, logger="homie"):
            _send(prop, "1.5")
        assert any("propertySetRejected" in r.getMessage() for r in caplog.records)


class TestRetainedSetIsIgnored:
    """:48 and :483: a retained /set is a stale command replayed at subscribe."""

    def test_a_retained_set_is_ignored_with_a_warning(self, caplog):
        prop, received = _settable(PropertyDatatype.INTEGER)
        with caplog.at_level(logging.WARNING, logger="homie"):
            _send(prop, "5", retained=True)
        assert received == []
        assert any("propertySetRetainedIgnored" in r.getMessage() for r in caplog.records)

    def test_a_live_set_runs(self):
        prop, received = _settable(PropertyDatatype.INTEGER)
        _send(prop, "5", retained=False)
        assert received == ["5"]

    def test_subscribes_with_retain_when_the_transport_supports_it(self):
        class RetainAwareClient:
            is_running = True

            def __init__(self):
                self.subscriptions = []

            def is_connected(self):
                return True

            def publish(self, topic, data, qos=1, retain=False):
                return None

            def subscribe(self, sub, param, qos=1, *, with_retain=False):
                self.subscriptions.append((sub, with_retain))

        client = RetainAwareClient()
        root = Device(id="root", mqttc=client)
        node = root.new_node("n")
        root.add_node(node)
        node.add_property(Property(id="p", datatype=PropertyDatatype.INTEGER, settable=True, set_callback=print))
        assert client.subscriptions == [(f"{BASE}/root/n/p/set", True)]

    def test_an_older_transport_subscribes_without_it(self, caplog):
        class OlderClient:
            is_running = True

            def __init__(self):
                self.subscriptions = []

            def is_connected(self):
                return True

            def publish(self, topic, data, qos=1, retain=False):
                return None

            def subscribe(self, sub, param, qos=1):
                self.subscriptions.append(sub)

        client = OlderClient()
        root = Device(id="root", mqttc=client)
        node = root.new_node("n")
        root.add_node(node)
        with caplog.at_level(logging.DEBUG, logger="homie"):
            node.add_property(Property(id="p", datatype=PropertyDatatype.INTEGER, settable=True, set_callback=print))
        assert client.subscriptions == [f"{BASE}/root/n/p/set"]
        assert any("propertySetSubscribeNoRetainFlag" in r.getMessage() for r in caplog.records)

    def test_end_to_end_through_ebus_mqtt_client(self, mock_paho):
        """The installed ebus-mqtt-client, whichever it is, delivers or omits the flag consistently."""
        received = []
        root = Device(id="root", mqtt_cfg={"host": "localhost", "port": 1883})
        root.start_mqtt_client()
        node = root.new_node("n")
        root.add_node(node)
        node.add_property(
            Property(id="p", datatype=PropertyDatatype.INTEGER, settable=True, set_callback=received.append)
        )
        supported = "with_retain" in inspect.signature(MqttClient.subscribe).parameters
        on_message = mock_paho.on_message
        for retain in (True, False):
            msg = MagicMock(topic=f"{BASE}/root/n/p/set", payload=b"5", retain=retain)
            on_message(mock_paho, None, msg)
        assert received == (["5"] if supported else ["5", "5"])
        root.stop()


class TestSupportsTargetIsInert:
    """:466 and :470: the `$target` stub must not run before the acceptance decision."""

    def test_one_warning_at_construction(self, caplog):
        with caplog.at_level(logging.WARNING, logger="homie"):
            Property(id="p", datatype=PropertyDatatype.INTEGER, supports_target=True)
        assert sum("propertySupportsTargetInert" in r.getMessage() for r in caplog.records) == 1

    def test_set_does_not_call_the_target_stub(self):
        prop, received = _settable(PropertyDatatype.INTEGER, supports_target=True)
        with patch.object(Property, "publish_target_value") as stub:
            _send(prop, "5")
        stub.assert_not_called()
        assert received == ["5"]


class TestRaisesNameTheLegalValue:
    """A raise names the rule AND what a legal value is (GH #146)."""

    def test_an_unknown_datatype_names_the_legal_ones(self):
        """Derived from PropertyDatatype, so a new datatype appears without an edit."""
        with pytest.raises(ValueError) as exc:
            Property(id="p", datatype="bogus")
        for datatype in PropertyDatatype:
            assert datatype.value in str(exc.value)

    def test_the_color_hint_is_derived_not_restated(self):
        """`allowed: rgb, hsv, xyz` was a hand-written copy of _COLOR_FORMATS, which goes
        stale the first time that set changes."""
        from ebus_sdk.homie import _COLOR_FORMATS

        with pytest.raises(ValueError) as exc:
            Property(id="p", datatype=PropertyDatatype.COLOR, format="rgb,cmyk")
        for fmt in _COLOR_FORMATS:
            assert fmt in str(exc.value)

    def test_an_invalid_id_names_the_allowed_pattern(self):
        from ebus_sdk.homie import _HOMIE_ID

        with pytest.raises(ValueError) as exc:
            Property(id="Bad_Id", datatype=PropertyDatatype.STRING)
        assert f"allowed={_HOMIE_ID.pattern}" in str(exc.value)

    def test_an_id_rejected_for_another_reason_names_no_pattern(self):
        """An empty or $-prefixed id is not a charset problem, so the charset is noise."""
        with pytest.raises(ValueError) as exc:
            Property(id="$bad", datatype=PropertyDatatype.STRING)
        assert "reservedDollar" in str(exc.value)
        assert "allowed=" not in str(exc.value)

    def test_a_duplicate_names_which_value_duplicates(self):
        """Obvious at two values and not at forty, which is the case it exists for."""
        with pytest.raises(ValueError) as exc:
            Property(id="p", datatype=PropertyDatatype.ENUM, format="a,b,a,c,b")
        assert "duplicated=['a', 'b']" in str(exc.value)

    def test_an_empty_member_names_its_position(self):
        with pytest.raises(ValueError) as exc:
            Property(id="p", datatype=PropertyDatatype.ENUM, format="a,,b,")
        assert "emptyAt=[2, 4]" in str(exc.value)

    def test_a_comma_bearing_format_is_quoted(self):
        """These messages are comma-separated fields and an enum format contains commas,
        so a bare `format=a,,b` runs into whatever follows it."""
        with pytest.raises(ValueError) as exc:
            Property(id="p", datatype=PropertyDatatype.ENUM, format="a,,b")
        assert "format='a,,b'" in str(exc.value)

    def test_the_reason_codes_are_unchanged(self):
        """The predicate is the contract consumers compare against; only the explanatory
        fields moved."""
        for datatype, fmt, problem in [
            ("bogus", None, "propertyDatatypeUnknown"),
            (PropertyDatatype.COLOR, "rgb,cmyk", "propertyColorFormatInvalid"),
            (PropertyDatatype.ENUM, "a,a", "propertyEnumFormatDuplicate"),
            (PropertyDatatype.ENUM, "a,,b", "propertyEnumFormatEmptyValue"),
        ]:
            assert property_description_problem(datatype, fmt) == problem
            with pytest.raises(ValueError) as exc:
                Property(id="p", datatype=datatype, format=fmt)
            assert str(exc.value).split(",")[0] == f"reason={problem}"
