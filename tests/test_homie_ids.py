"""Homie 5 id, topic and domain validation (issue #92): warn once, still publish.

Line numbers in docstrings refer to homieiot/convention@7edc221 convention.md.
"""

import logging
from unittest.mock import MagicMock, patch

import pytest

from ebus_sdk.homie import (
    EBUS_HOMIE_DOMAIN,
    EBUS_HOMIE_VERSION_MAJOR,
    Controller,
    Device,
    Node,
    Property,
    PropertyDatatype,
    homie_domain_problem,
    homie_id_problem,
    sanitize_homie_id,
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
        with device.state_transition():
            pass
        return device, client


def _topics(client):
    return [c.args[0] for c in client.publish.call_args_list]


def _warnings(caplog, reason):
    return [r for r in caplog.records if f"reason={reason}," in r.getMessage()]


def _int_property(property_id, value=1):
    return Property(id=property_id, value=value, datatype=PropertyDatatype.INTEGER)


class TestIdFormat:
    """:39: lowercase a-z, 0-9 and `-`; :41: `$` is reserved for attributes."""

    @pytest.mark.parametrize("value", ["a", "panel-1", "000010024176", "-x-"])
    def test_valid_ids_do_not_warn(self, caplog, value):
        with caplog.at_level(logging.WARNING, logger="homie"):
            Device(id=value)
            Node(id=value)
            _int_property(value)
        assert [r for r in caplog.records if "IdInvalid" in r.getMessage()] == []

    @pytest.mark.parametrize(
        "value, problem",
        [
            ("Panel", "invalidCharacter"),
            ("a_b", "invalidCharacter"),
            ("a/b", "invalidCharacter"),
            ("a+", "invalidCharacter"),
            ("$state", "reservedDollar"),
            ("", "empty"),
            (None, "empty"),
        ],
    )
    def test_property_id_raises(self, value, problem):
        with pytest.raises(ValueError, match=f"propertyIdInvalid.*problem={problem}"):
            Property(id=value, datatype=PropertyDatatype.INTEGER)

    def test_node_id_raises_for_both_constructor_forms(self):
        with pytest.raises(ValueError, match="nodeIdInvalid"):
            Node(id="$target")
        with pytest.raises(ValueError, match="nodeIdInvalid"):
            Node(from_dict={"id": "Meter_1"})

    def test_device_id_raises(self):
        with pytest.raises(ValueError, match="deviceIdInvalid"):
            Device(id="Panel_1")

    def test_a_refused_id_leaves_no_half_built_object(self):
        """Checked before the first assignment in all three, so nothing is partially
        initialized. Node validated at the END of its constructor until 0.31.0."""
        for build in (
            lambda: Property(id="Bad", datatype=PropertyDatatype.INTEGER),
            lambda: Node(id="Bad"),
            lambda: Node(from_dict={"id": "Bad"}),
            lambda: Device(id="Bad"),
        ):
            try:
                build()
            except ValueError as e:
                assert "IdInvalid" in str(e)
            else:  # pragma: no cover - the raise is the behavior under test
                raise AssertionError("expected ValueError")

    def test_a_refused_child_is_not_attached(self):
        root, _ = _make_root()
        with pytest.raises(ValueError, match="deviceIdInvalid"):
            Device(id="Kid_1", parent=root)
        assert root.children_ids() == []

    def test_sanitize_homie_id_is_the_escape(self):
        """The documented route for an id derived from vendor data."""
        root, client = _make_root(sanitize_homie_id("Root"))
        node = Node(id=sanitize_homie_id("Node_1"))
        root.add_node(node)
        node.add_property(_int_property(sanitize_homie_id("Prop"), 7))
        assert f"{BASE}/root/node-1/prop" in _topics(client)


class TestDuplicateNodeAndPropertyIds:
    """:294 node ids are unique per device, :326 property ids per node."""

    def test_a_second_node_with_the_same_id_warns_and_still_replaces(self, caplog):
        root, client = _make_root()
        first = root.add_node(Node(id="n", name="first"))
        second = Node(id="n", name="second")
        with caplog.at_level(logging.WARNING, logger="homie"):
            root.add_node(second)
        assert len(_warnings(caplog, "deviceDuplicateNodeId")) == 1
        assert root.get_node("n") is second is not first
        assert root.description()["nodes"]["n"]["name"] == "second"

    def test_a_duplicate_node_id_warns_once(self, caplog):
        root, _ = _make_root()
        root.add_node(Node(id="n", name="first"))
        with caplog.at_level(logging.WARNING, logger="homie"):
            root.add_node(Node(id="n", name="second"))
            root.add_node(Node(id="n", name="third"))
        assert len(_warnings(caplog, "deviceDuplicateNodeId")) == 1

    def test_re_adding_a_node_or_an_identical_node_does_not_warn(self, caplog):
        root, _ = _make_root()
        node = root.add_node(Node(id="n", name="same"))
        with caplog.at_level(logging.WARNING, logger="homie"):
            root.add_node(node)
            root.add_node(Node(id="n", name="same"))
        assert _warnings(caplog, "deviceDuplicateNodeId") == []

    def test_a_second_property_with_the_same_id_warns_and_still_publishes(self, caplog):
        root, client = _make_root()
        node = root.add_node(root.new_node("n"))
        node.add_property(_int_property("p", 1))
        client.publish.reset_mock()
        replacement = Property(id="p", value="x", datatype=PropertyDatatype.STRING)
        with caplog.at_level(logging.WARNING, logger="homie"):
            node.add_property(replacement)
            node.add_property(Property(id="p", value=2.5, datatype=PropertyDatatype.FLOAT))
        assert len(_warnings(caplog, "nodeDuplicatePropertyId")) == 1
        assert (f"{BASE}/root/n/p", "x") in [(c.args[0], c.args[1]) for c in client.publish.call_args_list]
        assert node.get_property("p").datatype() == PropertyDatatype.FLOAT

    def test_an_identical_property_re_declaration_does_not_warn(self, caplog):
        root, _ = _make_root()
        node = root.add_node(root.new_node("n"))
        node.add_property(_int_property("p", 1))
        with caplog.at_level(logging.WARNING, logger="homie"):
            node.add_property(_int_property("p", 2))
        assert _warnings(caplog, "nodeDuplicatePropertyId") == []


class TestDuplicateDeviceIdsInTree:
    """:194: device ids are unique; the ancestor and sibling cases already raise."""

    def test_the_same_id_on_two_branches_is_refused(self):
        """A device's base topic comes from its id alone, so two live devices under one
        id have no correct reading. Refused, not warned about, from 0.31.0. Unlike the
        warning it replaces, this fires on every attempt rather than once per root."""
        root, _ = _make_root()
        a = Device(id="a", parent=root)
        b = Device(id="b", parent=root)
        Device(id="x", parent=a)
        with pytest.raises(ValueError, match="deviceDuplicateIdInTree.*rootID=root"):
            Device(id="x", parent=b)
        with pytest.raises(ValueError, match="deviceDuplicateIdInTree"):
            Device(id="x", parent=Device(id="c", parent=root))
        assert b.children_ids() == []

    def test_distinct_ids_are_accepted(self, caplog):
        root, _ = _make_root()
        with caplog.at_level(logging.WARNING, logger="homie"):
            a = Device(id="a", parent=root)
            Device(id="a-1", parent=a)
            Device(id="b", parent=root)
        assert _warnings(caplog, "deviceDuplicateIdInTree") == []

    def test_ancestor_and_sibling_collisions_still_raise(self):
        root, _ = _make_root()
        Device(id="a", parent=root)
        with pytest.raises(ValueError):
            Device(id="a", parent=root)
        with pytest.raises(ValueError):
            Device(id="root", parent=root.children()[0])

    def test_a_deleted_device_id_can_be_reused(self, caplog):
        root, _ = _make_root()
        a = Device(id="a", parent=root)
        x = Device(id="x", parent=a)
        with x.state_transition():
            pass
        x.delete()
        with caplog.at_level(logging.WARNING, logger="homie"):
            Device(id="x", parent=Device(id="b", parent=root))
        assert _warnings(caplog, "deviceDuplicateIdInTree") == []


class TestHomieDomain:
    """:156: the homie-domain is a single segment."""

    @pytest.mark.parametrize("domain", ["a/b", "a+", "#", "$sys", 5])
    def test_an_unusable_domain_is_refused(self, domain):
        """`/` changes the tree's topic depth, `+` and `#` make paho refuse the publish,
        `$` is reserved, and a non-str reaches startswith. None of them is merely
        irregular, so all are refused from 0.31.0."""
        with pytest.raises(ValueError, match="deviceHomieDomainInvalid"):
            Device(id="d", homie_domain=domain)

    @pytest.mark.parametrize("domain", [None, "ebus", "homie"])
    def test_a_valid_or_default_domain_does_not_warn(self, caplog, domain):
        with caplog.at_level(logging.WARNING, logger="homie"):
            Device(id="d", homie_domain=domain)
        assert _warnings(caplog, "deviceHomieDomainInvalid") == []

    def test_an_empty_domain_still_falls_back_to_ebus(self, caplog):
        """NOT refused: it publishes a wholly legal tree on the eBus domain, and "" is
        what an unset environment variable or a cfg.get() default yields."""
        with caplog.at_level(logging.WARNING, logger="homie"):
            device = Device(id="d", homie_domain="")
        assert device.homie_domain() == EBUS_HOMIE_DOMAIN
        assert _warnings(caplog, "deviceHomieDomainInvalid") == []

    @pytest.mark.parametrize("domain", ["Homie", "my_domain", "ebus.energy"])
    def test_a_domain_outside_the_id_charset_still_only_warns(self, caplog, domain):
        """#92 asks for a domain that is a single VALID segment, but 0.28.0 never warned
        about the character set, so the policy's warn step has to ship before it raises.
        Published as given meanwhile."""
        with caplog.at_level(logging.WARNING, logger="homie"):
            _, client = _make_root("d", homie_domain=domain)
        records = _warnings(caplog, "deviceHomieDomainInvalid")
        assert len(records) == 1
        assert "problem=invalidCharacter" in records[0].getMessage()
        assert f"{domain}/{EBUS_HOMIE_VERSION_MAJOR}/d/$state" in _topics(client)


class TestBroadcastSubtopic:
    """:533: every subtopic segment follows the id format."""

    def _controller(self):
        client = MagicMock()
        return Controller(mqttc=client), client

    @pytest.mark.parametrize("subtopic", ["alert", "security/alert", "a-1/b-2"])
    def test_valid_subtopics_do_not_warn(self, caplog, subtopic):
        ctrl, _ = self._controller()
        with caplog.at_level(logging.WARNING, logger="homie"):
            assert ctrl.broadcast(subtopic, "m") is True
        assert _warnings(caplog, "broadcastSubtopicInvalid") == []

    @pytest.mark.parametrize("subtopic", ["Alert", "security//alert", "a/", "$x", "a/+", "#", ""])
    def test_an_invalid_subtopic_is_refused_and_not_sent(self, caplog, subtopic):
        """Refused rather than raised: broadcast() reports its other two failures by
        returning False, so a caller already handles that, and this is the consumer role
        rather than the producer input #91's raise policy covers."""
        ctrl, client = self._controller()
        with caplog.at_level(logging.WARNING, logger="homie"):
            assert ctrl.broadcast(subtopic, "m") is False
            assert ctrl.broadcast(subtopic, "m") is False
        assert len(_warnings(caplog, "broadcastSubtopicInvalid")) == 2
        client.publish.assert_not_called()

    def test_a_refused_broadcast_does_not_promise_a_raise(self):
        """The hint belonged to categories that now raise; this one deliberately does
        not, so it must not inherit the promise."""
        ctrl, _ = self._controller()
        import logging as _logging

        records = []
        handler = _logging.Handler()
        handler.emit = records.append
        log = _logging.getLogger("homie")
        log.addHandler(handler)
        try:
            ctrl.broadcast("Alert", "m")
        finally:
            log.removeHandler(handler)
        assert any("broadcastSubtopicInvalid" in r.getMessage() for r in records)
        assert not any("will raise" in r.getMessage() for r in records)


class TestHomieDomainProblem:
    """The domain rule is not the id rule, and both ends must apply it (GH #91)."""

    @pytest.mark.parametrize(
        "domain, problem",
        [
            ("ebus", None),
            ("homie", None),
            ("", "empty"),
            ("$sys", "reservedDollar"),
            ("a/b", "separatorOrWildcard"),
            ("a+", "separatorOrWildcard"),
            ("#", "separatorOrWildcard"),
            ("Homie", "invalidCharacter"),
            (5, "nonString"),
        ],
    )
    def test_the_predicate(self, domain, problem):
        assert homie_domain_problem(domain) == problem

    def test_it_differs_from_the_id_rule_on_empty(self):
        """A Device treats an empty domain as "use the default", where an empty id is an
        error, so the two rules cannot share a predicate."""
        assert homie_domain_problem("") == "empty"
        assert Device(id="d", homie_domain="").homie_domain() == EBUS_HOMIE_DOMAIN

    @pytest.mark.parametrize("domain", ["a/b", "a+", "#", "$sys", 5])
    def test_a_controller_refuses_what_a_device_refuses(self, domain):
        """The asymmetry this closes: a Controller interpolated its domain straight into
        its subscription filters, so it silently watched the wrong topics for a value a
        Device refused."""
        with pytest.raises(ValueError, match="deviceHomieDomainInvalid"):
            Device(id="d", homie_domain=domain)
        with pytest.raises(ValueError, match="controllerHomieDomainInvalid"):
            Controller(mqttc=MagicMock(), homie_domain=domain)

    def test_a_controller_falls_back_on_an_empty_domain(self):
        assert Controller(mqttc=MagicMock(), homie_domain="").homie_domain == EBUS_HOMIE_DOMAIN

    def test_start_discovery_checks_its_override(self):
        ctrl = Controller(mqttc=MagicMock())
        with pytest.raises(ValueError, match="controllerHomieDomainInvalid"):
            ctrl.start_discovery(homie_domain="a/b")


class TestHomieIdProblem:
    """The predicate, exported beside the coercion (GH #138)."""

    @pytest.mark.parametrize(
        "value, problem",
        [
            ("panel-1", None),
            ("a--b", None),
            ("-a", None),
            ("a-", None),
            ("000010024176", None),
            ("", "empty"),
            (None, "empty"),
            ("$x", "reservedDollar"),
            ("Panel_1", "invalidCharacter"),
        ],
    )
    def test_it_reports_the_same_problem_the_raises_carry(self, value, problem):
        assert homie_id_problem(value) == problem

    @pytest.mark.parametrize("value", ["a--b", "-a", "a-", ""])
    def test_sanitizing_is_not_a_validity_test(self, value):
        """The trap this predicate exists to close. The coercion collapses hyphen runs
        and strips edge hyphens, which the rule permits, and returns "" unchanged,
        which it forbids, so comparing against it disagrees in both directions."""
        assert (sanitize_homie_id(value) == value) is not (homie_id_problem(value) is None)

    def test_the_constructors_refuse_exactly_what_it_reports(self):
        for value in ["panel-1", "a--b", "-a", "a-", "", "$x", "Panel_1"]:
            refused = False
            try:
                Device(id=value)
            except ValueError:
                refused = True
            assert refused is (homie_id_problem(value) is not None), value


class TestSanitizeHomieId:
    def test_distinct_inputs_can_map_to_the_same_id(self):
        assert (
            sanitize_homie_id("Meter_1") == sanitize_homie_id("meter.1") == sanitize_homie_id("meter--1") == "meter-1"
        )
