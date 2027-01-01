"""Shared fixtures for ebus-sdk tests."""

from unittest.mock import MagicMock, patch

import pytest


@pytest.fixture
def mock_paho():
    """A paho stand-in, for the tests that exercise the client the SDK BUILDS.

    Patches paho's own public path rather than ``ebus_mqtt_client.client.mqtt.Client``.
    Both name the same object, because that module does ``import paho.mqtt.client as
    mqtt`` and looks up ``mqtt.Client`` at call time, so the private path bought nothing
    and would break on any internal restructuring of a package that is not ours.

    Not replaceable by ``ebus_sdk.testing.RecordingTransport``: these tests build a
    ``Device`` with ``mqtt_cfg``, so the SDK OWNS the client, and ``stop()``,
    ``declare_lost()``, the flush barrier and the on-connect republish all resolve on
    ``Device._owned_client``. An injected transport makes that None and changes what is
    under test. The transport double is for the inject path; this is for the owned one.
    """
    with patch("paho.mqtt.client.Client") as mock_client_cls:
        mock_instance = MagicMock()
        mock_instance.is_connected.return_value = True
        mock_instance.subscribe.return_value = (0, 1)  # MQTT_ERR_SUCCESS, msg_id
        mock_instance.publish.return_value = MagicMock(rc=0)  # MQTT_ERR_SUCCESS
        # Deliver CONNACK when the network loop starts, as real paho does: a publish
        # reaches paho only once on_connect has flushed what was held while the link
        # was down. Without this the hold never drains and every retained topic a test
        # asserts on is missing, which is the failure a consumer hit 278 times.
        mock_instance.loop_start.side_effect = lambda: mock_instance.on_connect(
            mock_instance, None, {"session present": 0}, 0
        )
        mock_client_cls.return_value = mock_instance
        yield mock_instance
