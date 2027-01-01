"""A broker-free transport for testing a device or controller against.

Its own module, for the reason ``transport.py`` gives for being one: a consumer who can
name ``MqttDeviceTransport`` but must still hand-roll the fake behind it is in exactly
the position that module exists to fix (GH #142, SDK-l6t).

**Inject this instead of mocking the MQTT client.** A ``MagicMock`` standing in for
``MqttClient`` answers every attribute, so the SDK's own probes for optional transport
features succeed against a mock that implements none of them, and the real client's
pre-CONNACK hold never flushes because nothing fires ``on_connect``. One consumer hit
278 failures on that, every one a ``KeyError`` on a topic the broker should have held.
An injected transport has no hold and no CONNACK, so that entire class of failure does
not arise.

What it does NOT cover: ``Device.stop()``, ``declare_lost()`` and the flush barrier
resolve on ``Device._owned_client``, the concrete client the SDK builds, and the SDK
never calls them on an injected transport by design. Testing a teardown therefore needs
a double one layer down, at the client or paho level, which belongs with the transport
package rather than here.
"""

from typing import Any, Callable, Dict, List, NamedTuple, Optional

from .homie import decode_empty_string

__all__ = ["PublishedMessage", "RecordingTransport", "recording_transport"]

# Members of the concrete MqttClient that the SDK calls only on a client it built
# itself. Absent here on purpose; `__getattr__` explains rather than merely failing.
_OWNED_ONLY = {
    "start": "the SDK never starts a transport it did not build",
    "stop": "the SDK never stops a transport it did not build",
    "publish_and_flush": "owned-client only; an injected transport is published to with publish()",
    "wait_until_drained": "owned-client only; there is no queue here to drain",
    "from_config": "a constructor for the real client, not a transport member",
}


class PublishedMessage(NamedTuple):
    """One publish, in the order the SDK made it."""

    topic: str
    payload: str
    qos: int
    retain: bool

    @property
    def value(self) -> Optional[str]:
        """The payload as the SDK meant it: ``0x00`` decoded back to an empty string.

        ``payload`` stays the literal bytes a broker would see, because that is what the
        convention specifies and what a wire assertion should compare. This is the
        convenience for asserting on a VALUE (convention.md encodes an empty string as a
        single null byte, distinct from the zero-length payload that retracts a topic).
        """
        return decode_empty_string(self.payload)


class RecordingTransport:
    """Satisfies ``MqttDeviceTransport`` and ``MqttControllerTransport``, records, retains.

    Three things a hand-rolled fake usually gets wrong, all of them here:

    * **Retraction.** A zero-length payload with ``retain=True`` REMOVES the topic, which
      is how the SDK clears a retained value. ``retained`` models that, so a test asserts
      what a broker would hold rather than what was handed to the client. Every repo that
      hand-rolls this rediscovers the rule, usually after a test asserts a topic is
      present when a real broker would have dropped it.
    * **``is_running`` is lifecycle, not link state.** It stays True across
      ``disconnect()`` because the device publish path gates on
      ``is_running or is_connected()``; a fake that tracks the link in both closes that
      gate for the whole of an outage and the SDK drops publishes the transport exists
      to hold.
    * **Strictness.** Anything the SDK provably never calls on an injected transport
      raises ``AttributeError`` with the reason, where a ``MagicMock`` would accept it
      silently and the test would pass while asserting nothing.

    Construct it with ``connected=False`` to test the publish gate, or with
    ``is_running=False`` to model a transport whose lifecycle has not begun.
    """

    def __init__(self, *, is_running: bool = True, connected: bool = True) -> None:
        self.is_running = is_running
        self.published: List[PublishedMessage] = []
        self.retained: Dict[str, str] = {}
        self.subscriptions: Dict[str, Callable[..., Any]] = {}
        self.unsubscribed: List[str] = []
        self._connected = connected
        self._with_retain: Dict[str, bool] = {}

    # The declared transport surface.

    def publish(self, topic: str, data: Any, qos: int = 1, retain: bool = False) -> object:
        data = _as_payload(data)
        self.published.append(PublishedMessage(topic, data, qos, retain))
        if retain:
            if data == "":
                self.retained.pop(topic, None)
            else:
                self.retained[topic] = data
        return None

    def subscribe(self, sub: str, param: Any, qos: int = 1, *, with_retain: bool = False) -> object:
        """``with_retain`` is accepted so the SDK's probe for it succeeds.

        The SDK inspects this signature and, finding the parameter, passes the retain flag
        to the callback as a third argument. A fake that omits the parameter is taken for
        an older transport and silently tested on the other path.
        """
        self.subscriptions[sub] = param
        self._with_retain[sub] = with_retain
        return None

    def unsubscribe(self, sub: str) -> object:
        self.subscriptions.pop(sub, None)
        self._with_retain.pop(sub, None)
        self.unsubscribed.append(sub)
        return None

    def is_connected(self) -> bool:
        return self._connected

    # Test-facing controls, none of which the SDK calls.

    def deliver(self, topic: str, payload: Any, retain: bool = False) -> bool:
        """Deliver an inbound message to the subscription that matches, as a broker would.

        Returns whether a subscription took it. Honors MQTT wildcards, so a ``/set``
        registered under a concrete topic and a controller's ``+/5/+/$state`` both match
        what they should. The retain flag reaches a callback only when that subscription
        was made with ``with_retain``, matching the transport contract.

        **A str payload is encoded to bytes**, because that is what a real transport
        delivers and what the SDK's ``/set`` path requires: it calls ``.decode("utf-8")``
        on what it is handed, so a fake passing str turns every inbound ``/set`` into a
        ``reason=propertySetCallbackException``. Pass bytes directly to test a payload
        that is not valid UTF-8.
        """
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        for filter_, callback in list(self.subscriptions.items()):
            if not _topic_matches(filter_, topic):
                continue
            if self._with_retain.get(filter_):
                callback(topic, payload, retain)
            else:
                callback(topic, payload)
            return True
        return False

    def disconnect(self) -> None:
        """Drop the link, leaving ``is_running`` alone. See the class docstring."""
        self._connected = False

    def connect(self) -> None:
        self._connected = True

    def topics(self, prefix: str = "") -> List[str]:
        """The retained topics a broker would hold, sorted, optionally under a prefix."""
        return sorted(t for t in self.retained if t.startswith(prefix))

    def clear(self) -> None:
        """Forget the publish log and the retained store, keeping subscriptions."""
        self.published.clear()
        self.retained.clear()

    def __getattr__(self, name: str) -> Any:
        reason = _OWNED_ONLY.get(name)
        if reason:
            raise AttributeError(
                f"reason=transportMemberOwnedOnly,member={name},hint={reason}. "
                "A test that needs it is testing the client the SDK builds, not an injected transport."
            )
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")


def _as_payload(data: Any) -> str:
    """What a broker would hold for ``data``, written as the real client writes it.

    Not ``str(data)``. The SDK publishes ``$state`` as a ``DeviceState``, and before
    Python 3.11 ``StrEnum`` is a shim over ``(str, Enum)`` whose ``__str__`` gives
    ``DeviceState.READY`` rather than ``ready``. paho encodes the str VALUE, so the wire
    is right on every version and only a ``str()`` here would diverge from it: the store
    would hold ``ready`` on 3.11+ and ``DeviceState.READY`` on 3.10, which is a test
    double disagreeing with the thing it models, on one Python only.

    Storing the object raw is the other wrong answer: a broker holds a string, not a
    Python enum, and an enum in ``retained`` reads as ``<DeviceState.READY: 'ready'>``
    in a failure message and fails a strict type assertion.
    """
    if isinstance(data, str):
        # Bypasses any subclass __str__, which is the whole point.
        return str.__str__(data)
    if isinstance(data, (bytes, bytearray)):
        return bytes(data).decode("utf-8", errors="replace")
    return str(data)


def _pytest_fixture(fn: Callable[[], "RecordingTransport"]) -> Any:
    """Mark ``fn`` a pytest fixture when pytest is importable, else leave it a function.

    The SDK does not depend on pytest and must not start to by shipping this module, so
    the decoration is conditional rather than a top-level import. Outside pytest the name
    stays callable as a plain factory.
    """
    try:
        import pytest
    except ImportError:
        return fn
    return pytest.fixture(fn)


def _topic_matches(filter_: str, topic: str) -> bool:
    """MQTT topic-filter matching: ``+`` one level, ``#`` the rest (convention.md:73)."""
    f, t = filter_.split("/"), topic.split("/")
    for i, part in enumerate(f):
        if part == "#":
            return True
        if i >= len(t):
            return False
        if part != "+" and part != t[i]:
            return False
    return len(f) == len(t)


@_pytest_fixture
def recording_transport() -> RecordingTransport:
    """A fresh ``RecordingTransport``, for use as a pytest fixture.

    Not registered as a plugin: import it into a ``conftest.py`` and pytest collects it,
    which keeps the SDK out of the fixture namespace of every project that installs it.

    ``from ebus_sdk.testing import recording_transport  # noqa: F401``
    """
    return RecordingTransport()
