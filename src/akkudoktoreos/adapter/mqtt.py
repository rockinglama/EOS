"""MQTT adapter (Home Assistant discovery)."""

import json
import math
import os
import time
from typing import Any, Optional

import paho.mqtt.client as mqtt
import requests
from loguru import logger
from pydantic import Field

from akkudoktoreos.config.configabc import SettingsBaseModel
from akkudoktoreos.utils.datetimeutil import to_datetime


class MQTTAdapterCommonSettings(SettingsBaseModel):
    """Common settings for the MQTT adapter."""

    enabled: bool = Field(
        default=False,
        json_schema_extra={"description": "Enable MQTT publishing.", "examples": [True]},
    )
    host: Optional[str] = Field(
        default=None,
        json_schema_extra={
            "description": "MQTT broker host. If unset, the Home Assistant supervisor MQTT service is used.",
            "examples": ["core-mosquitto"],
        },
    )
    port: Optional[int] = Field(
        default=None,
        ge=1,
        le=65535,
        json_schema_extra={"description": "MQTT broker port (default 1883).", "examples": [1883]},
    )
    username: Optional[str] = Field(
        default=None,
        json_schema_extra={"description": "MQTT username.", "examples": ["mqtt_user"]},
    )
    password: Optional[str] = Field(
        default=None,
        json_schema_extra={"description": "MQTT password.", "examples": ["secret"]},
    )
    discovery_prefix: str = Field(
        default="homeassistant",
        json_schema_extra={
            "description": "Home Assistant MQTT discovery prefix.",
            "examples": ["homeassistant"],
        },
    )
    base_topic: str = Field(
        default="eos",
        json_schema_extra={"description": "Base topic for state topics.", "examples": ["eos"]},
    )


def resolve_broker(settings: MQTTAdapterCommonSettings) -> dict[str, Any]:
    """Resolve the MQTT broker connection data.

    Explicitly configured settings win. Without a configured host, the broker of the
    Home Assistant Supervisor MQTT service is used.

    Args:
        settings: MQTT adapter settings.

    Returns:
        Mapping with the keys ``host``, ``port``, ``username`` and ``password``.

    Raises:
        RuntimeError: No host is configured and ``SUPERVISOR_TOKEN`` is not set.
        requests.RequestException: The Supervisor lookup failed.
    """
    if settings.host:
        return {
            "host": settings.host,
            "port": settings.port or 1883,
            "username": settings.username,
            "password": settings.password,
        }
    token = os.environ.get("SUPERVISOR_TOKEN")
    if not token:
        raise RuntimeError("No MQTT host configured and no SUPERVISOR_TOKEN available.")
    response = requests.get(
        "http://supervisor/services/mqtt",
        headers={"Authorization": f"Bearer {token}"},
        timeout=10,
    )
    response.raise_for_status()
    data = response.json()["data"]
    return {
        "host": data["host"],
        "port": data.get("port") or 1883,
        "username": data.get("username"),
        "password": data.get("password"),
    }


def _clean(value: Any) -> Any:
    """Numpy scalar -> python; NaN/inf -> None (invalid JSON / meaningless state)."""
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


class MQTTPublisher:
    """Publishes entities to MQTT with Home Assistant discovery (QoS 1, retained)."""

    def __init__(self, settings: MQTTAdapterCommonSettings) -> None:
        self.settings = settings
        self._client: Optional[mqtt.Client] = None
        self._announced: set[str] = set()
        self._status_topic = f"{settings.base_topic}/status"
        self._retry_after = 0.0
        self._refused = False  # set on paho's thread by a failed CONNACK

    def _pub(self, client: mqtt.Client, topic: str, payload: str) -> Any:
        return client.publish(topic, payload, qos=1, retain=True)

    def _on_connect(
        self, client: Any, userdata: Any, flags: Any, reason: Any, props: Any = None
    ) -> None:
        if getattr(reason, "is_failure", False):
            logger.error(f"MQTT broker refused connection: {reason}")
            self._retry_after = time.monotonic() + 60
            self._refused = True  # publish_entity drops the client (loop_stop not allowed here)
            client.disconnect()
            return
        self._announced.clear()
        self._pub(client, self._status_topic, "online")

    def _on_disconnect(
        self, client: Any, userdata: Any, flags: Any, reason: Any, props: Any = None
    ) -> None:
        if getattr(reason, "is_failure", False):
            logger.warning(f"MQTT disconnected: {reason}")

    def _on_connect_fail(self, client: Any, userdata: Any) -> None:
        logger.warning("MQTT broker not reachable, retrying")

    def _connect(self) -> None:
        broker = resolve_broker(self.settings)
        client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
        if broker["username"]:
            client.username_pw_set(broker["username"], broker["password"])
        client.will_set(self._status_topic, "offline", qos=1, retain=True)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_connect_fail = self._on_connect_fail
        # paho's thread connects/reconnects; QoS 1 publishes queue meanwhile (no blocking here)
        client.connect_async(broker["host"], broker["port"])
        client.loop_start()
        self._client = client

    def publish_entity(
        self, entity_id: str, state: Any, attributes: Optional[dict[str, Any]] = None
    ) -> None:
        """Publish an entity with Home Assistant discovery.

        Sends the discovery configuration once per connection, then the state and the
        attributes (plus ``updated_at``). Errors are logged and never raised, so an
        unreachable broker does not stop the energy management run.

        Args:
            entity_id: Home Assistant entity ID, e.g. ``sensor.eos_battery1``.
            state: Entity state. ``None``, NaN and infinite values are sent as ``unknown``.
            attributes: Entity attributes.
        """
        try:
            if self._refused:  # re-resolve broker: supervisor credentials may have changed
                self._refused = False
                if self._client is not None:
                    self._client.loop_stop()
                self._client = None
            if self._client is None:
                if time.monotonic() < self._retry_after:
                    return
                try:
                    self._connect()
                except Exception:
                    # ponytail: fixed 60 s back-off; bounds blocking resolve_broker to ~1 try/min
                    self._retry_after = time.monotonic() + 60
                    raise
            client = self._client
            if client is None:  # always set by _connect; narrows the type for mypy
                return
            object_id = entity_id.removeprefix("sensor.")
            base = f"{self.settings.base_topic}/{object_id}"
            if object_id not in self._announced:
                config = {
                    "unique_id": object_id,
                    "default_entity_id": f"sensor.{object_id}",
                    "name": object_id,
                    "state_topic": f"{base}/state",
                    "json_attributes_topic": f"{base}/attributes",
                    "device": {
                        "identifiers": ["akkudoktor_eos"],
                        "name": "Akkudoktor EOS",
                        "manufacturer": "Akkudoktor",
                    },
                }
                self._pub(
                    client,
                    f"{self.settings.discovery_prefix}/sensor/eos/{object_id}/config",
                    json.dumps(config),
                )
                self._announced.add(object_id)
            state = _clean(state)
            self._pub(client, f"{base}/state", "unknown" if state is None else str(state))
            attrs = {k: _clean(v) for k, v in (attributes or {}).items()}
            attrs["updated_at"] = to_datetime(in_timezone="UTC", as_string=True)
            self._pub(client, f"{base}/attributes", json.dumps(attrs, default=str, allow_nan=False))
        except Exception as ex:
            logger.error(f"MQTT publish of {entity_id} failed: {ex}")


_publisher: Optional[MQTTPublisher] = None


def get_mqtt_publisher(settings: MQTTAdapterCommonSettings) -> MQTTPublisher:
    """Return the module-wide MQTT publisher.

    The publisher keeps the settings of its first call: changes to the broker or topic
    settings take effect after a restart of EOS.

    Args:
        settings: MQTT adapter settings.

    Returns:
        The shared publisher.
    """
    global _publisher
    if _publisher is None:
        _publisher = MQTTPublisher(settings)
    return _publisher
