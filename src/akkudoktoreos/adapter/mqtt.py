"""MQTT adapter (Home Assistant discovery)."""

import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Optional

import paho.mqtt.client as mqtt
import requests
from loguru import logger
from pydantic import Field

from akkudoktoreos.config.configabc import SettingsBaseModel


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


def resolve_broker(settings: MQTTAdapterCommonSettings) -> dict:
    """Return broker connection data: explicit settings, else HA supervisor lookup."""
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


class MQTTPublisher:
    """Publishes entities to MQTT with Home Assistant discovery (QoS 1, retained)."""

    def __init__(self, settings: MQTTAdapterCommonSettings) -> None:
        self.settings = settings
        self._client: Optional[mqtt.Client] = None
        self._announced: set[str] = set()
        self._status_topic = f"{settings.base_topic}/status"
        self._retry_after = 0.0

    def _pub(self, topic: str, payload: str) -> Any:
        assert self._client is not None
        return self._client.publish(topic, payload, qos=1, retain=True)

    def _on_connect(self, client: Any, userdata: Any, flags: Any, reason: Any, props: Any = None) -> None:
        self._announced.clear()
        self._pub(self._status_topic, "online")

    def _connect(self) -> None:
        broker = resolve_broker(self.settings)
        client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
        if broker["username"]:
            client.username_pw_set(broker["username"], broker["password"])
        client.will_set(self._status_topic, "offline", qos=1, retain=True)
        client.on_connect = self._on_connect
        # paho's thread connects/reconnects; QoS 1 publishes queue meanwhile (no blocking here)
        client.connect_async(broker["host"], broker["port"])
        client.loop_start()
        self._client = client

    def publish_entity(self, entity_id: str, state: Any, attributes: Optional[dict] = None) -> None:
        """Publish discovery (once per connection), state and attributes. Never raises."""
        try:
            if self._client is None:
                if time.monotonic() < self._retry_after:
                    return
                try:
                    self._connect()
                except Exception:
                    # ponytail: fixed 60 s back-off; bounds blocking resolve_broker to ~1 try/min
                    self._retry_after = time.monotonic() + 60
                    raise
            object_id = entity_id.removeprefix("sensor.")
            base = f"{self.settings.base_topic}/{object_id}"
            if object_id not in self._announced:
                config = {
                    "unique_id": object_id,
                    "default_entity_id": f"sensor.{object_id}",
                    "name": object_id,
                    "state_topic": f"{base}/state",
                    "json_attributes_topic": f"{base}/attributes",
                    "availability_topic": self._status_topic,
                    "device": {
                        "identifiers": ["akkudoktor_eos"],
                        "name": "Akkudoktor EOS",
                        "manufacturer": "Akkudoktor",
                    },
                }
                self._pub(
                    f"{self.settings.discovery_prefix}/sensor/eos/{object_id}/config",
                    json.dumps(config),
                )
                self._announced.add(object_id)
            if hasattr(state, "item"):  # numpy scalar
                state = state.item()
            self._pub(f"{base}/state", "unknown" if state is None else str(state))
            attrs = {**(attributes or {}), "updated_at": datetime.now(timezone.utc).isoformat()}
            self._pub(f"{base}/attributes", json.dumps(attrs, default=str))
        except Exception as ex:
            logger.error(f"MQTT publish of {entity_id} failed: {ex}")

    def close(self) -> None:
        if self._client is not None:
            try:  # clean disconnect discards the LWT, so announce offline ourselves
                self._pub(self._status_topic, "offline").wait_for_publish(timeout=5)
            except Exception as ex:
                logger.error(f"MQTT offline publish failed: {ex}")
            self._client.disconnect()
            self._client.loop_stop()
            self._client = None


_publisher: Optional[MQTTPublisher] = None


def get_mqtt_publisher(settings: MQTTAdapterCommonSettings) -> MQTTPublisher:
    """Return the module-wide publisher (keeps first settings until restart)."""
    global _publisher
    if _publisher is None:
        _publisher = MQTTPublisher(settings)
    return _publisher
