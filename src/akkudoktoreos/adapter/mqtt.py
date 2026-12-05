"""MQTT adapter (Home Assistant discovery)."""

import os
from typing import Optional

import requests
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
        "port": data.get("port", 1883),
        "username": data.get("username"),
        "password": data.get("password"),
    }
