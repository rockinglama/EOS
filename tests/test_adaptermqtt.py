"""Tests for the MQTT output of the Home Assistant adapter."""

import json
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from akkudoktoreos.adapter import mqtt as mqtt_module
from akkudoktoreos.adapter.adapter import AdapterCommonSettings
from akkudoktoreos.adapter.homeassistant import HomeAssistantAdapter
from akkudoktoreos.adapter.mqtt import (
    MQTTAdapterCommonSettings,
    MQTTPublisher,
    get_mqtt_publisher,
    resolve_broker,
)


class TestMQTTAdapterCommonSettings:
    def test_settings_default_disabled(self):
        assert AdapterCommonSettings().mqtt.enabled is False


class TestResolveBroker:
    def test_resolve_explicit_wins(self, monkeypatch):
        monkeypatch.setenv("SUPERVISOR_TOKEN", "t")
        with patch("akkudoktoreos.adapter.mqtt.requests.get") as get:
            broker = resolve_broker(
                MQTTAdapterCommonSettings(host="broker", username="u", password="p")
            )
        get.assert_not_called()
        assert broker == {"host": "broker", "port": 1883, "username": "u", "password": "p"}

    def test_resolve_supervisor(self, monkeypatch):
        monkeypatch.setenv("SUPERVISOR_TOKEN", "t")
        resp = MagicMock()
        resp.json.return_value = {
            "data": {"host": "core-mosquitto", "port": 1883, "username": "addons", "password": "x"}
        }
        with patch("akkudoktoreos.adapter.mqtt.requests.get", return_value=resp) as get:
            broker = resolve_broker(MQTTAdapterCommonSettings())
        assert broker == {
            "host": "core-mosquitto",
            "port": 1883,
            "username": "addons",
            "password": "x",
        }
        args, kwargs = get.call_args
        assert args[0] == "http://supervisor/services/mqtt"
        assert kwargs["headers"]["Authorization"] == "Bearer t"
        assert kwargs["timeout"] == 10

    def test_resolve_none_raises(self, monkeypatch):
        monkeypatch.delenv("SUPERVISOR_TOKEN", raising=False)
        with pytest.raises(RuntimeError):
            resolve_broker(MQTTAdapterCommonSettings())

    def test_resolve_supervisor_port_null(self, monkeypatch):
        monkeypatch.setenv("SUPERVISOR_TOKEN", "t")
        resp = MagicMock()
        resp.json.return_value = {"data": {"host": "h", "port": None}}
        with patch("akkudoktoreos.adapter.mqtt.requests.get", return_value=resp):
            assert resolve_broker(MQTTAdapterCommonSettings())["port"] == 1883


class TestMQTTPublisher:
    @pytest.fixture
    def pub(self):
        with patch("akkudoktoreos.adapter.mqtt.mqtt.Client") as client_cls:
            publisher = MQTTPublisher(MQTTAdapterCommonSettings(host="broker"))
            yield publisher, client_cls.return_value

    @staticmethod
    def _published(client):
        return {c.args[0]: c for c in client.publish.call_args_list}

    @staticmethod
    def _discovery_count(client):
        return sum("/config" in c.args[0] for c in client.publish.call_args_list)

    def test_publish_sends_discovery_state_attributes(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_battery1", 42, {"a": 1})
        calls = self._published(client)
        disc = calls["homeassistant/sensor/eos/eos_battery1/config"]
        cfg = json.loads(disc.args[1])
        assert cfg["unique_id"] == "akkudoktor_eos_eos_battery1"
        assert cfg["default_entity_id"] == "sensor.eos_battery1"
        assert "object_id" not in cfg
        assert cfg["state_topic"] == "eos/eos_battery1/state"
        assert cfg["json_attributes_topic"] == "eos/eos_battery1/attributes"
        assert "availability_topic" not in cfg
        assert cfg["device"]["identifiers"] == ["akkudoktor_eos"]
        assert cfg["name"] == "battery1"
        assert "state_class" not in cfg and "unit_of_measurement" not in cfg
        assert calls["eos/eos_battery1/state"].args[1] == "42"
        attrs = json.loads(calls["eos/eos_battery1/attributes"].args[1])
        assert attrs["a"] == 1 and "updated_at" in attrs
        for c in client.publish.call_args_list:
            assert c.kwargs["qos"] == 1 and c.kwargs["retain"] is True

    @pytest.mark.parametrize(
        "object_id, fields",
        [
            (
                "eos_grid_feedin_energy_wh",
                {
                    "unit_of_measurement": "Wh",
                    "state_class": "measurement",
                    "suggested_display_precision": 0,
                },
            ),
            ("eos_costs_amt", {"state_class": "measurement", "suggested_display_precision": 2}),
            ("eos_battery1_soc_factor", {"state_class": "measurement"}),
            ("eos_battery1_charge_op_mode", {}),
            ("eos_elec_price_amt_kwh", {}),
        ],
    )
    def test_discovery_fields_by_key_suffix(self, pub, object_id, fields):
        publisher, client = pub
        publisher.publish_entity(f"sensor.{object_id}", 1)
        cfg = json.loads(self._published(client)[f"homeassistant/sensor/eos/{object_id}/config"].args[1])
        assert {k: cfg.get(k) for k in fields} == fields
        if not fields:
            assert "state_class" not in cfg
        assert cfg["name"] == object_id.removeprefix("eos_").replace("_", " ")

    def test_string_state_gets_no_state_class(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_heater_factor", "self_consumption")
        cfg = json.loads(
            self._published(client)["homeassistant/sensor/eos/eos_heater_factor/config"].args[1]
        )
        assert "state_class" not in cfg

    def test_discovery_once_per_connection(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_x", 1)
        publisher.publish_entity("sensor.eos_x", 2)
        assert self._discovery_count(client) == 1
        client.on_connect(client, None, None, 0, None)
        publisher.publish_entity("sensor.eos_x", 3)
        assert self._discovery_count(client) == 2

    def test_lwt_and_online(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_x", 1)
        client.will_set.assert_called_once_with("eos/status", "offline", qos=1, retain=True)
        client.on_connect(client, None, None, 0, None)
        client.publish.assert_any_call("eos/status", "online", qos=1, retain=True)

    def test_state_types(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_a", np.float64(0.5))
        publisher.publish_entity("sensor.eos_b", None)
        calls = self._published(client)
        assert calls["eos/eos_a/state"].args[1] == "0.5"
        assert calls["eos/eos_b/state"].args[1] == "None"

    def test_broker_error_does_not_raise_and_backs_off(self, pub):
        publisher, client = pub
        client.connect_async.side_effect = OSError("down")
        publisher.publish_entity("sensor.eos_x", 1)
        publisher.publish_entity("sensor.eos_y", 1)  # within back-off: no new attempt
        assert client.connect_async.call_count == 1
        client.publish.assert_not_called()
        publisher._retry_after = 0  # back-off elapsed
        client.connect_async.side_effect = None
        publisher.publish_entity("sensor.eos_x", 1)
        assert client.connect_async.call_count == 2
        client.publish.assert_called()

    def test_resolve_failure_backs_off(self, pub):
        publisher, client = pub
        with patch(
            "akkudoktoreos.adapter.mqtt.resolve_broker", side_effect=RuntimeError("x")
        ) as rb:
            publisher.publish_entity("sensor.eos_x", 1)
            publisher.publish_entity("sensor.eos_y", 1)
        assert rb.call_count == 1

    def test_nan_and_numpy_serialization(self, pub):
        publisher, client = pub
        publisher.publish_entity(
            "sensor.eos_a", float("nan"), {"f": np.float64(0.5), "n": float("nan")}
        )
        calls = self._published(client)
        assert calls["eos/eos_a/state"].args[1] == "None"
        attrs = json.loads(calls["eos/eos_a/attributes"].args[1])
        assert attrs["f"] == 0.5 and attrs["n"] is None and "updated_at" in attrs

    def test_refused_connect_no_online_and_reconnects(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_x", 1)
        client.reset_mock()
        reason = MagicMock(is_failure=True)
        reason.configure_mock(**{"__str__.return_value": "Not authorized"})
        with patch("akkudoktoreos.adapter.mqtt.logger") as log:
            client.on_connect(client, None, None, reason, None)
        log.error.assert_called_once()
        assert "Not authorized" in log.error.call_args.args[0]
        client.publish.assert_not_called()
        client.disconnect.assert_called_once()
        # within back-off: dropped, no new client
        with patch("akkudoktoreos.adapter.mqtt.mqtt.Client") as cls:
            publisher.publish_entity("sensor.eos_x", 1)
            cls.assert_not_called()
            client.loop_stop.assert_called_once()
            publisher._retry_after = 0  # back-off elapsed
            publisher.publish_entity("sensor.eos_x", 1)
            cls.assert_called_once()

    def test_unreachable_broker_logs_once_and_queues_nothing(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_x", 1)
        with patch("akkudoktoreos.adapter.mqtt.logger") as log:
            client.on_connect_fail(client, None)
            client.on_connect_fail(client, None)  # paho retries in the background
        log.warning.assert_called_once()
        client.publish.reset_mock()
        publisher.publish_entity("sensor.eos_x", 2)  # offline: nothing queued
        client.publish.assert_not_called()
        client.on_connect(client, None, None, 0, None)  # broker back
        publisher.publish_entity("sensor.eos_x", 3)
        assert "homeassistant/sensor/eos/eos_x/config" in self._published(client)
        assert self._published(client)["eos/eos_x/state"].args[1] == "3"

    def test_stop_publishes_offline(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_x", 1)
        publisher.stop()
        client.publish.assert_called_with("eos/status", "offline", qos=1, retain=True)
        client.disconnect.assert_called_once()
        client.loop_stop.assert_called_once()

    def test_disconnect_failure_logs_warning(self, pub):
        publisher, client = pub
        publisher.publish_entity("sensor.eos_x", 1)
        with patch("akkudoktoreos.adapter.mqtt.logger") as log:
            client.on_disconnect(client, None, None, MagicMock(is_failure=True), None)
        log.warning.assert_called_once()


class TestHomeAssistantAdapterMQTT:
    def test_set_entity_state_uses_mqtt_when_enabled(self, config_eos):
        config_eos.adapter.mqtt.enabled = True
        with (
            patch("akkudoktoreos.adapter.homeassistant.get_mqtt_publisher") as gp,
            patch("akkudoktoreos.adapter.homeassistant.requests.post") as post,
        ):
            HomeAssistantAdapter().set_entity_state("sensor.eos_x", "1", {"a": 2})
        gp.return_value.publish_entity.assert_called_once_with("sensor.eos_x", "1", {"a": 2})
        post.assert_not_called()

    def test_set_entity_state_rest_when_disabled(self, config_eos):
        config_eos.adapter.mqtt.enabled = False
        resp = MagicMock(status_code=200)
        with (
            patch("akkudoktoreos.adapter.homeassistant.TOKEN", "t"),
            patch("akkudoktoreos.adapter.homeassistant.get_mqtt_publisher") as gp,
            patch("akkudoktoreos.adapter.homeassistant.requests.post", return_value=resp) as post,
        ):
            HomeAssistantAdapter().set_entity_state("sensor.eos_x", "1")
        gp.assert_not_called()
        assert post.call_args[0][0].endswith("/states/sensor.eos_x")

    def test_set_entity_state_disabled_closes_mqtt(self, config_eos):
        config_eos.adapter.mqtt.enabled = False
        with (
            patch("akkudoktoreos.adapter.homeassistant.TOKEN", "t"),
            patch("akkudoktoreos.adapter.homeassistant.stop_mqtt_publisher") as stop,
            patch(
                "akkudoktoreos.adapter.homeassistant.requests.post",
                return_value=MagicMock(status_code=200),
            ),
        ):
            HomeAssistantAdapter().set_entity_state("sensor.eos_x", "1")
        stop.assert_called_once()


class TestGetMQTTPublisher:
    @pytest.fixture(autouse=True)
    def reset_singleton(self, monkeypatch):
        monkeypatch.setattr(mqtt_module, "_publisher", None)

    def test_same_settings_reuse_publisher(self):
        settings = MQTTAdapterCommonSettings(host="broker")
        assert get_mqtt_publisher(settings) is get_mqtt_publisher(settings)

    def test_equal_settings_from_new_instance_reuse_publisher(self):
        # The config rebuilds its models on every change; equal values must not reconnect.
        first = get_mqtt_publisher(MQTTAdapterCommonSettings(host="broker"))
        assert get_mqtt_publisher(MQTTAdapterCommonSettings(host="broker")) is first

    def test_changed_settings_reconnect(self):
        settings = MQTTAdapterCommonSettings(host="broker")
        with patch("akkudoktoreos.adapter.mqtt.mqtt.Client") as client_cls:
            first = get_mqtt_publisher(settings)
            first.publish_entity("sensor.eos_x", 1)
            settings.host = "other"  # changed in place, as the config does
            second = get_mqtt_publisher(settings)
        assert second is not first
        assert second.settings.host == "other"
        client_cls.return_value.disconnect.assert_called_once()
        client_cls.return_value.loop_stop.assert_called_once()
