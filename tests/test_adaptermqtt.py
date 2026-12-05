from unittest.mock import MagicMock, patch

import pytest

from akkudoktoreos.adapter.adapter import AdapterCommonSettings
from akkudoktoreos.adapter.mqtt import MQTTAdapterCommonSettings, resolve_broker


def test_settings_default_disabled():
    assert AdapterCommonSettings().mqtt.enabled is False


def test_resolve_explicit_wins(monkeypatch):
    monkeypatch.setenv("SUPERVISOR_TOKEN", "t")
    with patch("akkudoktoreos.adapter.mqtt.requests.get") as get:
        broker = resolve_broker(MQTTAdapterCommonSettings(host="broker", username="u", password="p"))
    get.assert_not_called()
    assert broker == {"host": "broker", "port": 1883, "username": "u", "password": "p"}


def test_resolve_supervisor(monkeypatch):
    monkeypatch.setenv("SUPERVISOR_TOKEN", "t")
    resp = MagicMock()
    resp.json.return_value = {
        "data": {"host": "core-mosquitto", "port": 1883, "username": "addons", "password": "x"}
    }
    with patch("akkudoktoreos.adapter.mqtt.requests.get", return_value=resp) as get:
        broker = resolve_broker(MQTTAdapterCommonSettings())
    assert broker == {"host": "core-mosquitto", "port": 1883, "username": "addons", "password": "x"}
    args, kwargs = get.call_args
    assert args[0] == "http://supervisor/services/mqtt"
    assert kwargs["headers"]["Authorization"] == "Bearer t"
    assert kwargs["timeout"] == 10


def test_resolve_none_raises(monkeypatch):
    monkeypatch.delenv("SUPERVISOR_TOKEN", raising=False)
    with pytest.raises(RuntimeError):
        resolve_broker(MQTTAdapterCommonSettings())
