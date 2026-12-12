import json

import httpx
import pytest

from cdc_pipeline.config import load_settings
from cdc_pipeline.connect import CONNECTOR_CONFIG, register, render_config, wait_until_running


def test_config_gets_credentials_from_settings_not_from_the_file() -> None:
    settings = load_settings({"SOURCE_PGUSER": "u", "SOURCE_PGPASSWORD": "secret"})

    config = render_config(CONNECTOR_CONFIG, settings)

    assert config["database.user"] == "u"
    assert config["database.password"] == "secret"
    assert "secret" not in CONNECTOR_CONFIG.read_text()
    assert config["table.include.list"] == "public.customers,public.orders"


def test_register_puts_the_config() -> None:
    seen: list[tuple[str, str, dict[str, str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path, json.loads(request.content)))
        return httpx.Response(201, json={})

    with httpx.Client(base_url="http://connect", transport=httpx.MockTransport(handler)) as client:
        register(client, "shop-postgres", {"a": "b"})

    assert seen == [("PUT", "/connectors/shop-postgres/config", {"a": "b"})]


def status_client(task_state: str) -> httpx.Client:
    body = {"connector": {"state": "RUNNING"}, "tasks": [{"id": 0, "state": task_state}]}
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=body))
    return httpx.Client(base_url="http://connect", transport=transport)


def test_wait_returns_when_tasks_are_running() -> None:
    wait_until_running(status_client("RUNNING"), "shop-postgres", timeout_s=2)


def test_wait_raises_when_a_task_failed() -> None:
    with pytest.raises(RuntimeError, match="failed"):
        wait_until_running(status_client("FAILED"), "shop-postgres", timeout_s=2)
