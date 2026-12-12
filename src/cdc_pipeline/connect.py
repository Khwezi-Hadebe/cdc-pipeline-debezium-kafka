"""Register the Debezium Postgres connector with the Kafka Connect REST API.

The connector config lives in connect/shop-postgres.json. Database credentials are
written there as ${SOURCE_PG...} placeholders and filled in from the settings at
registration time, so no password is committed.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from string import Template
from typing import Any

import httpx

from cdc_pipeline.config import PROJECT_ROOT, Settings

CONNECTOR_NAME = "shop-postgres"
CONNECTOR_CONFIG = PROJECT_ROOT / "connect" / "shop-postgres.json"


def render_config(path: Path, settings: Settings) -> dict[str, str]:
    """Read the connector JSON and substitute the credential placeholders."""
    template = Template(path.read_text())
    rendered = template.substitute(
        SOURCE_PGUSER=settings.pg_user,
        SOURCE_PGPASSWORD=settings.pg_password,
        SOURCE_PGDATABASE=settings.pg_database,
    )
    config: dict[str, str] = json.loads(rendered)
    return config


def register(client: httpx.Client, name: str, config: dict[str, str]) -> None:
    """Create or update the connector. PUT /connectors/<name>/config is idempotent."""
    response = client.put(f"/connectors/{name}/config", json=config)
    response.raise_for_status()


def connector_status(client: httpx.Client, name: str) -> dict[str, Any]:
    """The connector's state and the state of each task."""
    response = client.get(f"/connectors/{name}/status")
    response.raise_for_status()
    status: dict[str, Any] = response.json()
    return status


def wait_until_running(client: httpx.Client, name: str, timeout_s: float = 60) -> None:
    """Poll until the connector and all its tasks are RUNNING, or raise."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        response = client.get(f"/connectors/{name}/status")
        if response.status_code == 200:
            status = response.json()
            states = [status["connector"]["state"], *(t["state"] for t in status["tasks"])]
            if "FAILED" in states:
                raise RuntimeError(f"connector {name} failed: {json.dumps(status, indent=2)}")
            if status["tasks"] and all(state == "RUNNING" for state in states):
                return
        time.sleep(1)
    raise TimeoutError(f"connector {name} was not RUNNING after {timeout_s:.0f} s")


def register_connector(settings: Settings) -> None:
    """Register the shop connector and wait for it to start streaming."""
    config = render_config(CONNECTOR_CONFIG, settings)
    with httpx.Client(base_url=settings.connect_url, timeout=30) as client:
        register(client, CONNECTOR_NAME, config)
        wait_until_running(client, CONNECTOR_NAME)
