"""Project settings, read once from environment variables (and an optional .env file)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_MIRROR_URL = (
    "https://raw.githubusercontent.com/spdrio/"
    "Brazilian-E-Commerce-Public-Dataset-by-Olist/master/files"
)


@dataclass(frozen=True)
class Settings:
    """Connection details and paths shared by every command."""

    pg_host: str
    pg_port: int
    pg_database: str
    pg_user: str
    pg_password: str
    kafka_bootstrap_servers: str
    kafka_consumer_group: str
    connect_url: str
    data_dir: Path
    lake_dir: Path
    mirror_url: str

    def conninfo(self) -> str:
        """Return a libpq connection string for the source database."""
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_database} "
            f"user={self.pg_user} password={self.pg_password}"
        )


def _resolve(path: str) -> Path:
    """Resolve a path relative to the project root, so commands work from any directory."""
    candidate = Path(path)
    return (candidate if candidate.is_absolute() else PROJECT_ROOT / candidate).resolve()


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build Settings from `env` (defaults to os.environ after loading .env)."""
    if env is None:
        load_dotenv(PROJECT_ROOT / ".env")
        env = dict(os.environ)

    return Settings(
        pg_host=env.get("SOURCE_PGHOST") or "localhost",
        pg_port=int(env.get("SOURCE_PGPORT") or 5433),
        pg_database=env.get("SOURCE_PGDATABASE") or "shop",
        pg_user=env.get("SOURCE_PGUSER") or "shop",
        pg_password=env.get("SOURCE_PGPASSWORD") or "shop",
        kafka_bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS") or "localhost:9092",
        kafka_consumer_group=env.get("KAFKA_CONSUMER_GROUP") or "delta-scd2-sink",
        connect_url=(env.get("CONNECT_URL") or "http://localhost:8083").rstrip("/"),
        data_dir=_resolve(env.get("DATA_DIR") or "data/raw"),
        lake_dir=_resolve(env.get("LAKE_DIR") or "data/lake"),
        mirror_url=(env.get("OLIST_MIRROR_URL") or DEFAULT_MIRROR_URL).rstrip("/"),
    )
