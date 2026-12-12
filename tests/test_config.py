from pathlib import Path

from cdc_pipeline.config import DEFAULT_MIRROR_URL, PROJECT_ROOT, load_settings


def test_defaults_match_the_compose_stack() -> None:
    settings = load_settings({})

    assert settings.pg_port == 5433
    assert settings.kafka_bootstrap_servers == "localhost:9092"
    assert settings.connect_url == "http://localhost:8083"
    assert settings.mirror_url == DEFAULT_MIRROR_URL
    assert settings.lake_dir == PROJECT_ROOT / "data" / "lake"


def test_environment_overrides_and_relative_paths() -> None:
    settings = load_settings(
        {
            "SOURCE_PGPORT": "6000",
            "CONNECT_URL": "http://connect:8083/",
            "DATA_DIR": "somewhere/raw",
            "LAKE_DIR": "/tmp/lake",
        }
    )

    assert settings.pg_port == 6000
    assert settings.connect_url == "http://connect:8083"
    assert settings.data_dir == PROJECT_ROOT / "somewhere" / "raw"
    assert settings.lake_dir == Path("/tmp/lake").resolve()


def test_conninfo_uses_source_database() -> None:
    conninfo = load_settings({"SOURCE_PGDATABASE": "orders_db"}).conninfo()

    assert "dbname=orders_db" in conninfo
    assert "port=5433" in conninfo
