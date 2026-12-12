# Change data capture: Postgres to Delta Lake with SCD Type 2 history

I am building a change data capture (CDC) pipeline that streams every insert, update and
delete from a Postgres database through Debezium and Kafka into Delta Lake tables, keeping
the full history of each row (slowly changing dimension Type 2). The last part of the
project shows a schema change in the source database flowing through without breaking
anything downstream.

> Status: work in progress. This first milestone has the project skeleton, the Docker
> Compose stack and the tooling. The sections marked "to do" are filled in as the
> pipeline is built.

## Why this matters

To do.

## Architecture

```mermaid
flowchart LR
    PG[(Postgres<br/>source database)] -->|write-ahead log| DBZ[Debezium<br/>Kafka Connect]
    DBZ --> K[(Kafka topics)]
    K --> C[Python consumer]
    C --> D[(Delta Lake<br/>SCD2 tables)]
```

## Tech stack

| Layer | Tool |
| --- | --- |
| Source database | PostgreSQL 17 in Docker, logical replication (`wal_level=logical`) |
| Change capture | Debezium 3.7 Postgres connector on Kafka Connect |
| Message broker | Apache Kafka 4.3, single broker in KRaft mode |
| Consumer and history | Python 3.12, confluent-kafka, delta-rs (`deltalake`), PyArrow |
| Tooling | uv, ruff, mypy, pytest, Make, Docker Compose |

## Running it locally

You need Docker Desktop and [uv](https://docs.astral.sh/uv/).

```bash
make setup   # Python 3.12 virtual environment and a .env copied from .env.example
make test    # unit tests
make up      # Postgres, Kafka and Debezium Connect in Docker
make down    # stop them
```

### Services

| Service | Where | What it is for |
| --- | --- | --- |
| `postgres` | `localhost:5433`, database `shop`, user `shop` | The source database Debezium reads from |
| `kafka` | `localhost:9092` | Change event topics |
| `connect` | `http://localhost:8083` | Kafka Connect REST API running the Debezium connector |

## Results

To do.

## Next steps

To do.
