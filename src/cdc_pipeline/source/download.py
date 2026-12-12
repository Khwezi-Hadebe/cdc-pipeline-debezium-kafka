"""Download the Olist CSVs and verify each one against its pinned checksum."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from pathlib import Path

import httpx

from cdc_pipeline.source.datasets import RAW_FILES, RawFile

CHUNK_SIZE = 1 << 20  # 1 MiB


class ChecksumError(RuntimeError):
    """A downloaded file does not match the checksum it is pinned to."""


def sha256_of(path: Path) -> str:
    """Return the hex SHA-256 digest of a file, read in chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest.hexdigest()


def is_valid(path: Path, expected_sha256: str) -> bool:
    """True when the file exists and its checksum matches."""
    return path.is_file() and sha256_of(path) == expected_sha256


def download_file(client: httpx.Client, url: str, target: Path, expected_sha256: str) -> None:
    """Stream `url` to `target`, keeping the file only if the checksum matches."""
    partial = target.with_suffix(target.suffix + ".part")
    with client.stream("GET", url) as response:
        response.raise_for_status()
        with partial.open("wb") as handle:
            for chunk in response.iter_bytes(CHUNK_SIZE):
                handle.write(chunk)

    actual = sha256_of(partial)
    if actual != expected_sha256:
        partial.unlink()
        raise ChecksumError(f"{target.name}: expected sha256 {expected_sha256}, got {actual}")
    partial.replace(target)


def download_all(
    data_dir: Path,
    mirror_url: str,
    files: Iterable[RawFile] = RAW_FILES,
    client: httpx.Client | None = None,
) -> list[Path]:
    """Fetch every file that is missing or corrupt. Returns the local paths."""
    data_dir.mkdir(parents=True, exist_ok=True)
    own_client = client is None
    client = client or httpx.Client(timeout=120, follow_redirects=True)
    paths: list[Path] = []
    try:
        for raw_file in files:
            target = data_dir / raw_file.filename
            if is_valid(target, raw_file.sha256):
                print(f"  ok       {raw_file.filename} (already downloaded)")
            else:
                print(f"  fetching {raw_file.filename}")
                download_file(client, f"{mirror_url}/{raw_file.filename}", target, raw_file.sha256)
            paths.append(target)
    finally:
        if own_client:
            client.close()
    return paths
