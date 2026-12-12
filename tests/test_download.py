import hashlib
from pathlib import Path

import httpx
import pytest

from cdc_pipeline.source.datasets import RAW_FILES, RawFile
from cdc_pipeline.source.download import ChecksumError, download_all

CONTENT = b"order_id\no1\n"
GOOD = RawFile("orders.csv", hashlib.sha256(CONTENT).hexdigest())


def client_serving(body: bytes, calls: list[str]) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return httpx.Response(200, content=body)

    return httpx.Client(transport=httpx.MockTransport(handler))


def test_downloads_missing_file(tmp_path: Path) -> None:
    calls: list[str] = []

    [path] = download_all(tmp_path, "https://mirror.test", [GOOD], client_serving(CONTENT, calls))

    assert path.read_bytes() == CONTENT
    assert calls == ["https://mirror.test/orders.csv"]


def test_skips_file_that_is_already_valid(tmp_path: Path) -> None:
    (tmp_path / GOOD.filename).write_bytes(CONTENT)
    calls: list[str] = []

    download_all(tmp_path, "https://mirror.test", [GOOD], client_serving(CONTENT, calls))

    assert calls == []


def test_rejects_tampered_file_and_leaves_nothing_behind(tmp_path: Path) -> None:
    with pytest.raises(ChecksumError):
        download_all(tmp_path, "https://mirror.test", [GOOD], client_serving(b"tampered", []))

    assert list(tmp_path.iterdir()) == []


def test_every_pinned_file_has_a_sha256() -> None:
    assert all(len(f.sha256) == 64 for f in RAW_FILES)
