"""Compression and caching of big answers: smaller on the wire, identical after decoding."""
import gzip
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


@pytest.fixture()
def client(tmp_path):
    from shelly_analyzer.web import create_app
    return create_app(str(tmp_path / "config.json")).test_client()


def test_plotly_is_gzipped_cached_and_revalidated(client):
    plain = client.get("/static/plotly.min.js", headers={"Accept-Encoding": "identity"})
    zipped = client.get("/static/plotly.min.js", headers={"Accept-Encoding": "gzip"})
    if plain.status_code == 404:
        pytest.skip("plotly package not installed")
    assert zipped.headers["Content-Encoding"] == "gzip"
    assert len(zipped.data) < len(plain.data) / 2
    assert gzip.decompress(zipped.data) == plain.data
    assert "max-age=86400" in zipped.headers["Cache-Control"]
    etag = zipped.headers["ETag"]
    again = client.get("/static/plotly.min.js", headers={"If-None-Match": etag, "Accept-Encoding": "gzip"})
    assert again.status_code == 304 and not again.data


def test_text_answers_gzip_only_when_big_and_accepted(client):
    big = client.get("/plots", headers={"Accept-Encoding": "gzip"})
    assert big.status_code == 200
    assert big.headers.get("Content-Encoding") == "gzip"
    raw = client.get("/plots", headers={"Accept-Encoding": "identity"})
    assert "Content-Encoding" not in raw.headers
    assert gzip.decompress(big.data) == raw.data
    tiny = client.get("/api/health", headers={"Accept-Encoding": "gzip"})
    assert "Content-Encoding" not in tiny.headers
