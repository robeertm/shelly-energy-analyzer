"""Installable app: manifest, icons, service worker, head tags (hotfix smoke test)."""
import struct

import pytest


@pytest.fixture()
def client(tmp_path):
    from shelly_analyzer.web import create_app

    return create_app(str(tmp_path / "config.json")).test_client()


def _png_size(data: bytes):
    assert data[:8] == b"\x89PNG\r\n\x1a\n"
    return struct.unpack(">II", data[16:24])


def test_manifest_icons_and_service_worker(client):
    m = client.get("/manifest.webmanifest", headers={"X-Ingress-Path": "/api/hassio_ingress/t"}).get_json()
    assert m["display"] == "standalone"
    assert m["start_url"] == "/api/hassio_ingress/t/"
    purposes = {(i["sizes"], i["purpose"]) for i in m["icons"]}
    assert {("192x192", "any"), ("512x512", "any"), ("512x512", "maskable")} <= purposes
    for icon in m["icons"]:
        body = client.get(icon["src"].replace("/api/hassio_ingress/t", "")).data
        w, h = _png_size(body)
        assert f"{w}x{h}" == icon["sizes"]
    assert _png_size(client.get("/apple-touch-icon.png").data) == (180, 180)
    assert client.get("/favicon.ico").status_code == 200
    assert client.get("/app-icons/../config.json").status_code == 404
    sw = client.get("/sw.js")
    assert sw.status_code == 200 and b"addEventListener('fetch'" in sw.data


def test_pages_carry_install_tags_and_widget_manifest_stays(client, tmp_path):
    for path in ("/settings", "/control"):
        body = client.get(path).get_data(as_text=True)
        assert 'rel="manifest"' in body and "apple-touch-icon" in body, path
        assert "apple-mobile-web-app-capable" in body and "pwa.js" in body, path
    w = client.get("/w").get_data(as_text=True)
    assert "widget-manifest.json" in w and "apple-touch-icon" in w
    assert client.get("/widget-manifest.json").get_json()["icons"][0]["src"] == "/widget-icon.svg"
    assert client.get("/static/pwa.js").status_code == 200


def test_install_texts_in_all_languages():
    from shelly_analyzer.i18n import get_lang_map

    base = set(get_lang_map("en", "web.pwa."))
    assert len(base) == 12
    for lang in ("de", "es", "fr", "pt", "it", "pl", "cs", "ru"):
        assert set(get_lang_map(lang, "web.pwa.")) == base
