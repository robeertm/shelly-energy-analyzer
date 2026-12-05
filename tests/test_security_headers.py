"""Baseline security headers on every Flask answer."""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


def test_baseline_security_headers(tmp_path):
    from shelly_analyzer.web import create_app

    cfg = tmp_path / "config.json"
    cfg.write_text(json.dumps({
        "devices": [{"key": "house", "name": "House", "host": "192.0.2.10", "kind": "em"}],
        "ui": {"language": "en"},
    }))
    c = create_app(str(cfg)).test_client()
    for path in ("/", "/api/health"):
        r = c.get(path)
        assert r.headers["X-Content-Type-Options"] == "nosniff"
        assert r.headers["X-Frame-Options"] == "SAMEORIGIN"
        assert r.headers["Referrer-Policy"] == "same-origin"
        csp = r.headers["Content-Security-Policy"]
        assert "frame-ancestors 'self'" in csp and "object-src 'none'" in csp
        assert "script-src" not in csp


def test_no_frame_restriction_behind_ha_ingress(tmp_path):
    from shelly_analyzer.web import create_app

    cfg = tmp_path / "config.json"
    cfg.write_text(json.dumps({
        "devices": [{"key": "house", "name": "House", "host": "192.0.2.10", "kind": "em"}],
        "ui": {"language": "en"},
    }))
    r = create_app(str(cfg)).test_client().get("/api/health", headers={"X-Ingress-Path": "/api/hassio_ingress/x"})
    assert "X-Frame-Options" not in r.headers
    assert "frame-ancestors" not in r.headers["Content-Security-Policy"]
    assert r.headers["X-Content-Type-Options"] == "nosniff"
