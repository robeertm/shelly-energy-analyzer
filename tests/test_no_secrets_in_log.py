"""No token, key or password in the output, and secret files for the owner only.

The main test starts the real program with a recognisable value in *every*
secret field, lets all outgoing requests fail (that is when HTTP clients print
the full address) and searches everything the program wrote.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import socket
import stat
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))

from shelly_analyzer.io import log_redact, secret_value  # noqa: E402
from shelly_analyzer.io.config import (  # noqa: E402
    AppConfig, config_to_dict, load_config, save_config, write_config_text,
)
from shelly_analyzer.io.secret_mask import is_secret_key  # noqa: E402

posix = pytest.mark.skipif(os.name != "posix", reason="POSIX permissions")


def _mode(p: Path) -> int:
    return stat.S_IMODE(p.stat().st_mode)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(log_redact, "_known", set())
    monkeypatch.setattr(log_redact, "_known_re", None)
    monkeypatch.setattr(secret_value, "_warned", set())


# ── the real program ──────────────────────────────────────────────────
def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _config_full_of_secrets():
    cfg = config_to_dict(AppConfig())
    canaries = {}

    def fill(node, path):
        for k, v in node.items():
            p = f"{path}.{k}" if path else k
            if isinstance(v, dict):
                fill(v, p)
            elif is_secret_key(k) and isinstance(v, str):
                canaries[p] = f"canary{len(canaries):02d}" + "x" * 12
                node[k] = canaries[p]
    fill(cfg, "")
    bot = "ui.telegram_bot_token"
    canaries[bot] = cfg["ui"]["telegram_bot_token"] = "12345678" + ":" + canaries[bot]
    cfg["ui"]["webhook_url"] = "http://192.0.2.1/hooks/" + canaries["ui.webhook_url"]
    cfg["ui"]["webhook_custom_headers"] = json.dumps(
        {"Authorization": "Bearer " + canaries["ui.webhook_custom_headers"]})
    canaries["device"] = "canary-device-xx"
    cfg["devices"] = [{"key": "house", "name": "House", "host": "127.0.0.1:9", "kind": "em",
                       "username": "admin", "password": canaries["device"]}]
    cfg["ui"].update(telegram_enabled=True, telegram_chat_id="1", webhook_enabled=True, language="en")
    cfg["weather"].update(enabled=True, source="openweathermap", city="Berlin", lat=52.5, lon=13.4)
    cfg["co2"].update(enabled=True)
    cfg["spot_price"].update(enabled=True, primary_api="eia", bidding_zone="US-CAL")
    cfg["mqtt"].update(enabled=True, broker="127.0.0.1", port=9, username="u")
    canaries["userinfo"] = "canary-userinfo-xx"
    cfg["influxdb"].update(enabled=True, url=f"http://u:{canaries['userinfo']}@127.0.0.1:9", push_interval_seconds=5)
    cfg["pv_source"].update(enabled=True, ha_base_url="http://127.0.0.1:9", pv_power_entity="sensor.pv")
    return cfg, canaries


def test_the_running_program_prints_no_secret(tmp_path):
    cfg, canaries = _config_full_of_secrets()
    assert len(canaries) > 15
    f = tmp_path / "config.json"
    f.write_text(json.dumps(cfg), encoding="utf-8")
    port, out = _free_port(), tmp_path / "output.txt"
    dead = "http://127.0.0.1:9"  # every request to the outside fails at once
    env = {**os.environ, "PYTHONPATH": str(SRC), "PYTHONUNBUFFERED": "1", "HTTP_PROXY": dead, "HTTPS_PROXY": dead,
           "http_proxy": dead, "https_proxy": dead, "NO_PROXY": "", "no_proxy": ""}
    token = canaries["ui.live_web_token"]
    local = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def call(path, data=None, **headers):
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers)
        try:
            with local.open(req, timeout=30) as r:
                return r.status, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            return e.code, ""

    with out.open("wb") as fh:
        p = subprocess.Popen([sys.executable, "-m", "shelly_analyzer", "--config", str(f), "--no-ssl", "--debug",
                              "--host", "127.0.0.1", "--port", str(port)], cwd=tmp_path, env=env,
                             stdout=fh, stderr=subprocess.STDOUT)
        try:
            for _ in range(120):
                assert p.poll() is None, out.read_text(errors="replace")[-3000:]
                try:
                    if call("/manifest.webmanifest")[0] == 200:
                        break
                except OSError:
                    time.sleep(0.5)
            assert call(f"/api/config?t={token}")[0] == 200
            assert call(f"/no-such-page?t={token}")[0] == 404
            call("/login", data=b"token=wrong")
            answer = call("/api/settings/test-telegram", data=b"{}", **{"X-API-Key": token})[1]
            assert '"ok"' in answer
            until = time.time() + 40
            while time.time() < until and "securityToken=***" not in out.read_text(errors="replace"):
                time.sleep(1)
            time.sleep(6)
        finally:
            p.send_signal(signal.SIGTERM)
            try:
                p.wait(20)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    text = out.read_text(errors="replace")
    text += "".join(x.read_text(errors="replace") for x in tmp_path.rglob("*.log*") if x.is_file())
    # the requests really were attempted and reported - otherwise this proves nothing
    assert "securityToken=***" in text and "?t=***" in text
    leaked = sorted(name for name, value in canaries.items() if value in text or value in answer)
    assert not leaked
    if os.name == "posix":
        assert _mode(f) == 0o600


# ── the rule itself ───────────────────────────────────────────────────
def test_configured_values_disappear_in_every_spelling():
    log_redact.remember({"ui": {"live_web_token": "pä ss/wörd"}, "devices": [{"key": "house", "password": "dev-pass"}]})
    from urllib.parse import quote
    for text in ("pä ss/wörd", quote("pä ss/wörd", safe=""), quote("pä ss/wörd"), "dev-pass"):
        assert log_redact.redact(f"a {text} b") == "a *** b"
    assert log_redact.redact("device house") == "device house"


def test_unknown_values_disappear_where_secrets_are_handed_over():
    r = log_redact.redact
    assert r("url: /bot123:abc-DEF/send") == "url: /bot***/send"
    assert r("GET /x?a=1&appid=abc&b=2") == "GET /x?a=1&appid=***&b=2"
    assert r("mqtt://user:pw@broker:1883") == "mqtt://***@broker:1883"
    assert r("{'Authorization': 'Bearer abc.def'}") == "{'Authorization': '***'}"
    for harmless in ("GET /api/ev_sessions?device_key=house&start=1", "http://192.0.2.1:80/a@b", "Access token changed"):
        assert r(harmless) == harmless


def test_a_short_webhook_path_does_not_blank_the_log():
    log_redact.remember({"ui": {"webhook_url": "http://192.0.2.1/api"}})
    assert log_redact.redact("GET /api/state") == "GET /api/state"


def test_traceback_and_web_log_are_covered():
    from shelly_analyzer.web import _WebLogHandler, _install_web_log_handler
    _install_web_log_handler()
    web = next(h for h in logging.getLogger().handlers if isinstance(h, _WebLogHandler))
    try:
        raise RuntimeError("/x?api_key=abcdef")
    except RuntimeError:
        rec = logging.LogRecord("n", logging.ERROR, "f", 1, "failed", (), sys.exc_info())
    for fmt in (web.formatter, log_redact.RedactingFormatter()):
        s = fmt.format(rec)
        assert "api_key=***" in s and "abcdef" not in s


# ── file permissions ──────────────────────────────────────────────────
@posix
@pytest.mark.parametrize("before, after", [(None, 0o600), (0o755, 0o600), (0o640, 0o600), (0o600, 0o600), (0o400, 0o400)])
def test_config_file_is_for_its_owner_only(tmp_path, before, after):
    f = tmp_path / "config.json"
    if before is not None:
        f.write_text("{}")
        f.chmod(before)
    save_config(AppConfig(devices=[]), f)
    assert _mode(f) == after and load_config(f).devices == []


@posix
def test_the_owner_of_the_config_file_stays(tmp_path, monkeypatch):
    f, calls = tmp_path / "config.json", []
    f.write_text("{}")
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(os, "chown", lambda p, u, g: calls.append((u, g)))
    write_config_text(f, "{}")
    assert calls == [(f.stat().st_uid, f.stat().st_gid)]


@posix
def test_existing_config_is_corrected_at_the_start(tmp_path):
    from shelly_analyzer.web import create_app
    f = tmp_path / "config.json"
    f.write_text(json.dumps({"devices": []}))
    f.chmod(0o755)
    create_app(str(f))
    assert _mode(f) == 0o600


@posix
def test_session_secret_on_a_share_that_ignores_the_mode_at_creation(tmp_path, monkeypatch):
    real = os.open

    def share(path, flags, mode=0o777, **kw):
        fd = real(path, flags, mode, **kw)
        if flags & os.O_CREAT:
            os.fchmod(fd, 0o755)
        return fd
    monkeypatch.setattr(os, "open", share)
    f = tmp_path / "session_secret"
    assert secret_value.session_secret(f) == f.read_text().strip()
    assert _mode(f) == 0o600


@posix
def test_refused_permissions_warn_once_and_never_stop_the_app(tmp_path, monkeypatch, caplog):
    def refuse(*a, **k):
        raise PermissionError("not allowed")
    f = tmp_path / "config.json"
    f.write_text("{}")
    f.chmod(0o644)
    monkeypatch.setattr(os, "chmod", refuse)
    with caplog.at_level(logging.WARNING):
        secret_value.owner_only(f)
        secret_value.owner_only(f)
        save_config(AppConfig(devices=[]), f)
    assert sum("may be readable by other users" in r.getMessage() for r in caplog.records) == 1
