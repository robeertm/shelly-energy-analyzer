"""The access token protects the app from the moment it is saved.

The protection used to be read once at start: switched on in the settings it
did nothing until a restart, and a changed token kept the old one valid. Every
test here therefore changes the token through the settings of a *running* app.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import stat
import subprocess
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.io.config import load_config, write_config_text  # noqa: E402
from shelly_analyzer.io.secret_value import SESSION_SECRET_ENV, same_secret, session_secret  # noqa: E402
from shelly_analyzer.web import auth, create_app  # noqa: E402

OLD, NEW = "first-" + "token", "second-" + "token"


@pytest.fixture(autouse=True)
def _no_env(monkeypatch):
    monkeypatch.delenv(SESSION_SECRET_ENV, raising=False)


def _app(tmp_path, token="", **ui):
    cfg = tmp_path / "config.json"
    if not cfg.exists():
        cfg.write_text(json.dumps({
            "devices": [{"key": "house", "name": "House", "host": "192.0.2.10", "kind": "em"}],
            "ui": {"language": "en", "live_web_token": token, **ui},
        }), encoding="utf-8")
    return create_app(str(cfg))


def _set(client, token, **kw):
    return client.put("/api/settings", json={"ui": {"live_web_token": token}}, **kw)


def _open(client, **kw):
    return client.get("/api/config", **kw).status_code == 200


def _login(client, token, **kw):
    return client.post("/login", data={"token": token}, **kw)


# ── in force at once, for everybody ───────────────────────────────────
def test_switching_on_protects_without_a_restart(tmp_path):
    app = _app(tmp_path)
    owner, other = app.test_client(), app.test_client()
    assert _open(owner) and _open(other)
    assert _set(owner, NEW).get_json()["ok"]
    assert _open(owner), "whoever set the token stays signed in"
    r = other.get("/api/config")
    assert r.status_code == 401 and r.headers[auth.LOGIN_HEADER]
    page = other.get("/settings")
    assert page.status_code == 302 and page.headers["Location"].endswith("/login?next=/settings")
    assert other.put("/api/settings", json={"ui": {"live_web_token": ""}}).status_code == 401
    assert _login(other, NEW).status_code == 302 and _open(other)


def test_changing_ends_old_sessions_and_old_keys(tmp_path):
    app = _app(tmp_path, OLD)
    owner, other = app.test_client(), app.test_client()
    _login(owner, OLD)
    _login(other, OLD)
    assert _open(owner) and _open(other)
    assert _set(owner, NEW).get_json()["ok"]
    assert _open(owner) and not _open(other)
    api = app.test_client()
    for old, new in (({"headers": {"X-API-Key": OLD}}, {"headers": {"X-API-Key": NEW}}),
                     ({"headers": {"Authorization": "Bearer " + OLD}}, {"headers": {"Authorization": "Bearer " + NEW}}),
                     ({"query_string": {"t": OLD}}, {"query_string": {"t": NEW}})):
        assert not _open(api, **old)
        assert _open(api, **new)
    assert _login(other, OLD).status_code == 403


def test_removing_opens_the_app(tmp_path):
    app = _app(tmp_path, OLD)
    owner, other = app.test_client(), app.test_client()
    _login(owner, OLD)
    assert not _open(other)
    assert _set(owner, "").get_json()["ok"]
    assert _open(other)
    assert other.get("/login?next=/plots").headers["Location"].endswith("/plots")


def test_other_settings_do_not_touch_the_login(tmp_path):
    app = _app(tmp_path, OLD)
    a, b = app.test_client(), app.test_client()
    _login(a, OLD)
    _login(b, OLD)
    # the page sends the masked value back with every save of the section
    r = a.put("/api/settings", json={"ui": {"live_web_token": "***", "live_window_minutes": 15}})
    assert r.get_json()["ok"] and "Set-Cookie" not in r.headers
    assert _open(a) and _open(b)


def test_a_key_in_the_header_makes_no_session(tmp_path):
    c = _app(tmp_path, OLD).test_client()
    assert _open(c, headers={"X-API-Key": OLD}) and not _open(c)


def test_restart_keeps_the_login(tmp_path):
    first = _app(tmp_path, OLD).test_client()
    cookie = _login(first, OLD).headers["Set-Cookie"].split(";")[0]
    again = _app(tmp_path).test_client()
    assert not _open(again)
    again = _app(tmp_path).test_client(use_cookies=False)
    assert _open(again, headers={"Cookie": cookie})


# ── the token itself ──────────────────────────────────────────────────
@pytest.mark.parametrize("bad", ["   ", "\t\n", "\u00a0", "\u200b", None, 5, ["x"], "***"])
def test_unusable_tokens_are_refused(tmp_path, bad):
    app = _app(tmp_path)
    before = (tmp_path / "config.json").read_bytes()
    r = _set(app.test_client(), bad)
    assert r.status_code == 400 and r.get_json()["ok"] is False
    assert (tmp_path / "config.json").read_bytes() == before


def test_ui_must_be_an_object(tmp_path):
    app = _app(tmp_path, OLD)
    c = app.test_client()
    _login(c, OLD)
    assert c.put("/api/settings", json={"ui": None}).status_code == 400
    assert not _open(app.test_client())


def test_umlauts(tmp_path):
    word = "Schl\u00fcssel-\u017c\u00f3\u0142\u0107-\u043a\u043b\u044e\u0447"
    app = _app(tmp_path)
    owner = app.test_client()
    assert _set(owner, word).get_json()["ok"] and _open(owner)
    c = app.test_client()
    raw = word.encode("utf-8").decode("latin-1")  # how a header's UTF-8 bytes arrive
    assert not _open(c, headers={"X-API-Key": "Schl\u00fcssel"})
    assert not _open(c, headers={"X-API-Key": "\u00fc\u00ff"})
    assert _open(c, headers={"X-API-Key": raw})
    assert _login(c, "falsch-\u00fc").status_code == 403
    assert _login(c, word).status_code == 302 and _open(c)


def test_header_token_ending_in_a_byte_that_looks_like_a_blank(tmp_path):
    app = _app(tmp_path)
    word = "voil\u00e0"
    assert _set(app.test_client(), word).get_json()["ok"]
    raw = word.encode("utf-8").decode("latin-1")
    assert _open(app.test_client(), headers={"X-API-Key": raw})
    assert _open(app.test_client(), headers={"Authorization": "Bearer " + raw})


def test_same_secret():
    assert same_secret("a\u00fc", "a\u00fc") and same_secret("u\u0308", "\u00fc")
    for want, got in (("", ""), ("", "x"), ("x", ""), ("x", None), (None, None), ("x", "X"), ("x", "xy")):
        assert not same_secret(want, got)


def test_empty_never_opens_a_protected_app(tmp_path):
    c = _app(tmp_path, OLD).test_client()
    for kw in ({"headers": {"X-API-Key": ""}}, {"headers": {"Authorization": "Bearer "}}, {"query_string": {"t": ""}}):
        assert not _open(c, **kw)
    assert _login(c, "").status_code == 403


# ── the cookie and its key ────────────────────────────────────────────
def test_cookie_flags_and_content(tmp_path):
    app = _app(tmp_path, OLD)
    plain = _login(app.test_client(), OLD).headers["Set-Cookie"]
    assert "HttpOnly" in plain and "SameSite=Lax" in plain and "Secure" not in plain
    for kw in ({"base_url": "https://localhost"}, {"headers": {"X-Forwarded-Proto": "https"}}):
        c = app.test_client()
        secure = _login(c, OLD, **kw).headers["Set-Cookie"]
        assert "Secure" in secure and secure.split("=")[0] != plain.split("=")[0]
    from flask.sessions import SecureCookieSessionInterface
    value = plain.split(";")[0].split("=", 1)[1]
    data = SecureCookieSessionInterface().get_signing_serializer(app).loads(value)
    assert OLD not in json.dumps(data) and set(data) == {"auth"}


def test_every_installation_has_its_own_key(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    a, b = _app(tmp_path / "a", OLD), _app(tmp_path / "b", OLD)
    assert a.secret_key != b.secret_key and len(a.secret_key) >= 32
    f = tmp_path / "a" / "data" / "runtime" / "session_secret"
    assert f.read_text().strip() == a.secret_key
    if os.name == "posix":
        assert stat.S_IMODE(f.stat().st_mode) == 0o600
    cookie = _login(a.test_client(), OLD).headers["Set-Cookie"].split(";")[0]
    assert not _open(b.test_client(use_cookies=False), headers={"Cookie": cookie})


def test_session_secret_file(tmp_path, monkeypatch):
    f = tmp_path / "x" / "session_secret"
    one = session_secret(f)
    assert session_secret(f) == one
    f.write_text("short")
    assert session_secret(f) != "short"
    monkeypatch.setenv(SESSION_SECRET_ENV, "short")
    assert session_secret(f) != "short"
    monkeypatch.setenv(SESSION_SECRET_ENV, "e" * 20)
    assert session_secret(f) == "e" * 20


# ── every way into the app ────────────────────────────────────────────
def _paths(app):
    for rule in app.url_map.iter_rules():
        path = re.sub(r"<[^>]+>", "1", rule.rule)
        for method in sorted(rule.methods - {"OPTIONS"}):
            yield rule.endpoint, method, path


def test_every_route_asks_for_the_login(tmp_path):
    app = _app(tmp_path, OLD)
    c = app.test_client()
    seen = set()
    for endpoint, method, path in _paths(app):
        seen.add(endpoint)
        if endpoint in auth.PUBLIC_ENDPOINTS:
            continue
        r = c.open(path, method=method)
        if path.startswith("/api/"):
            assert r.status_code == 401, (method, path)
        else:
            assert r.status_code == 302 and "/login?next=" in r.headers["Location"], (method, path)
    assert len(seen) > 80
    assert auth.PUBLIC_ENDPOINTS <= seen, "a public name that is no route any more"


def test_the_public_list_is_a_decision():
    """A new entry here must be a deliberate one: see the reasons in web/auth.py."""
    assert sorted(auth.PUBLIC_ENDPOINTS) == [
        "api_state.api_widget", "dashboard.app_icon", "dashboard.app_manifest",
        "dashboard.app_service_worker", "dashboard.widget_icon", "dashboard.widget_manifest",
        "dashboard.widget_page", "login", "metrics.prometheus_metrics", "static",
        "static_assets.aurora_skin_asset", "static_assets.plotly_js", "static_assets.widget_js",
    ]


def test_unknown_and_lookalike_addresses_stay_shut(tmp_path):
    c = _app(tmp_path, OLD).test_client()
    for path in ("/api/nope", "/api/v1/nope", "/api/widgetx", "/api/widget/", "/api/v1/evxyz"):
        assert c.get(path).status_code == 401, path
    for path in ("/nope", "/files/x.pdf", "/metricsx", "/loginx", "/staticx/a", "/w/x"):
        assert c.get(path).status_code == 302, path


def test_charge_log_key_opens_only_the_charge_log(tmp_path):
    app = _app(tmp_path, OLD)
    c = app.test_client()
    _login(c, OLD)
    link = "link-\u00fc-" + "x" * 8
    c.put("/api/settings", json={"ev_charging": {"link_enabled": True, "link_token": link}})
    h = {"X-EV-Link-Token": link.encode("utf-8").decode("latin-1")}
    car = app.test_client()
    r = car.get("/api/v1/ev/info", headers=h)
    assert r.status_code == 200 and r.get_json()["ok"] and "Set-Cookie" not in r.headers
    for path in ("/api/v1/evxyz", "/api/v1/devices", "/api/config"):
        assert car.get(path, headers=h).status_code == 401, path
    assert car.get("/api/v1/ev/info", headers={"X-API-Key": "\u00fc\u00ff"}).status_code == 401


@pytest.mark.parametrize("value,target", [
    ("/plots", "/plots"), ("/control/a?x=1", "/control/a?x=1"), ("", "/"), (None, "/"),
    ("//evil.example", "/"), ("/\\evil.example", "/"), ("\\\\evil.example", "/"), ("/a\\b", "/"),
    ("https://evil.example", "/"), ("/\t/evil.example", "/"), ("/\n/evil.example", "/"),
    ("/\x00x", "/"), ("evil", "/"), (" /plots", "/"), ("/login", "/"), ("/login?next=/login", "/"),
])
def test_next_stays_in_the_app(value, target):
    assert auth.safe_next(value) == target


def test_home_assistant_ingress(tmp_path):
    app = _app(tmp_path)
    pre = "/api/hassio_ingress/abc"
    h = {"X-Ingress-Path": pre, "X-Forwarded-Proto": "https"}
    owner, other = app.test_client(), app.test_client()
    assert _set(owner, NEW, headers=h).get_json()["ok"]
    r = other.get("/plots", headers=h)
    assert r.headers["Location"].endswith(pre + "/login?next=/plots")
    assert other.get("/api/config", headers=h).status_code == 401
    r = other.post("/login?next=/plots", data={"token": NEW}, headers=h)
    assert r.headers["Location"].endswith(pre + "/plots")
    cookie = r.headers["Set-Cookie"].split(";")[0]
    c = app.test_client(use_cookies=False)
    assert c.get("/api/config", headers={**h, "Cookie": cookie}).status_code == 200


def test_login_page_speaks_the_app_language(tmp_path):
    from shelly_analyzer import i18n
    app = _app(tmp_path, OLD)
    for lang in i18n.LANGS:
        app.extensions["state"].lang = lang
        page = app.test_client().get("/login").get_data(as_text=True)
        assert f'<html lang="{lang}">' in page
        assert i18n.t(lang, "web.login.button") in page


NODE = shutil.which("node")


@pytest.mark.skipif(not NODE, reason="node not available")
@pytest.mark.parametrize("signed_in_after,expected", [
    # the answer to the page's own save brings the login: the poll waits for it
    (True, {"poll": 200, "save": 200, "to": None}),
    # somebody else changed the token: the page goes to the login
    (False, {"poll": 401, "save": 200, "to": "/x/login?next=%2Fsettings"}),
])
def test_an_open_page_waits_for_its_own_save(signed_in_after, expected):
    from shelly_analyzer.web.base_path import base_path_script
    js = """
    let ok=false,to=null;const T=setTimeout;global.window=global;
    global.setTimeout=(f,ms)=>T(f,ms/50);
    global.location={pathname:'/x/settings',set href(v){to=v;}};
    global.document={readyState:'complete',querySelectorAll:()=>[],addEventListener(){}};
    const res=s=>({status:s,headers:{get:h=>s===401&&h==='X-SEA-Login'?'required':null}});
    global.fetch=(u,o)=>new Promise(k=>o&&o.method==='PUT'?T(()=>{ok=%s;k(res(200));},150):T(()=>k(res(ok?200:401)),1));
    """ % json.dumps(signed_in_after) + re.sub(r"^<script>|</script>$", "", base_path_script("/settings")) + """;
    Promise.all([fetch('/x/api/settings',{method:'PUT'}),fetch('/x/api/devices')]).then(r=>
      console.log(JSON.stringify({save:r[0].status,poll:r[1].status,to:to})));
    """
    out = subprocess.run([NODE, "-e", js], capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout) == expected


# ── saving loses nothing ──────────────────────────────────────────────
def test_parallel_saves_keep_every_change(tmp_path):
    app = _app(tmp_path)
    changes = [("/api/settings", "put", {"mqtt": {"topic_prefix": "p1"}}),
               ("/api/settings", "put", {"pricing": {"base_fee_eur_per_year": 77.0}}),
               ("/api/settings", "put", {"ui": {"live_web_token": NEW}})]
    changes += [("/api/alerts", "post", {"rule_id": f"r{i}"}) for i in range(6)]
    changes += [("/api/schedules", "post", {"schedule_id": f"s{i}", "device_key": "house"}) for i in range(6)]
    gate, bad = threading.Barrier(len(changes)), []

    def run(path, method, body):
        c = app.test_client()
        gate.wait()
        r = getattr(c, method)(path, json=body, headers={"X-API-Key": NEW})
        if not (r.get_json() or {}).get("ok"):
            bad.append((path, r.status_code))

    threads = [threading.Thread(target=run, args=c) for c in changes]
    [t.start() for t in threads]
    [t.join(60) for t in threads]
    assert not bad
    for cfg in (load_config(str(tmp_path / "config.json")), app.extensions["state"].cfg):
        assert cfg.mqtt.topic_prefix == "p1" and cfg.pricing.base_fee_eur_per_year == 77.0
        assert cfg.ui.live_web_token == NEW
        assert {r.rule_id for r in cfg.alerts} == {f"r{i}" for i in range(6)}
        assert {s.schedule_id for s in cfg.schedules} == {f"s{i}" for i in range(6)}
    assert not list(tmp_path.glob(".config.json*"))


def test_config_file_is_replaced_whole_or_not_at_all(tmp_path, monkeypatch):
    f = tmp_path / "config.json"
    f.write_text("old")
    os.chmod(f, 0o640)

    def refuse(_):
        raise ValueError("no")
    with pytest.raises(ValueError):
        write_config_text(f, "new", check=refuse)
    assert f.read_text() == "old" and [p.name for p in tmp_path.iterdir()] == ["config.json"]
    write_config_text(f, "new")
    assert f.read_text() == "new"
    if os.name == "posix":
        assert stat.S_IMODE(f.stat().st_mode) == 0o600
    # a single file mounted into a container cannot be replaced
    monkeypatch.setattr(os, "replace", lambda *a: (_ for _ in ()).throw(OSError("busy")))
    write_config_text(f, "in place")
    assert f.read_text() == "in place" and [p.name for p in tmp_path.iterdir()] == ["config.json"]


def test_a_config_that_cannot_be_loaded_is_not_written(tmp_path):
    app = _app(tmp_path)
    before = (tmp_path / "config.json").read_bytes()
    r = app.test_client().put("/api/settings", json={"devices": "nonsense"})
    assert r.status_code == 500 and (tmp_path / "config.json").read_bytes() == before


def test_no_fixed_key_in_the_source():
    root = Path(__file__).resolve().parents[1] / "src" / "shelly_analyzer"
    for p in root.rglob("*.py"):
        assert not re.search(r"SECRET_KEY\W+=\s*[\"']", p.read_text(encoding="utf-8")), p
