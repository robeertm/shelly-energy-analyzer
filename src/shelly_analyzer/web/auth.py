"""Access protection of the web app (Settings > Web server > Access token).

Every request is checked against the token in the *current* configuration, so
switching the protection on, changing the token or removing it takes effect
with the save, for everybody and without a restart.

A login is a cookie that carries a mark derived from the token and this
installation's own random key, never the token itself. The mark no longer fits
once the token is another one, which signs out every session made with the old
token. The key is stored next to the data, so a restart signs nobody out.
"""
from __future__ import annotations

import hashlib
import hmac
import html
import logging
import re
from pathlib import Path
from typing import Any, Optional
from urllib.parse import quote

from flask import Flask, Response, current_app, has_request_context, jsonify, redirect, request, session
from flask.sessions import SecureCookieSessionInterface

from shelly_analyzer.i18n import t as _t
from shelly_analyzer.io.secret_value import same_secret, session_secret
from shelly_analyzer.web.base_path import inject_base_path, prefixed

logger = logging.getLogger(__name__)

_SESSION_KEY = "auth"

# What answers without a login while the protection is on. Everything else,
# including every route added later and every unknown address, asks for it.
# Named by endpoint, not by path, so no similar-looking address slips through.
PUBLIC_ENDPOINTS = frozenset({
    # The login page itself, and the files it and the browser load before a
    # login exists: scripts, styles, icons, the app manifest, the service
    # worker. All of them are part of the public source code.
    "login",
    "static",
    "static_assets.plotly_js",
    "static_assets.aurora_skin_asset",
    "dashboard.app_manifest",
    "dashboard.app_service_worker",
    "dashboard.app_icon",
    "dashboard.widget_icon",
    # The home-screen widgets (iOS Scriptable, web widget) and Prometheus have
    # no way to log in. These DO give out readings (power, consumption, cost,
    # device names), read-only; README and the hint at the token field say so.
    "dashboard.widget_page",
    "dashboard.widget_manifest",
    "static_assets.widget_js",
    "api_state.api_widget",
    "metrics.prometheus_metrics",
})

# The charge-log link for a car app: opened by its own key, and by it alone.
EV_LINK_ENDPOINT = "api_data.api_v1_ev"

#: Set on the 401 of the access protection; the page script then opens the login.
LOGIN_HEADER = "X-SEA-Login"


def usable_token(value: Any) -> bool:
    """At least one character that can be seen and typed."""
    return isinstance(value, str) and any(c.isprintable() and not c.isspace() for c in value)


def current_token() -> str:
    """The access token in force right now; empty = protection off."""
    cfg = current_app.extensions["state"].cfg
    return str(getattr(cfg.ui, "live_web_token", "") or "").strip()


def _mark(token: str) -> str:
    key = str(current_app.secret_key or "").encode("utf-8")
    return hmac.new(key, b"login:" + token.encode("utf-8", "surrogatepass"), hashlib.sha256).hexdigest()


def sign_in() -> None:
    """Bind this browser session to the token now in force (or to none)."""
    if "sea_auth" not in current_app.extensions:
        return
    token = current_token()
    if token:
        mark = _mark(token)
        if session.get(_SESSION_KEY) != mark:
            session[_SESSION_KEY] = mark
    else:
        session.pop(_SESSION_KEY, None)


def _bearer() -> str:
    # Only blanks and tabs: a plain strip() would also eat the last byte of a
    # token that ends in "à", which reads as a no-break space here.
    scheme, _, value = request.headers.get("Authorization", "").partition(" ")
    return value.strip(" \t") if scheme.lower() == "bearer" else ""


def _authenticated(token: str) -> bool:
    if same_secret(_mark(token), session.get(_SESSION_KEY)):
        return True
    if same_secret(token, (request.args.get("t") or "").strip()):
        sign_in()  # opened from a link: the page's own requests need the session
        return True
    return (same_secret(token, request.headers.get("X-API-Key", "").strip(" \t"))
            or same_secret(token, _bearer()))


def _check_access() -> Optional[Response]:
    if request.endpoint in PUBLIC_ENDPOINTS:
        return None
    token = current_token()
    if not token:
        return None
    if request.endpoint == EV_LINK_ENDPOINT:
        # No session comes from this key: a program that may read the charge
        # log must not end up logged in to the whole installation.
        from shelly_analyzer.services.ev_link import token_ok
        link = (request.headers.get("X-EV-Link-Token") or request.headers.get("X-API-Key")
                or request.args.get("link_token") or "")
        if token_ok(current_app.extensions["state"].cfg, link):
            return None
    if _authenticated(token):
        return None
    if request.path.startswith("/api/"):
        resp = jsonify({"ok": False, "error": "login required"})
        resp.status_code = 401
        resp.headers[LOGIN_HEADER] = "required"
    else:
        resp = redirect(prefixed("/login?next=" + quote(request.path, safe="/")))
    resp.headers["Cache-Control"] = "no-store"
    return resp


def safe_next(value: Any) -> str:
    """Where to go after the login: a path of this app, anything else is home.

    Browsers read ``//host`` and ``/\\host`` as another site and drop control
    characters while doing so."""
    v = str(value or "")
    if not re.match(r"/(?![/\\])", v) or "\\" in v or not v.isprintable() or v.split("?")[0].rstrip("/") == "/login":
        return "/"
    return v


def _login() -> Any:
    token = current_token()
    target = prefixed(safe_next(request.args.get("next")))
    if not token:
        resp = redirect(target)
    elif request.method == "POST":
        if same_secret(token, request.form.get("token", "").strip()):
            sign_in()
            resp = redirect(target)
        else:
            logger.warning("Login with a wrong access token from %s", request.remote_addr)
            resp = Response(_login_html(error=True), status=403)
    elif same_secret(_mark(token), session.get(_SESSION_KEY)):
        resp = redirect(target)
    else:
        resp = Response(_login_html())
    resp.headers["Cache-Control"] = "no-store"
    return resp


def _login_html(error: bool = False) -> str:
    from shelly_analyzer.web import _inject_pwa

    lang = str(getattr(current_app.extensions["state"], "lang", "en") or "en")

    def tx(key: str) -> str:
        return html.escape(_t(lang, key))

    err = f'<p class="err" role="alert">{tx("web.login.wrong")}</p>' if error else ""
    return inject_base_path(_inject_pwa(f"""<!doctype html>
<html lang="{html.escape(lang)}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>{tx("web.login.button")} – Shelly Energy Analyzer</title>
<link rel="icon" data-sea-href="/widget-icon.svg" type="image/svg+xml">
<style>*{{box-sizing:border-box}}
body{{font-family:-apple-system,system-ui,sans-serif;background:#0b0f14;color:#e8eef6;display:flex;justify-content:center;align-items:center;min-height:100vh;margin:0;padding:16px}}
.card{{background:#121821;border:1px solid rgba(255,255,255,.08);border-radius:14px;padding:24px;max-width:400px;width:100%}}
h1{{font-size:22px;line-height:1.25;margin:0 0 16px}}
label{{display:block;font-size:15px;margin:0 0 6px}}
input{{display:block;width:100%;min-height:48px;padding:10px 12px;border-radius:10px;border:1px solid rgba(255,255,255,.35);background:#0b0f14;color:#e8eef6;font-size:16px}}
input:focus-visible,button:focus-visible{{outline:3px solid #9cc4ff;outline-offset:2px}}
button{{display:block;width:100%;min-height:48px;padding:10px 12px;border-radius:12px;border:none;background:#6aa7ff;color:#0b0f14;font-size:16px;font-weight:600;cursor:pointer;margin-top:16px}}
.err{{color:#ff9a9a;margin:0 0 12px}}</style></head>
<body><main class="card"><h1>Shelly Energy Analyzer</h1>
{err}<form method="post"><label for="token">{tx("web.login.token")}</label>
<input id="token" name="token" type="password" autocomplete="current-password" required autofocus>
<button type="submit">{tx("web.login.button")}</button></form></main></body></html>""", banner=False), "/login")


class _SessionCookie(SecureCookieSessionInterface):
    """The login cookie: ``Secure`` whenever the browser came over HTTPS.

    HTTPS is often ended by a proxy in front of the app (Home Assistant,
    ``tailscale serve``), which says so in ``X-Forwarded-Proto``. The name is
    this installation's own, because browsers share cookies between all ports
    of a host, and differs for HTTPS, because a page opened over plain HTTP may
    not replace a ``Secure`` cookie of the same name."""

    def get_cookie_secure(self, app: Flask) -> bool:
        if not has_request_context():
            return False
        proto = request.headers.get("X-Forwarded-Proto", "").split(",")[0].strip().lower()
        return request.is_secure or proto == "https"

    def get_cookie_name(self, app: Flask) -> str:
        return app.config["SESSION_COOKIE_NAME"] + ("_tls" if self.get_cookie_secure(app) else "")


def install(app: Flask, data_dir: Path) -> None:
    """Protect *app*. Call before any other ``before_request`` hook."""
    key = session_secret(Path(data_dir) / "runtime" / "session_secret")
    app.config.update(
        SECRET_KEY=key,
        SESSION_COOKIE_NAME="sea_" + hashlib.sha256(b"cookie:" + key.encode("utf-8")).hexdigest()[:8],
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Lax",
    )
    app.session_interface = _SessionCookie()
    app.extensions["sea_auth"] = True
    app.before_request(_check_access)
    app.add_url_rule("/login", "login", _login, methods=["GET", "POST"])

    raw = getattr(app.extensions["state"].cfg.ui, "live_web_token", "")
    if raw and not usable_token(raw):
        logger.error("The access token in the config file has no visible characters: "
                     "set a real one in the settings, the app is not protected")
    logger.info("Access protection: %s", "on (token set)" if str(raw or "").strip() else "off (no token set)")
