"""Dashboard page routes: /, /plots, /control."""
from __future__ import annotations

from pathlib import Path

from flask import Blueprint, Response, current_app, request

from shelly_analyzer.web.base_path import inject_base_path, prefixed
from shelly_analyzer.web.config_write import config_write

bp = Blueprint("dashboard", __name__)


def _get_state():
    return current_app.extensions["state"]


def _gzip_response(raw: bytes, gz: bytes, content_type: str = "text/html; charset=utf-8") -> Response:
    """Return gzipped or raw response based on Accept-Encoding."""
    ae = request.headers.get("Accept-Encoding", "")
    if "gzip" in ae and gz:
        resp = Response(gz, content_type=content_type)
        resp.headers["Content-Encoding"] = "gzip"
    else:
        resp = Response(raw, content_type=content_type)
    resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    resp.headers["Pragma"] = "no-cache"
    resp.headers["Expires"] = "0"
    return resp


@bp.route("/")
@bp.route("/index.html")
def index():
    state = _get_state()
    # First-run: no devices configured AND wizard not explicitly dismissed
    try:
        devs = list(getattr(state.cfg, "devices", []) or [])
        if not devs and request.args.get("skip_wizard") != "1":
            # Safety: if config on disk has devices but state lost them (e.g. after
            # a settings save that didn't preserve the devices list), reload first.
            try:
                from shelly_analyzer.io.config import CONFIG_LOCK, load_config
                cfg_path = getattr(state, "_cfg_path", None)
                if cfg_path:
                    with CONFIG_LOCK:
                        fresh = load_config(str(cfg_path))
                        if fresh.devices:
                            state.cfg = fresh
                            state.reload_config(fresh)
                            devs = list(fresh.devices)
            except Exception:
                pass
            if not devs:
                from flask import redirect
                return redirect(prefixed("/setup"))
    except Exception:
        pass
    return _gzip_response(state._dashboard_html, state._dashboard_html_gz)


@bp.route("/setup")
def setup_page():
    from pathlib import Path
    from shelly_analyzer.web import _inject_version_badge, _inject_skin, _inject_numfmt, _inject_pwa, active_skin
    tpl = Path(__file__).parent.parent / "templates" / "setup.html"
    if tpl.exists():
        html = inject_base_path(_inject_pwa(_inject_version_badge(
            _inject_numfmt(_inject_skin(tpl.read_text(encoding="utf-8"), active_skin(_get_state())))),
            _get_state().lang, banner=False), '/setup')
        resp = Response(html.encode("utf-8"), content_type="text/html; charset=utf-8")
        resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        return resp
    return Response(b"<h1>Setup wizard not available</h1>", content_type="text/html")


@bp.route("/plots")
@bp.route("/plots/<path:subpath>")
def plots(subpath=None):
    state = _get_state()
    return _gzip_response(state._plots_html, state._plots_html_gz)


@bp.route("/control")
@bp.route("/control/<path:subpath>")
def control(subpath=None):
    state = _get_state()
    return _gzip_response(state._control_html, state._control_html_gz)


@bp.route("/settings")
def settings_page():
    from pathlib import Path
    from shelly_analyzer.web import _inject_version_badge, _inject_skin, _inject_numfmt, _inject_pwa, active_skin
    tpl = Path(__file__).parent.parent / "templates" / "settings.html"
    if tpl.exists():
        html = inject_base_path(_inject_pwa(_inject_version_badge(
            _inject_numfmt(_inject_skin(tpl.read_text(encoding="utf-8"), active_skin(_get_state())))),
            _get_state().lang, banner=True), '/settings')
        resp = Response(html.encode("utf-8"), content_type="text/html; charset=utf-8")
        resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        return resp
    return Response(b"<h1>Settings page not yet available</h1>", content_type="text/html")


@bp.route("/api/setup/enable-demo", methods=["POST"])
@config_write
def setup_enable_demo():
    """Activate demo mode: add demo devices, enable demo flag, save config, reload."""
    from dataclasses import replace
    from shelly_analyzer.io.config import save_config, DemoConfig
    from shelly_analyzer.services.demo import default_demo_devices
    state = _get_state()
    try:
        scenario = (request.get_json(silent=True) or {}).get("scenario", "household")
        new_demo = DemoConfig(enabled=True, seed=1234, scenario=str(scenario or "household"))
        existing_keys = {d.key for d in (state.cfg.devices or [])}
        new_devices = list(state.cfg.devices or [])
        for d in default_demo_devices():
            if d.key not in existing_keys:
                new_devices.append(d)
        # Point the solar and EV settings at the demo house, unless the user has
        # already configured their own — demo mode must never overwrite a real
        # installation's meter assignment.
        from shelly_analyzer.services.demo import (
            BATTERY_KWH, DEMO_BATTERY_KEY, DEMO_GRID_KEY, DEMO_PV_KEY,
            DEMO_WALLBOX_KEY, PV_KWP)
        new_solar = state.cfg.solar
        if not str(getattr(new_solar, "grid_meter_device_key", "") or ""):
            new_solar = replace(
                new_solar, enabled=True, grid_meter_device_key=DEMO_GRID_KEY,
                pv_production_device_key=DEMO_PV_KEY,
                battery_device_key=DEMO_BATTERY_KEY,
                kw_peak=(new_solar.kw_peak or PV_KWP),
                battery_kwh=(new_solar.battery_kwh or BATTERY_KWH))
        new_ev = state.cfg.ev_charging
        if not str(getattr(new_ev, "wallbox_device_key", "") or ""):
            new_ev = replace(new_ev, enabled=True,
                             wallbox_device_key=DEMO_WALLBOX_KEY,
                             detection_threshold_w=1400.0)
        new_cfg = replace(state.cfg, demo=new_demo, devices=new_devices,
                          solar=new_solar, ev_charging=new_ev)
        cfg_path = getattr(state, "_cfg_path", None)
        if cfg_path:
            save_config(new_cfg, cfg_path)
        state.cfg = new_cfg
        if hasattr(state, "reload_config"):
            state.reload_config(new_cfg)
        return Response(
            '{"ok": true, "devices_added": ' + str(len(new_devices) - len(existing_keys)) + '}',
            content_type="application/json",
        )
    except Exception as e:
        return Response(
            '{"ok": false, "error": "' + str(e).replace('"', "'") + '"}',
            content_type="application/json",
            status=500,
        )


@bp.route("/w")
def widget_page():
    """Standalone mini widget page for Android/PWA home screen."""
    profile = request.args.get("profile", "")
    from pathlib import Path
    tpl = Path(__file__).parent.parent / "templates" / "widget_page.html"
    if tpl.exists():
        from shelly_analyzer.web import _inject_numfmt
        raw = tpl.read_text(encoding="utf-8")
        try:
            raw = raw.replace('<html lang="en">', '<html lang="%s">' % _get_state().lang, 1)
        except Exception:
            pass
        from shelly_analyzer.web import _inject_pwa
        html = inject_base_path(_inject_pwa(_inject_numfmt(raw), widget=True), "/w")
        resp = Response(html.encode("utf-8"), content_type="text/html; charset=utf-8")
        resp.headers["Cache-Control"] = "no-store"
        return resp
    return Response(b"<h1>Widget page not available</h1>", content_type="text/html")


@bp.route("/widget-manifest.json")
def widget_manifest():
    """PWA manifest for home screen installation."""
    import json
    profile = request.args.get("profile", "")
    name = "Energy Widget"
    if profile:
        name += f" ({profile})"
    start_url = prefixed(f"/w?profile={profile}" if profile else "/w")
    manifest = {
        "name": name,
        "short_name": "Energy",
        "description": "Shelly Energy Analyzer Widget",
        "start_url": start_url,
        "display": "standalone",
        "background_color": "#1a1a1a",
        "theme_color": "#ff9800",
        "icons": [
            {"src": prefixed("/widget-icon.svg"), "sizes": "any", "type": "image/svg+xml"},
            {"src": prefixed("/app-icons/icon-192.png"), "sizes": "192x192", "type": "image/png", "purpose": "any"},
            {"src": prefixed("/app-icons/icon-512.png"), "sizes": "512x512", "type": "image/png", "purpose": "any"},
            {"src": prefixed("/app-icons/icon-maskable-512.png"), "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
        ],
    }
    resp = Response(
        json.dumps(manifest),
        content_type="application/manifest+json",
        headers={"Cache-Control": "no-store"},
    )
    return resp


@bp.route("/widget-icon.svg")
def widget_icon():
    svg = '''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 192 192">
<rect width="192" height="192" rx="40" fill="#1a1a1a"/>
<text x="96" y="120" text-anchor="middle" font-size="100" fill="#ff9800">⚡</text>
</svg>'''
    return Response(svg, content_type="image/svg+xml")


# ── Installable app (PWA) ─────────────────────────────────────────────────
# Manifest, a pass-through service worker and the icon files.  All public: the
# browser fetches them without the login cookie.  They hold nothing private.

_ICON_DIR = Path(__file__).resolve().parent.parent / "static" / "icons"
_ICON_TYPES = {".png": "image/png", ".svg": "image/svg+xml", ".ico": "image/x-icon"}
_ICON_NAMES = {
    "app-icon.svg", "icon-192.png", "icon-512.png", "icon-maskable-512.png",
    "apple-touch-icon.png", "favicon-16.png", "favicon-32.png", "favicon.ico",
}


@bp.route("/manifest.webmanifest")
def app_manifest():
    """Web app manifest of the main app (the widget keeps its own manifest)."""
    import json
    root = prefixed("/")
    icons = [
        {"src": prefixed("/app-icons/icon-192.png"), "sizes": "192x192", "type": "image/png", "purpose": "any"},
        {"src": prefixed("/app-icons/icon-512.png"), "sizes": "512x512", "type": "image/png", "purpose": "any"},
        {"src": prefixed("/app-icons/icon-maskable-512.png"), "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
    ]
    manifest = {
        "id": root,
        "name": "Shelly Energy Analyzer",
        "short_name": "Energy",
        "description": "Live power, costs, solar and CO2 of your home",
        "start_url": root,
        "scope": root,
        "display": "standalone",
        "background_color": "#0b1f3a",
        "theme_color": "#0b1f3a",
        "icons": icons,
    }
    return Response(json.dumps(manifest), content_type="application/manifest+json",
                    headers={"Cache-Control": "no-cache"})


_SW_JS = """/* Shelly Energy Analyzer - minimal service worker.
   Makes the page installable. It never caches: live data always comes from the
   network; only a failed page load shows a short offline note. */
self.addEventListener('install', function () { self.skipWaiting(); });
self.addEventListener('activate', function (e) { e.waitUntil(self.clients.claim()); });
self.addEventListener('fetch', function (e) {
  if (e.request.mode !== 'navigate') { return; }
  e.respondWith(fetch(e.request).catch(function () {
    return new Response('<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
      + '<body style="font-family:system-ui,sans-serif;background:#0b1f3a;color:#fff;display:flex;min-height:100vh;align-items:center;justify-content:center;text-align:center">'
      + '<div><p style="font-size:42px;margin:0">&#9889;</p><p>Offline</p>'
      + '<button style="font-size:16px;padding:12px 20px;border-radius:10px;border:0" onclick="location.reload()">Reload</button></div>',
      { status: 503, headers: { 'Content-Type': 'text/html; charset=utf-8' } });
  }));
});
"""


@bp.route("/sw.js")
def app_service_worker():
    return Response(_SW_JS, content_type="application/javascript; charset=utf-8",
                    headers={"Cache-Control": "no-cache", "Service-Worker-Allowed": prefixed("/")})


@bp.route("/app-icons/<name>")
@bp.route("/favicon.ico", defaults={"name": "favicon.ico"})
@bp.route("/apple-touch-icon.png", defaults={"name": "apple-touch-icon.png"})
def app_icon(name):
    if name not in _ICON_NAMES:
        return Response(b"", status=404)
    body = (_ICON_DIR / name).read_bytes()
    return Response(body, content_type=_ICON_TYPES[Path(name).suffix],
                    headers={"Cache-Control": "public, max-age=86400"})
