"""Settings API: GET/PUT /api/settings, test endpoints."""
from __future__ import annotations

import copy
import json
import logging
from dataclasses import asdict
from pathlib import Path
from typing import Any, Dict

from flask import Blueprint, current_app, jsonify, request

from shelly_analyzer.i18n import t as _t
from shelly_analyzer.io.config import (
    CONFIG_LOCK, AppConfig, config_to_dict, load_config, write_config_text,
)
from shelly_analyzer.io.log_redact import redact
from shelly_analyzer.io.secret_mask import mask_secrets, restore_masked
from shelly_analyzer.web import auth
from shelly_analyzer.web.config_write import config_write

logger = logging.getLogger(__name__)

bp = Blueprint("settings", __name__)


def _get_state():
    return current_app.extensions["state"]


def _cfg_to_json(cfg: AppConfig) -> Dict[str, Any]:
    """The config as plain JSON data, in the format of the config file."""
    return json.loads(json.dumps(config_to_dict(cfg), ensure_ascii=False))


@bp.route("/api/zones", methods=["GET"])
def get_zones():
    """Return the curated bidding-zone lists for the spot-price and CO₂
    settings dropdowns.

    Each list is a plain ``[[value, label], ...]`` array. The UI renders
    them as grouped ``<optgroup>`` elements. The ``spot_grouped`` and
    ``co2_grouped`` fields expose pre-built region groups so the client
    doesn't have to know which provider covers which region."""
    from shelly_analyzer.services.zones import (
        SPOT_ZONES_ENERGY_CHARTS,
        SPOT_ZONES_AWATTAR,
        SPOT_ZONES_AEMO,
        SPOT_ZONES_EIA,
        SPOT_ZONE_GROUPS,
        CO2_ZONES_ELECTRICITY_MAPS,
        get_co2_zones_entsoe,
    )
    co2_entsoe = get_co2_zones_entsoe()
    resp = jsonify({
        # Flat lists (kept for backward compat with older clients)
        "spot_energy_charts": SPOT_ZONES_ENERGY_CHARTS,
        "spot_awattar": SPOT_ZONES_AWATTAR,
        "spot_aemo": SPOT_ZONES_AEMO,
        "spot_eia": SPOT_ZONES_EIA,
        "co2": co2_entsoe,
        # Grouped lists (preferred for the UI)
        "spot_grouped": [[name, zones] for name, zones in SPOT_ZONE_GROUPS],
        "co2_grouped": [
            ["ENTSO-E (Europa, API-Token)", co2_entsoe],
            ["Electricity Maps (global, freier API-Key)", CO2_ZONES_ELECTRICITY_MAPS],
        ],
    })
    # Zones are static; cache for an hour.
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


@bp.route("/api/i18n", methods=["GET"])
def get_i18n():
    """Return the effective i18n map + language for the current user session.
    Only keys starting with the given prefix (default "web.") are returned
    to keep the payload small. Used by the Settings page for client-side
    translation of its many hard-coded labels.
    """
    from shelly_analyzer.i18n import get_lang_map
    state = _get_state()
    lang = getattr(state, "lang", "de")
    prefix = request.args.get("prefix", "web.")
    full = get_lang_map(lang)
    # Filter to keys starting with prefix (saves bandwidth)
    filtered = {k: v for k, v in full.items() if k.startswith(prefix) or k.startswith("settings.") or k.startswith("toast.") or k.startswith("setup.") or k.startswith("calibration.") or k.startswith("cal.")}
    resp = jsonify({"lang": lang, "map": filtered})
    resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    return resp


@bp.route("/api/settings", methods=["GET"])
def get_settings():
    """Return full config as JSON."""
    state = _get_state()
    data = _cfg_to_json(state.cfg)
    # Every field whose name says secret goes out as "***" (io/secret_mask.py):
    # nested and in lists too (devices[i].password), and new fields included.
    data = mask_secrets(data)
    # Runtime flag (not persisted): true when running as a Home-Assistant add-on.
    # The Settings UI uses it to hide the in-app updater controls (updates are
    # managed via the add-on there). Prefixed with "_" so it's ignored on save.
    # Since 17.7.0 also `_docker`: in the published container image updates
    # come with a new image, and the controls are hidden the same way.
    from shelly_analyzer.io.config import update_channel
    _channel = update_channel()
    data["_addon"] = _channel == "addon"
    data["_docker"] = _channel == "docker"
    # Since 17.10.3 also `_git`: a clone of the repository is updated through
    # git (tag checkout, local changes saved as a patch) — the page says so.
    data["_git"] = False
    if _channel == "app":
        try:
            from shelly_analyzer.updater_helper import git_checkout_remote
            from shelly_analyzer.web.blueprints.updates import _app_dir
            _repo = str(getattr(getattr(state.cfg, "updates", None), "repo", "") or "")
            data["_git"] = bool(git_checkout_remote(_app_dir(), _repo))
        except Exception:
            data["_git"] = False
    resp = jsonify(data)
    resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    return resp


@bp.route("/api/settings", methods=["PUT"])
@config_write
def put_settings():
    """Update config from JSON. Accepts partial updates (merged with current)."""
    state = _get_state()
    try:
        updates = request.get_json(silent=True) or {}
    except Exception:
        return jsonify({"ok": False, "error": "invalid JSON"}), 400

    if not isinstance(updates, dict):
        return jsonify({"ok": False, "error": "expected JSON object"}), 400

    # The access token: blanks are refused instead of quietly switching the
    # protection off; only an empty text removes it.
    ui_new = updates.get("ui", {})
    if not isinstance(ui_new, dict):
        return jsonify({"ok": False, "error": "'ui' must be a JSON object"}), 400
    token_new = ui_new.get("live_web_token", "")
    if token_new != "" and not auth.usable_token(token_new):
        return jsonify({"ok": False, "error": _t(state.lang, "settings.web.token_blank")}), 400

    try:
        # Get current config as dict
        current = _cfg_to_json(state.cfg)
        stored = copy.deepcopy(current)

        # Deep merge updates into current — but never let a section save
        # wipe out the devices list (sections only send their own fields).
        saved_devices = current.get("devices", [])
        saved_groups = current.get("groups", [])
        saved_schedules = current.get("schedules", [])
        saved_alerts = current.get("alerts", [])

        _deep_merge(current, updates)

        # Restore lists that no section should overwrite
        if "devices" not in updates:
            current["devices"] = saved_devices
        if "groups" not in updates:
            current["groups"] = saved_groups
        if "schedules" not in updates:
            current["schedules"] = saved_schedules
        if "alerts" not in updates:
            current["alerts"] = saved_alerts

        # "***" never overwrites a stored secret - any masked field, nested
        # or inside a list. An empty string still deletes on purpose.
        restore_masked(current, stored)
        if token_new and not current["ui"]["live_web_token"]:
            # The placeholder "***" typed as a token, with none stored.
            return jsonify({"ok": False, "error": _t(state.lang, "settings.web.token_blank")}), 400
        token_changed = str(current["ui"]["live_web_token"]).strip() != str(stored["ui"]["live_web_token"]).strip()

        # Turning the charge-log link on without a key would leave it shut and
        # say nothing about why (an empty token never matches). So the switch
        # brings its own key, and the field shows it right after the save —
        # there is no second place to go and generate one. Never regenerated:
        # a new key here would silently stop a car app that is already paired.
        generated: Dict[str, str] = {}
        try:
            _ev = current.get("ev_charging")
            if isinstance(_ev, dict) and _ev.get("link_enabled") and not str(_ev.get("link_token") or "").strip():
                from shelly_analyzer.services.ev_link import new_link_token
                _ev["link_token"] = new_link_token()
                generated["ev_charging.link_token"] = _ev["link_token"]
                logger.info("EV charge-log link: token generated (link enabled without one)")
        except Exception:
            logger.debug("EV link token bootstrap failed", exc_info=True)

        # Write merged config to file
        cfg_path = getattr(state, "_cfg_path", None) or Path("config.json")
        # (checked first: content that cannot be loaded never replaces the file)
        write_config_text(Path(cfg_path), json.dumps(current, ensure_ascii=False, indent=2),
                          check=load_config)

        # Reload config
        new_cfg = load_config(str(cfg_path))
        state.cfg = new_cfg
        if token_changed:
            # In force from here on. Whoever set it stays signed in, in this
            # browser session; every other session has to log in again.
            auth.sign_in()
            logger.info("Access protection: %s", "token set or changed" if auth.current_token() else "switched off")
        state.reload_config(new_cfg)

        # Language change is handled OUT-OF-BAND from reload_config so
        # that saving unrelated settings never bounces `state.lang` back
        # to the disk value (the app is always forced to English at boot;
        # users can still pick another language explicitly here).
        try:
            ui_update = updates.get("ui") if isinstance(updates, dict) else None
            if isinstance(ui_update, dict) and "language" in ui_update:
                new_lang = str(ui_update.get("language") or "").strip()
                if new_lang:
                    state.set_language(new_lang)
        except Exception:
            pass

        # Debug: log key effective fields so we can verify the round-trip
        try:
            logger.info(
                "Settings updated: ui.language=%s  ui.theme=%s  state.lang=%s",
                getattr(new_cfg.ui, "language", None),
                getattr(new_cfg.ui, "theme", None),
                getattr(state, "lang", None),
            )
        except Exception:
            pass

        # Reload action dispatcher if available (pass new lang so PDF exports + plots
        # translations pick up language switch immediately)
        new_lang = getattr(state, "lang", None)
        dispatcher = state.on_action
        if hasattr(dispatcher, "reload"):
            try:
                dispatcher.reload(new_cfg, lang=new_lang)  # type: ignore[union-attr]
            except TypeError:
                dispatcher.reload(new_cfg)  # type: ignore[union-attr]
        elif hasattr(dispatcher, "__self__") and hasattr(dispatcher.__self__, "reload"):
            try:
                dispatcher.__self__.reload(new_cfg, lang=new_lang)
            except TypeError:
                dispatcher.__self__.reload(new_cfg)

        logger.info("Settings updated and saved")
        resp = {"ok": True}
        if generated:
            # A key the app made up is shown ONCE, here, to the one who just
            # switched the feature on - the GET masks it from then on.
            resp["generated"] = generated
        return jsonify(resp)

    except Exception as e:
        logger.error("Failed to save settings: %s", e)
        return jsonify({"ok": False, "error": str(e)}), 500


@bp.route("/api/settings/test-telegram", methods=["POST"])
def test_telegram():
    """Send a test message via Telegram."""
    state = _get_state()
    try:
        import requests as req
        token = state.cfg.ui.telegram_bot_token
        chat_id = state.cfg.ui.telegram_chat_id
        if not token or not chat_id:
            return jsonify({"ok": False, "error": "Telegram not configured"})
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        resp = req.post(url, json={"chat_id": chat_id, "text": "Shelly Energy Analyzer: Test message"}, timeout=10)
        if resp.status_code == 200:
            return jsonify({"ok": True, "message": "Test message sent"})
        else:
            return jsonify({"ok": False, "error": f"Telegram API: {resp.status_code} {resp.text[:200]}"})
    except Exception as e:
        return jsonify({"ok": False, "error": redact(e)})


@bp.route("/api/settings/test-mqtt", methods=["POST"])
def test_mqtt():
    """Test MQTT connection."""
    state = _get_state()
    mqtt_cfg = getattr(state.cfg, "mqtt", None)
    if not mqtt_cfg or not getattr(mqtt_cfg, "enabled", False):
        return jsonify({"ok": False, "error": "MQTT not enabled"})
    try:
        import paho.mqtt.client as mqtt
        client = mqtt.Client()
        if mqtt_cfg.username:
            client.username_pw_set(mqtt_cfg.username, mqtt_cfg.password)
        client.connect(mqtt_cfg.broker, mqtt_cfg.port, 5)
        client.publish(f"{mqtt_cfg.topic_prefix}/test", "connection_test", qos=0)
        client.disconnect()
        return jsonify({"ok": True, "message": "MQTT connection successful"})
    except Exception as e:
        return jsonify({"ok": False, "error": redact(e)})


@bp.route("/api/settings/test-pv_source", methods=["POST"])
def test_pv_source():
    """Read the external PV source once (with the currently SAVED config) and
    report the decoded PV/battery/grid/SOC so the user can verify a preset."""
    state = _get_state()
    try:
        obj = request.get_json(silent=True) or {}
    except Exception:
        obj = {}
    params = obj.get("params") if isinstance(obj.get("params"), dict) else {}
    if not isinstance(params, dict):
        params = {}
    try:
        res = state.on_action("pv_source_test", params) if getattr(state, "on_action", None) else {"ok": False, "error": "not available"}
    except Exception as e:
        return jsonify({"ok": False, "error": redact(e)})
    if not res.get("ok"):
        return jsonify({"ok": False, "error": res.get("error") or "no data"})

    def _w(v):
        return "—" if v is None else f"{v:+.0f} W"
    parts = []
    if res.get("pv_w") is not None:
        parts.append(f"PV {res['pv_w']:.0f} W")
    if res.get("battery_w") is not None:
        parts.append(f"Batt {res['battery_w']:+.0f} W")
    if res.get("grid_w") is not None:
        parts.append(f"Grid {res['grid_w']:+.0f} W")
    if res.get("soc_pct") is not None:
        parts.append(f"SOC {res['soc_pct']:.0f}%")
    if res.get("pv_energy_total_kwh") is not None:
        parts.append(f"PV total {res['pv_energy_total_kwh']:.1f} kWh")
    msg = " · ".join(parts) if parts else "connected, but no values"
    return jsonify({"ok": True, "message": msg})


@bp.route("/api/settings/test-influxdb", methods=["POST"])
def test_influxdb():
    """Test InfluxDB connection."""
    state = _get_state()
    influx_cfg = getattr(state.cfg, "influxdb", None)
    if not influx_cfg or not getattr(influx_cfg, "enabled", False):
        return jsonify({"ok": False, "error": "InfluxDB not enabled"})
    try:
        import requests as req
        url = influx_cfg.url.rstrip("/")
        if int(influx_cfg.version) >= 2:
            resp = req.get(f"{url}/health", timeout=5)
        else:
            resp = req.get(f"{url}/ping", timeout=5)
        if resp.status_code in (200, 204):
            return jsonify({"ok": True, "message": "InfluxDB reachable"})
        else:
            return jsonify({"ok": False, "error": f"InfluxDB: {resp.status_code}"})
    except Exception as e:
        return jsonify({"ok": False, "error": redact(e)})


@bp.route("/api/settings/tou-urdb-import", methods=["POST"])
def tou_urdb_import():
    """Load a URDB rate (label or rate page URL) and set Settings -> Pricing
    (price per kWh, base fee) and Settings -> TOU (this month's windows; TOU on
    only for a rate with more than one price) from it."""
    from datetime import date
    from shelly_analyzer.services.urdb import apply_config, config_from_rate, fetch_rate, parse_rate_label
    state = _get_state()
    obj = request.get_json(silent=True) or {}
    rate_text = str(obj.get("rate") or "").strip()
    api_key = str(obj.get("api_key") or "").strip()
    if api_key == "***":
        api_key = getattr(state.cfg.tou, "urdb_api_key", "")
    location = str(obj.get("location", getattr(state.cfg.tou, "urdb_location", "")) or "").strip()
    try:
        label = parse_rate_label(rate_text)
    except ValueError as e:
        return jsonify({"ok": False, "code": "bad_rate", "error": redact(e)})
    if not label:
        return jsonify({"ok": False, "code": "no_rate", "error": "No URDB rate given"})
    try:
        rate = fetch_rate(label, api_key)
        with CONFIG_LOCK:
            new_cfg = config_from_rate(state.cfg, rate, date.today().month, urdb_rate=label,
                                       urdb_api_key=api_key, urdb_location=location)
            apply_config(state, new_cfg)
    except Exception as e:
        return jsonify({"ok": False, "error": redact(e)})
    p, t = new_cfg.pricing, new_cfg.tou
    tou_txt = f"TOU on, {len(t.rates)} windows" if t.enabled else "one price all day, TOU off"
    msg = (f"{rate.get('utility', '')} - {rate.get('name', '')}: {p.electricity_price_eur_per_kwh:.5f}/kWh, "
           f"base fee {p.base_fee_eur_per_year:.2f}/year, {tou_txt} ({date.today():%Y-%m})")
    # `message` stays for API users; the settings page builds its own text in
    # the UI language from the fields below.
    return jsonify({"ok": True, "message": msg,
                    "utility": str(rate.get("utility", "") or ""),
                    "name": str(rate.get("name", "") or ""),
                    "price": round(float(p.electricity_price_eur_per_kwh), 6),
                    "base_fee": round(float(p.base_fee_eur_per_year), 2),
                    "tou_enabled": bool(t.enabled), "windows": len(t.rates),
                    "month": f"{date.today():%Y-%m}"})


@bp.route("/api/settings/tou-urdb-search", methods=["POST"])
def tou_urdb_search():
    """List the residential URDB rates in effect now near an address or ZIP
    code; an empty location uses the weather latitude/longitude. Saves nothing."""
    from shelly_analyzer.services.urdb import search_rates
    state = _get_state()
    obj = request.get_json(silent=True) or {}
    api_key = str(obj.get("api_key") or "").strip()
    if api_key == "***":
        api_key = getattr(state.cfg.tou, "urdb_api_key", "")
    weather = getattr(state.cfg, "weather", None)
    location = str(obj.get("location") or "").strip()
    lat = float(getattr(weather, "lat", 0.0) or 0.0)
    lon = float(getattr(weather, "lon", 0.0) or 0.0)
    if not location and not (lat or lon):
        # Nothing to search with: no request leaves the app.
        return jsonify({"ok": False, "code": "no_location",
                        "error": "Enter an address or ZIP code, or set latitude and longitude in Settings → Weather"})
    try:
        rates = search_rates(location, api_key, lat, lon)
    except Exception as e:
        return jsonify({"ok": False, "error": redact(e)})
    return jsonify({"ok": True, "rates": rates})


def _deep_merge(base: dict, updates: dict) -> None:
    """Recursively merge updates into base dict."""
    for k, v in updates.items():
        if k in base and isinstance(base[k], dict) and isinstance(v, dict):
            _deep_merge(base[k], v)
        else:
            base[k] = v


@bp.route("/api/upload-logo", methods=["POST"])
def upload_logo():
    """Upload a logo image for invoices."""
    if "file" not in request.files:
        return jsonify({"ok": False, "error": "no file"}), 400
    f = request.files["file"]
    if not f.filename:
        return jsonify({"ok": False, "error": "empty filename"}), 400
    if f.content_length and f.content_length > 1048576:
        return jsonify({"ok": False, "error": "file too large (max 1 MB)"}), 413

    import os
    ext = os.path.splitext(f.filename)[1].lower()
    if ext not in (".png", ".jpg", ".jpeg", ".svg", ".webp"):
        return jsonify({"ok": False, "error": "unsupported format"}), 400

    data_dir = Path.cwd() / "data" / "logo"
    data_dir.mkdir(parents=True, exist_ok=True)
    safe_name = "invoice_logo" + ext
    dest = data_dir / safe_name
    f.save(str(dest))
    rel_path = str(dest)
    logger.info("Logo uploaded to %s", rel_path)
    return jsonify({"ok": True, "path": rel_path})
