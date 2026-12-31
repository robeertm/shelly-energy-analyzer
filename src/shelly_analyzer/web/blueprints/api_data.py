"""API endpoints for data: costs, heatmap, solar, co2, compare, etc."""
from __future__ import annotations

from datetime import timedelta
from urllib.parse import parse_qs, urlparse
from typing import Any, Dict

from flask import Blueprint, current_app, jsonify, request

bp = Blueprint("api_data", __name__)


def _get_state():
    return current_app.extensions["state"]


def _get_qs_params() -> Dict[str, Any]:
    """Extract query string parameters as a flat dict."""
    return {k: v for k, v in request.args.items()}


# A read action that turns out to be expensive is held briefly instead of being
# recomputed for every caller.  Which ones those are is not a list here — it is
# measured: an action that took longer than _SLOW_S is served from the hold for
# _HOLD_S, everything faster is never cached at all.  Measured on a live
# installation: the Battery tab refreshes every 5 s and /api/battery is a
# seven-day integration, so the same second of work was being redone twelve
# times a minute while the summary panel asked for it as well.
_SLOW_S = 1.0
_HOLD_S = 20.0
_action_hold: Dict[str, Any] = {}


def _action_endpoint(action_name: str):
    """Generic handler: delegate to on_action callback with query params."""
    import time as _time

    state = _get_state()
    params = _get_qs_params()
    # Only ever hold the plain, parameter-free read — anything with a query
    # string is a different question and answers for itself.
    # The chart query of the Plots tab is the one exception: the same selection asked
    # again within seconds (reload, second chart, double tap) is the same question.
    holdable = not params or action_name == "plots_data"
    key = action_name
    if params and action_name == "plots_data":
        key = action_name + "?" + "&".join(f"{k}={params[k]}" for k in sorted(params))
    if holdable:
        hit = _action_hold.get(key)
        if hit and (_time.monotonic() - hit[0]) < _HOLD_S:
            return jsonify(hit[1])
    t0 = _time.monotonic()
    try:
        if state.on_action:
            payload = state.on_action(action_name, params)
        else:
            payload = {"ok": False, "error": "not available"}
    except Exception as e:
        payload = {"ok": False, "error": str(e)}
    took = _time.monotonic() - t0
    # Never hold a failure, and never hold something that was cheap anyway.
    if holdable and took >= _SLOW_S and isinstance(payload, dict) and payload.get("ok", True):
        if len(_action_hold) >= 24:
            _action_hold.pop(next(iter(_action_hold)), None)
        _action_hold[key] = (_time.monotonic(), payload)
    elif holdable and took < _SLOW_S:
        _action_hold.pop(key, None)
    return jsonify(payload)


@bp.route("/api/costs")
def api_costs():
    return _action_endpoint("costs")


@bp.route("/api/heatmap")
def api_heatmap():
    return _action_endpoint("heatmap")


@bp.route("/api/pv_presets")
def api_pv_presets():
    """Manufacturer presets for the external PV source (UI auto-fill)."""
    return _action_endpoint("pv_presets")


@bp.route("/api/pv_source_test", methods=["POST"])
def api_pv_source_test():
    """Read the external PV source once with the posted field values so the user
    can verify a preset (and the battery/grid signs) before enabling it."""
    state = _get_state()
    try:
        body = request.get_json(silent=True) or {}
        params = body.get("params") if isinstance(body.get("params"), dict) else body
        if not isinstance(params, dict):
            params = {}
        payload = state.on_action("pv_source_test", params) if state.on_action else {"ok": False, "error": "not available"}
    except Exception as e:
        payload = {"ok": False, "error": str(e)}
    return jsonify(payload)


@bp.route("/api/solar")
def api_solar():
    return _action_endpoint("solar")


@bp.route("/api/weather_correlation")
def api_weather_correlation():
    return _action_endpoint("weather_correlation")


@bp.route("/api/co2_live")
def api_co2_live():
    return _action_endpoint("co2_live")


@bp.route("/api/co2")
def api_co2():
    return _action_endpoint("co2")


@bp.route("/api/compare")
def api_compare():
    return _action_endpoint("compare")


@bp.route("/api/month_compare")
def api_month_compare():
    return _action_endpoint("month_compare")


@bp.route("/api/year_review")
def api_year_review():
    return _action_endpoint("year_review")


@bp.route("/api/baseload")
def api_baseload():
    return _action_endpoint("baseload")


@bp.route("/api/device_sheet")
def api_device_sheet():
    return _action_endpoint("device_sheet")


@bp.route("/api/year_export")
def api_year_export():
    """Download the year's consumption and cost per month and meter (CSV or XLSX)."""
    from flask import Response
    state = _get_state()
    try:
        res = state.on_action("year_export", _get_qs_params()) if state.on_action else None
    except Exception as e:
        res = {"ok": False, "error": str(e)}
    if not (isinstance(res, dict) and res.get("ok")):
        err = (res or {}).get("error", "not available") if isinstance(res, dict) else "not available"
        return jsonify({"ok": False, "error": err}), 400
    d = res["data"]
    if d.get("xlsx"):
        body, mime = d["bytes"], "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    else:
        body, mime = d["csv"].encode("utf-8"), "text/csv"
    return Response(body, mimetype=mime,
                    headers={"Content-Disposition": f'attachment; filename="{d["filename"]}"',
                             "Cache-Control": "no-store"})


@bp.route("/api/anomalies")
def api_anomalies():
    return _action_endpoint("anomalies")


@bp.route("/api/forecast")
def api_forecast():
    return _action_endpoint("forecast")


@bp.route("/api/standby")
def api_standby():
    return _action_endpoint("standby")


@bp.route("/api/solar_forecast")
def api_solar_forecast():
    return _action_endpoint("solar_forecast")


@bp.route("/api/energy_flow")
def api_energy_flow():
    return _action_endpoint("energy_flow")


@bp.route("/api/sankey")
def api_sankey():
    return _action_endpoint("sankey")


@bp.route("/api/plots_data")
def api_plots_data():
    return _action_endpoint("plots_data")


@bp.route("/api/smart_schedule")
def api_smart_schedule():
    return _action_endpoint("smart_schedule")


@bp.route("/api/auto_schedule/status")
def api_auto_schedule_status():
    """Live decisions of the spot-price auto-scheduler.

    Returns one entry per configured rule with the latest decision
    (on/off/idle/skipped/no_data), the cheapest block found, daily run
    counter, and the last action taken. Mostly used by the Settings UI
    to render the dry-run preview before the user enables live switching.
    """
    state = _get_state()
    bg = getattr(state, "_bg", None)
    auto = getattr(bg, "_auto_scheduler", None) if bg is not None else None
    if auto is None:
        return jsonify({"ok": True, "running": False, "decisions": []})
    try:
        decisions = auto.get_decisions()
        return jsonify({
            "ok": True,
            "running": True,
            "decisions": [
                {
                    "rule_id": d.rule_id, "rule_name": d.rule_name,
                    "enabled": d.enabled, "dry_run": d.dry_run,
                    "decision": d.decision, "reason": d.reason,
                    "block_start_ts": d.block_start_ts, "block_end_ts": d.block_end_ts,
                    "block_avg_ct": d.block_avg_ct,
                    "last_evaluated_ts": d.last_evaluated_ts,
                    "runs_today": d.runs_today, "last_run_day": d.last_run_day,
                    "last_set_on": d.last_set_on, "last_action_ts": d.last_action_ts,
                    "last_error": d.last_error,
                }
                for d in decisions
            ],
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e), "decisions": []})


@bp.route("/api/ev_sessions")
def api_ev_sessions():
    return _action_endpoint("ev_sessions")


@bp.route("/api/ev_export.csv")
def api_ev_export():
    """Download the wallbox charges of the chosen period as a spreadsheet file."""
    from flask import Response
    state = _get_state()
    try:
        res = state.on_action("ev_export", _get_qs_params()) if state.on_action else None
    except Exception as e:
        res = {"ok": False, "error": str(e)}
    if not (isinstance(res, dict) and res.get("ok")):
        err = (res or {}).get("error", "not available") if isinstance(res, dict) else "not available"
        return jsonify({"ok": False, "error": err}), 400
    d = res["data"]
    return Response(
        d["csv"].encode("utf-8"),
        mimetype="text/csv",  # Flask adds the charset
        headers={"Content-Disposition": f'attachment; filename="{d["filename"]}"',
                 "Cache-Control": "no-store"})


@bp.route("/api/ev_charge_curve")
def api_ev_charge_curve():
    return _action_endpoint("ev_charge_curve")


@bp.route("/api/ev_session_delete")
def api_ev_session_delete():
    return _action_endpoint("ev_session_delete")


@bp.route("/api/tariff_compare")
def api_tariff_compare():
    return _action_endpoint("tariff_compare")


@bp.route("/api/battery")
def api_battery():
    return _action_endpoint("battery")


@bp.route("/api/advisor")
def api_advisor():
    return _action_endpoint("advisor")


@bp.route("/api/goals")
def api_goals():
    return _action_endpoint("goals")


@bp.route("/api/nilm_status")
def api_nilm_status():
    state = _get_state()
    try:
        store = state.live_store
        clusters = getattr(store, "_nilm_clusters", [])
        trans_count = getattr(store, "_nilm_transition_count", 0)
        payload = {
            "ok": True,
            "cluster_count": len(clusters),
            "transition_count": trans_count,
            "clusters": clusters[:10],
        }
    except Exception as e:
        payload = {"ok": False, "error": str(e), "cluster_count": 0, "transition_count": 0, "clusters": []}
    return jsonify(payload)


@bp.route("/api/nilm_detail")
def api_nilm_detail():
    """Rich NILM data for the dedicated NILM statistics tab."""
    state = _get_state()
    try:
        store = state.live_store
        clusters = list(getattr(store, "_nilm_clusters", []))
        trans_count = int(getattr(store, "_nilm_transition_count", 0))
        transitions = list(getattr(store, "_nilm_transitions", []))
        device_count = int(getattr(store, "_nilm_device_count", 0))

        # Hourly distribution from transitions
        hourly = [0] * 24
        for tr in transitions:
            try:
                import datetime
                h = datetime.datetime.fromtimestamp(tr["ts"]).hour
                hourly[h] += 1
            except Exception:
                pass

        # Per-device stats
        device_stats: Dict[str, Any] = {}
        for c in clusters:
            dk = c.get("device_key", "")
            if dk not in device_stats:
                device_stats[dk] = {"cluster_count": 0, "total_events": 0, "top_appliances": []}
            device_stats[dk]["cluster_count"] += 1
            device_stats[dk]["total_events"] += c.get("count", 0)
            if c.get("matched_appliance"):
                device_stats[dk]["top_appliances"].append({
                    "appliance": c["matched_appliance"],
                    "icon": c.get("icon", ""),
                    "centroid_w": c.get("centroid_w", 0),
                    "count": c.get("count", 0),
                })

        # Category breakdown from clusters
        from shelly_analyzer.services.appliance_detector import APPLIANCES
        cat_map = {a.id: a.category for a in APPLIANCES}
        categories: Dict[str, int] = {}
        for c in clusters:
            cat = cat_map.get(c.get("matched_appliance", ""), "unknown")
            categories[cat] = categories.get(cat, 0) + c.get("count", 0)

        # Appliance signatures reference
        signatures = [
            {"id": a.id, "icon": a.icon, "category": a.category,
             "power_min": a.power_min, "power_max": a.power_max,
             "pattern_type": a.pattern_type, "typical_duration_min": a.typical_duration_min}
            for a in APPLIANCES
        ]

        # Device name mapping
        device_names: Dict[str, str] = {}
        try:
            for d in state.cfg.devices:
                device_names[d.key] = getattr(d, "name", "") or d.key
        except Exception:
            pass

        # NILM-eligible devices (must match the gating in BackgroundServiceManager
        # ._init_nilm_learners: 3-phase EM only — switch-class plugs don't see
        # an aggregate household signal and 1-phase EMs see too little).
        nilm_devices = []
        try:
            for d in state.cfg.devices:
                if int(getattr(d, "phases", 3) or 3) < 3:
                    continue
                if str(getattr(d, "kind", "em")) == "switch":
                    continue
                nilm_devices.append({"key": d.key, "name": getattr(d, "name", "") or d.key})
        except Exception:
            pass

        payload = {
            "ok": True,
            "cluster_count": len(clusters),
            "transition_count": trans_count,
            "device_count": device_count,
            "clusters": clusters,
            "transitions": transitions[:200],
            "hourly_distribution": hourly,
            "device_stats": device_stats,
            "device_names": device_names,
            "nilm_devices": nilm_devices,
            "categories": categories,
            "signatures": signatures,
        }
    except Exception as e:
        payload = {"ok": False, "error": str(e)}
    return jsonify(payload)


@bp.route("/api/traffic")
def api_traffic():
    try:
        from shelly_analyzer.services.traffic import TrafficMonitor
        payload = TrafficMonitor.get().snapshot()
    except Exception as e:
        payload = {"error": str(e)}
    return jsonify(payload)


@bp.route("/api/v1/ev/", defaults={"subpath": ""})
@bp.route("/api/v1/ev/<path:subpath>")
def api_v1_ev(subpath=""):
    """The read-only charge-log link a car app pulls from.

    Kept out of the generic ``/api/v1`` handler because it needs the dashboard's
    action layer (the very code the EV-Log tab is drawn from, caches included),
    not the bare database — reimplementing detection here would be a second
    answer that could drift away from the tab.
    """
    state = _get_state()
    try:
        from shelly_analyzer.services import ev_link
        from shelly_analyzer import __version__ as _ver
        payload = ev_link.handle(
            subpath, _get_qs_params(), state.cfg, state.on_action, _ver,
            # The key is checked in the service as well as in the auth guard:
            # without a web token the guard lets every request through.
            presented_token=(request.headers.get("X-EV-Link-Token")
                             or request.headers.get("X-API-Key")
                             or request.args.get("link_token") or ""))
    except Exception as e:
        payload = {"ok": False, "error": str(e)}
    resp = jsonify(payload)
    # A poll every few minutes must never be served a stale answer by a proxy.
    resp.headers["Cache-Control"] = "no-store"
    return resp


@bp.route("/api/v1/<path:subpath>")
def api_v1(subpath=""):
    state = _get_state()
    try:
        from shelly_analyzer.services import api_v1 as api_v1_mod
        payload = api_v1_mod.handle_v1_request(
            "/api/v1/" + subpath,
            dict(request.args),
            # The v1 handlers call query_samples/query_hourly, which live on the
            # database, not on Storage — passing the wrapper made every data
            # endpoint answer "'Storage' object has no attribute 'query_samples'".
            # Only /devices, /status and /health worked, because they read config.
            state.storage.db,
            state.cfg,
        )
    except Exception as e:
        payload = {"ok": False, "error": str(e)}
    return jsonify(payload)


# ─────────────────────────────────────────────────────────────────────────────
# The energy report as a download.
#
# Until 17.5 a report could only arrive by e-mail, Telegram or webhook, so
# somebody who just wanted yesterday's figures had to wait for the next digest.
# This serves the SAME document from the SAME builders — a download that
# produced different numbers would be a second source of truth, which is the
# mistake this release removed from the reports in the first place.
# ─────────────────────────────────────────────────────────────────────────────

@bp.route("/api/report/<kind>.pdf", methods=["GET"])
def report_pdf_download(kind: str):
    """Daily or monthly energy report as a PDF attachment.

    ``/api/report/daily.pdf``   — yesterday, or ``?date=YYYY-MM-DD``
    ``/api/report/monthly.pdf`` — the month just gone, or the month containing
    ``?date=``.
    """
    import logging
    import tempfile
    from datetime import date as _date
    from pathlib import Path as _Path

    from flask import Response

    log = logging.getLogger(__name__)
    state = _get_state()
    bg = getattr(state, "_bg", None)
    if bg is None:
        return jsonify({"ok": False, "error": "background service not running"}), 503

    k = (kind or "").strip().lower()
    monatlich = k in ("monthly", "month", "mon", "m")
    if not monatlich and k not in ("daily", "day", "d"):
        return jsonify({"ok": False, "error": "unknown report kind: %s" % kind}), 404

    stichtag = None
    roh = (request.args.get("date") or "").strip()
    if roh:
        try:
            stichtag = _date.fromisoformat(roh)
        except ValueError:
            return jsonify({"ok": False, "error": "date must be YYYY-MM-DD"}), 400
        if stichtag > _date.today():
            return jsonify({"ok": False, "error": "date is in the future"}), 400

    try:
        if monatlich:
            daten = bg._build_monthly_data(stichtag)
            marke = str(daten.get("month_label") or "")
            datei = "energy-report-%s.pdf" % (
                (stichtag or _date.today()).strftime("%Y-%m"))
        else:
            daten = bg._build_daily_data(stichtag)
            marke = str(daten.get("date_label") or "")
            tag = stichtag or (_date.today() - timedelta(days=1))
            datei = "energy-report-%s.pdf" % tag.strftime("%Y-%m-%d")
    except Exception as exc:
        log.exception("report download: building data failed")
        return jsonify({"ok": False, "error": "report data failed: %s" % exc}), 500

    with tempfile.TemporaryDirectory(prefix="sea-report-") as tmp:
        ziel = _Path(tmp) / datei
        try:
            pfad = bg._generate_summary_pdf("monthly" if monatlich else "daily",
                                            daten, out=ziel,
                                            lang=getattr(state, "lang", None))
        except Exception as exc:
            log.exception("report download: building PDF failed")
            return jsonify({"ok": False, "error": "report PDF failed: %s" % exc}), 500
        if not pfad or not _Path(pfad).exists():
            return jsonify({"ok": False, "error": "report could not be built"}), 500
        # Read while the directory still exists: handing Flask a path inside a
        # TemporaryDirectory would race the cleanup.
        inhalt = _Path(pfad).read_bytes()

    if not inhalt:
        return jsonify({"ok": False, "error": "report came out empty"}), 500
    log.info("report download: %s (%s), %d bytes", datei, marke or "?", len(inhalt))
    return Response(
        inhalt,
        mimetype="application/pdf",
        headers={
            "Content-Disposition": 'attachment; filename="%s"' % datei,
            "Content-Length": str(len(inhalt)),
            "Cache-Control": "no-store",
        },
    )
