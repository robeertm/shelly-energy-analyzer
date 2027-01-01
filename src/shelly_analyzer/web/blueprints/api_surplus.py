"""Solar surplus card: profile, estimate and the consumers marked as movable."""
from __future__ import annotations

import logging
from datetime import date, datetime
from zoneinfo import ZoneInfo

from flask import Blueprint, Response, current_app, jsonify, request

from shelly_analyzer.services import surplus_profile as sp

bp = Blueprint("api_surplus", __name__)
logger = logging.getLogger(__name__)


def _answer() -> dict:
    from shelly_analyzer.services.energy_balance import household_unit_price

    state = current_app.extensions["state"]
    cfg = state.cfg
    solar = getattr(cfg, "solar", None)
    feed_in = float(solar.effective_feed_in_for_date(date.today())) if solar else 0.0
    return sp.cached_surplus(state.storage.db, cfg, sp.load_marks(state.storage.base_dir),
                             datetime.now(ZoneInfo("Europe/Berlin")),
                             price=household_unit_price(cfg), feed_in=feed_in)


@bp.route("/api/surplus")
def api_surplus():
    try:
        return jsonify(_answer())
    except Exception:
        logger.warning("solar surplus profile failed", exc_info=True)
        return jsonify({"ok": False, "error": "surplus profile failed"}), 500


@bp.route("/api/surplus/shiftable", methods=["POST"])
def api_surplus_shiftable():
    # JSON only: a foreign page cannot send this content type without a preflight.
    body = request.get_json(silent=True) if request.is_json else None
    if not isinstance(body, dict):
        return jsonify({"ok": False, "error": "json required"}), 400
    state = current_app.extensions["state"]
    key = str(body.get("key") or "")
    if key not in {str(d.key) for d in sp.eligible_devices(state.cfg)}:
        return jsonify({"ok": False, "error": "unknown device"}), 400
    try:
        sp.set_mark(state.storage.base_dir, key, bool(body.get("on")))
    except OSError:
        logger.warning("could not save the movable consumers", exc_info=True)
        return jsonify({"ok": False, "error": "could not save"}), 500
    return api_surplus()


@bp.route("/static/surplus.js")
def surplus_js():
    from shelly_analyzer.web import _SKIN_DIR

    resp = Response((_SKIN_DIR / "surplus.js").read_bytes(),
                    content_type="application/javascript; charset=utf-8")
    resp.headers["Cache-Control"] = "no-cache"
    resp.add_etag()
    return resp.make_conditional(request)
