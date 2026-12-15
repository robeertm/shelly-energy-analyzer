"""Legacy ``/api/sankey`` payload, derived from the energy-flow computation.

Previously this module ran its own flow arithmetic. It disagreed with the
Energy Flow tab (``/api/energy_flow``): battery figures were clamped differently,
and a device named like the house node ("House") produced a House→House
self-loop because nodes were identified by display name.

Now there is one computation — :func:`energy_flow.compute_energy_flow` — and
this module only reshapes its answer into the old field names plus a
Plotly-style node/link dict. Nodes are identified by role/device key, never by
label, so a device can be called anything without looping back on itself.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List

logger = logging.getLogger(__name__)

# Source/sink nodes of the flow: id → (label, colour). Labels stay English, as
# before: this is an API payload, the app's own diagram is drawn from
# /api/energy_flow with translated labels.
_ROLE_NODES = {
    "pv": ("PV", "#f39c12"),
    "battery": ("Battery", "#8e44ad"),
    "grid": ("Grid", "#e74c3c"),
    "house": ("House", "#3498db"),
    "feed_in": ("Feed-in", "#27ae60"),
}
_LINK_COLORS = {
    ("pv", "house"): "#f1c40f", ("pv", "battery"): "#a569bd", ("pv", "feed_in"): "#2ecc71",
    ("grid", "house"): "#e74c3c", ("grid", "battery"): "#e74c3c", ("battery", "house"): "#a569bd",
}
_DEV_COLORS = ["#3498db", "#9b59b6", "#1abc9c", "#e67e22", "#2ecc71",
               "#e91e63", "#00bcd4", "#ff9800", "#795548", "#607d8b"]
_MIN = 0.01   # kWh below which an arrow is not drawn (as before)


def sankey_from_flow(flow: Dict[str, Any]) -> Dict[str, Any]:
    """Reshape a :func:`compute_energy_flow` result into the legacy payload.

    Every number is read off ``flow``; nothing is recomputed, so
    ``/api/sankey`` and ``/api/energy_flow`` cannot disagree.
    """
    if not isinstance(flow, dict) or not flow.get("ok"):
        return {"ok": False, "error": (flow or {}).get("error", "energy flow unavailable")
                if isinstance(flow, dict) else "energy flow unavailable"}
    src = flow.get("sources") or {}
    snk = flow.get("sinks") or {}
    house = flow.get("house") or {}
    pv = float(src.get("pv") or 0.0)
    feed_in = float(snk.get("grid") or 0.0)

    ids: List[str] = []
    labels: List[str] = []
    colors: List[str] = []

    def node(nid: str, label: str, color: str) -> int:
        if nid not in ids:
            ids.append(nid)
            labels.append(label)
            colors.append(color)
        return ids.index(nid)

    links = {"source": [], "target": [], "value": [], "color": []}

    def link(a: str, b: str, v: float, color: str) -> None:
        ia, ib = ids.index(a), ids.index(b)
        if ia == ib:          # never a self-loop, whatever the names are
            return
        links["source"].append(ia)
        links["target"].append(ib)
        links["value"].append(round(float(v), 3))
        links["color"].append(color + "80")

    node("house", *_ROLE_NODES["house"])
    for f in flow.get("flows") or []:
        a, b, v = str(f.get("from")), str(f.get("to")), float(f.get("v") or 0.0)
        if v <= _MIN:
            continue
        b_id = "feed_in" if (a == "pv" and b == "grid") else b
        node(a, *_ROLE_NODES.get(a, (a, "#cccccc")))
        node(b_id, *_ROLE_NODES.get(b_id, (b_id, "#cccccc")))
        link(a, b_id, v, _LINK_COLORS.get((a, b_id), "#cccccc"))

    for i, c in enumerate(flow.get("consumers") or []):
        kwh = float(c.get("kwh") or 0.0)
        if kwh <= _MIN:
            continue
        nid = "dev:" + str(c.get("key"))
        color = _DEV_COLORS[i % len(_DEV_COLORS)]
        node(nid, str(c.get("name") or c.get("key")), color)
        link("house", nid, kwh, color)

    out = {
        "ok": True,
        "source": "energy_flow",
        "period": flow.get("period"),
        "grid_import_kwh": round(float(src.get("grid") or 0.0), 3),
        "pv_production_kwh": round(pv, 3),
        # PV kept on site (production − feed-in, battery charging included):
        # the "self-consumption rate" basis, the same as the Solar tab's.
        "self_consumption_kwh": round(max(0.0, pv - feed_in), 3),
        "feed_in_kwh": round(feed_in, 3),
        "battery_charge_kwh": round(float(snk.get("battery") or 0.0), 3),
        "battery_discharge_kwh": round(float(src.get("battery") or 0.0), 3),
        "total_consumption_kwh": round(float(house.get("load") or 0.0), 3),
        "sankey": {
            "node": {"label": labels, "color": colors, "pad": 20, "thickness": 25},
            "link": links,
        },
        "net_of_children": sorted({k for c in (flow.get("consumers") or []) for k in (c.get("net_of") or [])}),
    }
    if flow.get("plugs_only"):
        out["plugs_only"] = True     # only then: a meter's payload is unchanged
    return out
