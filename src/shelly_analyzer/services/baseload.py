# -*- coding: utf-8 -*-
"""Base-load finder: what keeps running at night and how it develops.

The base load of a night is the median of the hourly average power between
02:00 and 05:00 local time (three hourly values; a night with a missing hour
is skipped, never filled with a zero).  The house figure sums the consumers
the app already counts (``consumer_hourly``), so it agrees with the Costs
tab.  The months are the median of their nights; devices that draw more than
``MIN_DEVICE_W`` on a typical recent night are listed with their yearly
energy.  Only stored hourly aggregates are read - no raw samples.
"""
from __future__ import annotations

import logging
import statistics
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

NIGHT_HOURS = (2, 3, 4)
MIN_DEVICE_W = 5.0
RECENT_DAYS = 30
MONTHS_BACK = 12
MIN_NIGHTS = 3
_CACHE: Dict[Any, Any] = {}
_CACHE_TTL_S = 600


def nightly_watts(hours_kwh: Dict[int, float], tz) -> Dict[str, float]:
    """``{date: median watts}`` over the night hours; incomplete nights are left out."""
    nights: Dict[str, Dict[int, float]] = {}
    for h, k in hours_kwh.items():
        dt = datetime.fromtimestamp(int(h), tz)
        if dt.hour in NIGHT_HOURS:
            nights.setdefault(dt.strftime("%Y-%m-%d"), {})[dt.hour] = max(0.0, float(k)) * 1000.0
    return {d: statistics.median(v[x] for x in NIGHT_HOURS)
            for d, v in nights.items() if all(x in v for x in NIGHT_HOURS)}


def month_series(nights: Dict[str, float]) -> List[Dict[str, Any]]:
    by: Dict[str, List[float]] = {}
    for d, w in nights.items():
        by.setdefault(d[:7], []).append(w)
    return [{"month": m, "watts": round(statistics.median(v), 1), "nights": len(v)}
            for m, v in sorted(by.items())]


def _recent(nights: Dict[str, float], now: datetime) -> List[float]:
    lo = (now - timedelta(days=RECENT_DAYS)).strftime("%Y-%m-%d")
    return [w for d, w in nights.items() if d >= lo]


def compute_baseload(db, cfg, now: datetime, *, unit_price: float = 0.0) -> Dict[str, Any]:
    from shelly_analyzer.services.energy_balance import consumer_hourly, consumer_devices, consumer_keys

    tz = now.tzinfo
    first = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    m, y = first.month - (MONTHS_BACK - 1), first.year
    while m < 1:
        m += 12
        y -= 1
    start = first.replace(year=y, month=m)
    s_ts, e_ts = int(start.timestamp()), int(now.timestamp())

    names = {str(d.key): str(getattr(d, "name", "") or d.key) for d in consumer_devices(cfg)}
    total: Dict[int, float] = {}
    per_dev: Dict[str, Dict[str, float]] = {}
    for key in consumer_keys(cfg):
        try:
            hrs = consumer_hourly(db, cfg, key, s_ts, e_ts)
        except Exception:
            logger.debug("baseload: %s failed", key, exc_info=True)
            continue
        for h, k in hrs.items():
            total[h] = total.get(h, 0.0) + max(0.0, k)
        per_dev[key] = nightly_watts(hrs, tz)

    # The house is only measured on a night when every consumer reported it.
    house = nightly_watts(total, tz)
    if per_dev:
        for d in list(house):
            if any(d not in n for n in per_dev.values()):
                del house[d]
    out: Dict[str, Any] = {"ok": True, "has_data": False, "night": "02-05", "nights": len(house),
                           "current_w": None, "change_pct": None, "months": [], "devices": [],
                           "annual_kwh": None, "annual_cost_eur": None, "daily": []}
    recent = _recent(house, now)
    if len(recent) < MIN_NIGHTS:
        return out
    out["has_data"] = True
    cur = statistics.median(recent)
    out["current_w"] = round(cur, 1)
    out["months"] = month_series(house)
    out["annual_kwh"] = round(cur * 8.76, 0)
    out["annual_cost_eur"] = round(cur * 8.76 * unit_price, 0) if unit_price else None
    ms = out["months"]
    if len(ms) >= 2 and ms[-2]["watts"] > 0 and ms[-1]["nights"] >= MIN_NIGHTS:
        out["change_pct"] = round((ms[-1]["watts"] - ms[-2]["watts"]) / ms[-2]["watts"] * 100.0, 1)
    out["daily"] = [{"date": d, "watts": round(w, 1)} for d, w in sorted(house.items())[-RECENT_DAYS:]]
    devs = []
    for key, nights in per_dev.items():
        r = _recent(nights, now)
        if len(r) < MIN_NIGHTS:
            continue
        w = statistics.median(r)
        if w > MIN_DEVICE_W:
            devs.append({"key": key, "name": names.get(key, key), "watts": round(w, 1),
                         "annual_kwh": round(w * 8.76, 0),
                         "share_pct": round(w / cur * 100.0, 1) if cur > 0 else None})
    devs.sort(key=lambda x: -x["watts"])
    out["devices"] = devs
    return out


def cached_baseload(db, cfg, now: datetime, **kw) -> Dict[str, Any]:
    key = (now.strftime("%Y%m%d%H"), id(db))
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _CACHE_TTL_S:
        return hit[1]
    res = compute_baseload(db, cfg, now, **kw)
    _CACHE.clear() if len(_CACHE) > 4 else None
    _CACHE[key] = (time.time(), res)
    return res
