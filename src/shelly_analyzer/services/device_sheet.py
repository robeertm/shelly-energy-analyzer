# -*- coding: utf-8 -*-
"""Device sheet: everything the app knows about one meter on a single page.

Built from the same stored hourly figures the Costs tab uses
(``consumer_hourly``), so the sheet agrees with the other cards: consumption of
today, the last seven days and the year so far, each with its cost at the set
tariff and the same stretch of the previous year (only when both stretches are
measured to a comparable extent); a month-by-month table that
adds up to the year; and the standby share.  Standby is the time in which the
hourly average power stays below ``STANDBY_W`` (energy of exactly those hours).
A figure that cannot be measured is ``None``, never a made-up zero.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from shelly_analyzer.services.month_compare import comparable_hours

logger = logging.getLogger(__name__)

STANDBY_W = 10.0
_CACHE: Dict[Any, Any] = {}
_CACHE_TTL_S = 300


def _stretch_back(dt: datetime, years: int = 1) -> datetime:
    try:
        return dt.replace(year=dt.year - years)
    except ValueError:  # 29 Feb
        return dt.replace(year=dt.year - years, day=28)


def window_sum(hours: Dict[int, float], start: datetime, end: datetime) -> Optional[float]:
    """kWh of the hours in ``[start, end)``; ``None`` when no hour was measured."""
    s, e = int(start.timestamp()), int(end.timestamp())
    vals = [max(0.0, float(k)) for h, k in hours.items() if s <= int(h) < e]
    return sum(vals) if vals else None


def hour_count(hours: Dict[int, float], start: datetime, end: datetime) -> int:
    """Number of measured hours in ``[start, end)``."""
    s, e = int(start.timestamp()), int(end.timestamp())
    return sum(1 for h in hours if s <= int(h) < e)


def delta_pct(cur: Optional[float], prev: Optional[float]) -> Optional[float]:
    if cur is None or prev is None or prev <= 0:
        return None
    return round((cur - prev) / prev * 100.0, 1)


def standby_figures(hours: Dict[int, float], start: datetime, end: datetime) -> Dict[str, Any]:
    """Hours below the limit, their energy and the share of the whole energy."""
    s, e = int(start.timestamp()), int(end.timestamp())
    low_h, low_kwh, all_kwh, n = 0, 0.0, 0.0, 0
    for h, k in hours.items():
        if not (s <= int(h) < e):
            continue
        k = max(0.0, float(k))
        n += 1
        all_kwh += k
        if k * 1000.0 < STANDBY_W:
            low_h += 1
            low_kwh += k
    if n == 0:
        return {"hours": None, "kwh": None, "share_pct": None, "measured_hours": 0}
    return {"hours": low_h, "kwh": low_kwh,
            "share_pct": round(low_kwh / all_kwh * 100.0, 1) if all_kwh > 0 else None,
            "measured_hours": n}


def compute_device_sheet(db, cfg, key: str, now: datetime, *, unit_price: float = 0.0) -> Dict[str, Any]:
    from shelly_analyzer.services.energy_balance import consumer_hourly, consumer_devices, consumer_keys

    key = str(key or "")
    out: Dict[str, Any] = {"ok": True, "has_data": False, "key": key, "name": key,
                           "unit_price": unit_price, "periods": [], "months": [],
                           "standby": None, "year": now.year}
    if key not in consumer_keys(cfg):
        return {"ok": False, "error": "unknown device"}
    for d in consumer_devices(cfg):
        if str(d.key) == key:
            out["name"] = str(getattr(d, "name", "") or key)
    tz = now.tzinfo
    hour = now.replace(minute=0, second=0, microsecond=0)
    y0 = datetime(now.year, 1, 1, tzinfo=tz)
    lo = datetime(now.year - 1, 1, 1, tzinfo=tz)
    hours = consumer_hourly(db, cfg, key, int(lo.timestamp()), int(now.timestamp()) + 3600)
    if not hours:
        return out
    day0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
    spans = [("day", day0, hour), ("week", hour - timedelta(days=7), hour), ("year", y0, hour)]
    for name, s, e in spans:
        cur = window_sum(hours, s, e)
        pe = _stretch_back(e)
        # the week keeps its seven days even when one side holds a 29 February
        ps = pe - (e - s) if name == "week" else _stretch_back(s)
        prev = window_sum(hours, ps, pe)
        if not comparable_hours(hour_count(hours, s, e), hour_count(hours, ps, pe)):
            prev = None  # the recording covers one side only in part
        out["periods"].append({
            "id": name, "kwh": cur,
            "cost": round(cur * unit_price, 2) if cur is not None and unit_price else None,
            "prev_kwh": prev,
            "prev_cost": round(prev * unit_price, 2) if prev is not None and unit_price else None,
            "delta_pct": delta_pct(cur, prev)})
    out["has_data"] = any(p["kwh"] is not None for p in out["periods"])
    for m in range(1, 13):
        s = datetime(now.year, m, 1, tzinfo=tz)
        if s >= hour:
            break
        e = min(datetime(now.year + (m == 12), m % 12 + 1, 1, tzinfo=tz), hour)
        v = window_sum(hours, s, e)
        out["months"].append({"month": m, "kwh": v,
                              "cost": round(v * unit_price, 2) if v is not None and unit_price else None})
    sb = standby_figures(hours, y0, hour)
    sb["cost"] = round(sb["kwh"] * unit_price, 2) if sb["kwh"] is not None and unit_price else None
    sb["limit_w"] = STANDBY_W
    out["standby"] = sb
    return out


def cached_device_sheet(db, cfg, key: str, now: datetime, **kw) -> Dict[str, Any]:
    ck = (str(key), now.strftime("%Y%m%d%H%M")[:11], id(db))
    hit = _CACHE.get(ck)
    if hit and time.time() - hit[0] < _CACHE_TTL_S:
        return hit[1]
    res = compute_device_sheet(db, cfg, key, now, **kw)
    if len(_CACHE) > 16:
        _CACHE.clear()
    _CACHE[ck] = (time.time(), res)
    return res
