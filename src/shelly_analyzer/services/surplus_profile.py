# -*- coding: utf-8 -*-
"""When is there spare solar power, and what could be moved into it?

Built only from the stored hourly figures: the grid meter (a negative hour is
surplus that left the property) and the consumers the user has marked as
movable.  No forecast, no weather or price service.

* **Profile** - for each month of the year and hour of the day the mean surplus
  of the measured days (two years back).
* **Estimate** - per measured day of the last twelve months: the energy the
  marked consumers drew from the grid is moved into that day's surplus, as far
  as the surplus reaches.  It ignores power limits and habits, so it is an
  upper estimate.  Money: a kWh moved is no longer bought (tariff) and no
  longer fed in (feed-in rate).
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import date, datetime, timedelta, tzinfo
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set

logger = logging.getLogger(__name__)

MIN_DAY_HOURS = 20      # a day with fewer grid hours is not counted
WINDOW_HOURS = 3        # length of the "best time" window
MIN_WINDOW_KWH = 0.1    # below this the month has no usable window
MARKS_FILE = "shiftable.json"

_LOCK = threading.Lock()
_CACHE: Dict[Any, Any] = {}
_CACHE_TTL_S = 300


# ── Marked consumers ─────────────────────────────────────────────────────────

def load_marks(data_dir: Path) -> List[str]:
    try:
        raw = json.loads((Path(data_dir) / MARKS_FILE).read_text(encoding="utf-8"))
        return [str(k) for k in raw.get("keys", [])]
    except (OSError, ValueError, AttributeError, TypeError):
        return []


def set_mark(data_dir: Path, key: str, on: bool) -> List[str]:
    """Mark or unmark one device; the file is replaced in one step."""
    with _LOCK:
        keys = [k for k in load_marks(data_dir) if k != key]
        if on:
            keys.append(key)
        path = Path(data_dir) / MARKS_FILE
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps({"keys": keys}), encoding="utf-8")
        os.replace(tmp, path)
        _CACHE.clear()
        return keys


# ── Pure calculation ─────────────────────────────────────────────────────────

def measured_days(grid: Dict[int, float], tz: tzinfo) -> Dict[date, List[int]]:
    """``{day: [hour_ts, ...]}`` for the days with at least MIN_DAY_HOURS grid hours."""
    days: Dict[date, List[int]] = {}
    for h in grid:
        days.setdefault(datetime.fromtimestamp(h, tz).date(), []).append(h)
    return {d: sorted(hs) for d, hs in days.items() if len(hs) >= MIN_DAY_HOURS}


def build_profile(grid: Dict[int, float], tz: tzinfo) -> List[Dict[str, Any]]:
    """Twelve entries: mean surplus (kWh) per hour of the day and month.

    ``hours`` is ``None`` for a month without a measured day.  The mean runs
    over all measured days of that month, a day without surplus counts as 0.
    """
    sums = [[0.0] * 24 for _ in range(12)]
    n = [0] * 12
    for day, hs in measured_days(grid, tz).items():
        m = day.month - 1
        n[m] += 1
        for h in hs:
            sums[m][datetime.fromtimestamp(h, tz).hour] += max(0.0, -grid[h])
    out = []
    for m in range(12):
        hours = [round(s / n[m], 3) for s in sums[m]] if n[m] else None
        out.append({"month": m + 1, "days": n[m], "hours": hours,
                    "per_day_kwh": round(sum(sums[m]) / n[m], 2) if n[m] else None,
                    "window": best_window(hours)})
    return out


def best_window(hours: Optional[List[float]]) -> Optional[Dict[str, Any]]:
    """The WINDOW_HOURS in a row with the most surplus, or ``None``."""
    if not hours:
        return None
    start = max(range(24 - WINDOW_HOURS + 1), key=lambda i: sum(hours[i:i + WINDOW_HOURS]))
    kwh = sum(hours[start:start + WINDOW_HOURS])
    if kwh < MIN_WINDOW_KWH:
        return None
    return {"from": start, "to": start + WINDOW_HOURS, "kwh": round(kwh, 2)}


def estimate_shift(grid: Dict[int, float], consumers: Dict[str, Dict[int, float]],
                   tz: tzinfo, price: float, feed_in: float) -> Dict[str, Any]:
    """How much of the marked consumers' grid energy fits into the same day's surplus.

    In each hour only the part the house actually bought is movable:
    ``min(sum of the marked consumers, grid import)``.  Per day the moved energy
    is ``min(movable, surplus)``, shared in proportion to the movable parts.
    """
    per: Dict[str, Dict[str, float]] = {k: {"kwh": 0.0, "shift_kwh": 0.0} for k in consumers}
    shifted = surplus_total = movable_total = 0.0
    days = measured_days(grid, tz)
    for hs in days.values():
        surplus = 0.0
        movable = {k: 0.0 for k in consumers}
        for h in hs:
            surplus += max(0.0, -grid[h])
            draw = {k: max(0.0, s.get(h, 0.0)) for k, s in consumers.items()}
            total = sum(draw.values())
            if total <= 0:
                continue
            bought = min(total, max(0.0, grid[h]))
            for k, v in draw.items():
                per[k]["kwh"] += v
                movable[k] += bought * v / total
        need = sum(movable.values())
        moved = min(need, surplus)
        surplus_total += surplus
        movable_total += need
        shifted += moved
        if need > 0:
            for k, v in movable.items():
                per[k]["shift_kwh"] += moved * v / need
    gain = max(0.0, price - feed_in)
    return {
        "days": len(days),
        "surplus_kwh": round(surplus_total, 1),
        "movable_kwh": round(movable_total, 1),
        "shift_kwh": round(shifted, 1),
        "saved_eur": round(shifted * gain, 2),
        "price": round(price, 4),
        "feed_in": round(feed_in, 4),
        "devices": {k: {"kwh": round(v["kwh"], 1), "shift_kwh": round(v["shift_kwh"], 1),
                        "saved_eur": round(v["shift_kwh"] * gain, 2)} for k, v in per.items()},
    }


# ── Reading the installation ─────────────────────────────────────────────────

def eligible_devices(cfg) -> List[Any]:
    """Meters and plugs of the owner - no supply meter, no tenant circuit."""
    from shelly_analyzer.services.energy_balance import device_role

    return [d for d in (getattr(cfg, "devices", []) or [])
            if device_role(cfg, getattr(d, "key", "")) == "owner"]


def _descendants(devices: Iterable[Any], key: str) -> Set[str]:
    from shelly_analyzer.services.net_display import flow_children

    kids = flow_children(devices)
    out: Set[str] = set()
    todo = list(kids.get(key, []))
    while todo:
        k = todo.pop()
        if k != key and k not in out:
            out.add(k)
            todo.extend(kids.get(k, []))
    return out


def marked_series(db, cfg, keys: List[str], start_ts: int, end_ts: int) -> Dict[str, Dict[int, float]]:
    """Hourly kWh per marked device, each kWh once: a marked plug behind a
    marked meter is taken out of the meter's reading."""
    from shelly_analyzer.services.energy_balance import _series_map

    devices = list(getattr(cfg, "devices", []) or [])
    series = {k: _series_map(db, k, start_ts, end_ts) for k in keys}
    out = {}
    for k in keys:
        s = dict(series[k])
        below = _descendants(devices, k) & set(keys)
        # only the top-most marked ones: theirs already contain the deeper ones
        top = [c for c in below if not any(c in _descendants(devices, o) for o in below if o != c)]
        for c in top:
            for h, v in series[c].items():
                if h in s:
                    s[h] = max(0.0, s[h] - max(0.0, v))
        out[k] = s
    return out


def compute_surplus(db, cfg, marks: List[str], now: datetime, *,
                    price: float, feed_in: float) -> Dict[str, Any]:
    from shelly_analyzer.services.energy_balance import _resolve_source_keys, _series_map

    grid_key = _resolve_source_keys(cfg)[0]
    out: Dict[str, Any] = {"ok": True, "available": False, "reason": "no_grid_meter"}
    if not grid_key:
        return out
    tz = now.tzinfo
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    end_ts = int(today.timestamp())      # whole days only
    start_ts = int((today - timedelta(days=730)).timestamp())
    year_ts = int((today - timedelta(days=365)).timestamp())
    grid = _series_map(db, grid_key, start_ts, end_ts)
    if not measured_days(grid, tz):
        out["reason"] = "no_data"
        return out
    if not any(v < 0 for v in grid.values()):
        out["reason"] = "no_surplus"
        return out
    devices = eligible_devices(cfg)
    known = [str(d.key) for d in devices]
    marked = [k for k in known if k in set(marks)]
    year = {h: v for h, v in grid.items() if h >= year_ts}
    estimate = estimate_shift(year, marked_series(db, cfg, marked, year_ts, end_ts),
                              tz, price, feed_in)
    return {"ok": True, "available": True,
            "profile": build_profile(grid, tz),
            "estimate": estimate,
            "devices": [{"key": str(d.key), "name": str(getattr(d, "name", "") or d.key),
                         "marked": str(d.key) in marked} for d in devices]}


def cached_surplus(db, cfg, marks: List[str], now: datetime, **kw) -> Dict[str, Any]:
    ck = (tuple(sorted(marks)), now.date(), id(db), id(cfg), tuple(sorted(kw.items())))
    hit = _CACHE.get(ck)
    if hit and time.monotonic() - hit[0] < _CACHE_TTL_S:
        return hit[1]
    res = compute_surplus(db, cfg, marks, now, **kw)
    if len(_CACHE) > 8:
        _CACHE.clear()
    _CACHE[ck] = (time.monotonic(), res)
    return res
