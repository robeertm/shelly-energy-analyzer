# -*- coding: utf-8 -*-
"""Year in review: one calm page of what the house used and cost in a year.

Everything comes from the same functions the Costs tab and the month card use
(:func:`report_consumption` through :func:`month_compare._window_figures`), so
the twelve month figures add up to the year figure by construction.  The
previous year is compared over the *same stretch* (up to the same day and hour
while the year is still running) and only when it is measured to a comparable
extent; a figure that cannot be measured is ``None``, never a made-up zero.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

from shelly_analyzer.services.month_compare import (METRICS, LOWER_IS_BETTER,
                                                    _window_figures, comparable,
                                                    delta_pct, month_windows)

logger = logging.getLogger(__name__)

TOP_N = 5
_CACHE: Dict[Any, Any] = {}
_CACHE_TTL_S = 600


def year_window(now: datetime, year: int) -> Optional[Dict[str, Any]]:
    """``[start, end)`` of ``year``; the running year ends at the current hour."""
    tz = now.tzinfo
    if year > now.year:
        return None
    start = datetime(year, 1, 1, tzinfo=tz)
    if year == now.year:
        end = now.replace(minute=0, second=0, microsecond=0)
    else:
        end = datetime(year + 1, 1, 1, tzinfo=tz)
    return {"start": start, "end": end, "partial": year == now.year}


def _same_stretch(now: datetime, year: int, win: Dict[str, Any]) -> Dict[str, Any]:
    """The window one year earlier, cut at the same instant of that year."""
    tz = now.tzinfo
    start = datetime(year - 1, 1, 1, tzinfo=tz)
    if not win["partial"]:
        return {"start": start, "end": datetime(year, 1, 1, tzinfo=tz)}
    e = win["end"]
    try:
        end = e.replace(year=year - 1)
    except ValueError:  # 29 Feb
        end = e.replace(year=year - 1, day=28)
    return {"start": start, "end": end}


def _month_ranges(win: Dict[str, Any], tz) -> List[Dict[str, Any]]:
    out = []
    for m in range(1, 13):
        s = datetime(win["start"].year, m, 1, tzinfo=tz)
        e = datetime(win["start"].year + (m == 12), m % 12 + 1, 1, tzinfo=tz)
        if s >= win["end"]:
            break
        out.append({"month": m, "start": s, "end": min(e, win["end"])})
    return out


def _peaks(rc, tz) -> Dict[str, Any]:
    """Highest day and highest hour of the year from the hourly profile."""
    days: Dict[str, float] = {}
    peak_h = (0.0, None)
    for h, v in (rc.hours_total or {}).items():
        v = max(0.0, float(v))
        d = datetime.fromtimestamp(int(h), tz).strftime("%Y-%m-%d")
        days[d] = days.get(d, 0.0) + v
        if v > peak_h[0]:
            peak_h = (v, int(h))
    out: Dict[str, Any] = {"peak_day": None, "peak_hour": None}
    if days:
        d, v = max(days.items(), key=lambda kv: kv[1])
        if v > 0:
            out["peak_day"] = {"date": d, "kwh": round(v, 2)}
    if peak_h[1] is not None:
        out["peak_hour"] = {"ts": peak_h[1], "kwh": round(peak_h[0], 2),
                            "date": datetime.fromtimestamp(peak_h[1], tz).strftime("%Y-%m-%d"),
                            "hour": datetime.fromtimestamp(peak_h[1], tz).hour}
    return out


def compute_year_review(db, cfg, now: datetime, year: Optional[int] = None, *,
                        unit_price: float, feed_in: float = 0.0,
                        intensity_for: Optional[Callable] = None) -> Dict[str, Any]:
    from shelly_analyzer.services.energy_balance import report_consumption

    year = int(year or now.year)
    win = year_window(now, year)
    if win is None:
        return {"ok": True, "year": year, "has_data": False, "months": [], "totals": {}}
    tz = now.tzinfo
    kw = dict(unit_price=unit_price, feed_in=feed_in, intensity_for=intensity_for)

    months = []
    for mr in _month_ranges(win, tz):
        f = _window_figures(db, cfg, int(mr["start"].timestamp()),
                            int(mr["end"].timestamp()), **kw)
        months.append({"month": mr["month"], **{k: f[k] for k in METRICS}})

    def _sum(key):
        vals = [m[key] for m in months if m[key] is not None]
        return round(sum(vals), 2) if vals else None

    s_ts, e_ts = int(win["start"].timestamp()), int(win["end"].timestamp())
    totals = {k: _sum(k) for k in ("consumption_kwh", "production_kwh", "cost_eur", "co2_kg")}
    # Self-sufficiency is a ratio: take it from the whole year, never an average of months.
    whole = _window_figures(db, cfg, s_ts, e_ts, **kw)
    totals["autarky_pct"] = whole["autarky_pct"]

    _last = datetime.fromtimestamp(e_ts - 1, tz)
    out: Dict[str, Any] = {
        "ok": True, "year": year, "partial": win["partial"],
        "has_data": totals["consumption_kwh"] is not None,
        "through": {"month": _last.month, "day": _last.day},
        "months": months, "totals": totals,
        "peak_day": None, "peak_hour": None, "top": [],
        "compare": None, "month_compare_hint": True,
    }
    if not out["has_data"]:
        return out

    try:
        rc = report_consumption(db, cfg, s_ts, e_ts, unit_price=unit_price,
                                feed_in_tariff=feed_in)
        out.update(_peaks(rc, tz))
        names = {str(getattr(d, "key", "")): str(getattr(d, "name", "") or getattr(d, "key", ""))
                 for d in (getattr(cfg, "devices", []) or [])}
        total = sum(rc.kwh_by_key.values())
        ranked = sorted(((k, v) for k, v in rc.kwh_by_key.items() if v > 0),
                        key=lambda kv: -kv[1])[:TOP_N]
        out["top"] = [{"name": names.get(k, k), "kwh": round(v, 2),
                       "share_pct": round(v / total * 100.0, 1) if total > 0 else None}
                      for k, v in ranked]
    except Exception:
        logger.debug("year review peaks/top failed", exc_info=True)

    prev = _same_stretch(now, year, win)
    pf = _window_figures(db, cfg, int(prev["start"].timestamp()),
                         int(prev["end"].timestamp()), **kw)
    fair = {m: comparable(whole, pf, m) for m in METRICS}
    if any(fair[m] and pf[m] is not None for m in METRICS):
        rows = []
        for m in METRICS:
            cur, base = totals.get(m), pf[m] if fair[m] else None
            if cur is None and base is None:
                continue
            if m == "autarky_pct":
                d = None if cur is None or base is None else round(cur - base, 1)
            else:
                d = delta_pct(cur, base)
            rows.append({"metric": m, "current": cur, "previous": base, "delta": d,
                         "delta_unit": "pp" if m == "autarky_pct" else "pct",
                         "lower_is_better": LOWER_IS_BETTER[m]})
        out["compare"] = {"year": year - 1, "rows": rows}
    return out


def cached_year_review(db, cfg, now: datetime, year: Optional[int], **kw) -> Dict[str, Any]:
    """10-minute cache: the card is opened often, the figures change hourly."""
    key = (int(year or now.year), now.strftime("%Y%m%d%H"), id(db))
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _CACHE_TTL_S:
        return hit[1]
    res = compute_year_review(db, cfg, now, year, **kw)
    _CACHE.clear() if len(_CACHE) > 8 else None
    _CACHE[key] = (time.time(), res)
    return res
