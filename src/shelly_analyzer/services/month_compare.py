# -*- coding: utf-8 -*-
"""This month against the previous month and the same month a year ago.

A half month set against a whole one always looks like a saving, so every window
here ends at the same day of its month and the same hour — the figures say what
the house did *up to now*, then what it had done by then in the months before.

An earlier period is set against the current one only when both are measured to a
comparable extent (:data:`MIN_COVERAGE`): where the recording began halfway
through, the figure and its change are ``None``.

All numbers come from the same functions the Costs and CO2 tabs use
(:func:`report_consumption`, :func:`compute_co2`), so this card never tells a
different story than those tabs.  Nothing is invented: a figure the installation
cannot measure (no PV, no grid meter, no CO2 data) is ``None``.
"""
from __future__ import annotations

import calendar
import logging
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)

METRICS = ("consumption_kwh", "production_kwh", "cost_eur", "autarky_pct", "co2_kg")
# Which direction is good: a lower figure is better for these.
LOWER_IS_BETTER = {"consumption_kwh": True, "production_kwh": False,
                   "cost_eur": True, "autarky_pct": False, "co2_kg": True}
# Each of two periods must hold at least this share of the other's measured hours.
MIN_COVERAGE = 0.9


def _shift_month(year: int, month: int, delta: int) -> Tuple[int, int]:
    idx = year * 12 + (month - 1) + delta
    return idx // 12, idx % 12 + 1


def month_windows(now: datetime) -> List[Dict[str, Any]]:
    """Three windows ``[start, end)`` ending at the same day and hour of month.

    A shorter month than the current day-of-month ends at its last hour.  The
    hour is floored: the stored data is hourly.
    """
    tz = now.tzinfo
    day, hour = now.day, now.hour
    out: List[Dict[str, Any]] = []
    for key, delta in (("current", 0), ("previous_month", -1), ("previous_year", -12)):
        y, m = _shift_month(now.year, now.month, delta)
        dim = calendar.monthrange(y, m)[1]
        start = datetime(y, m, 1, tzinfo=tz)
        if day > dim:
            end = datetime(*_shift_month(y, m, 1), 1, tzinfo=tz)
        else:
            end = datetime(y, m, day, hour, tzinfo=tz)
        out.append({"key": key, "year": y, "month": m, "start": start, "end": end,
                    "day": min(day, dim)})
    return out


def _window_figures(db, cfg, start_ts: int, end_ts: int, *, unit_price: float,
                    feed_in: float,
                    intensity_for: Optional[Callable[[int, int], Tuple[Dict[int, float], float]]]
                    ) -> Dict[str, Any]:
    from shelly_analyzer.services.energy_balance import (compute_co2, measured_hours,
                                                       report_consumption)

    fig: Dict[str, Any] = {m: None for m in METRICS}
    fig["hours"] = measured_hours(db, cfg, start_ts, end_ts)
    rc = report_consumption(db, cfg, start_ts, end_ts, unit_price=unit_price,
                            feed_in_tariff=feed_in, totals_only=True)
    bal = rc.balance
    # No stored data at all in this window (a month before the installation
    # began): unknown, never a measured zero.
    if (float(rc.total_kwh or 0.0) <= 0 and float(bal.grid_import_kwh or 0.0) <= 0
            and float(bal.pv_production_kwh or 0.0) <= 0
            and not any(v > 0 for v in rc.kwh_by_key.values())):
        return fig
    fig["consumption_kwh"] = round(float(rc.total_kwh or 0.0), 2)
    fig["cost_eur"] = round(float(rc.total_cost or 0.0), 2)
    if getattr(bal, "has_pv", False):
        fig["production_kwh"] = round(float(bal.pv_production_kwh or 0.0), 2)
    if (getattr(bal, "has_pv", False) or getattr(bal, "has_grid_meter", False)) \
            and not getattr(bal, "plugs_only", False) and float(bal.total_load_kwh or 0.0) > 0:
        fig["autarky_pct"] = round(float(bal.autarky_pct or 0.0), 1)
    try:
        imap, avg = intensity_for(start_ts, end_ts) if intensity_for else ({}, 380.0)
        co2 = compute_co2(db, cfg, start_ts, end_ts, intensity_by_hour=imap,
                          default_intensity=avg)
        if float(co2.load_kwh or 0.0) > 0:
            fig["co2_kg"] = round(float(co2.property_kg), 2)
    except Exception:
        logger.debug("month compare co2 failed", exc_info=True)
    return fig


def delta_pct(now_v: Optional[float], base: Optional[float]) -> Optional[float]:
    """Percent change against ``base``; ``None`` without a usable base."""
    if now_v is None or base is None or base <= 0:
        return None
    return round((now_v - base) / base * 100.0, 1)


def comparable_hours(a: int, b: int) -> bool:
    """Whether two periods with ``a`` and ``b`` measured hours may be compared."""
    return a > 0 and b > 0 and a >= MIN_COVERAGE * b and b >= MIN_COVERAGE * a


def comparable(cur: Dict[str, Any], base: Dict[str, Any], metric: str) -> bool:
    """Whether ``metric`` of two :func:`_window_figures` results may be compared.

    With a grid meter its series carries the figures, without one the circuits
    do. Everything but the cost also depends on the PV series where there is one.
    """
    a, b = cur["hours"], base["hours"]
    main = "grid" if a["grid"] or b["grid"] else "circuits"
    if not comparable_hours(a[main], b[main]):
        return False
    if metric != "cost_eur" and (a["pv"] or b["pv"]):
        return comparable_hours(a["pv"], b["pv"])
    return True


def comparable_windows(db, cfg, cur: Tuple[int, int], base: Tuple[int, int], *,
                       per: int = 1) -> bool:
    """:func:`comparable` (consumption) for two time ranges ``[start, end)``.

    For an average, ``base`` spans ``per`` periods the length of ``cur``.
    """
    from shelly_analyzer.services.energy_balance import measured_hours

    a, b = measured_hours(db, cfg, *cur), measured_hours(db, cfg, *base)
    return comparable({"hours": {k: v * per for k, v in a.items()}}, {"hours": b},
                      "consumption_kwh")


def fully_measured(db, cfg, start_ts: int, end_ts: int, source: str = "circuits") -> bool:
    """Whether ``[start_ts, end_ts)`` may stand for a whole period of its length.

    ``source`` names the series the figure is made of (:func:`measured_hours`).
    """
    from shelly_analyzer.services.energy_balance import measured_hours

    return comparable_hours(measured_hours(db, cfg, start_ts, end_ts)[source],
                            round((end_ts - start_ts) / 3600))


def compute_month_compare(db, cfg, now: datetime, *, unit_price: float,
                          feed_in: float = 0.0,
                          intensity_for: Optional[Callable] = None) -> Dict[str, Any]:
    wins = month_windows(now)
    figs: Dict[str, Dict[str, Any]] = {}
    for w in wins:
        figs[w["key"]] = _window_figures(db, cfg, int(w["start"].timestamp()),
                                         int(w["end"].timestamp()),
                                         unit_price=unit_price, feed_in=feed_in,
                                         intensity_for=intensity_for)
    cur = figs["current"]
    rows = []
    for m in METRICS:
        prev, year = (figs[k][m] if comparable(cur, figs[k], m) else None
                      for k in ("previous_month", "previous_year"))
        if cur[m] is None and prev is None and year is None:
            continue  # nothing to show in any window: leave the row out
        row = {"metric": m, "current": cur[m], "previous_month": prev,
               "previous_year": year, "lower_is_better": LOWER_IS_BETTER[m]}
        if m == "autarky_pct":
            # A percentage compares in points, not in percent of a percent.
            row["delta_prev_month"] = None if cur[m] is None or prev is None else round(cur[m] - prev, 1)
            row["delta_prev_year"] = None if cur[m] is None or year is None else round(cur[m] - year, 1)
            row["delta_unit"] = "pp"
        else:
            row["delta_prev_month"] = delta_pct(cur[m], prev)
            row["delta_prev_year"] = delta_pct(cur[m], year)
            row["delta_unit"] = "pct"
        rows.append(row)
    return {
        "ok": True,
        "day": wins[0]["day"],
        "hour": now.hour,
        "windows": [{"key": w["key"], "year": w["year"], "month": w["month"],
                     "day": w["day"]} for w in wins],
        "rows": rows,
    }
