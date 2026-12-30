# -*- coding: utf-8 -*-
"""Month card: same cut-off day and hour in every month, honest deltas."""
from __future__ import annotations

import os
import sys
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.services import month_compare as mc  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")


def test_windows_end_at_same_day_and_hour():
    w = {x["key"]: x for x in mc.month_windows(datetime(2026, 12, 17, 14, 30, tzinfo=TZ))}
    assert w["current"]["end"] == datetime(2026, 12, 17, 14, tzinfo=TZ)
    assert w["previous_month"]["start"] == datetime(2026, 11, 1, tzinfo=TZ)
    assert w["previous_month"]["end"] == datetime(2026, 11, 17, 14, tzinfo=TZ)
    assert w["previous_year"]["start"] == datetime(2025, 12, 1, tzinfo=TZ)
    assert w["previous_year"]["end"] == datetime(2025, 12, 17, 14, tzinfo=TZ)


def test_short_month_and_january_wrap():
    w = {x["key"]: x for x in mc.month_windows(datetime(2026, 3, 31, 9, tzinfo=TZ))}
    assert w["previous_month"]["day"] == 28          # Feb 2026
    assert w["previous_month"]["end"] == datetime(2026, 3, 1, tzinfo=TZ)
    w = {x["key"]: x for x in mc.month_windows(datetime(2026, 1, 5, 0, tzinfo=TZ))}
    assert (w["previous_month"]["year"], w["previous_month"]["month"]) == (2025, 12)
    assert (w["previous_year"]["year"], w["previous_year"]["month"]) == (2025, 1)


def test_delta_needs_a_base():
    assert mc.delta_pct(110.0, 100.0) == 10.0
    assert mc.delta_pct(90.0, 100.0) == -10.0
    assert mc.delta_pct(5.0, 0.0) is None
    assert mc.delta_pct(None, 5.0) is None


def test_rows_and_autarky_in_points(monkeypatch):
    by_start = {}

    def fake(db, cfg, s, e, **kw):
        return by_start[s]
    monkeypatch.setattr(mc, "_window_figures", fake)
    now = datetime(2026, 12, 10, 8, tzinfo=TZ)
    ws = {w["key"]: int(w["start"].timestamp()) for w in mc.month_windows(now)}
    none = {**dict.fromkeys(mc.METRICS), "hours": {"grid": 200, "pv": 0, "circuits": 200}}
    by_start[ws["current"]] = {**none, "consumption_kwh": 110.0, "autarky_pct": 40.0, "cost_eur": 33.0}
    by_start[ws["previous_month"]] = {**none, "consumption_kwh": 100.0, "autarky_pct": 50.0, "cost_eur": 0.0}
    by_start[ws["previous_year"]] = {**none}
    out = mc.compute_month_compare(None, None, now, unit_price=0.3)
    rows = {r["metric"]: r for r in out["rows"]}
    assert set(rows) == {"consumption_kwh", "autarky_pct", "cost_eur"}   # nothing measured: no row
    assert rows["consumption_kwh"]["delta_prev_month"] == 10.0
    assert rows["consumption_kwh"]["delta_prev_year"] is None
    assert rows["autarky_pct"]["delta_prev_month"] == -10.0 and rows["autarky_pct"]["delta_unit"] == "pp"
    assert rows["cost_eur"]["delta_prev_month"] is None                  # base 0: no percent
    assert out["day"] == 10 and out["hour"] == 8


def _fig(grid, circuits=0, pv=0, **values):
    return {**dict.fromkeys(mc.METRICS), **values, "hours": {"grid": grid, "pv": pv, "circuits": circuits}}


def test_half_recorded_period_is_not_compared(monkeypatch):
    now = datetime(2026, 12, 10, 8, tzinfo=TZ)
    ws = {w["key"]: int(w["start"].timestamp()) for w in mc.month_windows(now)}
    figs = {ws["current"]: _fig(224, consumption_kwh=110.0, cost_eur=33.0),
            ws["previous_month"]: _fig(220, consumption_kwh=100.0, cost_eur=30.0),
            ws["previous_year"]: _fig(30, consumption_kwh=15.0, cost_eur=4.5)}
    monkeypatch.setattr(mc, "_window_figures", lambda db, cfg, s, e, **kw: figs[s])
    rows = {r["metric"]: r for r in mc.compute_month_compare(None, None, now, unit_price=0.3)["rows"]}
    assert rows["consumption_kwh"]["delta_prev_month"] == 10.0
    for m in ("consumption_kwh", "cost_eur"):
        assert rows[m]["previous_year"] is None and rows[m]["delta_prev_year"] is None


def test_comparable_picks_the_series_that_carries_the_figure():
    assert mc.comparable_hours(100, 90) and not mc.comparable_hours(100, 89)
    assert not mc.comparable_hours(89, 100) and not mc.comparable_hours(0, 0)
    # a grid meter that began later counts, however long the circuits are recorded
    assert not mc.comparable(_fig(100, 100), _fig(10, 100), "consumption_kwh")
    # a sub-meter added later does not disturb the grid meter's figure
    assert mc.comparable(_fig(100, 100), _fig(100, 10), "consumption_kwh")
    # plugs only
    assert not mc.comparable(_fig(0, 100), _fig(0, 40), "cost_eur")
    # PV recording began later: cost (grid meter) holds, generation and load do not
    assert mc.comparable(_fig(100, pv=100), _fig(100, pv=5), "cost_eur")
    assert not mc.comparable(_fig(100, pv=100), _fig(100, pv=5), "production_kwh")
    assert not mc.comparable(_fig(100, pv=100), _fig(100), "consumption_kwh")


def test_measured_hours_per_source(monkeypatch):
    from shelly_analyzer.services import energy_balance as eb
    series = {"g": {0: 1.0, 3600: 0.0}, "a": {0: 1.0}, "b": {3600: 1.0, 7200: 1.0}}
    monkeypatch.setattr(eb, "_series_map", lambda db, k, s, e: {h: v for h, v in series.get(k, {}).items() if s <= h <= e})
    monkeypatch.setattr(eb, "_resolve_source_keys", lambda cfg: ("g", "", ""))
    monkeypatch.setattr(eb, "consumer_keys", lambda cfg: ["a", "b"])
    assert eb.measured_hours(None, None, 0, 7200) == {"grid": 2, "pv": 0, "circuits": 2}
