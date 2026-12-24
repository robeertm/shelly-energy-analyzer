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
    none = dict.fromkeys(mc.METRICS)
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
