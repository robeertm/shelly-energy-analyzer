# -*- coding: utf-8 -*-
"""The month card against the raw hourly rows of a simulated installation."""
from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import simulate_dataset as sim  # noqa: E402
from shelly_analyzer.io.config import load_config  # noqa: E402
from shelly_analyzer.io.storage import Storage  # noqa: E402
from shelly_analyzer.services import month_compare as mc  # noqa: E402


FIXED = datetime(2026, 12, 17, 14, 30, tzinfo=sim.TZ)


class _FrozenDateTime(datetime):
    @classmethod
    def now(cls, tz=None):
        return FIXED if tz is None else FIXED.astimezone(tz)


def test_grid_cost_and_pv_match_the_raw_rows(tmp_path: Path, monkeypatch):
    # The clock is pinned: the simulated history and the card both end at
    # the same instant, whatever the real time is.
    monkeypatch.setattr(sim, "datetime", _FrozenDateTime)
    sim.run(tmp_path, 70, 7)
    cfg = load_config(tmp_path / "config.json")
    db = Storage(tmp_path / "data").db
    now = FIXED
    out = mc.compute_month_compare(db, cfg, now, unit_price=0.32, feed_in=0.082)
    rows = {r["metric"]: r for r in out["rows"]}
    wins = mc.month_windows(now)
    for w, field in ((wins[0], "current"), (wins[1], "previous_month")):
        s, e = int(w["start"].timestamp()), int(w["end"].timestamp())
        g = db.query_hourly("grid", s, e - 1)
        p = db.query_hourly("pv", s, e - 1)
        imp = float(g[g.kwh > 0].kwh.sum())
        exp = float(-g[g.kwh < 0].kwh.sum())
        info = (field, round(imp, 2), round(exp, 2), round(float(p.kwh.abs().sum()), 2), rows)
        # The balance splits import/export per sample, the raw check per hour:
        # opposite flows inside one hour net out there, so allow 1 %.
        want = imp * 0.32 - exp * 0.082
        assert abs(rows["cost_eur"][field] - want) <= 0.01 * abs(want) + 0.05, info
        pv_raw = float(p.kwh.abs().sum())
        assert abs(rows["production_kwh"][field] - pv_raw) <= 0.01 * pv_raw + 0.05, info
    assert out["day"] == now.day
    # The simulated history is 70 days: the same month last year holds no data
    # and must read as unknown, not as a measured zero.
    for m in ("consumption_kwh", "cost_eur", "production_kwh"):
        assert rows[m]["previous_year"] is None, m
        assert rows[m]["delta_prev_year"] is None, m


def test_recording_that_began_within_the_previous_month(tmp_path: Path, monkeypatch):
    # 40 days of history end on 17 December: November 1-17 is only half recorded.
    monkeypatch.setattr(sim, "datetime", _FrozenDateTime)
    sim.run(tmp_path, 40, 7)
    cfg = load_config(tmp_path / "config.json")
    db = Storage(tmp_path / "data").db
    out = mc.compute_month_compare(db, cfg, FIXED, unit_price=0.32, feed_in=0.082)
    rows = {r["metric"]: r for r in out["rows"]}
    for m in ("consumption_kwh", "cost_eur", "production_kwh"):
        assert rows[m]["current"] is not None, m
        assert rows[m]["previous_month"] is None and rows[m]["delta_prev_month"] is None, m
