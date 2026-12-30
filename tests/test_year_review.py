# -*- coding: utf-8 -*-
"""Year in review: months add up to the year, no invented zeros, same stretch."""
from __future__ import annotations

import os
import sys
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.services import year_review as yr  # noqa: E402
from shelly_analyzer import i18n  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")


def test_running_year_ends_now_past_year_is_whole():
    now = datetime(2026, 12, 26, 9, 40, tzinfo=TZ)
    w = yr.year_window(now, 2026)
    assert w["partial"] and w["end"] == datetime(2026, 12, 26, 9, tzinfo=TZ)
    w = yr.year_window(now, 2025)
    assert not w["partial"] and w["end"] == datetime(2026, 1, 1, tzinfo=TZ)
    assert yr.year_window(now, 2027) is None


def test_previous_year_cut_at_same_instant_and_leap_day():
    now = datetime(2028, 2, 29, 9, 40, tzinfo=TZ)
    w = yr.year_window(now, 2028)
    p = yr._same_stretch(now, 2028, w)
    assert p["start"] == datetime(2027, 1, 1, tzinfo=TZ)
    assert p["end"] == datetime(2027, 2, 28, 9, tzinfo=TZ)


def test_month_ranges_stop_at_the_cut():
    now = datetime(2026, 3, 10, 5, tzinfo=TZ)
    w = yr.year_window(now, 2026)
    r = yr._month_ranges(w, TZ)
    assert [x["month"] for x in r] == [1, 2, 3]
    assert r[-1]["end"] == w["end"]


def test_peaks_pick_highest_day_and_hour():
    t0 = int(datetime(2026, 5, 1, 0, tzinfo=TZ).timestamp())
    hours = {t0 + 3600 * i: 1.0 for i in range(24)}
    hours[t0 + 86400 + 3600 * 7] = 9.0
    out = yr._peaks(SimpleNamespace(hours_total=hours), TZ)
    assert out["peak_day"] == {"date": "2026-05-01", "kwh": 24.0}
    assert out["peak_hour"]["kwh"] == 9.0 and out["peak_hour"]["hour"] == 7


def test_i18n_keys_in_all_nine_languages():
    for lang in i18n.LANGS:
        for k in ("title", "partial", "vs_prev", "no_prev", "top"):
            assert i18n._I18N[lang].get("web.yr." + k), (lang, k)


def test_months_add_up_and_agree_with_month_card(tmp_path):
    """Year figures are the month figures summed; December equals the month card's window."""
    from pathlib import Path
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
    import simulate_dataset as sim
    from shelly_analyzer.io.config import load_config
    from shelly_analyzer.io.storage import Storage
    from shelly_analyzer.services import month_compare as mc

    class _Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            f = datetime(2026, 12, 17, 14, 30, tzinfo=sim.TZ)
            return f if tz is None else f.astimezone(tz)

    sim.datetime = _Frozen
    try:
        sim.run(Path(tmp_path), 70, 7)
    finally:
        sim.datetime = datetime
    cfg = load_config(Path(tmp_path) / "config.json")
    db = Storage(Path(tmp_path) / "data").db
    now = datetime(2026, 12, 17, 14, 30, tzinfo=sim.TZ)
    out = yr.compute_year_review(db, cfg, now, 2026, unit_price=0.32, feed_in=0.082)
    assert out["has_data"] and out["partial"]
    m = {x["month"]: x for x in out["months"]}
    assert len(m) == 12 or max(m) == 12
    assert m[1]["consumption_kwh"] is None            # before the simulated history: unknown
    got = round(sum(x["consumption_kwh"] for x in out["months"] if x["consumption_kwh"] is not None), 2)
    assert abs(out["totals"]["consumption_kwh"] - got) < 0.01
    card = {r["metric"]: r for r in mc.compute_month_compare(
        db, cfg, now, unit_price=0.32, feed_in=0.082)["rows"]}
    assert abs(m[12]["consumption_kwh"] - card["consumption_kwh"]["current"]) < 0.01
    assert abs(m[12]["cost_eur"] - card["cost_eur"]["current"]) < 0.01
    assert out["compare"] is None                      # nothing measured in 2025
    assert out["top"] and out["peak_day"]


def test_previous_year_recorded_only_in_part_is_not_compared(monkeypatch):
    from shelly_analyzer.services import energy_balance as eb
    from shelly_analyzer.services import month_compare as mc

    def review(prev_share):
        def fig(db, cfg, s, e, **kw):
            n = (e - s) // 3600
            if datetime.fromtimestamp(s, TZ).year == 2025:
                n = int(n * prev_share)
            return {**dict.fromkeys(mc.METRICS), "consumption_kwh": n * 0.1,
                    "hours": {"grid": 0, "pv": 0, "circuits": n}}
        monkeypatch.setattr(yr, "_window_figures", fig)
        monkeypatch.setattr(eb, "report_consumption",
                            lambda *a, **k: SimpleNamespace(hours_total={}, kwh_by_key={}))
        return yr.compute_year_review(None, None, datetime(2026, 12, 30, 10, tzinfo=TZ),
                                      2026, unit_price=0.3)

    assert review(0.16)["compare"] is None
    row = review(1.0)["compare"]["rows"][0]
    assert row["metric"] == "consumption_kwh" and abs(row["delta"]) < 0.1
