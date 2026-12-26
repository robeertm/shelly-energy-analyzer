# -*- coding: utf-8 -*-
"""Base-load finder: three nights computed by hand against the module."""
from __future__ import annotations

import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.services import baseload as bl  # noqa: E402
from shelly_analyzer import i18n  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")


def _night(day, watts3, hours=(2, 3, 4)):
    return {int(datetime(2026, 12, day, h, tzinfo=TZ).timestamp()): w / 1000.0
            for h, w in zip(hours, watts3)}


def test_three_nights_median_of_02_to_05():
    hrs = {}
    hrs.update(_night(1, (100, 120, 110)))      # median 110
    hrs.update(_night(2, (90, 80, 400)))         # a kettle at 4 a.m.: median 90
    hrs.update(_night(3, (60, 60, 60)))          # 60
    hrs[int(datetime(2026, 12, 3, 12, tzinfo=TZ).timestamp())] = 3.0   # daytime ignored
    got = bl.nightly_watts(hrs, TZ)
    assert {k: round(v, 3) for k, v in got.items()} == {
        "2026-12-01": 110.0, "2026-12-02": 90.0, "2026-12-03": 60.0}


def test_incomplete_night_is_skipped_not_zero():
    hrs = _night(5, (70, 70), hours=(2, 3))
    assert bl.nightly_watts(hrs, TZ) == {}


def test_month_series_median_per_month():
    s = bl.month_series({"2026-11-01": 100.0, "2026-11-02": 120.0, "2026-11-03": 80.0,
                         "2026-12-01": 50.0})
    assert s == [{"month": "2026-11", "watts": 100.0, "nights": 3},
                 {"month": "2026-12", "watts": 50.0, "nights": 1}]


def test_i18n_all_languages():
    keys = {k for k in i18n._I18N["en"] if k.startswith("web.bl.")}
    assert len(keys) == 9
    for lang, d in i18n._I18N.items():
        assert keys <= set(d), lang


def test_compute_house_and_devices(monkeypatch):
    from types import SimpleNamespace
    from shelly_analyzer.services import energy_balance as eb
    now = datetime(2026, 12, 20, 10, tzinfo=TZ)
    data = {"a": {}, "b": {}}
    for day in range(1, 8):
        data["a"].update(_night(day, (100, 100, 100)))   # 100 W
        data["b"].update(_night(day, (3, 3, 3)))         # 3 W: below the list limit
    monkeypatch.setattr(eb, "consumer_keys", lambda cfg: ["a", "b"])
    monkeypatch.setattr(eb, "consumer_devices", lambda cfg: [SimpleNamespace(key="a", name="Fridge"),
                                                              SimpleNamespace(key="b", name="Clock")])
    monkeypatch.setattr(eb, "consumer_hourly", lambda db, cfg, k, s, e: data[k])
    r = bl.compute_baseload(None, None, now, unit_price=0.30)
    assert r["has_data"] and r["current_w"] == 103.0
    assert [d["name"] for d in r["devices"]] == ["Fridge"]
    assert r["annual_kwh"] == round(103 * 8.76) and r["months"][-1]["month"] == "2026-12"
