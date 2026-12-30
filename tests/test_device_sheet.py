# -*- coding: utf-8 -*-
"""Device sheet: figures computed by hand against the module."""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from types import SimpleNamespace
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.services import device_sheet as ds  # noqa: E402
from shelly_analyzer import i18n  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")
NOW = datetime(2026, 12, 20, 10, 30, tzinfo=TZ)


def _hours(start, end, watts):
    out, t = {}, start
    while t < end:
        out[int(t.timestamp())] = watts(t) / 1000.0
        t += timedelta(hours=1)
    return out


def _patch(monkeypatch, hours):
    from shelly_analyzer.services import energy_balance as eb
    monkeypatch.setattr(eb, "consumer_keys", lambda cfg: ["a"])
    monkeypatch.setattr(eb, "consumer_devices", lambda cfg: [SimpleNamespace(key="a", name="Fridge")])
    monkeypatch.setattr(eb, "consumer_hourly", lambda db, cfg, k, s, e: hours)


def test_periods_months_and_previous_year(monkeypatch):
    # 2025: constant 100 W; 2026: 200 W by day, 5 W (standby) from 00:00 to 06:00
    h = _hours(datetime(2025, 1, 1, tzinfo=TZ), datetime(2026, 1, 1, tzinfo=TZ), lambda t: 100)
    h.update(_hours(datetime(2026, 1, 1, tzinfo=TZ), NOW.replace(minute=0), lambda t: 5 if t.hour < 6 else 200))
    _patch(monkeypatch, h)
    r = ds.compute_device_sheet(None, None, "a", NOW, unit_price=0.30)
    assert r["ok"] and r["has_data"] and r["name"] == "Fridge"
    day = r["periods"][0]
    assert day["id"] == "day" and round(day["kwh"], 3) == round(6 * 0.005 + 4 * 0.2, 3)  # 00..09 h
    year = r["periods"][2]
    assert round(sum(m["kwh"] for m in r["months"]), 6) == round(year["kwh"], 6)
    assert year["cost"] == round(year["kwh"] * 0.30, 2)
    # same stretch of 2025: 100 W for the hours up to 20 Dec 10:00
    n = int((NOW.replace(minute=0) - datetime(2026, 1, 1, tzinfo=TZ)).total_seconds() // 3600)
    assert year["prev_kwh"] is not None and abs(year["prev_kwh"] - n * 0.1) < 0.2
    assert year["delta_pct"] is not None
    sb = r["standby"]
    assert sb["share_pct"] is not None and sb["hours"] > 0 and sb["limit_w"] == 10.0


def test_standby_counts_only_hours_below_limit():
    s = datetime(2026, 12, 1, tzinfo=TZ)
    hrs = {int((s + timedelta(hours=i)).timestamp()): w / 1000.0 for i, w in enumerate([5, 9, 10, 300])}
    f = ds.standby_figures(hrs, s, s + timedelta(hours=4))
    assert f["hours"] == 2 and round(f["kwh"], 4) == 0.014 and f["measured_hours"] == 4


def test_unmeasured_is_none_not_zero():
    s = datetime(2026, 12, 1, tzinfo=TZ)
    assert ds.window_sum({}, s, s + timedelta(hours=3)) is None
    assert ds.delta_pct(5.0, None) is None and ds.delta_pct(5.0, 0.0) is None
    assert ds.standby_figures({}, s, s + timedelta(hours=3))["kwh"] is None


def test_unknown_device(monkeypatch):
    _patch(monkeypatch, {})
    assert ds.compute_device_sheet(None, None, "zzz", NOW)["ok"] is False


def test_i18n_all_languages():
    keys = {k for k in i18n._I18N["en"] if k.startswith("web.ds.")}
    assert len(keys) == 12
    for lang, d in i18n._I18N.items():
        assert keys <= set(d), lang


def test_entry_is_in_baseload_list_and_route_exists():
    """The device name in the base-load list opens the sheet; the route is registered."""
    base = os.path.join(os.path.dirname(__file__), "..", "src", "shelly_analyzer")
    js = open(os.path.join(base, "services", "webdash.py"), encoding="utf-8").read()
    a = js.index("function renderBaseload")
    b = js.index("function renderDeviceSheet")
    assert "openDeviceSheet(" in js[a:b]
    assert js.count("onclick=\"openDeviceSheet(") == 1
    assert "min-width:44px;min-height:44px;line-height:44px\" onclick=\"openDeviceSheet(" in js
    api = open(os.path.join(base, "web", "blueprints", "api_data.py"), encoding="utf-8").read()
    assert '"/api/device_sheet"' in api


def test_baseload_devices_carry_key(monkeypatch):
    from shelly_analyzer.services import baseload as bl
    from shelly_analyzer.services import energy_balance as eb
    now = datetime(2026, 12, 20, 10, tzinfo=TZ)
    hrs = {}
    for day in range(1, 8):
        for h in (2, 3, 4):
            hrs[int(datetime(2026, 12, day, h, tzinfo=TZ).timestamp())] = 0.1
    monkeypatch.setattr(eb, "consumer_keys", lambda cfg: ["a"])
    monkeypatch.setattr(eb, "consumer_devices", lambda cfg: [SimpleNamespace(key="a", name="Fridge")])
    monkeypatch.setattr(eb, "consumer_hourly", lambda db, cfg, k, s, e: hrs)
    r = bl.compute_baseload(None, None, now, unit_price=0.3)
    assert r["devices"][0]["key"] == "a"


def test_device_pane_has_a_tab_loader():
    """Without an entry in the loader map the pane opens but is never filled."""
    base = os.path.join(os.path.dirname(__file__), "..", "src", "shelly_analyzer")
    js = open(os.path.join(base, "services", "webdash.py"), encoding="utf-8").read()
    a = js.index("var _TAB_LOADER_NAMES")
    assert "device:'loadDeviceSheet'" in js[a:js.index("function _tabLoaderFor", a)]
    assert "async function loadDeviceSheet" in js
