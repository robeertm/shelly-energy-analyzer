# -*- coding: utf-8 -*-
"""Solar surplus card: a test month computed by hand against the module.

June 2026, every day the same draw: 0.2 kWh import in the hours 0-8, 0.5 kWh
in 16-23, but 2.0 kWh at 19 h (washer 1.5) and 3.5 kWh at 20 and 21 h (car 3.0
each).  Days 1-20 are sunny (1.0 kWh surplus in each hour 9-15 = 7.0 kWh),
days 21-30 dull (nothing fed in).

    per sunny day   washer      car     together
    movable          1.5 kWh    6.0 kWh   7.5 kWh
    surplus                               7.0 kWh
    moved            1.4 kWh    5.6 kWh   7.0 kWh
    month (x 20)      28 kWh    112 kWh   140 kWh
    at 0.35-0.08     7.56 EUR  30.24 EUR  37.80 EUR
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.services import surplus_profile as sp  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")
ROOT = Path(__file__).resolve().parents[1]


def _month():
    grid, washer, car = {}, {}, {}
    t = datetime(2026, 6, 1, tzinfo=TZ)
    while t.month == 6:
        h, ts = t.hour, int(t.timestamp())
        if 9 <= h <= 15:
            grid[ts] = -1.0 if t.day <= 20 else 0.0
        else:
            grid[ts] = {19: 2.0, 20: 3.5, 21: 3.5}.get(h, 0.2 if h < 9 else 0.5)
        if h == 19:
            washer[ts] = 1.5
        if h in (20, 21):
            car[ts] = 3.0
        t += timedelta(hours=1)
    return grid, {"washer": washer, "car": car}


def test_month_computed_by_hand():
    grid, cons = _month()
    e = sp.estimate_shift(grid, cons, TZ, 0.35, 0.08)
    assert e["days"] == 30
    assert e["surplus_kwh"] == 140.0
    assert e["movable_kwh"] == 225.0            # 30 days x 7.5, also the dull ones
    assert e["shift_kwh"] == 140.0
    assert e["saved_eur"] == 37.80
    assert e["devices"]["washer"] == {"kwh": 45.0, "shift_kwh": 28.0, "saved_eur": 7.56}
    assert e["devices"]["car"] == {"kwh": 180.0, "shift_kwh": 112.0, "saved_eur": 30.24}


def test_profile_of_the_month():
    grid, _ = _month()
    june = sp.build_profile(grid, TZ)[5]
    assert june["days"] == 30
    assert june["hours"][12] == pytest.approx(20 / 30, abs=0.001)
    assert june["hours"][19] == 0.0
    assert june["per_day_kwh"] == pytest.approx(140 / 30, abs=0.01)
    assert june["window"] == {"from": 9, "to": 12, "kwh": 2.0}
    assert sp.build_profile(grid, TZ)[0]["hours"] is None


def test_only_bought_energy_is_movable_and_short_days_do_not_count():
    day = datetime(2026, 6, 1, tzinfo=TZ)
    grid = {int((day + timedelta(hours=h)).timestamp()): (-2.0 if h == 12 else 0.1) for h in range(24)}
    # the consumer runs while the sun already supplies it: nothing to move
    own = {int((day + timedelta(hours=12)).timestamp()): 3.0}
    assert sp.estimate_shift(grid, {"a": own}, TZ, 0.3, 0.08)["shift_kwh"] == 0.0
    few = dict(list(grid.items())[:10])
    assert sp.estimate_shift(few, {"a": own}, TZ, 0.3, 0.08)["days"] == 0


def test_marks_are_kept(tmp_path):
    assert sp.load_marks(tmp_path) == []
    sp.set_mark(tmp_path, "a", True)
    sp.set_mark(tmp_path, "b", True)
    sp.set_mark(tmp_path, "a", False)
    assert sp.load_marks(tmp_path) == ["b"]
    (tmp_path / sp.MARKS_FILE).write_text("[broken", encoding="utf-8")
    assert sp.load_marks(tmp_path) == []


def test_marked_plug_behind_marked_meter_counts_once(monkeypatch):
    from shelly_analyzer.services import energy_balance as eb

    series = {"house": {0: 5.0}, "room": {0: 3.0}, "plug": {0: 2.0}}
    monkeypatch.setattr(eb, "_series_map", lambda db, k, s, e: dict(series[k]))
    cfg = SimpleNamespace(devices=[SimpleNamespace(key="house", parent=""),
                                   SimpleNamespace(key="room", parent="house"),
                                   SimpleNamespace(key="plug", parent="room")])
    out = sp.marked_series(None, cfg, ["house", "room", "plug"], 0, 10)
    assert (out["house"][0], out["room"][0], out["plug"][0]) == (2.0, 1.0, 2.0)
    assert sp.marked_series(None, cfg, ["house", "plug"], 0, 10)["house"][0] == 3.0


def _app(tmp_path):
    from shelly_analyzer.web import create_app

    cfg = tmp_path / "config.json"
    cfg.write_text(json.dumps({
        "devices": [
            {"key": "grid", "name": "Grid", "host": "192.0.2.10", "kind": "em"},
            {"key": "washer", "name": "Washer", "host": "192.0.2.11", "kind": "switch"},
        ],
        "solar": {"enabled": True, "grid_meter_device_key": "grid"},
        "ui": {"language": "de"},
    }), encoding="utf-8")
    return create_app(str(cfg))


def test_routes_mark_and_unmark(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    app = _app(tmp_path)
    c = app.test_client()
    d = c.get("/api/surplus").get_json()
    assert d["ok"] and d["available"] is False and d["reason"] == "no_data"
    assert c.post("/api/surplus/shiftable", data="key=washer").status_code == 400
    assert c.post("/api/surplus/shiftable", json={"key": "grid", "on": True}).status_code == 400
    assert c.post("/api/surplus/shiftable", json={"key": "washer", "on": True}).status_code == 200
    base = app.extensions["state"].storage.base_dir
    assert sp.load_marks(base) == ["washer"]
    r = c.get("/static/surplus.js")
    assert r.status_code == 200 and b"loadSurplus" in r.data
    page = c.get("/").data.decode("utf-8")
    assert 'id="surplus-card"' in page
    assert "seaUrl('/static/surplus.js')" in page and "<\\/script>');</script>" in page


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_card_script_parses():
    subprocess.run(["node", "--check", str(ROOT / "src/shelly_analyzer/web/static/surplus.js")], check=True)
