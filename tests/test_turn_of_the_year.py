"""The money and energy figures around the turn of the year.

Every calendar period (today, week, month, year, last month) is read with the
clock frozen on 31 December, 1 January and 2 January and compared with sums
formed here straight from the hours that were written: an almost empty new year
must not show the old one's figures, "last month" in January is the December of
the year before, and a week may lie in two years. Battery and grid carry their
real sign (charging/import positive, discharging/export negative).
"""
import datetime as _dt
import os
import sys
import time
from dataclasses import replace
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

TZ = ZoneInfo("Europe/Berlin")
REAL = _dt.datetime
REAL_DATE = _dt.date
MOMENTS = {
    "new-years-eve-afternoon": REAL(2026, 12, 31, 15, 30, tzinfo=TZ),
    "new-years-eve-last-hour": REAL(2026, 12, 31, 23, 30, tzinfo=TZ),
    "new-year-first-hour": REAL(2027, 1, 1, 0, 30, tzinfo=TZ),
    "new-year-before-sunrise": REAL(2027, 1, 1, 4, 20, tzinfo=TZ),
    "new-year-afternoon": REAL(2027, 1, 1, 15, 30, tzinfo=TZ),
    "second-of-january": REAL(2027, 1, 2, 15, 30, tzinfo=TZ),
}


# The hours that exist at all: last winter and this one, nothing in between.
RECORDED = ((REAL(2025, 11, 1, tzinfo=TZ).timestamp(), REAL(2026, 1, 12, tzinfo=TZ).timestamp()),
            (REAL(2026, 11, 1, tzinfo=TZ).timestamp(), float("inf")))
CONSUMER = "demo1"


def hour_figures(ts):
    """What the house did in this hour: (pv, grid signed, battery signed)."""
    t = REAL.fromtimestamp(ts, TZ)
    # No two neighbouring days alike, and the two winters clearly apart.
    f = (1.0 + 0.07 * (t.toordinal() % 11)) * (0.5 if ts < REAL(2026, 6, 1, tzinfo=TZ).timestamp() else 1.0)
    if 10 <= t.hour < 14:       # 0.4 to the house, 0.5 into the battery, 0.3 fed in
        return 1.2 * f, -0.3 * f, 0.5 * f
    if 17 <= t.hour < 21:       # the battery carries most of the evening
        return 0.0, 0.1 * f, -0.4 * f
    return 0.0, 0.25 * f, 0.0


def expected(start, end):
    """Figures of [start, end), one hour at a time, without any app code."""
    out = dict(pv=0.0, imp=0.0, exp=0.0, charge=0.0, discharge=0.0, served=0.0)
    for ts in range(int(start.timestamp()), int(end.timestamp()), 3600):
        if not any(a <= ts < b for a, b in RECORDED):
            continue
        pv, grid, bat = hour_figures(ts)
        out["pv"] += pv
        out["imp"] += max(0.0, grid)
        out["exp"] += max(0.0, -grid)
        out["charge"] += max(0.0, bat)
        out["discharge"] += max(0.0, -bat)
        out["served"] += pv - max(0.0, -grid) - max(0.0, bat) + max(0.0, -bat)
    return out


def periods(now):
    day = REAL(now.year, now.month, now.day, tzinfo=TZ)
    month = day.replace(day=1)
    before = (REAL(now.year - 1, 12, 1, tzinfo=TZ) if now.month == 1
              else REAL(now.year, now.month - 1, 1, tzinfo=TZ))
    return {"today": (day, now), "week": (day - _dt.timedelta(days=now.weekday()), now),
            "month": (month, now), "year": (REAL(now.year, 1, 1, tzinfo=TZ), now),
            "last_month": (before, month)}


def freeze(monkeypatch, now):
    """Stop the clock for the app: time.time, datetime.now/today, date.today."""
    class _Meta(type):
        def __instancecheck__(cls, obj):
            return isinstance(obj, REAL)

    class _DateMeta(type):
        def __instancecheck__(cls, obj):
            return isinstance(obj, REAL_DATE)

    class Frozen(REAL, metaclass=_Meta):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz) if tz else now.replace(tzinfo=None)

        @classmethod
        def today(cls):
            return now.replace(tzinfo=None)

        @classmethod
        def utcnow(cls):
            return now.astimezone(_dt.timezone.utc).replace(tzinfo=None)

    class FrozenDate(REAL_DATE, metaclass=_DateMeta):
        @classmethod
        def today(cls):
            return REAL_DATE(now.year, now.month, now.day)

    began = time.monotonic()
    monkeypatch.setattr(time, "time", lambda: now.timestamp() + time.monotonic() - began)
    monkeypatch.setattr(_dt, "datetime", Frozen)
    monkeypatch.setattr(_dt, "date", FrozenDate)
    for name, mod in list(sys.modules.items()):
        if name.startswith("shelly_analyzer"):
            for attr, val in list(vars(mod).items()):
                if val is REAL:
                    monkeypatch.setattr(mod, attr, Frozen)
                elif val is REAL_DATE:
                    monkeypatch.setattr(mod, attr, FrozenDate)


@pytest.fixture(scope="module", params=list(MOMENTS), ids=list(MOMENTS))
def recorded(request, tmp_path_factory):
    import pandas as pd
    from shelly_analyzer.io.config import load_config, save_config
    from shelly_analyzer.io.storage import Storage
    from shelly_analyzer.services.demo import (
        DEMO_BATTERY_KEY, DEMO_GRID_KEY, DEMO_PV_KEY, default_demo_devices)

    now, tmp = MOMENTS[request.param], tmp_path_factory.mktemp("turn")
    st = Storage(tmp / "data")
    hours = [ts for a, b in RECORDED for ts in range(int(a), int(min(b, now.timestamp())), 3600)]
    series = {DEMO_PV_KEY: [hour_figures(ts)[0] for ts in hours],
              DEMO_GRID_KEY: [hour_figures(ts)[1] for ts in hours],
              DEMO_BATTERY_KEY: [hour_figures(ts)[2] for ts in hours],
              CONSUMER: [0.1] * len(hours)}
    for key, kwh in series.items():
        st.db.insert_dataframe(key, pd.DataFrame({
            "timestamp": pd.to_datetime(hours, unit="s"),
            "total_power": [v * 1000.0 for v in kwh], "energy_kwh": kwh}))
    path = tmp / "config.json"
    path.write_text('{"devices": []}')
    cfg = load_config(path)
    cfg = replace(cfg, devices=[d for d in default_demo_devices() if d.key in (DEMO_GRID_KEY, CONSUMER)],
                  solar=replace(cfg.solar, enabled=True, grid_meter_device_key=DEMO_GRID_KEY,
                                pv_production_device_key=DEMO_PV_KEY,
                                battery_device_key=DEMO_BATTERY_KEY))
    save_config(cfg, path)
    return now, st, path


@pytest.fixture
def house(recorded, monkeypatch):
    from shelly_analyzer.io.config import load_config
    from shelly_analyzer.services import month_compare, solar_forecast, solar_overview, year_review  # noqa: F401
    from shelly_analyzer.web.action_dispatch import ActionDispatcher

    now, st, path = recorded
    d = ActionDispatcher(load_config(path), st, None, out_dir=path.parent, cfg_path=path, lang="en")
    year_review._CACHE.clear()
    monkeypatch.setattr(solar_forecast, "_fetch_irradiance", lambda *a, **k: None)   # no network here
    freeze(monkeypatch, now)
    return d, now


def _close(got, want, what, tol=0.02):
    assert got is not None and abs(got - want) <= tol, f"{what}: shows {got}, the hours say {want:.3f}"


def test_costs_and_savings_of_every_period(house):
    d, now = house
    out = d.dispatch("costs", {})
    assert out.get("ok") and out.get("balance_present"), out.get("error")
    price = d.dispatch("solar", {"period": "today"})["unit_price"]
    for name, (a, b) in periods(now).items():
        want, got = expected(a, b), out["balance"][name]
        _close(got["pv_production_kwh"], want["pv"], f"{name} PV")
        _close(got["grid_import_kwh"], want["imp"], f"{name} import")
        _close(got["grid_export_kwh"], want["exp"], f"{name} feed-in")
        _close(got["battery_discharge_kwh"], want["discharge"], f"{name} discharge")
        _close(got["served_kwh"], want["served"], f"{name} served")
        _close(got["savings_eur"], want["served"] * price, f"{name} savings")
        _close(got["grid_import_eur"], want["imp"] * price, f"{name} grid cost")

    # The consumer's CO₂ carries the solar share of its hours in every period,
    # also where the period reaches back into the old year.
    from shelly_analyzer.services.energy_balance import build_supply_chain
    dev = next(x for x in out["devices"] if x["key"] == CONSUMER)
    for name, (a, b) in periods(now).items():
        s, e = int(a.timestamp()), int(b.timestamp())
        chain = build_supply_chain(d.storage.db, d.cfg, s, e)
        grams = chain.device_grams({h: 0.1 for h in range(s, e, 3600)
                                    if any(x <= h < y for x, y in RECORDED)})["g"]
        _close(dev[name + "_co2_kg"], grams / 1000.0, f"{name} CO2")


def test_the_solar_tab_says_the_same(house):
    d, now = house
    for name, (a, b) in periods(now).items():
        if name == "last_month":
            continue
        sol, want = d.dispatch("solar", {"period": name}), expected(a, b)
        assert sol.get("configured"), sol
        _close(sol["served_kwh"], want["served"], f"{name} served")
        _close(sol["savings_eur"], want["served"] * sol["unit_price"], f"{name} savings")


def test_month_compare_and_year_review(house):
    d, now = house
    cut = now.replace(minute=0)
    rows = {r["metric"]: r for r in d.dispatch("month_compare", {}).get("rows", [])}
    year = d.dispatch("year_review", {})
    assert year["year"] == now.year
    start = REAL(now.year, now.month, 1, tzinfo=TZ)
    if cut == start:            # the first hour of the year: nothing complete to show yet
        assert not year["has_data"]
        assert all(r["current"] is None for r in rows.values()), rows
        return
    want = expected(start, cut)
    _close(rows["consumption_kwh"]["current"], want["served"] + want["imp"], "month so far")
    if want["pv"] > 0:
        _close(rows["production_kwh"]["current"], want["pv"], "month so far PV")
    back = (start.replace(year=now.year - 1), cut.replace(year=now.year - 1))
    was = expected(*back)
    _close(rows["consumption_kwh"]["previous_year"], was["served"] + was["imp"], "same month last year")
    y0 = REAL(now.year, 1, 1, tzinfo=TZ)
    so_far = expected(y0, cut)
    _close(year["totals"]["consumption_kwh"], so_far["served"] + so_far["imp"], "year so far", 0.05)
    if now.year == 2027:
        row = {r["metric"]: r for r in year["compare"]["rows"]}["consumption_kwh"]
        _close(row["previous"], was["served"] + was["imp"], "same stretch of last year")


def test_last_year_is_whole_and_ends_at_midnight(house):
    d, now = house
    if now.year != 2027:
        pytest.skip("2026 is still running")
    got = d.dispatch("year_review", {"year": 2026})
    want = expected(REAL(2026, 1, 1, tzinfo=TZ), REAL(2027, 1, 1, tzinfo=TZ))
    _close(got["totals"]["production_kwh"], want["pv"], "2026 PV", 0.05)
    _close(got["totals"]["consumption_kwh"], want["served"] + want["imp"], "2026 consumption", 0.05)
    assert got["months"][-1]["month"] == 12


def test_a_tenant_is_not_billed_for_the_hour_after_the_period(tmp_path):
    import pandas as pd
    from shelly_analyzer.io.storage import Storage
    from shelly_analyzer.services.demo import default_demo_devices
    from shelly_analyzer.services.tenant import TenantDef, generate_tenant_bills

    st = Storage(tmp_path / "data")
    first = int(REAL(2026, 11, 20).timestamp())
    hours = list(range(first, int(REAL(2027, 1, 10).timestamp()), 3600))
    st.db.insert_dataframe(CONSUMER, pd.DataFrame({
        "timestamp": pd.to_datetime(hours, unit="s"),
        "total_power": [1000.0] * len(hours), "energy_kwh": [1.0] * len(hours)}))
    tenant = TenantDef(tenant_id="t", name="Flat", device_keys=[CONSUMER])
    report = generate_tenant_bills(st.db, [tenant], default_demo_devices(),
                                   period_start="2026-12-01", period_end="2027-01-01")
    assert report.bills[0].line_items[0].kwh == 31 * 24
