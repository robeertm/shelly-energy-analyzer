"""One rule for "savings".

Previously the Costs tab booked PV that went INTO the battery as saved money
(production − feed-in, × tariff) while the Solar tab counted only what actually
served loads (PV used directly + battery discharge). On the same installation
and day that read 2.11 € saved in one tab and 0.71 € in the other.

The rule now, in ``energy_balance.solar_savings``: savings = (PV used directly +
battery discharge) × tariff. Battery charging counts when it is discharged, not
when it is charged. Both tabs read it; this file pins the rule on a hand-made
charge/discharge day, then checks Costs = Solar on the demo installation, and
that the legacy /api/sankey is the energy-flow answer (no self-loop).
"""
import os
import sys
import tempfile
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.services.energy_balance import (  # noqa: E402
    HourMix, solar_savings, solar_served_kwh)

H = 3600


def _hour(pv=0.0, ge=0.0, gi=0.0, bch=0.0, bdis=0.0):
    """One hour of the supply chain, split exactly as build_supply_chain does."""
    pv_after_export = max(0.0, pv - ge)
    bch_pv = min(bch, pv_after_export)
    bch_grid = max(0.0, bch - bch_pv)
    direct = max(0.0, pv_after_export - bch_pv)
    gi_load = max(0.0, gi - bch_grid)
    return HourMix(ci=400.0, gi=gi, ge=ge, pv=pv, bch=bch, bdis=bdis, pv_direct=direct,
                   bch_pv=bch_pv, bch_grid=bch_grid, gi_load=gi_load,
                   load=direct + gi_load + bdis)


def _charge_discharge_day():
    # 12:00  PV 5 kWh: 2 serve the house, 2 go into the battery, 1 is exported
    # 20:00  the battery gives 1.5 kWh back; the house draws 0.5 from the grid
    return SimpleNamespace(hours={
        12 * H: _hour(pv=5.0, ge=1.0, bch=2.0),
        20 * H: _hour(gi=0.5, bdis=1.5),
    })


def test_battery_charging_counts_when_it_is_discharged_not_when_charged():
    ch = _charge_discharge_day()
    s = solar_savings(ch, 0.30)
    assert abs(s["pv_direct_kwh"] - 2.0) < 1e-9
    assert abs(s["battery_discharge_kwh"] - 1.5) < 1e-9
    assert abs(s["served_kwh"] - 3.5) < 1e-9
    assert abs(s["savings_eur"] - 3.5 * 0.30) < 1e-9          # 1.05 €
    # The old Costs figure: (production − feed-in) × tariff = 4 × 0.30 = 1.20 €,
    # i.e. the 2 kWh charged AND (later) the 1.5 kWh discharged — double counted.
    old_costs = (5.0 - 1.0) * 0.30
    assert abs(old_costs - s["savings_eur"]) > 0.1


def test_the_charge_hour_alone_saves_only_the_direct_pv():
    ch = _charge_discharge_day()
    noon = solar_savings(ch, 0.30, 12 * H, 13 * H)
    evening = solar_savings(ch, 0.30, 20 * H, 21 * H)
    assert abs(noon["savings_eur"] - 2.0 * 0.30) < 1e-9       # charging adds nothing yet
    assert abs(evening["savings_eur"] - 1.5 * 0.30) < 1e-9    # it counts here
    whole = solar_savings(ch, 0.30)
    assert abs(noon["savings_eur"] + evening["savings_eur"] - whole["savings_eur"]) < 1e-9


def test_served_never_goes_negative():
    assert solar_served_kwh(-1.0, -2.0) == 0.0
    assert solar_served_kwh(None, 1.0) == 1.0


# ── the demo installation, through the real dispatcher ───────────────────────

def _demo_dispatcher(tmp: Path, rename_house_to: str = ""):
    from shelly_analyzer.io.config import load_config, save_config
    from shelly_analyzer.io.storage import Storage
    from shelly_analyzer.services.demo import (
        DEMO_BATTERY_KEY, DEMO_GRID_KEY, DEMO_PV_KEY, default_demo_devices,
        ensure_demo_csv, ensure_demo_supply)
    from shelly_analyzer.web.action_dispatch import ActionDispatcher

    st = Storage(tmp / "data")
    devs = default_demo_devices()
    if rename_house_to:
        devs = [replace(d, name=rename_house_to) if d.key == "demo1" else d for d in devs]
    seed = type("D", (), {"seed": 1234, "scenario": "household"})()
    ensure_demo_csv(st, devs, seed, days=9)
    assert ensure_demo_supply(st, seed, days=9) > 100
    cfg_path = tmp / "config.json"
    cfg_path.write_text('{"devices": []}')
    cfg = load_config(cfg_path)
    cfg = replace(cfg, devices=devs,
                  solar=replace(cfg.solar, enabled=True, grid_meter_device_key=DEMO_GRID_KEY,
                                pv_production_device_key=DEMO_PV_KEY,
                                battery_device_key=DEMO_BATTERY_KEY))
    save_config(cfg, cfg_path)
    cfg = load_config(cfg_path)
    return ActionDispatcher(cfg, st, None, out_dir=tmp, cfg_path=cfg_path, lang="en")


def test_costs_and_solar_show_the_same_savings_on_the_demo_installation():
    with tempfile.TemporaryDirectory() as tmp:
        d = _demo_dispatcher(Path(tmp))
        costs = d.dispatch("costs", {})
        assert costs.get("ok") and costs.get("balance_present"), costs.get("error")
        bal = costs["balance"]
        checked = 0
        for period in ("week", "month", "year", "today"):
            sol = d.dispatch("solar", {"period": period})
            sol = sol.get("data", sol)
            assert sol.get("configured"), sol
            b = bal[period]
            assert abs(b["savings_eur"] - sol["savings_eur"]) <= 0.011, (period, b, sol["savings_eur"])
            assert abs(b["served_kwh"] - sol["served_kwh"]) <= 0.002, period
            # the old name carries the same number
            assert b["self_consumption_savings_eur"] == b["savings_eur"]
            # the way it is computed, written out: served × tariff
            assert abs(sol["served_kwh"] * sol["unit_price"] - sol["savings_eur"]) <= 0.011
            # PV that only went into the battery is not in it
            # (only once the period has seen some sun: on the first of a month the
            # month is as short as today, and before sunrise both sides are zero)
            if b.get("battery_charge_kwh", 0) > 0.1 and b["self_consumption_kwh"] > 0.1 and period != "today":
                assert b["savings_eur"] < b["self_consumption_kwh"] * sol["unit_price"] + b["battery_discharge_kwh"] * sol["unit_price"]
            checked += 1
        assert checked == 4


def test_the_legacy_sankey_is_the_energy_flow_and_never_loops():
    with tempfile.TemporaryDirectory() as tmp:
        # A device literally called "House" made the old diagram draw House→House.
        d = _demo_dispatcher(Path(tmp), rename_house_to="House")
        for period in ("today", "week", "month"):
            sk = d.dispatch("sankey", {"period": period})
            ef = d.dispatch("energy_flow", {"period": period})
            assert sk.get("ok") and ef.get("ok"), (sk, ef)
            assert sk["source"] == "energy_flow"
            assert sk["grid_import_kwh"] == ef["sources"]["grid"]
            assert sk["pv_production_kwh"] == ef["sources"]["pv"]
            assert sk["battery_discharge_kwh"] == ef["sources"]["battery"]
            assert sk["battery_charge_kwh"] == ef["sinks"]["battery"]
            assert sk["feed_in_kwh"] == ef["sinks"]["grid"]
            assert sk["total_consumption_kwh"] == ef["house"]["load"]
            link = sk["sankey"]["link"]
            assert all(a != b for a, b in zip(link["source"], link["target"])), "self-loop"
            labels = sk["sankey"]["node"]["label"]
            # the battery arrow carries the energy-flow figure, not a clamped one
            bat = labels.index("Battery") if "Battery" in labels else None
            if bat is not None and ef["sources"]["battery"] > 0.01:
                vals = [v for a, v in zip(link["source"], link["value"]) if a == bat]
                assert abs(sum(vals) - ef["sources"]["battery"]) < 1e-6


def test_a_device_called_house_is_its_own_node():
    """The old diagram identified nodes by name: a meter named "House" became
    the house node itself and drew House→House. Nodes are keyed by role/key now."""
    from shelly_analyzer.services.sankey import sankey_from_flow
    flow = {
        "ok": True, "period": "today",
        "sources": {"pv": 5.0, "battery": 1.5, "grid": 0.5},
        "sinks": {"house": 4.0, "battery": 2.0, "grid": 1.0},
        "flows": [{"from": "pv", "to": "house", "v": 2.0}, {"from": "pv", "to": "battery", "v": 2.0},
                  {"from": "pv", "to": "grid", "v": 1.0}, {"from": "grid", "to": "house", "v": 0.5},
                  {"from": "grid", "to": "battery", "v": 0.0}, {"from": "battery", "to": "house", "v": 1.5}],
        "house": {"load": 4.0},
        "consumers": [{"key": "m1", "name": "House", "kwh": 3.0, "net_of": ["wb"]},
                      {"key": "wb", "name": "Wallbox", "kwh": 1.0, "net_of": []}],
    }
    sk = sankey_from_flow(flow)
    link, labels = sk["sankey"]["link"], sk["sankey"]["node"]["label"]
    assert labels.count("House") == 2
    assert all(a != b for a, b in zip(link["source"], link["target"]))
    assert "Feed-in" in labels and sk["feed_in_kwh"] == 1.0
    assert sk["self_consumption_kwh"] == 4.0          # production − feed-in, as on the Solar tab
    assert sk["battery_discharge_kwh"] == 1.5 and sk["battery_charge_kwh"] == 2.0
    assert sk["net_of_children"] == ["wb"]
    assert "plugs_only" not in sk
    assert sankey_from_flow({"ok": False, "error": "x"}) == {"ok": False, "error": "x"}
