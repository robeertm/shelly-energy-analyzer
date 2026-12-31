# -*- coding: utf-8 -*-
"""Advisor tips in the language of the app; goals only from periods measured in full.

Invented installation with a constant load per hour: every figure can be worked
out by hand.
"""
from __future__ import annotations

import re
import sys
import time
import types
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from shelly_analyzer import i18n  # noqa: E402
from shelly_analyzer.services import ai_advisor, gamification  # noqa: E402

LANGS = i18n.LANGS
H = 3600
UNIT = 0.30


@pytest.fixture(autouse=True)
def _berlin(monkeypatch):
    monkeypatch.setenv("TZ", "Europe/Berlin")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def _ts(y, m, d, h=0):
    return int(datetime(y, m, d, h).timestamp())


class _DB:
    def __init__(self, series, temp=None, prices=None):
        self.series, self.temp, self.prices = series, temp, prices

    def query_hourly(self, key, start_ts=None, end_ts=None, compensate=True):
        rows = sorted((h, k, k * 1000.0, k * 1000.0) for h, k in self.series.get(key, {}).items()
                      if (start_ts is None or h >= start_ts) and (end_ts is None or h <= end_ts))
        return pd.DataFrame(rows, columns=["hour_ts", "kwh", "avg_power_w", "max_power_w"])

    def query_samples(self, *a, **k):
        return pd.DataFrame(columns=["timestamp", "total_power"])

    def query_weather(self, a, b):
        return pd.DataFrame({"temp_c": [self.temp]} if self.temp is not None else {"temp_c": []})

    def query_spot_prices(self, zone, a, b):
        return pd.DataFrame([(a + i * H, p) for i, p in enumerate(self.prices or [])],
                            columns=["slot_ts", "price_eur_mwh"])


def _cfg(*keys, lang="en", grid="", spot=False, weather=False, solar=False):
    ns = types.SimpleNamespace
    return ns(
        solar=ns(enabled=solar, grid_meter_device_key=grid, pv_meter_device_key="", pv_production_device_key="",
                 battery_device_key="", grid_display_device_key="", feed_in_tariff_eur_per_kwh=0.0),
        pv_source=ns(enabled=False), tenant=ns(enabled=False, tenants=[]),
        battery=ns(capacity_kwh=0.0, efficiency_pct=95.0, device_key=""),
        co2=ns(bidding_zone="DE_LU", enabled=False), weather=ns(enabled=weather),
        spot_price=ns(enabled=spot, bidding_zone="DE-LU"),
        pricing=ns(co2_intensity_g_per_kwh=380.0, electricity_price_eur_per_kwh=UNIT, unit_price_gross=lambda: UNIT),
        gamification=ns(weekly_goal_kwh=0.0, monthly_goal_kwh=0.0),
        advisor=ns(use_llm=False), ui=ns(language=lang),
        devices=[ns(key=k, name=k.title(), parent="", subtract_from_parent_display=False,
                    deduct_from_parent=False, kind="em", phases=3) for k in keys])


# ── advisor ─────────────────────────────────────────────────────────────────

def _all_tips(monkeypatch, lang):
    """Every kind of tip there is."""
    now = int(time.time()) // H * H
    monkeypatch.setattr(ai_advisor.time, "time", lambda: now + 600)
    out = {}
    for name, recent, temp, on in (("up", 1.5, -3.5, False), ("down", 0.5, 31.0, True)):
        series = {t: 1.0 for t in range(now - 90 * 24 * H, now - 30 * 24 * H, H)}
        series.update({t: recent for t in range(now - 30 * 24 * H, now, H)})
        db = _DB({"house": series}, temp=temp, prices=[100.0, 20.0, 250.0])
        for tip in ai_advisor.RuleBasedAdvisor().generate_tips(db, _cfg("house", lang=lang, weather=True, spot=on, solar=on)):
            out[f"{name}:{tip.category}:{tip.icon}"] = tip
    return out


def _words(text):
    return re.sub(r"[\d.,+−%\s ]+", " ", text)


def test_every_kind_of_tip_is_said_in_english(monkeypatch):
    tips = _all_tips(monkeypatch, "en")
    said = " | ".join(t.title for t in tips.values())
    for part in ("Standby consumption: House", "cheapest hours", "rising (+50%)", "falling (−50%)", "Cold outside",
                 "Hot outside", "dynamic electricity prices", "solar monitoring"):
        assert part in said, part


@pytest.mark.parametrize("lang", [x for x in LANGS if x != "en"])
def test_no_english_and_no_raw_key_is_left(monkeypatch, lang):
    english, own = _all_tips(monkeypatch, "en"), _all_tips(monkeypatch, lang)
    assert own.keys() == english.keys()
    for k, tip in own.items():
        for part in ("title", "description"):
            text = getattr(tip, part)
            assert _words(text) != _words(getattr(english[k], part)), (lang, k, text)
            assert "advisor.tip" not in text and "{" not in text, (lang, k, text)


def test_figures_follow_the_language(monkeypatch):
    tip = next(t for t in _all_tips(monkeypatch, "de").values() if "steigt" in t.title)
    assert tip.title == "Verbrauch steigt (+50 %)"
    assert "1.080 kWh" in tip.description and "720 kWh" in tip.description
    assert tip.potential_savings_eur == pytest.approx((1080 - 720) * UNIT * 12)


def test_the_standby_tip_appears_with_its_cost(monkeypatch):
    """1 kW day and night: 8760 kWh a year. (The call used to fail unseen, and the tip never came.)"""
    now = int(time.time()) // H * H
    db = _DB({"house": {t: 1.0 for t in range(now - 40 * 24 * H, now, H)}})
    (tip,) = ai_advisor.RuleBasedAdvisor()._standby_tips(db, _cfg("house"))
    assert tip.potential_savings_eur == pytest.approx(8760 * UNIT, rel=0.02)
    assert "1,000 W" in tip.description


def test_the_grid_meter_is_no_standby_appliance():
    now = int(time.time()) // H * H
    on = {t: 1.0 for t in range(now - 40 * 24 * H, now, H)}
    tips = ai_advisor.RuleBasedAdvisor()._standby_tips(_DB({"grid": on, "house": on}), _cfg("grid", "house", grid="grid"))
    assert [t.title for t in tips] == ["Standby consumption: House"]


@pytest.mark.parametrize("lang", LANGS)
def test_the_language_model_is_asked_in_the_language_of_the_app(lang):
    prompt = ai_advisor.LlmAdvisor(None, lang)._build_prompt([], "")
    assert f"in {ai_advisor.LANGUAGE_NAMES[lang]})" in prompt


# ── goals ───────────────────────────────────────────────────────────────────

NOW = _ts(2026, 6, 18, 12)          # a Thursday; the week began on Monday the 15th
WEEK, MONTH = _ts(2026, 6, 15), _ts(2026, 6, 1)


def _goals(monkeypatch, series, *, at=NOW, cfg=None):
    monkeypatch.setattr(gamification.time, "time", lambda: at)
    return gamification.get_gamification_status(_DB({"house": series}), cfg or _cfg("house"))


def test_goal_from_periods_measured_in_full(monkeypatch):
    g = _goals(monkeypatch, {t: 1.0 for t in range(_ts(2026, 4, 1), NOW, H)})
    w, m = g["weekly_goal"], g["monthly_goal"]
    # four weeks of 168 kWh, 31 days of 24 kWh, each less 10 %
    assert (w["target_kwh"], m["target_kwh"]) == (round(168 * 0.9, 1), round(744 * 0.9, 1))
    assert (w["actual_kwh"], m["actual_kwh"]) == (84.0, 17 * 24 + 12)
    # half a week gone: half of the goal is due, 75.6 kWh; 84 were used
    assert not w["achieved"] and w["saved_kwh"] == 0 and g["savings_eur"]["weekly"] == 0


def test_on_track_counts_only_the_part_that_is_due(monkeypatch):
    series = {t: 1.0 for t in range(_ts(2026, 4, 1), WEEK, H)}
    series.update({t: 0.5 for t in range(WEEK, NOW, H)})
    g = _goals(monkeypatch, series)
    w = g["weekly_goal"]
    assert w["achieved"] and w["actual_kwh"] == 42.0
    assert w["saved_kwh"] == pytest.approx(151.2 / 2 - 42, abs=0.05)
    assert g["savings_eur"]["weekly"] == pytest.approx((151.2 / 2 - 42) * UNIT, abs=0.02)


def test_monday_morning_has_saved_next_to_nothing(monkeypatch):
    g = _goals(monkeypatch, {t: 0.5 for t in range(_ts(2026, 4, 1), WEEK + 2 * H, H)}, at=WEEK + 2 * H)
    assert g["weekly_goal"]["saved_kwh"] <= 1.0 and g["savings_eur"]["weekly"] < 0.5


def test_a_partly_measured_week_makes_no_goal(monkeypatch):
    """Recording began three days before this week: no full week, no full month."""
    g = _goals(monkeypatch, {t: 1.0 for t in range(WEEK - 72 * H, NOW, H)})
    for goal in (g["weekly_goal"], g["monthly_goal"]):
        assert goal["target_kwh"] is None and not goal["achieved"] and goal["progress_pct"] == 0
    assert g["savings_eur"]["weekly"] == g["savings_eur"]["monthly"] == 0
    assert all(w["target"] is None for w in g["weekly_history"])


def test_only_the_full_weeks_count(monkeypatch):
    """Ten days of history: last week in full, three days of the one before."""
    g = _goals(monkeypatch, {t: 1.0 for t in range(WEEK - 10 * 24 * H, NOW, H)})
    assert g["weekly_goal"]["target_kwh"] == round(168 * 0.9, 1)
    assert g["monthly_goal"]["target_kwh"] is None


def test_no_history_invents_nothing(monkeypatch):
    g = _goals(monkeypatch, {})
    assert g["weekly_goal"]["target_kwh"] is None and g["monthly_goal"]["target_kwh"] is None
    assert g["daily_target_kwh"] == 0 and g["unlocked_count"] == 0


def test_an_own_goal_needs_no_history(monkeypatch):
    cfg = _cfg("house")
    cfg.gamification.weekly_goal_kwh = 100.0
    assert _goals(monkeypatch, {}, cfg=cfg)["weekly_goal"]["target_kwh"] == 100.0


def test_the_first_hour_of_the_next_period_is_not_counted():
    db = _DB({"house": {WEEK - H: 1.0, WEEK: 5.0}})
    assert gamification.GoalsEngine()._sum_kwh(db, ["house"], WEEK - 7 * 24 * H, WEEK) == 1.0


def test_the_grid_meter_is_not_added_to_the_circuits():
    assert gamification.goal_keys(_cfg("grid", "house", grid="grid")) == ["house"]
    assert gamification.goal_keys(_cfg("grid", grid="grid")) == ["grid"]


def test_saver_badge_compares_like_with_like(monkeypatch):
    """The same load as last week is no saving, however little of the week has passed."""
    g = _goals(monkeypatch, {t: 1.0 for t in range(_ts(2026, 4, 1), NOW, H)})
    badge = {b["badge_id"]: b for b in g["badges"]}["saver_10"]
    assert not badge["unlocked"] and badge["value"] == 0


@pytest.mark.parametrize("lang", LANGS)
def test_goal_words_in_every_language(lang):
    own, en = i18n._I18N[lang], i18n._I18N["en"]
    for key in ("web.goals.none_week", "web.goals.none_month", "web.goals.achieved"):
        assert own[key].strip() and (lang == "en" or own[key] != en[key]), (lang, key)
