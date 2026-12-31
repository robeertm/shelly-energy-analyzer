# -*- coding: utf-8 -*-
"""PDF reports and advisor compare only periods measured to a comparable extent.

Invented installation: one or two metered circuits with a constant load per
hour, so every expected figure can be worked out by hand.
"""
from __future__ import annotations

import shutil
import subprocess
import sys
import types
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from reportlab.pdfgen import canvas as pdfcanvas  # noqa: E402

from shelly_analyzer.services import ai_advisor, export  # noqa: E402
from shelly_analyzer.web.background import BackgroundServiceManager  # noqa: E402

TZ = ZoneInfo("Europe/Berlin")
H = 3600
UNIT = 0.30
DAY = date(2026, 3, 10)          # no clock change anywhere near
MONTH = date(2026, 6, 15)        # June against May


def _ts(y, m, d, h=0):
    return int(datetime(y, m, d, h, tzinfo=TZ).timestamp())


def _hours(start, end, kwh):
    return {t: kwh for t in range(start, end, H)}


class _DB:
    def __init__(self, series):
        self.series = series

    def query_hourly(self, key, start_ts=None, end_ts=None, compensate=True):
        rows = sorted((h, k) for h, k in self.series.get(key, {}).items()
                      if (start_ts is None or h >= start_ts) and (end_ts is None or h <= end_ts))
        return pd.DataFrame(rows, columns=["hour_ts", "kwh"])

    def query_samples(self, *a, **k):
        return pd.DataFrame(columns=["ts", "power_w"])


def _cfg(*keys, lang="en"):
    solar = types.SimpleNamespace(
        enabled=False, grid_meter_device_key="", pv_meter_device_key="",
        pv_production_device_key="", battery_device_key="",
        grid_display_device_key="", feed_in_tariff_eur_per_kwh=0.0)
    return types.SimpleNamespace(
        solar=solar,
        pv_source=types.SimpleNamespace(enabled=False),
        tenant=types.SimpleNamespace(enabled=False, tenants=[]),
        battery=types.SimpleNamespace(capacity_kwh=0.0, efficiency_pct=95.0, device_key=""),
        co2=types.SimpleNamespace(bidding_zone="DE_LU", enabled=False),
        spot_price=types.SimpleNamespace(enabled=False, bidding_zone=""),
        pricing=types.SimpleNamespace(co2_intensity_g_per_kwh=380.0,
                                      electricity_price_eur_per_kwh=UNIT,
                                      unit_price_gross=lambda: UNIT),
        ui=types.SimpleNamespace(language=lang),
        devices=[types.SimpleNamespace(
            key=k, name=k.title(), parent="", subtract_from_parent_display=False,
            deduct_from_parent=False, kind="em", phases=3) for k in keys],
    )


def _service(series, *keys, lang="en"):
    svc = BackgroundServiceManager.__new__(BackgroundServiceManager)
    svc.cfg = _cfg(*(keys or ("house",)), lang=lang)
    svc.storage = types.SimpleNamespace(db=_DB(series))
    svc.out_dir = Path("no-chart-here")     # the report PDF only looks for a PNG
    return svc


def _drawn(monkeypatch):
    """Every string that reportlab draws, in order."""
    out = []
    for name in ("drawString", "drawRightString", "drawCentredString"):
        orig = getattr(pdfcanvas.Canvas, name)

        def record(self, x, y, text, *a, _orig=orig, **k):
            out.append(str(text))
            return _orig(self, x, y, text, *a, **k)
        monkeypatch.setattr(pdfcanvas.Canvas, name, record)
    return out


# ── daily report ────────────────────────────────────────────────────────────

def _day_series(first_hour, *, report_kwh=1.5, missing=()):
    start, end = _ts(2026, 3, 10), _ts(2026, 3, 11)
    s = _hours(first_hour, start, 1.0)
    s.update(_hours(start, end, report_kwh))
    s[end] = 100.0                      # the next day's first hour
    for t in missing:
        s.pop(t, None)
    return s


def _daily(series, tmp_path, monkeypatch, *keys, lang="en"):
    svc = _service(series, *keys, lang=lang)
    data = svc._build_daily_data(DAY)
    text = _drawn(monkeypatch)
    assert svc._generate_summary_pdf("daily", data, out=tmp_path / "d.pdf") is not None
    return data, svc._format_daily_text(data), text


def test_daily_complete_recording_compares_the_right_figures(tmp_path, monkeypatch):
    series = {"house": _day_series(_ts(2026, 1, 20))}
    data, message, text = _daily(series, tmp_path, monkeypatch)
    # 24 h each: the next day's first hour belongs to neither of the two
    assert data["total_kwh"] == pytest.approx(36.0)
    assert data["total_prev"] == pytest.approx(24.0)
    assert data["total_same_wd"] == pytest.approx(24.0)
    assert data["avg7_kwh"] == pytest.approx((6 * 24 + 36) / 7, abs=0.01)
    assert data["avg30_kwh"] == pytest.approx((29 * 24 + 36) / 30)
    assert data["no_compare"] == []
    assert data["dev_data"][0]["delta_pct"] == pytest.approx(50.0)
    assert "+50.0%" in text and "+12.00 kWh / +3.60 EUR" in text
    assert not [t for t in text if t.startswith("Not enough data")]
    assert "+50.0%" in message


def test_daily_recording_that_began_mid_previous_day_has_no_comparison(tmp_path, monkeypatch):
    series = {"house": _day_series(_ts(2026, 3, 9, 12))}
    data, message, text = _daily(series, tmp_path, monkeypatch)
    assert data["no_compare"] == ["prev_day", "same_wd", "avg7", "avg30"]
    assert data["total_prev"] == data["total_same_wd"] == data["prev_total_cost"] == 0.0
    assert data["avg7_kwh"] == data["avg30_kwh"] == 0.0
    assert data["dev_data"][0]["delta_pct"] is None and data["biggest_mover"] is None
    assert [d for d, _ in data["last7_days"]] == ["Mon", "Tue"]   # no invented zero days
    page = " ".join(text)
    assert "Not enough data to compare with: previous day, same weekday last week" in page
    assert not [t for t in text if t.startswith(("+", "\u2212")) and ("%" in t or "EUR" in t)]
    assert "%" not in message.split("Devices")[0]


def test_daily_few_missing_hours_keep_the_comparison(tmp_path, monkeypatch):
    missing = (_ts(2026, 3, 9, 3), _ts(2026, 3, 9, 4))
    series = {"house": _day_series(_ts(2026, 1, 20), missing=missing)}
    data, _, text = _daily(series, tmp_path, monkeypatch)
    assert data["total_prev"] == pytest.approx(22.0)
    assert "prev_day" not in data["no_compare"]
    assert data["dev_data"][0]["delta_pct"] == pytest.approx((36 - 22) / 22 * 100)


def test_daily_meter_added_later_has_no_previous_day_of_its_own(tmp_path, monkeypatch):
    series = {"house": _day_series(_ts(2026, 1, 20)),
              "shed": _day_series(_ts(2026, 3, 9, 18))}
    data, _, _ = _daily(series, tmp_path, monkeypatch, "house", "shed")
    by_name = {d["name"]: d for d in data["dev_data"]}
    assert by_name["House"]["delta_pct"] == pytest.approx(50.0)
    assert by_name["Shed"]["delta_pct"] is None
    assert data["biggest_mover"]["name"] == "House"


# ── monthly report ──────────────────────────────────────────────────────────

def _month_series(first_hour, missing=0):
    june = _ts(2026, 6, 1)
    s = _hours(first_hour, june, 1.0)
    s.update(_hours(june, _ts(2026, 7, 1), 1.5))
    s[_ts(2026, 7, 1)] = 100.0
    for i in range(missing):
        s.pop(_ts(2026, 5, 3) + i * H, None)
    return s


def _monthly(series, tmp_path, monkeypatch, lang="en"):
    svc = _service(series, lang=lang)
    data = svc._build_monthly_data(MONTH)
    text = _drawn(monkeypatch)
    assert svc._generate_summary_pdf("monthly", data, out=tmp_path / "m.pdf") is not None
    return data, svc._format_monthly_text(data), text


def test_monthly_complete(tmp_path, monkeypatch):
    data, message, text = _monthly({"house": _month_series(_ts(2026, 4, 1))}, tmp_path, monkeypatch)
    assert data["total_kwh"] == pytest.approx(1080.0)
    assert data["total_prev"] == pytest.approx(744.0)
    assert data["no_compare"] == []
    assert "+45.2%" in text and "+336.00 kWh / +100.80 EUR" in text
    assert "+45.2%" in message


def test_monthly_recording_began_mid_previous_month(tmp_path, monkeypatch):
    data, message, text = _monthly({"house": _month_series(_ts(2026, 5, 15))}, tmp_path,
                                   monkeypatch, lang="de")
    assert data["no_compare"] == ["prev_month"]
    assert data["total_prev"] == data["prev_total_cost"] == 0.0
    assert data["dev_data"][0]["delta_pct"] is None and data["biggest_mover"] is None
    assert "Nicht genug Daten zum Vergleich mit: Vormonat." in text
    assert not [t for t in text if t.startswith("+")]
    assert "Vormonat" not in message


def test_monthly_few_missing_hours(tmp_path, monkeypatch):
    data, _, _ = _monthly({"house": _month_series(_ts(2026, 4, 1), missing=12)}, tmp_path,
                          monkeypatch)
    assert data["no_compare"] == []
    assert data["total_prev"] == pytest.approx(732.0)


def test_monthly_day_by_day_chart_draws_kwh_not_day_numbers(tmp_path, monkeypatch):
    from shelly_analyzer.web import report_pdf

    charts = []
    orig = report_pdf._Doc.stundenprofil

    def record(self, values, *a, **k):
        charts.append(list(values))
        return orig(self, values, *a, **k)
    monkeypatch.setattr(report_pdf._Doc, "stundenprofil", record)
    _monthly({"house": _month_series(_ts(2026, 4, 1))}, tmp_path, monkeypatch)
    assert charts[0] == pytest.approx([36.0] * 30)


# ── the e-mail report PDFs in services/export.py ────────────────────────────

def _mail_data(kind, prev_hours, **kw):
    full = {"grid": 0, "pv": 0, "circuits": 24 if kind == "daily" else 720}
    return export.EmailReportData(
        report_type=kind, period_start=datetime(2026, 6, 1), period_end=datetime(2026, 6, 30),
        totals=[export.ReportTotals(name="House", kwh_total=36.0, cost_eur=10.8,
                                    avg_power_w=1500.0, max_power_w=3000.0)],
        prev_kwh=24.0, prev_cost_eur=7.2, prev_same_weekday_kwh=30.0,
        hours=full, prev_hours={**full, "circuits": prev_hours},
        prev_same_weekday_hours={**full, "circuits": prev_hours}, **kw)


def _mail(kind, data, tmp_path, monkeypatch, lang="en"):
    text = _drawn(monkeypatch)
    build = export.export_pdf_email_daily if kind == "daily" else export.export_pdf_email_monthly
    build(data, tmp_path / (kind + ".pdf"), lang=lang)
    return text


@pytest.mark.parametrize("kind,hours", [("daily", 24), ("monthly", 720)])
def test_mail_pdf_complete_and_small_gap(kind, hours, tmp_path, monkeypatch):
    for have in (hours, int(hours * 0.95)):
        text = _mail(kind, _mail_data(kind, have), tmp_path, monkeypatch)
        assert "+50.0%" in text
        assert "Not enough data to compare" not in text
        if kind == "daily":
            assert "+20.0%" in text
        else:
            assert "(+12.000 kWh, +3.60 EUR)" in text


@pytest.mark.parametrize("kind", ["daily", "monthly"])
def test_mail_pdf_partial_previous_period_shows_neither_percent_nor_money(kind, tmp_path, monkeypatch):
    text = _mail(kind, _mail_data(kind, 10), tmp_path, monkeypatch)
    assert text.count("Not enough data to compare") == (2 if kind == "daily" else 1)
    assert "+50.0%" not in text and "+20.0%" not in text
    assert not [t for t in text if t.startswith("(+")]


def test_mail_pdf_without_measured_hours_compares_nothing(tmp_path, monkeypatch):
    data = _mail_data("daily", 24)
    data.prev_hours = data.prev_same_weekday_hours = {}
    assert _mail("daily", data, tmp_path, monkeypatch).count("Not enough data to compare") == 2


@pytest.mark.parametrize("kind", ["daily", "monthly"])
def test_mail_pdf_headings_follow_the_language(kind, tmp_path, monkeypatch):
    text = " | ".join(_mail(kind, _mail_data(kind, 10), tmp_path, monkeypatch, lang="de"))
    assert "Nicht genug Daten zum Vergleich" in text and "Verbrauch je Gerät" in text
    for english in ("Energy Report", "vs. previous", "Consumption by Device", "Peak", "Avg",
                    "Device Details", "Weekday avg", "Top consumer", "Daily avg"):
        assert english not in text, english


# ── advisor ─────────────────────────────────────────────────────────────────

NOW = _ts(2026, 6, 20, 12)


def _advice(monkeypatch, first_hour, *, recent=1.5, missing=0):
    mid = NOW - 30 * 24 * H
    series = _hours(first_hour, mid, 1.0)
    series.update(_hours(mid, NOW, recent))
    for i in range(missing):
        series.pop(mid - (10 + i) * H)
    monkeypatch.setattr(ai_advisor.time, "time", lambda: NOW + 600)
    return ai_advisor.RuleBasedAdvisor()._consumption_tips(_DB({"house": series}), _cfg("house"))


def test_advisor_complete_recording(monkeypatch):
    (tip,) = _advice(monkeypatch, NOW - 90 * 24 * H)
    assert tip.title == "Consumption rising (+50%)"
    assert "1,080\u202fkWh used" in tip.description
    assert tip.potential_savings_eur == pytest.approx((1080 - 720) * UNIT * 12)


@pytest.mark.parametrize("recent", [1.5, 0.5])
def test_advisor_recording_began_40_days_ago_says_nothing(monkeypatch, recent):
    assert _advice(monkeypatch, NOW - 40 * 24 * H, recent=recent) == []


def test_advisor_few_missing_hours_keep_the_tip(monkeypatch):
    (tip,) = _advice(monkeypatch, NOW - 90 * 24 * H, missing=5)
    assert tip.title.startswith("Consumption rising")
    assert tip.potential_savings_eur == pytest.approx((1080 - 715) * UNIT * 12)


# ── month card ──────────────────────────────────────────────────────────────

def test_month_card_draws_one_line_without_an_earlier_figure():
    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    src = (Path(export.__file__).parent / "webdash.py").read_text(encoding="utf-8")
    start = src.index("function renderMonthCompare(d, box) {{")
    end = src.index("/* \u2500\u2500 Year in review", start)
    js = src[start:end].replace("{{", "{").replace("}}", "}")  # f-string braces
    data = ("{ok:true,day:5,hour:10,windows:[],rows:[{metric:'consumption_kwh',current:5,"
            "previous_month:4,delta_prev_month:25,previous_year:null,delta_prev_year:null}]}")
    harness = ("const document={documentElement:{lang:'en'}};const t=(k,f)=>f;const esc=s=>s;\n"
               + js + "\nconst box={};renderMonthCompare(" + data + ",box);"
               "process.stdout.write(box.innerHTML)")
    html = subprocess.run([node, "-e", harness], capture_output=True, text=True, check=True).stdout
    cells = html.split("<tbody>")[1].split("<td")[1:]
    assert cells[2].count("<div") == 2          # figure and change
    assert cells[3].count("<div") == 1          # one dash, not two
