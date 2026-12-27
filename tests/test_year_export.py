# -*- coding: utf-8 -*-
"""Year export: file adds up, umlauts survive, formulas are defused."""
from __future__ import annotations

import io
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.services import year_export as yx  # noqa: E402
from shelly_analyzer import i18n  # noqa: E402

TABLE = {"year": 2025, "has_data": True, "rows": [
    {"month": 1, "name": "Küche", "key": "a", "kwh": 10.0, "cost": 3.0, "start_kwh": 0.0, "end_kwh": 10.0},
    {"month": 1, "name": None, "key": "", "kwh": 12.0, "cost": 3.6, "start_kwh": 0.0, "end_kwh": 12.0},
    {"month": 2, "name": "=SUM(A1)", "key": "b", "kwh": 5.5, "cost": 1.65, "start_kwh": 0.0, "end_kwh": 5.5},
], "totals": {"kwh": 12.0, "cost": 3.6, "by_key": {
    "a": {"name": "Küche", "kwh": 10.0, "cost": 3.0}, "b": {"name": "=SUM(A1)", "kwh": 5.5, "cost": 1.65}}}}


def t(k):
    return i18n._I18N["de"][k]


def test_csv_de_semicolon_comma_bom_umlaut():
    s = yx.build_csv(TABLE, "de", t)
    assert s.startswith("\ufeff")
    lines = s.strip().split("\r\n")
    assert lines[0].count(";") == 5
    assert "Küche;10,000;3,00;" in lines[1].replace("2025-01;", "")
    assert "'=SUM(A1)" in s
    assert "12,000;3,60;" in s


def test_csv_en_comma():
    s = yx.build_csv(TABLE, "en", lambda k: i18n._I18N["en"][k])
    assert "10.000" in s and ";" not in s.split("\r\n")[0]


def test_xlsx_roundtrip_numbers():
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(yx.build_xlsx(TABLE, t)))
    ws = wb.active
    assert ws["B2"].value == "Küche" and ws["C2"].value == 10.0
    assert ws["A1"].value == "Monat"
    for row in ws.iter_rows():
        for c in row:
            assert c.data_type != "f", c.coordinate
    assert any(c.value == "=SUM(A1)" and c.data_type == "s" for row in ws.iter_rows() for c in row)


def test_csv_cost_two_decimals():
    s = yx.build_csv(TABLE, "en", lambda k: i18n._I18N["en"][k])
    assert ",3.00," in s and ",3.000," not in s.split("\r\n")[1][-12:]


def test_all_languages_have_all_keys():
    keys = [k for k in i18n._I18N["en"] if k.startswith("web.yx.")]
    assert len(keys) == 12
    for lang in ("de", "es", "fr", "pt", "it", "pl", "cs", "ru"):
        assert all(k in i18n._I18N[lang] for k in keys), lang
