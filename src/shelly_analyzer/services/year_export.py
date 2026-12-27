# -*- coding: utf-8 -*-
"""Year export: consumption and cost per month and meter, as CSV or XLSX.

Built from the very figures the year review uses (``report_consumption`` per
month), so the file adds up to the card.  The app stores interval energy, not
the meter's own counter, so "start/end" are running sums of the stored energy
since 1 January, never presented as a meter reading.  A month without
measurements stays empty, never a made-up zero.
"""
from __future__ import annotations

import io
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

from shelly_analyzer.services.year_review import _month_ranges, year_window

_COMMA_LANGS = {"de", "es", "fr", "pt", "it", "pl", "cs", "ru"}
BOM = "\ufeff"


def build_table(db, cfg, now: datetime, year: int, *, unit_price: float,
                feed_in: float = 0.0) -> Dict[str, Any]:
    """Rows: dicts with month, name, kwh, cost, start_kwh, end_kwh (None = unknown)."""
    from shelly_analyzer.services.energy_balance import report_consumption

    win = year_window(now, year)
    out: Dict[str, Any] = {"year": year, "rows": [], "totals": {}, "has_data": False}
    if win is None:
        return out
    tz = now.tzinfo
    names = {str(getattr(d, "key", "")): str(getattr(d, "name", "") or getattr(d, "key", ""))
             for d in (getattr(cfg, "devices", []) or [])}
    run: Dict[str, float] = {}
    run_house = 0.0
    house_kwh = 0.0
    house_cost = 0.0
    sums: Dict[str, List[float]] = {}
    for mr in _month_ranges(win, tz):
        rc = report_consumption(db, cfg, int(mr["start"].timestamp()),
                                int(mr["end"].timestamp()), unit_price=unit_price,
                                feed_in_tariff=feed_in, totals_only=True)
        measured = float(rc.total_kwh or 0) > 0 or any(v > 0 for v in rc.kwh_by_key.values())
        for k in sorted(rc.kwh_by_key, key=lambda x: names.get(x, x).lower()):
            v = float(rc.kwh_by_key[k])
            if not measured or v <= 0:
                continue
            c = rc.cost_for(k, v)
            start = run.get(k, 0.0)
            run[k] = start + v
            s = sums.setdefault(k, [0.0, 0.0])
            s[0] += v
            s[1] += c
            out["rows"].append({"month": mr["month"], "name": names.get(k, k), "key": k,
                                "kwh": v, "cost": c, "start_kwh": start, "end_kwh": run[k]})
        if measured:
            start = run_house
            run_house += float(rc.total_kwh or 0)
            house_kwh += float(rc.total_kwh or 0)
            house_cost += float(rc.total_cost or 0)
            out["rows"].append({"month": mr["month"], "name": None, "key": "",
                                "kwh": float(rc.total_kwh or 0),
                                "cost": float(rc.total_cost or 0),
                                "start_kwh": start, "end_kwh": run_house})
    out["has_data"] = bool(out["rows"])
    out["totals"] = {"kwh": house_kwh, "cost": house_cost,
                     "by_key": {k: {"name": names.get(k, k), "kwh": v[0], "cost": v[1]}
                                for k, v in sums.items()}}
    return out


def _header(t: Callable[[str], str]) -> List[str]:
    return [t("web.yx.month"), t("web.yx.meter"), t("web.yx.kwh"), t("web.yx.cost"),
            t("web.yx.start"), t("web.yx.end")]


def _cells(table: Dict[str, Any], t: Callable[[str], str]) -> List[List[Any]]:
    """Header plus data rows with real numbers (None for empty cells)."""
    rows: List[List[Any]] = [_header(t)]
    y = table["year"]
    for r in table["rows"]:
        rows.append([f"{y}-{r['month']:02d}", r["name"] or t("web.yx.house"),
                     round(r["kwh"], 3), round(r["cost"], 2),
                     round(r["start_kwh"], 3), round(r["end_kwh"], 3)])
    if table["rows"]:
        tot = table["totals"]
        rows.append([str(y), t("web.yx.house_total"), round(tot["kwh"], 3),
                     round(tot["cost"], 2), None, None])
        for v in sorted(tot["by_key"].values(), key=lambda x: x["name"].lower()):
            rows.append([str(y), v["name"], round(v["kwh"], 3), round(v["cost"], 2), None, None])
    return rows


def _cell(text: str, sep: str) -> str:
    text = str(text)
    if text[:1] in "=+-@":          # never let a name run as a spreadsheet formula
        text = "'" + text
    if sep in text or '"' in text or "\n" in text:
        return '"' + text.replace('"', '""') + '"'
    return text


def build_csv(table: Dict[str, Any], lang: str, t: Callable[[str], str]) -> str:
    comma = lang in _COMMA_LANGS
    sep = ";" if comma else ","
    lines = []
    for row in _cells(table, t):
        out = []
        for i, c in enumerate(row):
            if c is None:
                out.append("")
            elif isinstance(c, float):
                s = f"{c:.2f}" if i == 3 else f"{c:.3f}"
                out.append(s.replace(".", ",") if comma else s)
            else:
                out.append(_cell(c, sep))
        lines.append(sep.join(out))
    return BOM + "\r\n".join(lines) + "\r\n"


def build_xlsx(table: Dict[str, Any], t: Callable[[str], str]) -> bytes:
    from openpyxl import Workbook
    from openpyxl.styles import Font

    wb = Workbook()
    ws = wb.active
    ws.title = str(table["year"])
    cells = _cells(table, t)
    for i, row in enumerate(cells):
        ws.append(row)
    for c in ws[1]:
        c.font = Font(bold=True)
    for r in ws.iter_rows(min_row=1):
        for c in r:                 # names are text, never a formula
            if isinstance(c.value, str):
                c.data_type = "s"
    for r in ws.iter_rows(min_row=2):
        r[2].number_format = "#,##0.000"
        r[3].number_format = "#,##0.00"
        r[4].number_format = "#,##0.000"
        r[5].number_format = "#,##0.000"
    for col, w in zip("ABCDEF", (10, 32, 14, 14, 16, 16)):
        ws.column_dimensions[col].width = w
    ws.freeze_panes = "A2"
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()
