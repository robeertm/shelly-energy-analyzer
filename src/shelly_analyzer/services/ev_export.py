"""CSV export of the wallbox charges, per charge or per day.

Reads the very payload the EV log tab is drawn from (the ``ev_sessions``
action), so there is one definition of a charge, its cost and its solar share:
the sum row of the file equals the figures above the list.
"""
from __future__ import annotations

import time
from typing import Any, Callable, Dict, List

# Languages whose spreadsheet programs expect ';' and a decimal comma.
_COMMA_LANGS = {"de", "es", "fr", "pt", "it", "pl", "cs", "ru"}
_DATE_FMT = {
    "en": "%Y-%m-%d",
    "de": "%d.%m.%Y", "pl": "%d.%m.%Y", "cs": "%d.%m.%Y", "ru": "%d.%m.%Y",
    "es": "%d/%m/%Y", "fr": "%d/%m/%Y", "pt": "%d/%m/%Y", "it": "%d/%m/%Y",
}

BOM = "\ufeff"


def _num(v: float, digits: int, comma: bool) -> str:
    s = f"{float(v):.{digits}f}"
    return s.replace(".", ",") if comma else s


def _cell(text: str, sep: str) -> str:
    text = str(text)
    if sep in text or '"' in text or "\n" in text:
        return '"' + text.replace('"', '""') + '"'
    return text


def _entries(data: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The rows the tab lists: charges when grouped, sessions otherwise."""
    ch = data.get("charges")
    if ch is not None:
        return list(ch)
    return list(data.get("sessions") or [])


def _day(ts: int) -> str:
    return time.strftime("%Y-%m-%d", time.localtime(ts))


def build_rows(data: Dict[str, Any], per: str = "session") -> List[Dict[str, Any]]:
    """One dict per output row (without the sum row)."""
    entries = sorted(_entries(data), key=lambda e: e["start_ts"])
    rows: List[Dict[str, Any]] = []
    if per != "day":
        for e in entries:
            rows.append(_row([e]))
        return rows
    by_day: Dict[str, List[Dict[str, Any]]] = {}
    for e in entries:                       # a charge counts on the day it began
        by_day.setdefault(_day(int(e["start_ts"])), []).append(e)
    for d in sorted(by_day):
        rows.append(_row(by_day[d]))
    return rows


def _row(group: List[Dict[str, Any]]) -> Dict[str, Any]:
    measured = [e for e in group if e.get("cost_model") == "source"]
    m_kwh = sum(float(e.get("energy_kwh") or 0) for e in measured)
    m_sol = sum(float(e.get("solar_kwh") or 0) for e in measured)
    return {
        "start_ts": min(int(e["start_ts"]) for e in group),
        "end_ts": max(int(e["end_ts"]) for e in group),
        "count": sum(int(e.get("session_count") or 1) for e in group),
        "kwh": sum(float(e.get("energy_kwh") or 0) for e in group),
        "cost": sum(float(e.get("cost_eur") or 0) for e in group),
        "solar": sum(float(e.get("solar_kwh") or 0) for e in group),
        "battery": sum(float(e.get("battery_kwh") or 0) for e in group),
        "grid": sum(float(e.get("grid_kwh") or 0) for e in group),
        # Share of the energy whose source was really measured; unmeasured
        # charges are priced flat and must not count as "no solar".
        "share": (m_sol / m_kwh * 100.0) if m_kwh > 0 else None,
        "measured": bool(measured),
    }


def build_csv(data: Dict[str, Any], lang: str, t: Callable[[str], str],
              per: str = "session") -> str:
    comma = lang in _COMMA_LANGS
    sep = ";" if comma else ","
    dfmt = _DATE_FMT.get(lang, _DATE_FMT["en"])
    rows = build_rows(data, per)
    head = [t("web.ev.csv_date"), t("web.ev.csv_start"), t("web.ev.csv_end"),
            t("web.ev.csv_count"), t("web.ev.csv_kwh"), t("web.ev.csv_cost"),
            t("web.ev.csv_solar_kwh"), t("web.ev.csv_solar_pct"),
            t("web.ev.csv_battery_kwh"), t("web.ev.csv_grid_kwh")]
    lines = [sep.join(_cell(h, sep) for h in head)]

    def fmt(r: Dict[str, Any], first: str, start: str, end: str) -> str:
        cells = [first, start, end, str(r["count"]),
                 _num(r["kwh"], 3, comma), _num(r["cost"], 2, comma)]
        if r["measured"]:
            cells += [_num(r["solar"], 3, comma),
                      "" if r["share"] is None else _num(r["share"], 1, comma),
                      _num(r["battery"], 3, comma), _num(r["grid"], 3, comma)]
        else:
            cells += ["", "", "", ""]
        return sep.join(_cell(c, sep) for c in cells)

    for r in rows:
        s = time.localtime(r["start_ts"])
        e = time.localtime(r["end_ts"])
        lines.append(fmt(r, time.strftime(dfmt, s),
                         time.strftime("%H:%M", s), time.strftime("%H:%M", e)))
    total = _row([x for x in _entries(data)]) if rows else None
    if total is not None:
        total["start_ts"] = total["end_ts"] = 0
        lines.append(fmt(total, t("web.ev.csv_total"), "", ""))
    return BOM + "\r\n".join(lines) + "\r\n"
