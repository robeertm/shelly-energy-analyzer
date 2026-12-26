"""The year card, actually rendered: totals, months, no raw 'undefined'/'null'."""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from tests.test_ev_log_js import HARNESS, _script  # noqa: E402
from tests.test_insight_cards_js import _run_node  # noqa: E402

TAIL = r"""
const box = { innerHTML: '' };
renderYearReview(PAYLOAD, box);
process.stdout.write('<<<HTML>>>' + box.innerHTML);
"""


def _render(payload) -> str:
    src = HARNESS + "\nconst PAYLOAD = " + json.dumps(payload) + ";\n" + _script() + "\n" + TAIL
    p = _run_node(src, 180)
    assert p.returncode == 0, f"node failed:\n{p.stderr[-3000:]}"
    return p.stdout.split("<<<HTML>>>", 1)[1]


def _months(n=12):
    return [{"month": m, "consumption_kwh": 300.0 + m if m <= n else None,
             "cost_eur": 90.0 if m <= n else None} for m in range(1, 13)]


def test_full_year_renders_all_parts():
    html = _render({
        "ok": True, "year": 2026, "partial": False, "has_data": True,
        "months": _months(), "totals": {"consumption_kwh": 4000.0, "cost_eur": 1200.0,
                                        "production_kwh": None, "autarky_pct": None, "co2_kg": 800.0},
        "peak_day": {"date": "2026-01-14", "kwh": 31.2},
        "peak_hour": {"ts": 1, "kwh": 4.2, "date": "2026-01-14", "hour": 18},
        "top": [{"name": "Heat pump", "kwh": 1500.0, "share_pct": 37.5}],
        "compare": {"year": 2025, "rows": [{"metric": "consumption_kwh", "current": 4000.0,
                                            "previous": 4200.0, "delta": -4.8,
                                            "delta_unit": "pct", "lower_is_better": True}]},
    })
    for needle in ("Heat pump", "37", "2026", "2025"):
        assert needle in html, needle
    assert "undefined" not in html and "NaN" not in html and ">null<" not in html
    assert "Generation" not in html            # no PV: the card is left out


def test_no_previous_year_says_so_and_empty_year_has_no_table():
    html = _render({"ok": True, "year": 2026, "partial": True, "has_data": True,
                    "through": {"month": 12, "day": 26}, "months": _months(),
                    "totals": {"consumption_kwh": 10.0, "cost_eur": 3.0}, "top": [],
                    "compare": None})
    assert "2025" in html and "undefined" not in html
    empty = _render({"ok": True, "year": 2024, "has_data": False, "months": [], "totals": {}})
    assert "<table" not in empty
