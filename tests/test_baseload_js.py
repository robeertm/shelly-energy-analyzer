"""The base-load card, actually rendered: no raw undefined/null."""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from tests.test_ev_log_js import HARNESS, _script  # noqa: E402
from tests.test_insight_cards_js import _run_node  # noqa: E402

TAIL = r"""
const box = { innerHTML: '' };
renderBaseload(PAYLOAD, box);
process.stdout.write('<<<HTML>>>' + box.innerHTML);
"""


def _render(payload) -> str:
    src = HARNESS + "\nconst PAYLOAD = " + json.dumps(payload) + ";\n" + _script() + "\n" + TAIL
    p = _run_node(src, 180)
    assert p.returncode == 0, f"node failed:\n{p.stderr[-3000:]}"
    return p.stdout.split("<<<HTML>>>", 1)[1]


def test_card_renders_parts():
    html = _render({"ok": True, "has_data": True, "current_w": 112.4, "change_pct": -6.5,
                    "annual_kwh": 985, "annual_cost_eur": None,
                    "months": [{"month": "2026-11", "watts": 120.0, "nights": 28},
                               {"month": "2026-12", "watts": 112.4, "nights": 20}],
                    "devices": [{"name": "Fridge", "watts": 42.0, "annual_kwh": 368, "share_pct": 37}]})
    for needle in ("Fridge", "112", "985"):
        assert needle in html, needle
    assert "undefined" not in html and "NaN" not in html and ">null<" not in html


def test_no_data_and_no_devices():
    assert "undefined" not in _render({"ok": True, "has_data": False})
    html = _render({"ok": True, "has_data": True, "current_w": 30, "change_pct": None,
                    "annual_kwh": 263, "annual_cost_eur": 80, "months": [], "devices": []})
    assert "5 W" in html and "undefined" not in html
