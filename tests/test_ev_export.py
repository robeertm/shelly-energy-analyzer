"""CSV export of the wallbox charges: the sum row equals the tab."""
import csv
import io
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from test_ev_source_endpoint import _build, _sessions
from shelly_analyzer.services.ev_export import BOM, build_csv


def _num(s):
    return float(s.replace(",", "."))


def _parse(text, sep):
    assert text.startswith(BOM)
    return list(csv.reader(io.StringIO(text[1:]), delimiter=sep))


def test_sum_row_equals_the_tab_and_formats_follow_the_language():
    with tempfile.TemporaryDirectory() as tmp:
        d = _build(Path(tmp))
        data = _sessions(d, 3)
        assert data["total_sessions"] > 0
        for lang, sep, comma in (("de", ";", True), ("en", ",", False)):
            d.lang = lang
            for per in ("session", "day"):
                res = d.dispatch("ev_export", {"days": "3", "per": per})
                assert res["ok"], res
                rows = _parse(res["data"]["csv"], sep)
                head, body, total = rows[0], rows[1:-1], rows[-1]
                assert len(head) == len(total) == 10
                assert body, "at least one data row"
                # total row = figures above the list
                assert abs(_num(total[4]) - data["total_kwh"]) < 0.006
                assert abs(_num(total[5]) - data["total_cost"]) < 0.006
                assert abs(sum(_num(r[4]) for r in body) - _num(total[4])) < 0.006
                assert abs(sum(_num(r[5]) for r in body) - _num(total[5])) < 0.006
                if per == "day":
                    assert len({r[0] for r in body}) == len(body)
                # decimal separator follows the language
                assert ("," in total[4]) == comma
                assert res["data"]["filename"].endswith(".csv")
        d.lang = "de"
        txt = d.dispatch("ev_export", {"days": "3"})["data"]["csv"]
        assert "Summe" in txt and "Datum" in txt


def test_unmeasured_charges_have_no_solar_cells_and_quotes_work():
    data = {"charges": None, "sessions": [
        {"start_ts": 1700000000, "end_ts": 1700003600, "energy_kwh": 10.0,
         "cost_eur": 3.0, "cost_model": "fixed"}]}
    txt = build_csv(data, "de", lambda k: "a;b" if k.endswith("csv_date") else k)
    rows = _parse(txt, ";")
    assert rows[0][0] == "a;b"
    assert rows[1][6:] == ["", "", "", ""]
    assert rows[-1][4] == "10,000" and rows[-1][5] == "3,00"


def test_route_serves_the_file():
    from shelly_analyzer.web.blueprints import api_data
    from flask import Flask
    app = Flask(__name__)

    class S:
        on_action = staticmethod(lambda a, p: {"ok": True, "data": {"csv": BOM + "x\r\n", "filename": "f.csv"}})
    app.extensions["state"] = S()
    app.register_blueprint(api_data.bp)
    r = app.test_client().get("/api/ev_export.csv?per=day")
    assert r.status_code == 200
    assert r.data.startswith(b"\xef\xbb\xbf")
    assert "attachment" in r.headers["Content-Disposition"]
    assert r.headers["Content-Type"] == "text/csv; charset=utf-8"


def test_dashboard_script_parses_and_export_buttons_are_escaped():
    """The page script must stay valid JS (a bad quote in the export row once
    killed the whole dashboard) and the buttons must call evExportCsv."""
    import shutil
    import subprocess
    import pytest
    from test_ev_log_js import _script
    js = _script()
    assert "evExportCsv(\\u0027session\\u0027)" in js
    assert "evExportCsv(\\u0027day\\u0027)" in js
    node = shutil.which("node")
    if not node:
        pytest.skip("node not available")
    with tempfile.TemporaryDirectory() as tmp:
        f = Path(tmp) / "page.js"
        f.write_text(js, encoding="utf-8")
        r = subprocess.run([node, "--check", str(f)], capture_output=True, text=True)
        assert r.returncode == 0, r.stderr[:800]
