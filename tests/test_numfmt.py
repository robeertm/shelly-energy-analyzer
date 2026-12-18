# -*- coding: utf-8 -*-
"""Numbers, dates and times in the language of the page (static/numfmt.js).

The pages built their figures with Number#toFixed (dot as decimal separator in
every language), Date#toLocaleXString() without a language (the browser's, not
the app's) and hand-padded 24 h clocks.  Everything goes through window.seaFmt
now.  Four things are checked:

* the helper itself, in node, for all nine languages (separators, dates, clocks);
* the digits are the very ones toFixed produced (a total stays the same total);
* the real dashboard script formats its figures in the page language;
* nobody slips a new display ``toFixed`` / language-less ``toLocale*String()``
  back into the templates (the few technical ones are listed).
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.dirname(__file__))

from shelly_analyzer.i18n import LANGS  # noqa: E402

NUMFMT = os.path.join(ROOT, "src", "shelly_analyzer", "web", "static", "numfmt.js")
pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")

NNBSP = " "

HARNESS = r"""
const fs = require('fs');
const [codePath, lang, casesJson] = process.argv.slice(2);
globalThis.window = globalThis;
globalThis.document = { documentElement: { getAttribute(a) { return a === 'lang' ? lang : null; } } };
eval(fs.readFileSync(codePath, 'utf8'));
const cases = JSON.parse(casesJson);
const out = cases.map(c => eval(c));
console.log(JSON.stringify(out));
"""


def _node(lang, exprs):
    with tempfile.TemporaryDirectory() as td:
        hp = os.path.join(td, "h.js")
        with open(hp, "w", encoding="utf-8") as fh:
            fh.write(HARNESS)
        res = subprocess.run(["node", hp, NUMFMT, lang, json.dumps(exprs)],
                             capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stderr
    return json.loads(res.stdout)


def _plain(s):
    """Any kind of no-break / narrow space as an ordinary one."""
    return re.sub(r"[   ]", " ", s)


# language -> (decimal separator, 5-digit number as written: 61510.5 with 2 decimals)
EXPECT = {
    "de": ",", "en": ".", "es": ",", "fr": ",", "pt": ",", "it": ",", "pl": ",", "cs": ",", "ru": ",",
}
BIG = {
    "de": "61.510,50", "en": "61,510.50", "es": "61.510,50", "fr": "61 510,50", "pt": "61.510,50",
    "it": "61.510,50", "pl": "61 510,50", "cs": "61 510,50", "ru": "61 510,50",
}


def test_all_languages_are_covered():
    assert set(EXPECT) == set(LANGS) == set(BIG)


@pytest.mark.parametrize("lang", LANGS)
def test_decimal_and_group_separator_follow_the_language(lang):
    small, big, nf, neg = _node(lang, ["seaFmt.num(6.151, 2)", "seaFmt.num(61510.5, 2)",
                                        "(0.5).nf(1)", "seaFmt.num(-3.25, 1)"])
    assert small == "6" + EXPECT[lang] + "15", small
    assert _plain(big) == BIG[lang], big
    assert nf == "0" + EXPECT[lang] + "5"
    assert neg.startswith("-") and neg.endswith(EXPECT[lang] + "3") or neg.endswith(EXPECT[lang] + "2"), neg


def test_german_french_english_examples():
    assert _node("de", ["seaFmt.num(6151, 3)"])[0] == "6.151,000"
    assert _node("en", ["seaFmt.num(6151, 3)"])[0] == "6,151.000"
    fr = _node("fr", ["seaFmt.num(6151, 3)"])[0]
    assert fr[1] in (NNBSP, " ") and fr.endswith(",000"), repr(fr)


@pytest.mark.parametrize("lang", LANGS)
def test_digits_are_exactly_those_of_toFixed(lang):
    """Same rounding as before: only the separators change."""
    vals = [0, 0.005, 0.05, 0.5, 1.005, 2.675, 12.345, 99.995, 100.5, 1234.5678, 0.1 + 0.2,
            -0.04, -12.5, 1e6 + 0.5, 3.14159, 7.0, 1 / 3]
    exprs = []
    for v in vals:
        for d in (0, 1, 2, 3):
            exprs.append("[seaFmt.num(%r, %d), (%r).toFixed(%d)]" % (v, d, v, d))
    for pair in _node(lang, exprs):
        mine, ref = pair
        assert re.sub(r"\D", "", mine) == re.sub(r"\D", "", ref), (mine, ref)
        assert mine.startswith("-") == ref.startswith("-"), (mine, ref)


def test_non_numbers_do_not_crash():
    got = _node("de", ["seaFmt.num(NaN, 2)", "seaFmt.num(Infinity, 1)", "seaFmt.num('4.5', 1)", "seaFmt.num(null, 1)"])
    assert got == ["NaN", "Infinity", "4,5", "0,0"]


@pytest.mark.parametrize("lang", LANGS)
def test_unit_gets_a_narrow_no_break_space(lang):
    got = _node(lang, ["seaFmt.unit(3.5, 1, 'kWh')", "seaFmt.unit(3.5, 1, '')"])
    assert got[0] == "3" + EXPECT[lang] + "5" + NNBSP + "kWh", repr(got[0])
    assert got[1] == "3" + EXPECT[lang] + "5"


def test_dates_and_clocks_follow_the_language():
    d = "new Date(2026, 11, 15, 14, 5, 9)"
    de = _node("de", ["seaFmt.date(%s)" % d, "seaFmt.time(%s)" % d, "seaFmt.dateTime(%s)" % d,
                      "seaFmt.dayMonth(%s)" % d, "seaFmt.hourLabel(14)", "seaFmt.is12h()"])
    assert de[0] == "15.12.2026" and de[1] == "14:05" and de[2] == "15.12.2026 14:05"
    assert de[3] == "15.12." or de[3] == "15.12", de[3]
    assert de[4] == "14:00" and de[5] is False
    en = _node("en", ["seaFmt.date(%s)" % d, "seaFmt.time(%s)" % d, "seaFmt.hourLabel(14)", "seaFmt.is12h()"])
    assert en[0] == "12/15/2026"
    assert "PM" in en[1] and en[1].startswith("02:05"), en[1]
    assert "PM" in en[2] and en[3] is True
    fr = _node("fr", ["seaFmt.date(%s)" % d, "seaFmt.time(%s)" % d])
    assert fr == ["15/12/2026", "14:05"]
    ru = _node("ru", ["seaFmt.date(%s)" % d, "seaFmt.time(%s)" % d])
    assert ru == ["15.12.2026", "14:05"]


def test_server_dates_and_clock_times_are_localised():
    de = _node("de", ["seaFmt.iso('2026-12-15')", "seaFmt.iso('nope')", "seaFmt.iso(null)",
                      "seaFmt.clock('07:00')", "seaFmt.clock('x')"])
    assert de == ["15.12.2026", "nope", "", "07:00", "x"]
    en = _node("en", ["seaFmt.iso('2026-12-15')", "seaFmt.clock('17:30')", "seaFmt.clock('07:00')"])
    assert en[0] == "12/15/2026" and "PM" in en[1] and en[1].startswith("05:30") and "AM" in en[2]


def test_epoch_seconds_and_milliseconds_are_both_accepted():
    a, b = _node("de", ["seaFmt.date(1765803909)", "seaFmt.date(1765803909000)"])
    assert a == b and re.fullmatch(r"\d\d\.\d\d\.\d{4}", a), (a, b)


@pytest.mark.parametrize("lang", LANGS)
def test_plotly_separators_match_the_language(lang):
    sep, pdate = _node(lang, ["seaFmt.separators()", "seaFmt.plotlyDate()"])
    assert sep["decimal"] == EXPECT[lang]
    assert sep["thousands"] and sep["thousands"] != sep["decimal"]
    assert "%Y" in pdate


# ── the real dashboard script ───────────────────────────────────────────────

def _page(lang, tail):
    from test_ev_log_js import HARNESS as H, _script, _run_node
    src = (H + "\nglobalThis.document.documentElement.getAttribute = a => (a === 'lang' ? %s : null);\n"
           % json.dumps(lang) + _script() + "\n" + tail)
    p = _run_node(src)
    assert p.returncode == 0, p.stderr[-3000:]
    return json.loads(p.stdout.split("<<<J>>>", 1)[1])


PAGE_TAIL = r"""
const r = {
  fmt: fmt(6151.236, 2, 'kWh'), fmt_none: fmt(null, 1),
  fv_big: _fv(1234.5, 'kWh'), fv_mid: _fv(12.345, 'kWh'), fv_small: _fv(1.2345, 'kWh'), fv_w: _fv(1234.5, 'W'),
};
process.stdout.write('<<<J>>>' + JSON.stringify(r));
"""


@pytest.mark.parametrize("lang", LANGS)
def test_dashboard_figures_use_the_page_language(lang):
    r = _page(lang, PAGE_TAIL)
    dec = EXPECT[lang]
    assert _plain(r["fmt"]).endswith(dec + "24 kWh"), r["fmt"]
    assert "\u202f" in r["fmt"]   # card values: unit never split from the figure (card font size follows the width)
    assert r["fmt_none"] == "—"
    assert r["fv_small"].startswith("1" + dec + "23"), r["fv_small"]
    assert r["fv_mid"].startswith("12" + dec + "3"), r["fv_mid"]


# ── nobody slips the old habits back in ─────────────────────────────────────

SRC = os.path.join(ROOT, "src", "shelly_analyzer")
# Technical values a machine reads (SVG geometry, CSS widths, colours) stay on toFixed.
TECHNICAL = re.compile(r"%;background|stroke-|rgba\(|width:'|width\(v\)|data-circ|dur\b|circ|getAttribute|\.value\b|0\.28|style=\"width")


def _display_lines(path, start_marker=None):
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    if start_marker:
        text = text[text.index(start_marker):]
    return text.split("\n")


@pytest.mark.parametrize("rel", ["services/webdash.py", "web/templates/settings.html",
                                 "web/templates/setup.html", "web/templates/widget_page.html",
                                 "web/static/aurora.js"])
def test_no_display_toFixed_left(rel):
    marker = '_HTML_TEMPLATE = """' if rel.endswith("webdash.py") else None
    bad = []
    for ln in _display_lines(os.path.join(SRC, rel), marker):
        if ".toFixed(" in ln and not TECHNICAL.search(ln):
            bad.append(ln.strip()[:140])
    # settings.html keeps three toFixed on <input> values (a number input needs a dot)
    allowed = {"web/templates/settings.html": 3, "web/static/aurora.js": 12}.get(rel, 0)
    assert len(bad) <= allowed, "display toFixed (use .nf() or seaFmt.num):\n" + "\n".join(bad)


def test_no_languageless_date_formatting_in_the_dashboard():
    src = "\n".join(_display_lines(os.path.join(SRC, "services/webdash.py"), '_HTML_TEMPLATE = """'))
    assert not re.search(r"\.toLocale(Date|Time)?String\(\)", src)
    assert "de-DE" not in src


def test_every_page_gets_seaFmt_first_in_head():
    from shelly_analyzer.web import _inject_numfmt
    out = _inject_numfmt("<!doctype html><html lang='de'><head><meta charset='utf-8'></head><body></body></html>")
    assert out.index("window.seaFmt") < out.index("<meta charset")
    assert _inject_numfmt(out) == out   # idempotent
    assert "</script></script>" not in out


def test_figure_and_unit_in_cards_never_split():
    """The card value keeps its unit on the same line (no-break space); a row too wide shrinks together."""
    src = open(os.path.join(SRC, "services/webdash.py"), encoding="utf-8").read()
    assert "'\\u202f' + unit" in src                      # fmt(): figure + no-break thin space + unit
    assert re.search(r"\.metric-value \{\{[^}]*overflow-wrap: normal", src)
    js = open(os.path.join(SRC, "web/static/numfmt.js"), encoding="utf-8").read()
    assert "fitMetrics" in js and "'.metric-value'" in js


def test_fit_shrinks_a_row_of_values_that_does_not_fit():
    """node: the helper scales all values of one grid down together, never below 11 px."""
    if not shutil.which("node"):
        pytest.skip("node not installed")
    prog = r"""
    const fs = require('fs');
    function mk(w, sw, fsz){ return {clientWidth:w, scrollWidth:sw, style:{fontSize:''},
      parentElement:null, fsz:fsz}; }
    const grid = {};
    const a = mk(100, 140, 22), b = mk(100, 90, 22);
    a.parentElement = {parentElement: grid}; b.parentElement = {parentElement: grid};
    global.window = {addEventListener(){}}; global.setTimeout = function(f){ return 1; };
    global.getComputedStyle = function(e){ return {fontSize: e.fsz + 'px'}; };
    global.document = {addEventListener(){}, documentElement:{getAttribute(){return 'de';}, lang:'de'},
      querySelectorAll(){ return [a, b]; }};
    global.MutationObserver = function(){ this.observe = function(){}; };
    eval(fs.readFileSync(process.argv[1], 'utf8'));
    window.seaFmt.fitMetrics();
    console.log(JSON.stringify([a.style.fontSize, b.style.fontSize]));
    """
    out = subprocess.run(["node", "-e", prog, os.path.join(SRC, "web/static/numfmt.js")],
                         capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    sizes = json.loads(out.stdout.strip().splitlines()[-1])
    assert sizes[0] == sizes[1] and sizes[0].endswith("px")
    px = float(sizes[0][:-2])
    assert 11 <= px < 22


def test_spot_chart_title_has_exactly_one_symbol():
    """The translated title already carries the bolt; the page adds its own once and strips the other."""
    from shelly_analyzer.i18n import _I18N as TRANSLATIONS
    src = open(os.path.join(SRC, "services/webdash.py"), encoding="utf-8").read()
    assert ".replace(/^[\\u26a1\\s]+/, '')" in src
    for lang in LANGS:
        title = TRANSLATIONS[lang]["spot.chart.title"]
        shown = "⚡ " + re.sub(r"^[⚡\s]+", "", title)
        assert shown.count("⚡") == 1, (lang, shown)


def test_fixed_price_label_is_drawn_on_a_pill_after_the_bars():
    src = open(os.path.join(SRC, "services/webdash.py"), encoding="utf-8").read()
    i_label = src.index("_fxTxt = t('plots.dynprice.fixed'")
    i_bars = src.index("ctx.fillRect(x, y, barW, barH);")
    assert i_label > i_bars                                # drawn last = on top of the bars
    assert "ctx.fillRect(pad.left + 2, _fxY, _fxW, 14)" in src   # solid background behind the text
