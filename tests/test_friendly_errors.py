# -*- coding: utf-8 -*-
"""Error states in the web UI read as one plain sentence: never a status code,
path or raw JSON, and every sentence exists in all nine languages."""
import json
import os
import re
import shutil
import subprocess
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from shelly_analyzer import i18n  # noqa: E402

SRC = os.path.join(os.path.dirname(__file__), "..", "src", "shelly_analyzer", "services", "webdash.py")
KINDS = ["offline", "session", "server", "notfound", "timeout", "badreply", "generic", "plots", "nodata"]


def _source():
    with open(SRC, encoding="utf-8") as fh:
        return fh.read()


@pytest.mark.parametrize("lang", i18n.LANGS)
def test_every_kind_in_every_language(lang):
    table = i18n.get_lang_map(lang, "web.err.")
    for k in KINDS:
        v = table.get("web.err." + k, "")
        assert v.strip(), (lang, k)
        assert not re.search(r"\b[45]\d\d\b|https?:|\{", v), (lang, k, v)


def test_three_pages_carry_the_helper_and_none_prints_raw_messages():
    src = _source()
    assert src.count("function _friendlyErr(e)") == 3
    # control page gets the sentences through its I18N table
    assert '**get_lang_map(lang, "web.err.")' in src
    shown = [l for l in src.split("\n")
             if ("innerHTML" in l or "textContent" in l or "alert(" in l) and "e.message" in l]
    assert not shown, shown[:3]


def _plain_helper():
    src = _source()
    # the plain (single-brace) copy lives in the plots page
    blocks = re.findall(r"function _friendlyErr\(e\) \{.*?\n\}\n", src, flags=re.S)
    plain = [b for b in blocks if "{{" not in b]
    assert plain
    return plain[0]


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_messages_are_mapped_to_sentences():
    cases = {
        "Failed to fetch": "offline", "Load failed": "offline",
        "HTTP 401: {\"error\":\"x\"}": "session", "HTTP 404: nope": "notfound",
        "HTTP 500: Traceback (most recent call last)": "server",
        "Timeout (60s) — reduce time range": "timeout",
        "Unexpected token '<', \"<!DOCTYPE \"... is not valid JSON": "badreply",
        "{\"ok\": false}": "generic", "open /var/lib/x/db.sqlite failed": "generic",
    }
    table = i18n.get_lang_map("de", "web.err.")
    harness = ("global.navigator={onLine:true}; global.I18N=JSON.parse(process.argv[1]);"
               + _plain_helper() + "console.log(JSON.stringify(JSON.parse(process.argv[2]).map(m=>_friendlyErr(new Error(m)))));")
    res = subprocess.run(["node", "-e", harness, json.dumps(table), json.dumps(list(cases))],
                         capture_output=True, text=True, check=True)
    got = json.loads(res.stdout)
    for (msg, kind), out in zip(cases.items(), got):
        assert out == table["web.err." + kind], (msg, out)
    # an app-written short sentence is kept
    harness2 = harness.replace("JSON.parse(process.argv[2])", "['No device selected']")
    res = subprocess.run(["node", "-e", harness2, json.dumps(table), "[]"], capture_output=True, text=True, check=True)
    assert json.loads(res.stdout) == ["No device selected"]


def test_no_mangled_helper_name_and_helper_defined_on_every_page():
    src = _source()
    # a search-and-replace slip once produced esc_friendlyErr(e) (ReferenceError)
    assert not re.findall(r"[A-Za-z0-9$]_friendlyErr", src)
    for tpl in ("_HTML_TEMPLATE", "_PLOTS_TEMPLATE", "_CONTROL_TEMPLATE"):
        start = src.index(tpl + ' = """')
        end = src.index('"""', start + len(tpl) + 6)
        body = src[start:end]
        if "_friendlyErr(" in body.replace("function _friendlyErr(", ""):
            assert "function _friendlyErr(" in body, tpl
