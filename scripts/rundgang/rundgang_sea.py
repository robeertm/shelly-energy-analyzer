"""WebKit click-through of the dashboard (rundgang_lib): every pane, settings, setup, control; latency per click.

Run via nas_rundgang.py with --bei tests/e2e/common.py --bei tests/e2e/installations.py (flat helper modules).
"""
import os, sys, json, time, statistics, tempfile
from pathlib import Path
sys.path.insert(0, os.environ.get("RUNDGANG_BEILAGE", "."))
_q = os.environ.get("RUNDGANG_QUELLE", ".")
for _p in (_q + "/src", _q + "/scripts"):
    sys.path.insert(0, _p)
from rundgang_lib import Rundgang
from playwright.sync_api import sync_playwright
from common import Server, make_tmp, rm_tree
import installations
import common
installations.ROOT = common.ROOT
from installations import materialize

INST = os.environ.get("SEA_INST", "f")
rg = Rundgang(titel="Shelly Energy Analyzer")
tmp = make_tmp("sea-qh30-")
materialize(INST, tmp, "en")
lat = []
PANES_JS = """()=>{const o=[];for(const b of document.querySelectorAll('.nav-btn')){
 const m=(b.getAttribute('onclick')||'').match(/switchPane\\(\\s*['"]([^'"]+)['"]/); if(m&&!o.includes(m[1]))o.push(m[1]);}return o}"""
with Server(tmp) as srv, sync_playwright() as pw:
    for zelle in rg.zellen(breiten=[390, 1440], farben=("hell", "dunkel"), browser="webkit"):
        with rg.sitzung(pw, zelle, locale="en-US") as s:
            rg.gehe_zu(s, srv.url + "/"); rg.ruhig(s)
            if zelle["farbe"] == "dunkel":
                pass
            panes = s.evaluate(PANES_JS)
            for p in panes:
                t0 = time.time()
                try:
                    s.evaluate("(p)=>{const b=[...document.querySelectorAll('.nav-btn')].find(b=>(b.getAttribute('onclick')||'').includes(\"'\"+p+\"'\"));switchPane(p,b)}", p)
                    s.wait_for_selector(".pane.active", timeout=8000)
                except Exception as e:
                    print("pane fail", p, str(e)[:80]); continue
                lat.append({"zelle": zelle["name"], "pane": p, "ms": int((time.time() - t0) * 1000)})
                rg.ruhig(s, max_s=15 if p == 'live' else 8); time.sleep(4 if p == 'live' else 1.5)
                rg.foto(s, "pane-" + p, zelle); rg.layout(s, zelle, "pane-" + p)
            for page in ("control", "settings", "setup", "plots"):
                rg.gehe_zu(s, srv.url + "/" + page); rg.ruhig(s, max_s=10); time.sleep(1.5)
                rg.foto(s, page, zelle); rg.layout(s, zelle, page)
            if zelle["farbe"] == "hell":
                for lang in ("de",):
                    srv.set_language(lang)
                    s.evaluate("() => { try { localStorage.clear(); sessionStorage.clear(); } catch (e) {} }")
                    rg.gehe_zu(s, srv.url + "/"); s.reload(); rg.ruhig(s, max_s=12); time.sleep(5)
                    try:
                        txt = s.evaluate("() => document.documentElement.lang + '\\n' + document.body.innerText.slice(0, 2500)")
                        open(os.path.join(os.environ.get("RUNDGANG_OUT", "."), "start-de-text-%d.txt" % zelle["breite"]), "w").write(txt)
                    except Exception as e:
                        print("text dump fail", str(e)[:80])
                    rg.foto(s, "start-" + lang, zelle, sprache=lang); rg.layout(s, zelle, "start-" + lang)
                    rg.gehe_zu(s, srv.url + "/settings"); rg.ruhig(s, max_s=10); time.sleep(1.5)
                    rg.foto(s, "settings-" + lang, zelle, sprache=lang); rg.layout(s, zelle, "settings-" + lang)
                    srv.set_language("en")
print(rg.abschliessen())
out = os.environ.get("RUNDGANG_OUT", ".")
by = {}
for l in lat: by.setdefault(l["pane"], []).append(l["ms"])
json.dump({"klick_ms": lat, "median": {k: int(statistics.median(v)) for k, v in by.items()}}, open(os.path.join(out, "klick_latenz.json"), "w"))
rm_tree(tmp)
