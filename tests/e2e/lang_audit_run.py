"""Measure all nine UI languages at 390 px (WebKit + Chromium): sideways scroll, sticking-out elements, text cut off
by its own box.  Standalone (``nas_rundgang.py --skript``) or ``python lang_audit_run.py OUT [langs]``.
Writes OUT/lang_audit.json: {browser: {lang: {pane: {key: [...]}}}}."""
import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = Path(os.environ.get("RUNDGANG_QUELLE") or os.environ.get("REPO") or HERE.parents[1])
sys.path.insert(0, str(HERE))
import common  # noqa: E402
common.ROOT = ROOT
from common import Server, make_tmp, rm_tree  # noqa: E402
from layout_audit import TRACK_JS, audit_pane, wait_settled  # noqa: E402

PANES = ("live costs heatmap nilm goals standby forecast co2 calibration solar sankey plots battery "
         "ev_log advisor anomalies compare control smart_sched sync tariff tenants weather").split()
KEYS = ("hscroll", "clipped", "truncated")
SW = "(p)=>{const b=[...document.querySelectorAll('.nav-btn')].find(b=>(b.getAttribute('onclick')||'').includes(\"'\"+p+\"'\"));switchPane(p,b)}"


def run(out, langs, browsers):
    from playwright.sync_api import sync_playwright
    res = {}
    for lang in langs:
        tmp = make_tmp("sea-lang-")
        try:
            subprocess.run([sys.executable, str(ROOT / "scripts" / "simulate_dataset.py"), str(tmp), "--skin", "aurora",
                            "--lang", lang, "--days", "5"], check=True, stdout=subprocess.DEVNULL)
            with Server(tmp) as s, sync_playwright() as p:
                for bn in browsers:
                    r = res.setdefault(bn, {}).setdefault(lang, {})
                    state = {}

                    def page():
                        if state.get("b"):
                            try:
                                state["b"].close()
                            except Exception:
                                pass
                        state["b"] = getattr(p, bn).launch()
                        pg = state["b"].new_context(viewport={"width": 390, "height": 844}, is_mobile=True,
                                                    has_touch=True, locale=lang).new_page()
                        pg.add_init_script(TRACK_JS)
                        pg.goto(s.url)
                        wait_settled(pg)
                        return pg
                    pg = page()
                    for pane in PANES + ["settings"]:
                        for attempt in (1, 2):
                            try:
                                if pane == "settings":
                                    pg.goto(s.url + "/settings")
                                else:
                                    pg.evaluate(SW, pane)
                                wait_settled(pg)
                                a = audit_pane(pg)
                                r[pane] = {k: a[k] for k in KEYS if a[k]}
                                break
                            except Exception as e:  # browser crash: relaunch once
                                if attempt == 2:
                                    r[pane] = {"error": [str(e)[:80]]}
                                else:
                                    pg = page()
                    state["b"].close()
        finally:
            rm_tree(tmp)
        Path(out).mkdir(parents=True, exist_ok=True)
        (Path(out) / "lang_audit.json").write_text(json.dumps(res, ensure_ascii=False, indent=1))
    return res


if __name__ == "__main__":
    # standalone: lang_audit_run.py OUT [langs]; under nas_rundgang (RUNDGANG_OUT set): lang_audit_run.py [langs]
    args = sys.argv[1:]
    out = os.environ.get("RUNDGANG_OUT") or (args.pop(0) if args else "lang-out")
    langs = args[0].split(",") if args else list(common.LANGS)
    run(out, langs, ["webkit", "chromium"])
