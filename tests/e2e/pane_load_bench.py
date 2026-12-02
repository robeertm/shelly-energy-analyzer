"""Per-pane load time and response sizes on a phone (390 px, WebKit), median of several runs.

The simulated house (``installations.build_f``) is served by a real server at the lowest
priority on one core (like a small board); the page is opened once per run, then every pane is
opened in turn.  For each pane the wall time from the tap until the network has been quiet
for 300 ms, the number of requests and the transferred / decoded bytes are recorded.

    python -m tests.e2e.pane_load_bench --runs 3 [--json out.json] [--browser webkit|chromium]
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from tests.e2e import installations  # noqa: E402
from tests.e2e.common import Server, launch_browser, make_tmp, rm_tree  # noqa: E402

PANES = ["plots", "costs", "heatmap", "solar", "weather", "compare", "co2", "anomalies", "forecast",
         "standby", "sankey", "battery", "goals", "tenants", "nilm"]


def _open_pane(page, name, stats):
    stats.clear()
    t0 = time.time()
    page.evaluate("""n => { const b=[...document.querySelectorAll('.nav-btn')].find(x=>(x.getAttribute('onclick')||'').includes("'"+n+"'"));
        if (b) switchPane(n,b); else switchPane(n,null); }""", name)
    last = time.time()
    seen = 0
    while time.time() - t0 < 60:
        time.sleep(0.1)
        if len(stats) != seen:
            seen = len(stats)
            last = time.time()
        elif time.time() - last > 0.4:
            break
    if name == "plots":
        # the charts live in an iframe: wait until the first chart is drawn in it
        while time.time() - t0 < 90:
            try:
                if page.evaluate("() => { const f=document.getElementById('plots-frame'); const d=f&&f.contentDocument; return !!(d && d.querySelector('.js-plotly-plot')); }"):
                    break
            except Exception:
                pass
            time.sleep(0.1)
        last = time.time()
    return {"ms": int((last - t0) * 1000), "requests": len(stats),
            "bytes": sum(s["wire"] for s in stats), "decoded": sum(s["body"] for s in stats)}


def run_once(pw, browser_name, url):
    br = launch_browser(pw, browser_name)
    ctx = br.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2,
                         **({"is_mobile": True, "has_touch": True} if browser_name == "webkit" else {}))
    page = ctx.new_page()
    stats = []

    def on_resp(r):
        try:
            h = r.headers
            wire = int(h.get("content-length") or 0)
            body = len(r.body())
            stats.append({"url": r.url.split("?")[0].replace(url, ""), "wire": wire or body, "body": body})
        except Exception:
            pass
    page.on("response", on_resp)
    page.goto(url + "/", wait_until="load")
    page.wait_for_timeout(2500)
    out = {}
    for n in PANES:
        out[n] = _open_pane(page, n, stats)
        out[n]["urls"] = [s["url"] for s in stats]
    br.close()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--browser", default="webkit")
    ap.add_argument("--json")
    a = ap.parse_args()
    from playwright.sync_api import sync_playwright
    tmp = make_tmp("sea-panebench-")
    try:
        installations.materialize("f", tmp)
        with Server(tmp, {}) as srv, sync_playwright() as pw:
            res = [run_once(pw, a.browser, srv.url) for _ in range(a.runs)]
        table = {}
        for n in PANES:
            table[n] = {"ms": int(statistics.median(r[n]["ms"] for r in res)),
                        "requests": res[-1][n]["requests"], "bytes": res[-1][n]["bytes"],
                        "decoded": res[-1][n]["decoded"], "urls": res[-1][n]["urls"]}
        print(f"{'pane':10} {'ms':>7} {'req':>4} {'wire kB':>9} {'decoded kB':>11}")
        for n, v in sorted(table.items(), key=lambda kv: -kv[1]["ms"]):
            print(f"{n:10} {v['ms']:7d} {v['requests']:4d} {v['bytes']/1024:9.0f} {v['decoded']/1024:11.0f}")
        if a.json:
            Path(a.json).write_text(json.dumps(table, indent=1))
    finally:
        rm_tree(tmp)


if __name__ == "__main__":
    main()
