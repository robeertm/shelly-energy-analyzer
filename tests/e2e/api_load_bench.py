"""Server-side time and size of the pane endpoints (no browser), median of several requests.

    python -m tests.e2e.api_load_bench [--n 5] [--gzip]
"""
from __future__ import annotations

import argparse
import statistics
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from tests.e2e import installations  # noqa: E402
from tests.e2e.common import Server, make_tmp, rm_tree  # noqa: E402

PATHS = ["/static/plotly.min.js", "/plots", "/api/plots_data?mode=power&metric=W&hours=24", "/api/costs", "/api/heatmap",
         "/api/history", "/api/weather_correlation", "/api/sankey", "/api/solar", "/api/co2", "/api/state"]


def get(url, gz):
    req = urllib.request.Request(url, headers={"Accept-Encoding": "gzip"} if gz else {})
    t = time.time()
    try:
        r = urllib.request.urlopen(req, timeout=120)
        b = r.read()
        return time.time() - t, len(b), r.status, r.headers.get("Content-Encoding", "")
    except Exception as e:
        return time.time() - t, 0, getattr(e, "code", 0), ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=5)
    ap.add_argument("--gzip", action="store_true")
    a = ap.parse_args()
    tmp = make_tmp("sea-apibench-")
    try:
        installations.materialize("f", tmp)
        with Server(tmp, {}) as srv:
            print(f"{'path':58} {'ms':>6} {'kB':>7} st enc")
            for p in PATHS:
                rs = [get(srv.url + p, a.gzip) for _ in range(a.n)]
                print(f"{p[:58]:58} {int(statistics.median(r[0] for r in rs)*1000):6d} {rs[-1][1]/1024:7.0f} {rs[-1][2]} {rs[-1][3]}")
    finally:
        rm_tree(tmp)


main()
