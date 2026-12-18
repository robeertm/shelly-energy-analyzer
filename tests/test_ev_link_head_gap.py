"""A charge whose beginning is missing from the data is not handed out.

Course that made this necessary: the stored data stops long before the live
memory begins (long auto-sync interval, short live retention). A charge that
started in that hole is seen only from the first live point on — shorter and
smaller than it was, but with a believable end. The link must hold it back
(and say so) until the next sync fills the hole, while a charge with no hole
before it, or one that starts well after the live memory begins, goes out as
before. These tests run the real ``ev_sessions`` path with a real frame and a
stubbed live memory.
"""
import os
import sys
import tempfile
from pathlib import Path

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from test_ev_link import _build, pruefe, LINK_KEY  # noqa: E402
from shelly_analyzer.services import ev_link  # noqa: E402


class _Live:
    def __init__(self, snap):
        self._snap = snap

    def snapshot(self):
        return self._snap


def _db_last(d) -> int:
    df = d._ev_read_window_df("wallbox", 7)
    return int(pd.Timestamp(df["timestamp"].max()).timestamp())


def _live(first_ts, idle_s, charge_s, step=30):
    pts = []
    t = first_ts
    for _ in range(idle_s // step):
        pts.append({"ts": t, "power_total_w": 0.0})
        t += step
    for _ in range(charge_s // step):
        pts.append({"ts": t, "power_total_w": 7000.0})
        t += step
    for _ in range(40):                      # 20 min of idle after the charge
        pts.append({"ts": t, "power_total_w": 0.0})
        t += step
    return pts


def _run(live_offset_s, idle_s, hold_s=30 * 86400):
    """``hold_s`` stands in for the hold limit: the fixture's charges are a day
    or so old, so the real limit would make the outcome depend on the clock."""
    saved = ev_link.HEAD_HOLD_MAX_S
    ev_link.HEAD_HOLD_MAX_S = hold_s
    try:
        return _run_inner(live_offset_s, idle_s)
    finally:
        ev_link.HEAD_HOLD_MAX_S = saved


def _run_inner(live_offset_s, idle_s):
    with tempfile.TemporaryDirectory() as tmp:
        cfg, d = _build(Path(tmp))
        last = _db_last(d)
        first = last + live_offset_s
        d.live_store = _Live({"wallbox": _live(first, idle_s, 2 * 3600)})
        raw = d.dispatch("ev_sessions", {"days": "7"})["data"]
        out = ev_link.handle("charges", {"days": "7"}, cfg, d.dispatch,
                             presented_token=LINK_KEY)["data"]
        return last, first, raw, out


def _live_charge(out, first):
    return [c for c in out["charges"] if c["start_ts"] >= first - 600]


def test_a_hole_before_the_live_memory_holds_the_charge_back():
    print("== hole + charge at the live start ==")
    last, first, raw, out = _run(6 * 3600, 0)
    pruefe("the gap is named", raw["coverage_gap"], {"from_ts": last, "to_ts": first})
    mine = [c for c in (raw["charges"] or []) if c["start_ts"] >= first - 600]
    pruefe("the log marks the charge", [c["head_unknown"] for c in mine], [True])
    pruefe("the link does not hand it out", _live_charge(out, first), [])
    pruefe("it is counted as head-unknown", out["pending_head_unknown"], 1)
    pruefe("and as pending", out["pending_settle"] >= 1, True)


def test_b_no_hole_hands_the_charge_out():
    print("== no hole ==")
    last, first, raw, out = _run(300, 0)
    pruefe("no gap reported", raw["coverage_gap"], None)
    pruefe("charge is handed out", len(_live_charge(out, first)), 1)
    pruefe("nothing held back for its head", out["pending_head_unknown"], 0)


def test_c_charge_well_after_the_live_start_is_handed_out():
    print("== hole, but the charge starts an hour later ==")
    last, first, raw, out = _run(6 * 3600, 3600)
    pruefe("gap is still named", raw["coverage_gap"] is not None, True)
    pruefe("charge is handed out", len(_live_charge(out, first)), 1)
    pruefe("nothing held back for its head", out["pending_head_unknown"], 0)
    mine = [c for c in raw["charges"] if c["start_ts"] >= first - 600]
    pruefe("and not marked", [c["head_unknown"] for c in mine], [False])


def test_d_a_charge_is_not_held_back_for_good():
    print("== hole that never fills: the charge goes out after the hold limit ==")
    # Still inside the limit: held back (see test a). Past it: handed out,
    # marked incomplete, and no longer counted as pending for its head.
    last, first, raw, out = _run(6 * 3600, 0, hold_s=60)
    mine = _live_charge(out, first)
    pruefe("charge is handed out", len(mine), 1)
    pruefe("and marked incomplete", [c["incomplete"] for c in mine], [True])
    pruefe("no longer pending for its head", out["pending_head_unknown"], 0)
    pruefe("the limit is named", out["head_hold_max_s"], 60)


def test_e_the_limit_is_one_day_and_complete_charges_are_not_marked():
    print("== limit and marking ==")
    pruefe("one day", ev_link.HEAD_HOLD_MAX_S, 86400)
    last, first, raw, out = _run(300, 0)
    pruefe("a charge with its start is not incomplete",
           [c["incomplete"] for c in _live_charge(out, first)], [False])
