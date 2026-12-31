"""One chart, one period — even when a device stopped reporting months ago.

Covers the "my whole history is gone" report, which was not a data loss at
all. A preset range ("last 30 days") used to be anchored on each device's
OWN newest row, so a switch that last reported in January got the 30 days
before *its* last row. The chart's x-axis then spanned the union of all
those windows: nine months wide, with the real 30 days squeezed into the
right-hand quarter and a lone block of ancient bars at the far left. On the
install this was found on, a 30-day request returned 784 hourly buckets
from 2026-01-13 to 2026-10-03 — every value correct, and the picture
useless.

The anchor is still the newest row rather than the wall clock, on purpose:
a system that has been off for a day should show its last 30 days of data,
not 30 days of emptiness. It is now the newest row across the *selected*
devices, so one chart covers one period. A device with nothing in that
period simply has no bars.
"""
import datetime as dt
import json
import os
import sqlite3
import sys
import time

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from shelly_analyzer.io.config import load_config  # noqa: E402
from shelly_analyzer.io.storage import Storage  # noqa: E402
from shelly_analyzer.web.action_dispatch import ActionDispatcher  # noqa: E402

DAY = 86400


class _LiveStub:
    def snapshot(self, *a, **k):
        return {}


def _fill(db_path, key, first_hour, hours, watts):
    """Hourly samples straight into the table — the test owns this DB."""
    con = sqlite3.connect(db_path)
    with con:
        con.executemany(
            "INSERT OR REPLACE INTO samples "
            "(device_key, timestamp, a_act_power, total_power, energy_kwh) "
            "VALUES (?,?,?,?,?)",
            [(key, first_hour + i * 3600, watts, watts, watts / 1000.0)
             for i in range(hours)])
    con.close()


@pytest.fixture
def now():
    return (int(time.time()) // 3600) * 3600


@pytest.fixture
def two_days_of(tmp_path, now):
    """Ask for "the last 2 days" of some devices.

    "active" reports until now, "silent" stopped 200 days ago."""
    st = Storage(tmp_path / "data")
    _fill(str(st.db.db_path), "active", now - 5 * DAY, 5 * 24, 1000.0)
    _fill(str(st.db.db_path), "silent", now - 200 * DAY, 48, 500.0)
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(json.dumps({"devices": [
        {"key": k, "name": k.title(), "host": "127.0.0.1", "em_id": 0, "kind": "em"}
        for k in ("active", "silent")
    ]}))
    d = ActionDispatcher(load_config(cfg_path), st, _LiveStub(),
                         out_dir=tmp_path, cfg_path=cfg_path, lang="en")

    def ask(devices):
        r = d.dispatch("plots_data", {
            "view": "kwh", "mode": "hours", "len": "2", "unit": "days", "devices": devices,
        })
        assert r.get("ok"), r.get("error")
        return r

    return ask


def _ts(label):
    for form in ("%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(label, form).timestamp()
        except ValueError:
            continue
    raise AssertionError(f"not a dated label: {label!r}")


def test_a_silent_device_does_not_widen_the_axis(two_days_of, now):
    r = two_days_of("active,silent")
    labels = r.get("labels") or []
    assert 0 < len(labels) <= 2 * 24 + 2, "the axis is about 48 buckets wide, not months"
    # 🔑 The decisive property: the FIRST bucket must lie inside the
    # requested period. Counting buckets alone could pass on a chart that
    # happens to be short; this pins where the axis starts.
    assert _ts(labels[0]) >= now - 3 * DAY, f"the axis starts months back: {labels[0]}"

    traces = {t.get("key"): t for t in (r.get("traces") or [])}
    assert "active" in traces and any(traces["active"].get("y") or [])
    # The silent device has nothing to show in this period. Whether the
    # app draws an empty series or leaves it out, what must NOT happen is
    # that it drags its own window onto the axis.
    assert not any(traces.get("silent", {}).get("y") or [])


def test_a_silent_device_alone_shows_its_own_last_days(two_days_of):
    # Anchoring on data rather than on the clock is deliberate, so asking
    # for that device by itself must still find something.
    r = two_days_of("silent")
    assert any(any(t.get("y") or []) for t in (r.get("traces") or []))
