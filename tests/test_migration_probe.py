"""Migration probe: data written by the last three minor versions survives.

For the newest patch release of each of the last three minor versions the test
builds fixture data with THAT version's own code (``git archive`` of the tag):
a database with synthetic samples for two devices over four months, a settings
file and a device-learner file. The current code then opens the lot and the
test compares what a user would miss: row counts, kWh sums per month, device
list, settings and learner data. Nothing here is real plant data.

Backward guard: a database stamped by a newer app (``user_version`` above this
app's ``SCHEMA_VERSION``) is refused with a plain message and left untouched.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import io
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from shelly_analyzer.io import database as dbmod  # noqa: E402
from shelly_analyzer.io.config import load_config  # noqa: E402
from shelly_analyzer.io.database import DatabaseTooNewError, EnergyDB, SCHEMA_VERSION  # noqa: E402
from shelly_analyzer.services.appliance_detector import TransitionLearner  # noqa: E402

TAGS = ["v17.10.5", "v17.11.13", "v17.12.2"]

# Runs inside the OLD tree (PYTHONPATH=<tree>/src): writes fixtures, prints nothing.
_MAKE = r'''
import sys, json, datetime as dt
from pathlib import Path
import pandas as pd
out = Path(sys.argv[1])
from shelly_analyzer.io.database import EnergyDB
from shelly_analyzer.io.config import AppConfig, DeviceConfig, save_config, load_config
cfg = AppConfig(devices=[
    DeviceConfig(key="shelly1", name="House", host="192.0.2.10", em_id=0),
    DeviceConfig(key="shelly2", name="Heat pump", host="192.0.2.11", em_id=0),
])
import dataclasses as dc
cfg = dc.replace(cfg,
    pricing=dc.replace(cfg.pricing, electricity_price_eur_per_kwh=0.2718, base_fee_eur_per_year=99.5),
    ui=dc.replace(cfg.ui, language="de"))
save_config(cfg, out / "config.json")
db = EnergyDB(out / "energy.db")
start = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
for n, key in enumerate(["shelly1", "shelly2"]):
    ts = [start + dt.timedelta(hours=h) for h in range(24 * 120)]
    df = pd.DataFrame({
        "timestamp": ts,
        "total_power": [200.0 + 50 * n + (h % 24) * 10 for h in range(len(ts))],
        "energy_kwh": [0.2 + 0.05 * n + (h % 24) * 0.01 for h in range(len(ts))],
    })
    db.insert_dataframe(key, df)
db.close()
from shelly_analyzer.services.appliance_detector import TransitionLearner
lr = TransitionLearner(persist_path=out / "device_learner.json")
t = 1_760_000_000.0
for i in range(40):
    for w in (100.0, 100.0, 100.0, 700.0, 700.0, 700.0, 700.0, 100.0, 100.0, 100.0, 100.0):
        lr.observe("shelly1", t, w); t += 1
    t += 5
lr.flush()
'''


def _make_tree(tag: str, dest: Path) -> Path:
    try:
        raw = subprocess.run(["git", "archive", tag, "src"], cwd=str(ROOT), check=True,
                             capture_output=True).stdout
    except Exception:
        pytest.skip(f"tag {tag} not available in this checkout")
    with tarfile.open(fileobj=io.BytesIO(raw)) as tf:
        tf.extractall(dest, **({'filter': 'data'} if hasattr(tarfile, 'data_filter') else {}))
    return dest


def _snapshot(db_path: Path) -> dict:
    con = sqlite3.connect(str(db_path))
    try:
        keys = sorted(r[0] for r in con.execute("SELECT DISTINCT device_key FROM samples"))
        counts = {k: con.execute("SELECT COUNT(*) FROM samples WHERE device_key=?", (k,)).fetchone()[0]
                  for k in keys}
        months = {}
        for k in keys:
            rows = con.execute(
                "SELECT strftime('%Y-%m', timestamp, 'unixepoch'), ROUND(SUM(energy_kwh), 6) "
                "FROM samples WHERE device_key=? GROUP BY 1 ORDER BY 1", (k,)).fetchall()
            months[k] = rows
        return {"keys": keys, "counts": counts, "months": months}
    finally:
        con.close()


@pytest.fixture(scope="module", params=TAGS)
def old_fixture(request, tmp_path_factory):
    tag = request.param
    base = tmp_path_factory.mktemp("probe-" + tag.replace(".", "_"))
    tree = _make_tree(tag, base / "tree")
    data = base / "data"
    data.mkdir()
    env = dict(os.environ, PYTHONPATH=str(tree / "src"))
    env.pop("SEA_APP_DIR", None)
    r = subprocess.run([sys.executable, "-c", _MAKE, str(data)], env=env, cwd=str(base),
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-2000:]
    return tag, data


def test_old_fixture_is_real(old_fixture):
    _, data = old_fixture
    snap = _snapshot(data / "energy.db")
    assert snap["keys"] == ["shelly1", "shelly2"]
    assert all(c == 24 * 120 for c in snap["counts"].values())
    assert sqlite3.connect(str(data / "energy.db")).execute("PRAGMA user_version").fetchone()[0] == 0


def test_current_version_upgrades_old_data_without_loss(old_fixture, tmp_path):
    tag, src = old_fixture
    work = tmp_path / "data"
    shutil.copytree(src, work)
    before = _snapshot(work / "energy.db")

    db = EnergyDB(work / "energy.db")
    try:
        # Device list and per-device reads through the app's own API.
        assert db.device_keys() == before["keys"]
        for k in before["keys"]:
            assert db.row_count(k) == before["counts"][k], tag
        hourly = db.query_hourly("shelly1")
        assert len(hourly) > 0
    finally:
        db.close()

    after = _snapshot(work / "energy.db")
    assert after == before, f"{tag}: samples changed by the upgrade"
    con = sqlite3.connect(str(work / "energy.db"))
    assert con.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
    # Every column of today's layout exists after the in-place upgrade.
    cols = {r[1] for r in con.execute("PRAGMA table_info(samples)")}
    assert set(dbmod.SAMPLE_COLUMNS) <= cols
    con.close()

    # A second start changes nothing (idempotent migration).
    EnergyDB(work / "energy.db").close()
    assert _snapshot(work / "energy.db") == before


def test_current_version_keeps_settings(old_fixture, tmp_path):
    tag, src = old_fixture
    work = tmp_path / "data"
    shutil.copytree(src, work)
    cfg = load_config(work / "config.json")
    assert [(d.key, d.name, d.host) for d in cfg.devices] == [
        ("shelly1", "House", "192.0.2.10"), ("shelly2", "Heat pump", "192.0.2.11")], tag
    assert cfg.pricing.electricity_price_eur_per_kwh == pytest.approx(0.2718)
    assert cfg.pricing.base_fee_eur_per_year == pytest.approx(99.5)
    assert cfg.ui.language == "de"
    # Loading (with its write-back of new blocks) twice is stable and keeps the values.
    cfg2 = load_config(work / "config.json")
    assert cfg2.pricing.electricity_price_eur_per_kwh == pytest.approx(0.2718)
    assert [d.key for d in cfg2.devices] == ["shelly1", "shelly2"]


def test_current_version_reads_old_learner_data(old_fixture, tmp_path):
    tag, src = old_fixture
    work = tmp_path / "data"
    shutil.copytree(src, work)
    old = json.loads((work / "device_learner.json").read_text())
    assert old["transitions"], "fixture learner has no learned steps"
    lr = TransitionLearner(persist_path=work / "device_learner.json")
    assert lr.get_transition_count() == len(old["transitions"]), tag
    assert [c.cluster_id for c in lr.get_clusters()] == [c["cluster_id"] for c in old["clusters"]]
    assert [round(c.centroid_w, 3) for c in lr.get_clusters()] == \
        [round(c["centroid_w"], 3) for c in old["clusters"]]


# --- backward guard ---------------------------------------------------------

def test_newer_database_is_refused_and_left_untouched(tmp_path):
    path = tmp_path / "energy.db"
    db = EnergyDB(path)
    db.close()
    con = sqlite3.connect(str(path))
    con.execute("INSERT INTO samples (device_key, timestamp, energy_kwh) VALUES ('d', 1, 2.5)")
    con.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
    con.commit()
    con.close()
    before = _snapshot(path)

    with pytest.raises(DatabaseTooNewError) as ei:
        EnergyDB(path)
    msg = str(ei.value)
    assert "newer version" in msg and "untouched" in msg

    con = sqlite3.connect(str(path))
    assert con.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION + 1
    con.close()
    assert _snapshot(path) == before


def test_schema_version_is_stamped_on_a_fresh_database(tmp_path):
    EnergyDB(tmp_path / "energy.db").close()
    con = sqlite3.connect(str(tmp_path / "energy.db"))
    assert con.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
    con.close()
