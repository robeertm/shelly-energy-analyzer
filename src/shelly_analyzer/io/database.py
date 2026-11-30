"""SQLite-based energy data storage (v6.0.0+).

Replaces CSV chunk files with a single indexed database for fast range queries.
Uses WAL mode for concurrent reads (web dashboard + UI) during writes (sync).
"""
from __future__ import annotations

import csv
import datetime
import io
import logging
import math
import sqlite3
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import pandas as pd

logger = logging.getLogger(__name__)

# Maximum plausible gap between samples (seconds).  If the time delta exceeds
# this, we treat the gap as missing data and assign zero energy rather than
# integrating power over an unrealistic span (e.g. device offline for days).
_MAX_DELTA_S = 600  # 10 minutes

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS samples (
    device_key  TEXT    NOT NULL,
    timestamp   INTEGER NOT NULL,
    -- Active power (W) per phase
    a_act_power REAL, b_act_power REAL, c_act_power REAL,
    -- Voltage (V) per phase: instantaneous / single-value columns
    a_voltage   REAL, b_voltage   REAL, c_voltage   REAL,
    -- Current (A) per phase: instantaneous / single-value columns
    a_current   REAL, b_current   REAL, c_current   REAL,
    -- Interval active energy (Wh) per phase
    a_total_act_energy REAL, b_total_act_energy REAL, c_total_act_energy REAL,
    -- Active power min/max per phase
    a_min_act_power REAL, a_max_act_power REAL,
    b_min_act_power REAL, b_max_act_power REAL,
    c_min_act_power REAL, c_max_act_power REAL,
    -- Computed totals
    total_power REAL,
    energy_kwh  REAL,
    PRIMARY KEY (device_key, timestamp)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS hourly_energy (
    device_key   TEXT    NOT NULL,
    hour_ts      INTEGER NOT NULL,
    kwh          REAL    NOT NULL DEFAULT 0,
    avg_power_w  REAL,
    max_power_w  REAL,
    sample_count INTEGER DEFAULT 0,
    PRIMARY KEY (device_key, hour_ts)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS monthly_energy (
    device_key   TEXT    NOT NULL,
    month_ts     INTEGER NOT NULL,   -- Unix seconds: 1st of month 00:00 UTC
    kwh          REAL    NOT NULL DEFAULT 0,
    avg_power_w  REAL,
    max_power_w  REAL,
    min_power_w  REAL,
    -- Per-phase voltage averages
    avg_a_voltage REAL, avg_b_voltage REAL, avg_c_voltage REAL,
    min_a_voltage REAL, min_b_voltage REAL, min_c_voltage REAL,
    max_a_voltage REAL, max_b_voltage REAL, max_c_voltage REAL,
    -- Per-phase current averages
    avg_a_current REAL, avg_b_current REAL, avg_c_current REAL,
    max_a_current REAL, max_b_current REAL, max_c_current REAL,
    -- Neutral current
    avg_n_current REAL, max_n_current REAL,
    -- Grid frequency
    avg_freq_hz  REAL,
    sample_count INTEGER DEFAULT 0,
    PRIMARY KEY (device_key, month_ts)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS device_meta (
    device_key  TEXT PRIMARY KEY,
    last_end_ts INTEGER,
    updated_at  INTEGER
);

CREATE TABLE IF NOT EXISTS co2_intensity (
    hour_ts            INTEGER PRIMARY KEY,  -- Unix seconds: start of hour UTC
    zone               TEXT    NOT NULL,
    intensity_g_per_kwh REAL   NOT NULL,
    source             TEXT,                 -- e.g. "entsoe" or "static"
    fetched_at         INTEGER               -- Unix seconds when this row was written
);

CREATE TABLE IF NOT EXISTS co2_fuel_mix (
    hour_ts INTEGER NOT NULL,
    zone    TEXT    NOT NULL,
    fuel    TEXT    NOT NULL,
    mw      REAL    NOT NULL,
    PRIMARY KEY (hour_ts, zone, fuel)
);

CREATE TABLE IF NOT EXISTS weather_data (
    hour_ts     INTEGER PRIMARY KEY,
    temp_c      REAL,
    humidity_pct REAL,
    wind_speed_ms REAL,
    clouds_pct  REAL,
    pressure_hpa REAL,
    description TEXT,
    fetched_at  INTEGER
);

CREATE TABLE IF NOT EXISTS spot_prices (
    slot_ts       INTEGER NOT NULL,
    zone          TEXT    NOT NULL,
    price_eur_mwh REAL    NOT NULL,
    resolution    INTEGER NOT NULL DEFAULT 3600,
    source        TEXT,
    fetched_at    INTEGER,
    PRIMARY KEY (slot_ts, zone)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS ev_charging_sessions (
    session_id   TEXT    PRIMARY KEY,
    device_key   TEXT    NOT NULL,
    start_ts     INTEGER NOT NULL,
    end_ts       INTEGER NOT NULL,
    energy_kwh   REAL    NOT NULL DEFAULT 0,
    peak_power_w REAL,
    avg_power_w  REAL,
    cost_eur     REAL,
    cost_model   TEXT    DEFAULT 'fixed'
);

CREATE TABLE IF NOT EXISTS battery_state (
    timestamp   INTEGER NOT NULL,
    device_key  TEXT    NOT NULL,
    soc_pct     REAL,
    power_w     REAL,
    mode        TEXT,
    cycle_count INTEGER DEFAULT 0,
    PRIMARY KEY (timestamp, device_key)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS badges (
    badge_id    TEXT    NOT NULL,
    device_key  TEXT    NOT NULL DEFAULT '',
    unlocked_at INTEGER NOT NULL,
    value       REAL    DEFAULT 0,
    PRIMARY KEY (badge_id, device_key)
);

CREATE TABLE IF NOT EXISTS goals (
    goal_id      TEXT    PRIMARY KEY,
    device_key   TEXT    NOT NULL DEFAULT '',
    period_start INTEGER NOT NULL,
    period_end   INTEGER NOT NULL,
    target_kwh   REAL    NOT NULL,
    actual_kwh   REAL    DEFAULT 0,
    achieved     INTEGER DEFAULT 0
);
"""

#: Schema generation stamped into ``PRAGMA user_version``. Databases written by
#: versions before the stamp carry 0 and are upgraded in place (additive only).
#: Raise it ONLY together with a migration; an older app then refuses the file
#: instead of running on a layout it does not know.
SCHEMA_VERSION = 1


class DatabaseTooNewError(RuntimeError):
    """The database was written by a newer app version than this one."""


# Additional columns added in v6.0.0.2 for full Shelly EMData CSV support.
# ALTER TABLE ADD COLUMN is used for backward compatibility (existing DBs).
_EXTRA_COLUMNS: Tuple[Tuple[str, str], ...] = (
    # Fundamental / return active energy per phase
    ("a_fund_act_energy", "REAL"), ("b_fund_act_energy", "REAL"), ("c_fund_act_energy", "REAL"),
    ("a_total_act_ret_energy", "REAL"), ("b_total_act_ret_energy", "REAL"), ("c_total_act_ret_energy", "REAL"),
    ("a_fund_act_ret_energy", "REAL"), ("b_fund_act_ret_energy", "REAL"), ("c_fund_act_ret_energy", "REAL"),
    # Reactive energy per phase (needed for VAR sign)
    ("a_lag_react_energy", "REAL"), ("b_lag_react_energy", "REAL"), ("c_lag_react_energy", "REAL"),
    ("a_lead_react_energy", "REAL"), ("b_lead_react_energy", "REAL"), ("c_lead_react_energy", "REAL"),
    # Apparent power min/max per phase (needed for VAR / cos phi)
    ("a_max_aprt_power", "REAL"), ("a_min_aprt_power", "REAL"),
    ("b_max_aprt_power", "REAL"), ("b_min_aprt_power", "REAL"),
    ("c_max_aprt_power", "REAL"), ("c_min_aprt_power", "REAL"),
    # Voltage min/max/avg per phase (Shelly EMData format)
    ("a_max_voltage", "REAL"), ("a_min_voltage", "REAL"), ("a_avg_voltage", "REAL"),
    ("b_max_voltage", "REAL"), ("b_min_voltage", "REAL"), ("b_avg_voltage", "REAL"),
    ("c_max_voltage", "REAL"), ("c_min_voltage", "REAL"), ("c_avg_voltage", "REAL"),
    # Current min/max/avg per phase (Shelly EMData format)
    ("a_max_current", "REAL"), ("a_min_current", "REAL"), ("a_avg_current", "REAL"),
    ("b_max_current", "REAL"), ("b_min_current", "REAL"), ("b_avg_current", "REAL"),
    ("c_max_current", "REAL"), ("c_min_current", "REAL"), ("c_avg_current", "REAL"),
    # Neutral current
    ("n_max_current", "REAL"), ("n_min_current", "REAL"), ("n_avg_current", "REAL"),
    # Grid frequency (Hz) – average of all three phases
    ("freq_hz", "REAL"),
)

# All known sample columns in canonical order (base + extra).
SAMPLE_COLUMNS: Tuple[str, ...] = (
    "device_key", "timestamp",
    "a_act_power", "b_act_power", "c_act_power",
    "a_voltage", "b_voltage", "c_voltage",
    "a_current", "b_current", "c_current",
    "a_total_act_energy", "b_total_act_energy", "c_total_act_energy",
    "a_min_act_power", "a_max_act_power",
    "b_min_act_power", "b_max_act_power",
    "c_min_act_power", "c_max_act_power",
    "total_power", "energy_kwh",
) + tuple(col for col, _ in _EXTRA_COLUMNS)

# Timestamp column name variations (same as csv_read.TS_CANDIDATES).
_TS_NAMES = {"timestamp", "ts", "time", "datetime", "date"}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _safe_float(v) -> Optional[float]:
    """Convert to float or None."""
    if v is None or v == "":
        return None
    try:
        f = float(v)
        return f
    except (ValueError, TypeError):
        return None


def _detect_ts_magnitude(median_val: float) -> str:
    """Detect unix timestamp scale from median value."""
    if median_val > 1e15:
        return "ns"
    if median_val > 1e12:
        return "ms"
    return "s"


def _compute_energy_row(
    total_power: Optional[float],
    delta_s: float,
    a_energy: Optional[float],
    b_energy: Optional[float],
    c_energy: Optional[float],
    a_ret_energy: Optional[float] = None,
    b_ret_energy: Optional[float] = None,
    c_ret_energy: Optional[float] = None,
) -> Tuple[Optional[float], Optional[float]]:
    """Compute (total_power, energy_kwh) for a single row.

    Prefers interval energy (Wh) if available, otherwise integrates power.
    Returns (total_power, energy_kwh).

    For a bidirectional (grid) meter the per-phase EXPORT (returned) energy is
    subtracted so energy_kwh is SIGNED net = import − export (negative during
    feed-in). Consumption-only devices report no ret energy (None→0), so
    net == import and their values are unchanged. The gate stays on the IMPORT
    columns only — ret values never decide which branch is taken.
    """
    # Cap delta to avoid absurd energy values during data gaps.
    if delta_s > _MAX_DELTA_S:
        delta_s = 0.0

    # If interval energy columns are available, use them.
    if a_energy is not None and b_energy is not None and c_energy is not None:
        wh = (a_energy if a_energy else 0.0) + (b_energy if b_energy else 0.0) + (c_energy if c_energy else 0.0)
        wh -= (a_ret_energy or 0.0) + (b_ret_energy or 0.0) + (c_ret_energy or 0.0)
        kwh = wh / 1000.0
        # Derive average power from energy (avoid div/0); carries the sign of the
        # net energy so exporting intervals show negative average power too.
        if delta_s > 0:
            tp = (kwh * 1000.0) * (3600.0 / delta_s)
        else:
            tp = total_power
        return tp, kwh

    # Otherwise integrate power over time.
    if total_power is not None and delta_s > 0:
        kwh = (total_power * (delta_s / 3600.0)) / 1000.0
        return total_power, kwh

    return total_power, 0.0


# ---------------------------------------------------------------------------
# EnergyDB
# ---------------------------------------------------------------------------


def _neutral_current(n_given: Optional[float], a: Optional[float], b: Optional[float],
                     c: Optional[float]) -> Optional[float]:
    """Neutral current of a row: the measured value if there is one, else the
    120° formula ``_backfill_n_current`` applies (the same numbers).

    Rows inserted without it were all rewritten by that backfill at the next
    start: the plug minute history and EMData imports without an N column — on
    every restart and update every row since the previous start once more
    (issue #20 follow-up). Computing it on insert leaves the backfill nothing."""
    if n_given is not None:
        return n_given
    if a is None and b is None and c is None:
        return None
    a, b, c = float(a or 0.0), float(b or 0.0), float(c or 0.0)
    return math.sqrt(max(a * a + b * b + c * c - a * b - a * c - b * c, 0.0))


class EnergyDB:
    """Thread-safe SQLite wrapper for energy sample data."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._write_lock = threading.Lock()
        self._local = threading.local()
        # Per-device measurement-compensation factors {device_key: factor}.
        # Empty / 1.0 == no-op (default). Set from config via set_compensation();
        # applied at read time to power & energy columns so a changed factor
        # corrects all past + future values on the fly (no data migration).
        #
        # ``_comp_factors`` holds the *fallback* factor used for samples whose
        # timestamp is older than the first history entry (and as the only
        # factor when no history exists). ``_comp_history`` holds the time-
        # stamped step function: {device_key: list[(effective_from_ts, factor)]}
        # sorted ascending. _comp_factor_at(key, ts) returns the right value.
        self._comp_factors: dict = {}
        self._comp_history: dict = {}
        # Ensure schema exists (uses the writer connection).
        conn = self._conn()
        found = int(conn.execute("PRAGMA user_version").fetchone()[0])
        if found > SCHEMA_VERSION:
            # Never touch it: a downgrade must not rewrite or "repair" data it
            # does not understand. The file stays byte-for-byte as it was.
            self.close()
            raise DatabaseTooNewError(
                f"{self.db_path.name} was written by a newer version of the app "
                f"(database format {found}, this version understands up to "
                f"{SCHEMA_VERSION}). Update the app instead of going back; "
                "the data was left untouched."
            )
        with conn:
            conn.executescript(_SCHEMA_SQL)
        # Migrate schema: add any missing columns from _EXTRA_COLUMNS.
        self._ensure_extra_columns(conn)
        # Backfill neutral current from phase currents where missing.
        self._backfill_n_current(conn)
        if found < SCHEMA_VERSION:
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        # Apply retention policy: compress data older than 2 years to monthly.
        try:
            self.apply_retention()
        except Exception:
            logger.debug("Retention policy application skipped", exc_info=True)

    def _ensure_extra_columns(self, conn: sqlite3.Connection) -> None:
        """Add any missing columns to the samples table (idempotent)."""
        try:
            existing = {row[1].lower() for row in conn.execute("PRAGMA table_info(samples)").fetchall()}
        except Exception:
            return
        for col_name, col_type in _EXTRA_COLUMNS:
            if col_name.lower() not in existing:
                try:
                    conn.execute(f"ALTER TABLE samples ADD COLUMN {col_name} {col_type}")
                    logger.info("Added column '%s' to samples table", col_name)
                except Exception:
                    pass  # Column might already exist from a concurrent init.

    def _backfill_n_current(self, conn: sqlite3.Connection) -> None:
        """Compute n_avg_current from phase currents where it is NULL.

        Uses the 120° displacement formula:
            I_N = sqrt(Ia² + Ib² + Ic² - Ia·Ib - Ia·Ic - Ib·Ic)
        """
        try:
            existing = {row[1].lower() for row in conn.execute("PRAGMA table_info(samples)").fetchall()}
            needed = {"n_avg_current", "a_avg_current", "b_avg_current", "c_avg_current"}
            if not needed.issubset(existing):
                if not {"n_avg_current", "a_current", "b_current", "c_current"}.issubset(existing):
                    return
            row = conn.execute(
                "SELECT 1 FROM samples WHERE n_avg_current IS NULL "
                "AND (a_avg_current IS NOT NULL OR a_current IS NOT NULL) LIMIT 1"
            ).fetchone()
            if row is None:
                return
            logger.info("Backfilling n_avg_current from phase currents …")
            ia = "COALESCE(a_avg_current, a_current, 0)"
            ib = "COALESCE(b_avg_current, b_current, 0)"
            ic = "COALESCE(c_avg_current, c_current, 0)"
            # Only process rows that actually have at least one phase current value.
            # Use the raw (non-COALESCE) columns for the NULL check so rows with
            # no current data at all are skipped efficiently.
            has_current = (
                "a_avg_current IS NOT NULL OR a_current IS NOT NULL OR "
                "b_avg_current IS NOT NULL OR b_current IS NOT NULL OR "
                "c_avg_current IS NOT NULL OR c_current IS NOT NULL"
            )
            cursor = conn.execute(
                f"SELECT device_key, timestamp, {ia}, {ib}, {ic} "
                f"FROM samples WHERE n_avg_current IS NULL "
                f"AND ({has_current})"
            )
            import math
            batch = []
            for dk, ts, a, b, c in cursor:
                a, b, c = float(a or 0), float(b or 0), float(c or 0)
                n = math.sqrt(max(a*a + b*b + c*c - a*b - a*c - b*c, 0.0))
                batch.append((n, dk, ts))
                if len(batch) >= 5000:
                    conn.executemany(
                        "UPDATE samples SET n_avg_current = ? WHERE device_key = ? AND timestamp = ?",
                        batch,
                    )
                    batch.clear()
            if batch:
                conn.executemany(
                    "UPDATE samples SET n_avg_current = ? WHERE device_key = ? AND timestamp = ?",
                    batch,
                )
            conn.commit()
            logger.info("Backfilled n_avg_current for historical samples")
        except Exception:
            logger.debug("n_avg_current backfill skipped", exc_info=True)

    # -- connection management (one connection per thread) -------------------

    def _conn(self) -> sqlite3.Connection:
        c = getattr(self._local, "conn", None)
        if c is None:
            c = sqlite3.connect(str(self.db_path), timeout=30.0)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA synchronous=NORMAL")
            c.execute("PRAGMA cache_size=-8000")  # 8 MB cache
            c.execute("PRAGMA temp_store=MEMORY")
            self._local.conn = c
        return c

    def close(self) -> None:
        c = getattr(self._local, "conn", None)
        if c is not None:
            try:
                c.close()
            except Exception:
                pass
            self._local.conn = None

    # -- insert methods ------------------------------------------------------

    def insert_csv_bytes(self, device_key: str, csv_bytes: bytes) -> int:
        """Parse raw CSV bytes (as returned by Shelly EMData API) and insert.

        Returns number of rows inserted.
        """
        try:
            text = csv_bytes.decode("utf-8", errors="replace")
        except Exception:
            text = csv_bytes.decode("latin-1", errors="replace")

        reader = csv.DictReader(io.StringIO(text))
        if reader.fieldnames is None:
            return 0

        # Normalize header names to lowercase.
        header_map = {h: h.strip().lower() for h in reader.fieldnames}

        # Find timestamp column.
        ts_col = None
        for orig, norm in header_map.items():
            if norm in _TS_NAMES:
                ts_col = orig
                break
        if ts_col is None:
            logger.warning("CSV has no timestamp column (headers: %s)", list(reader.fieldnames))
            return 0

        # Detect timestamp scale from first few rows.
        rows_raw = list(reader)
        if not rows_raw:
            return 0

        ts_vals = [_safe_float(r.get(ts_col)) for r in rows_raw[:20]]
        ts_nums = [v for v in ts_vals if v is not None and v > 0]
        if not ts_nums:
            return 0
        ts_scale = _detect_ts_magnitude(sorted(ts_nums)[len(ts_nums) // 2])
        ts_divisor = {"s": 1, "ms": 1000, "ns": 1_000_000_000}.get(ts_scale, 1)

        # Build a lookup: normalised column name → original header key.
        _norm_to_orig: Dict[str, str] = {}
        for orig, norm in header_map.items():
            if norm not in _norm_to_orig:
                _norm_to_orig[norm] = orig

        # Build insert rows.
        insert_rows: list = []
        prev_ts: Optional[int] = None

        for row in rows_raw:
            raw_ts = _safe_float(row.get(ts_col))
            if raw_ts is None or raw_ts <= 0:
                continue
            ts_int = int(raw_ts / ts_divisor)

            # Map CSV columns → DB columns.
            def _get(csv_name: str) -> Optional[float]:
                orig_key = _norm_to_orig.get(csv_name)
                if orig_key is not None:
                    return _safe_float(row.get(orig_key))
                return None

            def _get_fallback(name1: str, name2: str) -> Optional[float]:
                """Return the first non-None value (0.0 is a valid reading)."""
                v = _get(name1)
                return v if v is not None else _get(name2)

            a_p = _get_fallback("a_act_power", "act_power_a")
            b_p = _get_fallback("b_act_power", "act_power_b")
            c_p = _get_fallback("c_act_power", "act_power_c")
            total_p = (a_p if a_p is not None else 0.0) + (b_p if b_p is not None else 0.0) + (c_p if c_p is not None else 0.0)

            a_e = _get("a_total_act_energy")
            b_e = _get("b_total_act_energy")
            c_e = _get("c_total_act_energy")
            # Export (returned) energy for a bidirectional grid meter — subtracted
            # inside _compute_energy_row to yield signed net energy_kwh.
            a_re = _get("a_total_act_ret_energy")
            b_re = _get("b_total_act_ret_energy")
            c_re = _get("c_total_act_ret_energy")

            delta_s = float(ts_int - prev_ts) if prev_ts is not None and prev_ts < ts_int else 0.0
            tp, kwh = _compute_energy_row(total_p, delta_s, a_e, b_e, c_e, a_re, b_re, c_re)

            # Frequency: prefer pre-computed column; else average the per-phase columns.
            # Read each key exactly once to avoid redundant dict lookups.
            _fhz = _get("freq_hz")
            if _fhz is None:
                _fphase = [v for v in (_get("a_freq"), _get("b_freq"), _get("c_freq")) if v is not None]
                _fhz = sum(_fphase) / len(_fphase) if _fphase else None

            insert_rows.append((
                device_key, ts_int,
                # Base columns
                a_p, b_p, c_p,
                _get_fallback("a_voltage", "a_avg_voltage"),
                _get_fallback("b_voltage", "b_avg_voltage"),
                _get_fallback("c_voltage", "c_avg_voltage"),
                _get_fallback("a_current", "a_avg_current"),
                _get_fallback("b_current", "b_avg_current"),
                _get_fallback("c_current", "c_avg_current"),
                a_e, b_e, c_e,
                _get("a_min_act_power"), _get("a_max_act_power"),
                _get("b_min_act_power"), _get("b_max_act_power"),
                _get("c_min_act_power"), _get("c_max_act_power"),
                tp, kwh,
                # Extra columns (v6.0.0.2)
                _get("a_fund_act_energy"), _get("b_fund_act_energy"), _get("c_fund_act_energy"),
                _get("a_total_act_ret_energy"), _get("b_total_act_ret_energy"), _get("c_total_act_ret_energy"),
                _get("a_fund_act_ret_energy"), _get("b_fund_act_ret_energy"), _get("c_fund_act_ret_energy"),
                _get("a_lag_react_energy"), _get("b_lag_react_energy"), _get("c_lag_react_energy"),
                _get("a_lead_react_energy"), _get("b_lead_react_energy"), _get("c_lead_react_energy"),
                _get("a_max_aprt_power"), _get("a_min_aprt_power"),
                _get("b_max_aprt_power"), _get("b_min_aprt_power"),
                _get("c_max_aprt_power"), _get("c_min_aprt_power"),
                _get("a_max_voltage"), _get("a_min_voltage"), _get("a_avg_voltage"),
                _get("b_max_voltage"), _get("b_min_voltage"), _get("b_avg_voltage"),
                _get("c_max_voltage"), _get("c_min_voltage"), _get("c_avg_voltage"),
                _get("a_max_current"), _get("a_min_current"), _get("a_avg_current"),
                _get("b_max_current"), _get("b_min_current"), _get("b_avg_current"),
                _get("c_max_current"), _get("c_min_current"), _get("c_avg_current"),
                _get("n_max_current"), _get("n_min_current"),
                _neutral_current(_get("n_avg_current"),
                                 *(_get_fallback(f"{p}_avg_current", f"{p}_current") for p in "abc")),
                _fhz,
            ))
            prev_ts = ts_int

        if not insert_rows:
            return 0

        placeholders = ",".join(["?"] * len(SAMPLE_COLUMNS))
        sql = f"INSERT OR REPLACE INTO samples ({','.join(SAMPLE_COLUMNS)}) VALUES ({placeholders})"

        # Compute actual min/max timestamps (data may not be sorted).
        all_ts = [r[1] for r in insert_rows]
        ts_min = min(all_ts)
        ts_max = max(all_ts)

        with self._write_lock:
            conn = self._conn()
            with conn:
                conn.executemany(sql, insert_rows)
                # Update hourly aggregation inside the same transaction.
                self._update_hourly_inner(conn, device_key, ts_min, ts_max)

        return len(insert_rows)

    def insert_dataframe(self, device_key: str, df: pd.DataFrame) -> int:
        """Bulk-insert from a pandas DataFrame (used by CSV migration).

        Expects the DataFrame to already have 'timestamp' (datetime) and
        optionally 'total_power', 'energy_kwh' columns.
        """
        return self.insert_dataframes({device_key: df})

    def insert_dataframes(self, frames: Dict[str, pd.DataFrame]) -> int:
        """Insert the rows of several devices in ONE transaction.

        The minute history of plugs (``LiveHistoryRecorder``) writes one row per
        device every minute. As one transaction per device that is eight WAL
        commits a minute for eight plugs, each dirtying its own pages of the
        WAL, the ``-shm`` index and the hourly table; together they share them
        (issue #20 follow-up). Returns the number of rows written."""
        prepared = []
        for device_key, df in (frames or {}).items():
            rows = self._dataframe_rows(device_key, df)
            if rows:
                prepared.append((device_key, rows))
        if not prepared:
            return 0

        placeholders = ",".join(["?"] * len(SAMPLE_COLUMNS))
        sql = f"INSERT OR REPLACE INTO samples ({','.join(SAMPLE_COLUMNS)}) VALUES ({placeholders})"

        with self._write_lock:
            conn = self._conn()
            with conn:
                for device_key, rows in prepared:
                    conn.executemany(sql, rows)
                    # Compute actual min/max timestamps (data may not be sorted)
                    # and update the hourly aggregation inside the same transaction.
                    all_ts = [r[1] for r in rows]
                    self._update_hourly_inner(conn, device_key, min(all_ts), max(all_ts))

        return sum(len(rows) for _, rows in prepared)

    def _dataframe_rows(self, device_key: str, df: Optional[pd.DataFrame]) -> list:
        """The ``samples`` tuples of one device's DataFrame (no database access)."""
        if df is None or df.empty:
            return []

        rows: list = []
        for _, r in df.iterrows():
            ts_val = r.get("timestamp")
            if pd.isna(ts_val):
                continue
            # Convert datetime → unix seconds.
            if hasattr(ts_val, "timestamp"):
                ts_int = int(ts_val.timestamp())
            else:
                ts_int = int(ts_val)

            def _col(name: str) -> Optional[float]:
                v = r.get(name)
                if v is not None and not (isinstance(v, float) and pd.isna(v)):
                    try:
                        return float(v)
                    except (ValueError, TypeError):
                        pass
                return None

            def _col_fallback(name1: str, name2: str) -> Optional[float]:
                """Return first non-None column value (0.0 is valid)."""
                v = _col(name1)
                return v if v is not None else _col(name2)

            def _n_avg() -> Optional[float]:
                return _neutral_current(_col("n_avg_current"),
                                        *(_col_fallback(f"{p}_avg_current", f"{p}_current") for p in "abc"))

            rows.append((
                device_key, ts_int,
                # Base columns
                _col("a_act_power"), _col("b_act_power"), _col("c_act_power"),
                _col_fallback("a_voltage", "a_avg_voltage"),
                _col_fallback("b_voltage", "b_avg_voltage"),
                _col_fallback("c_voltage", "c_avg_voltage"),
                _col_fallback("a_current", "a_avg_current"),
                _col_fallback("b_current", "b_avg_current"),
                _col_fallback("c_current", "c_avg_current"),
                _col("a_total_act_energy"), _col("b_total_act_energy"), _col("c_total_act_energy"),
                _col("a_min_act_power"), _col("a_max_act_power"),
                _col("b_min_act_power"), _col("b_max_act_power"),
                _col("c_min_act_power"), _col("c_max_act_power"),
                _col("total_power"), _col("energy_kwh"),
                # Extra columns (v6.0.0.2)
                _col("a_fund_act_energy"), _col("b_fund_act_energy"), _col("c_fund_act_energy"),
                _col("a_total_act_ret_energy"), _col("b_total_act_ret_energy"), _col("c_total_act_ret_energy"),
                _col("a_fund_act_ret_energy"), _col("b_fund_act_ret_energy"), _col("c_fund_act_ret_energy"),
                _col("a_lag_react_energy"), _col("b_lag_react_energy"), _col("c_lag_react_energy"),
                _col("a_lead_react_energy"), _col("b_lead_react_energy"), _col("c_lead_react_energy"),
                _col("a_max_aprt_power"), _col("a_min_aprt_power"),
                _col("b_max_aprt_power"), _col("b_min_aprt_power"),
                _col("c_max_aprt_power"), _col("c_min_aprt_power"),
                _col("a_max_voltage"), _col("a_min_voltage"), _col("a_avg_voltage"),
                _col("b_max_voltage"), _col("b_min_voltage"), _col("b_avg_voltage"),
                _col("c_max_voltage"), _col("c_min_voltage"), _col("c_avg_voltage"),
                _col("a_max_current"), _col("a_min_current"), _col("a_avg_current"),
                _col("b_max_current"), _col("b_min_current"), _col("b_avg_current"),
                _col("c_max_current"), _col("c_min_current"), _col("c_avg_current"),
                _col("n_max_current"), _col("n_min_current"), _n_avg(),
                _col("freq_hz"),
            ))
        return rows

    # -- measurement compensation -------------------------------------------

    def set_compensation(self, factors: dict) -> None:
        """Set per-device *fallback* compensation factors {device_key: factor}.

        The fallback applies to samples older than the first history entry,
        and is the only factor used when no history exists. A factor of 1.0
        (or missing) is a no-op."""
        self._comp_factors = {str(k): float(v) for k, v in (factors or {}).items()}

    def set_compensation_history(self, history: dict) -> None:
        """Set per-device time-stamped compensation step function.

        ``history`` maps device_key → list[(effective_from_ts, factor)]. Entries
        may be unsorted; we sort here. Once set, samples are scaled with the
        latest entry whose ``effective_from_ts <= sample_ts``; samples older
        than the first entry use the fallback from ``set_compensation()``."""
        cleaned: dict = {}
        for k, entries in (history or {}).items():
            try:
                rows = [(int(ts), float(f)) for (ts, f) in entries]
            except Exception:
                continue
            rows.sort(key=lambda r: r[0])
            cleaned[str(k)] = rows
        self._comp_history = cleaned

    def _comp_factor(self, device_key: str) -> float:
        """Return the *current* factor — the latest history entry, or the
        fallback if there is no history. Used by live/MQTT paths."""
        hist = self._comp_history.get(str(device_key))
        if hist:
            return float(hist[-1][1])
        try:
            return float(self._comp_factors.get(str(device_key), 1.0))
        except Exception:
            return 1.0

    def _comp_factor_at(self, device_key: str, ts: int) -> float:
        """Return the factor that applies at epoch second ``ts``."""
        hist = self._comp_history.get(str(device_key))
        if hist:
            try:
                ts_i = int(ts)
            except Exception:
                return float(hist[-1][1])
            # last entry with effective_from_ts <= ts_i
            lo, hi = 0, len(hist)
            while lo < hi:
                mid = (lo + hi) // 2
                if hist[mid][0] <= ts_i:
                    lo = mid + 1
                else:
                    hi = mid
            if lo == 0:
                # before first history entry → fallback
                try:
                    return float(self._comp_factors.get(str(device_key), 1.0))
                except Exception:
                    return 1.0
            return float(hist[lo - 1][1])
        try:
            return float(self._comp_factors.get(str(device_key), 1.0))
        except Exception:
            return 1.0

    @staticmethod
    def _comp_is_power_energy(col: str) -> bool:
        c = col.lower()
        return ("power" in c) or ("energy" in c) or c == "kwh" or c.endswith("_kwh")

    @staticmethod
    def _comp_ts_column(df) -> Optional[str]:
        for c in ("timestamp", "hour_ts", "slot_ts", "ts"):
            if c in df.columns:
                return c
        return None

    def _comp_factor_series(self, device_key: str, ts_series) -> Optional["pd.Series"]:
        """Return a per-row factor Series aligned to ``ts_series`` (epoch seconds
        as int OR pandas datetime). Returns None if no compensation applies and
        the caller can skip multiplication entirely."""
        hist = self._comp_history.get(str(device_key))
        fallback = 1.0
        try:
            fallback = float(self._comp_factors.get(str(device_key), 1.0))
        except Exception:
            fallback = 1.0
        if not hist:
            if fallback == 1.0:
                return None
            return pd.Series([fallback] * len(ts_series), index=ts_series.index)

        try:
            import numpy as _np
            # Normalise ts → epoch seconds int64
            if pd.api.types.is_datetime64_any_dtype(ts_series):
                ts_arr = ts_series.astype("datetime64[s]").astype("int64").to_numpy()
            else:
                ts_arr = pd.to_numeric(ts_series, errors="coerce").fillna(0).astype("int64").to_numpy()
            boundaries = _np.array([h[0] for h in hist], dtype="int64")
            factors = _np.array([h[1] for h in hist], dtype="float64")
            idx = _np.searchsorted(boundaries, ts_arr, side="right") - 1
            # idx == -1 → before first entry → fallback
            out = _np.where(idx >= 0, factors[idx.clip(0)], fallback)
            return pd.Series(out, index=ts_series.index)
        except Exception:
            # Fallback to scalar last-entry factor
            f = float(hist[-1][1])
            if f == 1.0:
                return None
            return pd.Series([f] * len(ts_series), index=ts_series.index)

    def _apply_comp(self, df, device_key: str):
        """Scale all power/energy columns of *df* by the device factor.

        With history: per-row factor by looking up each row's timestamp in the
        step function (vectorized via searchsorted). Without history: scalar
        fallback factor (legacy behaviour)."""
        if df is None or getattr(df, "empty", True):
            return df
        ts_col = self._comp_ts_column(df)
        if ts_col is None:
            # No timestamp column — fall back to scalar (current factor).
            f = self._comp_factor(device_key)
            if f == 1.0:
                return df
            for col in df.columns:
                if self._comp_is_power_energy(col):
                    try:
                        df[col] = pd.to_numeric(df[col], errors="coerce") * f
                    except Exception:
                        pass
            return df
        factors = self._comp_factor_series(device_key, df[ts_col])
        if factors is None:
            return df
        for col in df.columns:
            if self._comp_is_power_energy(col):
                try:
                    df.loc[:, col] = pd.to_numeric(df[col], errors="coerce") * factors
                except Exception:
                    pass
        return df

    # -- query methods -------------------------------------------------------

    def query_samples(
        self,
        device_key: str,
        start_ts: Optional[int] = None,
        end_ts: Optional[int] = None,
        columns: Optional[Sequence[str]] = None,
    ) -> pd.DataFrame:
        """Read samples as a pandas DataFrame, optionally filtered by time range.

        Transparently merges monthly aggregated data for periods that have been
        compressed by the retention policy.

        ``columns`` restricts the SELECT to the named columns (``timestamp`` is
        always included).  The samples table carries every column the schema
        knows — around forty — so a caller that needs two of them otherwise
        pulls twenty times the data it uses.  Measured on a live installation:
        a seven-day battery window is ~300k rows, and ``SELECT *`` made
        /api/battery take **15 s**; the two columns it actually reads take
        well under a second.
        """
        conn = self._conn()
        conditions = ["device_key = ?"]
        params: list = [device_key]
        if start_ts is not None:
            conditions.append("timestamp >= ?")
            params.append(int(start_ts))
        if end_ts is not None:
            conditions.append("timestamp <= ?")
            params.append(int(end_ts))

        where = " AND ".join(conditions)
        if columns:
            # Only ever name columns the table really has, so a stale caller
            # cannot turn a subset into an SQL error.
            try:
                have = {r[1] for r in conn.execute("PRAGMA table_info(samples)")}
            except Exception:
                have = set()
            wanted = ["timestamp"] + [c for c in columns if c != "timestamp"]
            cols = [c for c in wanted if not have or c in have]
            select = ", ".join(f'"{c}"' for c in cols) if cols else "*"
        else:
            select = self._non_null_select(conn, where, params)
        sql = f"SELECT {select} FROM samples WHERE {where} ORDER BY timestamp"
        df = pd.read_sql_query(sql, conn, params=params)

        # Convert integer timestamps → pandas datetime (UTC).
        if "timestamp" in df.columns and not df.empty:
            df["timestamp"] = pd.to_datetime(df["timestamp"], unit="s", utc=True)
            # Strip timezone for compatibility with existing code.
            try:
                df["timestamp"] = df["timestamp"].dt.tz_localize(None)
            except Exception:
                pass

        # Drop the device_key column (caller already knows it).
        if "device_key" in df.columns:
            df = df.drop(columns=["device_key"])

        # Apply measurement compensation to the raw samples *before* merging the
        # monthly rows (query_monthly compensates its own rows, so scaling here
        # would otherwise double-count the compressed history).
        self._apply_comp(df, device_key)

        # Merge monthly aggregated data if the query range covers compressed
        # periods.  Monthly data is included when no start_ts is given or when
        # start_ts falls before the oldest raw sample.
        try:
            monthly_df = self.query_monthly(device_key, start_ts=start_ts, end_ts=end_ts)
            if not monthly_df.empty:
                if df.empty:
                    df = monthly_df
                else:
                    # Only include monthly rows older than the oldest raw sample
                    # to avoid overlap.
                    oldest_raw = df["timestamp"].min()
                    monthly_df = monthly_df[monthly_df["timestamp"] < oldest_raw]
                    if not monthly_df.empty:
                        if columns:
                            keep = [c for c in df.columns if c in monthly_df.columns]
                            monthly_df = monthly_df[keep]
                        df = pd.concat([monthly_df, df], ignore_index=True)
        except Exception:
            logger.debug("Failed to merge monthly data", exc_info=True)

        # Drop columns where ALL values are NULL.  The DB schema always
        # includes every possible column (a_voltage, a_current, …) but the
        # actual CSV data from Shelly EMData often contains only power/energy
        # columns.  If we keep the all-NULL columns, downstream code (e.g.
        # _df_has_wva_cols) thinks voltage/current data exists and skips the
        # live-data fallback, resulting in empty V/A plots.
        if not df.empty:
            df = df.dropna(axis=1, how="all")

        return df

    def _non_null_select(self, conn, where: str, params: list) -> str:
        """The SELECT list of a full read: only the columns that hold a value in
        the range, in table order.

        The samples table has every column any device kind can fill (65 of
        them); a plug fills about a dozen. ``query_samples`` drops the all-NULL
        columns afterwards anyway, but reading them first meant five times the
        Python objects: a 30-day plug history took 1.4 s and 88 MB at its peak
        to read, 0.8 s and 34 MB with the columns narrowed. One ``count()`` per
        column runs inside SQLite and costs a few milliseconds. With no rows in
        the range the read stays ``SELECT *`` so an empty frame keeps its
        columns, as before.
        """
        try:
            cols = [r[1] for r in conn.execute("PRAGMA table_info(samples)")]
            if not cols or "timestamp" not in cols:
                return "*"
            counts = conn.execute(
                "SELECT " + ", ".join(f'count("{c}")' for c in cols)
                + f" FROM samples WHERE {where}", params,
            ).fetchone()
        except Exception:
            return "*"
        if not counts or not counts[cols.index("timestamp")]:
            return "*"
        # device_key is the same in every row and dropped by the caller.
        keep = [c for c, n in zip(cols, counts) if n and c != "device_key"]
        return ", ".join(f'"{c}"' for c in keep)

    def query_hourly(
        self,
        device_key: str,
        start_ts: Optional[int] = None,
        end_ts: Optional[int] = None,
        compensate: bool = True,
    ) -> pd.DataFrame:
        """Read pre-aggregated hourly stats.

        ``compensate=False`` returns the RAW, uncompensated measurement — used by
        meter calibration, which must derive its factor from the physical reading
        (dividing out the current compensation would otherwise make repeated
        calibration drift once a dated history exists)."""
        conn = self._conn()
        conditions = ["device_key = ?"]
        params: list = [device_key]
        if start_ts is not None:
            conditions.append("hour_ts >= ?")
            params.append(int(start_ts))
        if end_ts is not None:
            conditions.append("hour_ts <= ?")
            params.append(int(end_ts))

        where = " AND ".join(conditions)
        sql = f"SELECT * FROM hourly_energy WHERE {where} ORDER BY hour_ts"
        df = pd.read_sql_query(sql, conn, params=params)
        if "device_key" in df.columns:
            df = df.drop(columns=["device_key"])
        if compensate:
            self._apply_comp(df, device_key)
        return df

    # -- meta ----------------------------------------------------------------

    def load_meta(self, device_key: str):
        """Load device meta state. Returns (last_end_ts, updated_at) or (None, None)."""
        conn = self._conn()
        row = conn.execute(
            "SELECT last_end_ts, updated_at FROM device_meta WHERE device_key = ?",
            (device_key,),
        ).fetchone()
        if row is None:
            return None, None
        return row[0], row[1]

    def save_meta(self, device_key: str, last_end_ts: Optional[int], updated_at: Optional[int]) -> None:
        with self._write_lock:
            conn = self._conn()
            with conn:
                conn.execute(
                    "INSERT OR REPLACE INTO device_meta (device_key, last_end_ts, updated_at) VALUES (?, ?, ?)",
                    (device_key, last_end_ts, updated_at),
                )

    # -- device info ---------------------------------------------------------

    def device_keys(self) -> List[str]:
        conn = self._conn()
        rows = conn.execute("SELECT DISTINCT device_key FROM samples ORDER BY device_key").fetchall()
        return [r[0] for r in rows]

    def has_data(self, device_key: str) -> bool:
        conn = self._conn()
        row = conn.execute(
            "SELECT 1 FROM samples WHERE device_key = ? LIMIT 1",
            (device_key,),
        ).fetchone()
        return row is not None

    def row_count(self, device_key: str) -> int:
        conn = self._conn()
        row = conn.execute(
            "SELECT COUNT(*) FROM samples WHERE device_key = ?",
            (device_key,),
        ).fetchone()
        return int(row[0]) if row else 0

    def count_samples(self, device_key: str, end_ts: Optional[int] = None) -> int:
        """Number of samples for a device, optionally only up to ``end_ts``.

        The bounded form is what makes an incremental cache refresh safe: it
        counts exactly the rows a cached frame already covers, and is unaffected
        by the live poller appending new ones while the check runs.
        """
        conn = self._conn()
        if end_ts is None:
            return self.row_count(device_key)
        row = conn.execute(
            "SELECT COUNT(*) FROM samples WHERE device_key = ? AND timestamp <= ?",
            (device_key, int(end_ts)),
        ).fetchone()
        return int(row[0]) if row else 0

    def max_timestamp(self, device_key: str) -> Optional[int]:
        """Return the latest sample timestamp (UTC epoch seconds) or None."""
        conn = self._conn()
        row = conn.execute(
            "SELECT MAX(timestamp) FROM samples WHERE device_key = ?",
            (device_key,),
        ).fetchone()
        if row is None or row[0] is None:
            return None
        try:
            return int(row[0])
        except Exception:
            return None

    def needs_reimport(self) -> bool:
        """Check if the DB was created with an older schema or has unfilled columns.

        Returns True if:
        - Extra columns are missing entirely (schema migration just happened)
        - Extra columns exist but are all NULL (imported before v6.0.0.2)
        - Base V/A columns are all NULL even though data exists (v6.0.0.2
          didn't populate base columns from a_avg_voltage fallback)
        """
        conn = self._conn()
        try:
            existing = {row[1].lower() for row in conn.execute("PRAGMA table_info(samples)").fetchall()}
            # If any extra column is missing entirely, schema migration just happened.
            for col, _ in _EXTRA_COLUMNS:
                if col.lower() not in existing:
                    return True
            # Check if base voltage column has data.  If a_voltage is all NULL
            # but a_avg_voltage has data, the fallback mapping was missing and
            # we need to re-import to fill the base columns.
            row = conn.execute(
                "SELECT 1 FROM samples WHERE a_voltage IS NOT NULL LIMIT 1"
            ).fetchone()
            if row is None:
                # a_voltage is all NULL — check if data exists at all.
                row = conn.execute("SELECT 1 FROM samples LIMIT 1").fetchone()
                if row is not None:
                    return True
            # Also check extra columns (original v6.0.0.2 check).
            row = conn.execute(
                "SELECT 1 FROM samples WHERE a_avg_voltage IS NOT NULL LIMIT 1"
            ).fetchone()
            if row is None:
                # No voltage data → check if there are any rows at all.
                row = conn.execute("SELECT 1 FROM samples LIMIT 1").fetchone()
                return row is not None
        except Exception:
            pass
        return False

    # -- hourly aggregation --------------------------------------------------

    def _update_hourly_inner(self, conn: sqlite3.Connection, device_key: str, ts_min: int, ts_max: int) -> None:
        """Recompute hourly_energy rows for the affected time range.

        MUST be called inside an existing transaction (``with conn:`` block).
        """
        # Align to hour boundaries.
        hour_start = (ts_min // 3600) * 3600
        hour_end = ((ts_max // 3600) + 1) * 3600

        sql = """
            INSERT OR REPLACE INTO hourly_energy (device_key, hour_ts, kwh, avg_power_w, max_power_w, sample_count)
            SELECT
                device_key,
                (timestamp / 3600) * 3600 AS hour_ts,
                COALESCE(SUM(energy_kwh), 0) AS kwh,
                AVG(total_power) AS avg_power_w,
                MAX(total_power) AS max_power_w,
                COUNT(*) AS sample_count
            FROM samples
            WHERE device_key = ? AND timestamp >= ? AND timestamp < ?
            GROUP BY device_key, hour_ts
        """
        conn.execute(sql, (device_key, hour_start, hour_end))

    # -- retention / monthly compression -------------------------------------

    @staticmethod
    def _retention_cutoff_ts() -> Optional[int]:
        """Return Unix timestamp of Jan 1 two years ago, or None if no compression needed.

        Policy: keep full-resolution data for the current year and the previous
        year.  Everything older is compressed to monthly aggregates.

        Example (today = 2026-03-18):
          current year = 2026, previous year = 2025
          cutoff = 2025-01-01 00:00:00 UTC  →  data before this is compressed.
        """
        now = datetime.datetime.now(datetime.timezone.utc)
        cutoff_year = now.year - 1  # keep this year + previous year
        cutoff = datetime.datetime(cutoff_year, 1, 1, tzinfo=datetime.timezone.utc)
        return int(cutoff.timestamp())

    def apply_retention(self) -> Dict[str, int]:
        """Compress old samples to monthly aggregates and delete the raw rows.

        Returns dict mapping device_key → number of raw rows deleted.
        """
        cutoff_ts = self._retention_cutoff_ts()
        if cutoff_ts is None:
            return {}

        conn = self._conn()

        # Find devices that have data older than cutoff.
        rows = conn.execute(
            "SELECT DISTINCT device_key FROM samples WHERE timestamp < ?",
            (cutoff_ts,),
        ).fetchall()
        if not rows:
            return {}

        device_keys = [r[0] for r in rows]
        result: Dict[str, int] = {}

        for dk in device_keys:
            deleted = self._compress_device_before(conn, dk, cutoff_ts)
            if deleted > 0:
                result[dk] = deleted
                logger.info(
                    "Retention: compressed %d old samples to monthly for device '%s'",
                    deleted, dk,
                )

        return result

    def _compress_device_before(
        self, conn: sqlite3.Connection, device_key: str, cutoff_ts: int
    ) -> int:
        """Aggregate samples before *cutoff_ts* into monthly_energy rows, then delete them.

        Returns number of raw sample rows deleted.
        """
        # Build monthly aggregates from raw samples.
        # We group by calendar month using strftime on Unix timestamps.
        # month_ts = Unix timestamp of the 1st of each month (UTC).
        agg_sql = """
            SELECT
                -- First day of month as Unix ts
                CAST(strftime('%s', strftime('%Y-%m-01', timestamp, 'unixepoch')) AS INTEGER) AS month_ts,
                COALESCE(SUM(energy_kwh), 0) AS kwh,
                AVG(total_power) AS avg_power_w,
                MAX(total_power) AS max_power_w,
                MIN(total_power) AS min_power_w,
                AVG(COALESCE(a_voltage, a_avg_voltage)) AS avg_a_voltage,
                AVG(COALESCE(b_voltage, b_avg_voltage)) AS avg_b_voltage,
                AVG(COALESCE(c_voltage, c_avg_voltage)) AS avg_c_voltage,
                MIN(COALESCE(a_min_voltage, a_voltage, a_avg_voltage)) AS min_a_voltage,
                MIN(COALESCE(b_min_voltage, b_voltage, b_avg_voltage)) AS min_b_voltage,
                MIN(COALESCE(c_min_voltage, c_voltage, c_avg_voltage)) AS min_c_voltage,
                MAX(COALESCE(a_max_voltage, a_voltage, a_avg_voltage)) AS max_a_voltage,
                MAX(COALESCE(b_max_voltage, b_voltage, b_avg_voltage)) AS max_b_voltage,
                MAX(COALESCE(c_max_voltage, c_voltage, c_avg_voltage)) AS max_c_voltage,
                AVG(COALESCE(a_current, a_avg_current)) AS avg_a_current,
                AVG(COALESCE(b_current, b_avg_current)) AS avg_b_current,
                AVG(COALESCE(c_current, c_avg_current)) AS avg_c_current,
                MAX(COALESCE(a_max_current, a_current, a_avg_current)) AS max_a_current,
                MAX(COALESCE(b_max_current, b_current, b_avg_current)) AS max_b_current,
                MAX(COALESCE(c_max_current, c_current, c_avg_current)) AS max_c_current,
                AVG(n_avg_current) AS avg_n_current,
                MAX(n_max_current) AS max_n_current,
                AVG(freq_hz) AS avg_freq_hz,
                COUNT(*) AS sample_count
            FROM samples
            WHERE device_key = ? AND timestamp < ?
            GROUP BY month_ts
            ORDER BY month_ts
        """

        agg_rows = conn.execute(agg_sql, (device_key, cutoff_ts)).fetchall()
        if not agg_rows:
            return 0

        # Insert monthly aggregates (merge with any existing rows).
        insert_sql = """
            INSERT OR REPLACE INTO monthly_energy (
                device_key, month_ts, kwh, avg_power_w, max_power_w, min_power_w,
                avg_a_voltage, avg_b_voltage, avg_c_voltage,
                min_a_voltage, min_b_voltage, min_c_voltage,
                max_a_voltage, max_b_voltage, max_c_voltage,
                avg_a_current, avg_b_current, avg_c_current,
                max_a_current, max_b_current, max_c_current,
                avg_n_current, max_n_current,
                avg_freq_hz, sample_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """

        with self._write_lock:
            with conn:
                for row in agg_rows:
                    conn.execute(insert_sql, (device_key, *row))

                # Count rows to delete.
                count_row = conn.execute(
                    "SELECT COUNT(*) FROM samples WHERE device_key = ? AND timestamp < ?",
                    (device_key, cutoff_ts),
                ).fetchone()
                deleted = int(count_row[0]) if count_row else 0

                # Delete compressed raw samples.
                conn.execute(
                    "DELETE FROM samples WHERE device_key = ? AND timestamp < ?",
                    (device_key, cutoff_ts),
                )

                # Also clean up hourly_energy for the compressed period.
                conn.execute(
                    "DELETE FROM hourly_energy WHERE device_key = ? AND hour_ts < ?",
                    (device_key, cutoff_ts),
                )

        return deleted

    def query_monthly(
        self,
        device_key: str,
        start_ts: Optional[int] = None,
        end_ts: Optional[int] = None,
    ) -> pd.DataFrame:
        """Read monthly aggregated data as a DataFrame compatible with sample queries.

        Returns rows with timestamp, total_power, energy_kwh, voltage, current,
        freq_hz columns — one row per month.
        """
        conn = self._conn()
        conditions = ["device_key = ?"]
        params: list = [device_key]
        if start_ts is not None:
            conditions.append("month_ts >= ?")
            params.append(int(start_ts))
        if end_ts is not None:
            conditions.append("month_ts <= ?")
            params.append(int(end_ts))

        where = " AND ".join(conditions)
        sql = f"""
            SELECT
                month_ts AS timestamp,
                avg_power_w AS total_power,
                kwh AS energy_kwh,
                avg_a_voltage AS a_voltage,
                avg_b_voltage AS b_voltage,
                avg_c_voltage AS c_voltage,
                avg_a_current AS a_current,
                avg_b_current AS b_current,
                avg_c_current AS c_current,
                avg_n_current AS n_avg_current,
                avg_freq_hz AS freq_hz,
                avg_power_w AS a_act_power,
                max_power_w,
                min_power_w,
                sample_count
            FROM monthly_energy
            WHERE {where}
            ORDER BY month_ts
        """
        df = pd.read_sql_query(sql, conn, params=params)

        if "timestamp" in df.columns and not df.empty:
            df["timestamp"] = pd.to_datetime(df["timestamp"], unit="s", utc=True)
            try:
                df["timestamp"] = df["timestamp"].dt.tz_localize(None)
            except Exception:
                pass

        self._apply_comp(df, device_key)
        return df

    # ── CO₂ intensity helpers ─────────────────────────────────────────────

    def upsert_co2_intensity(self, rows: List[Tuple[int, str, float, str, int]]) -> int:
        """Insert or replace CO₂ intensity rows.

        Each row is (hour_ts, zone, intensity_g_per_kwh, source, fetched_at).
        Returns the number of rows written.
        """
        if not rows:
            return 0
        conn = self._conn()
        with self._write_lock:
            with conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO co2_intensity "
                    "(hour_ts, zone, intensity_g_per_kwh, source, fetched_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    rows,
                )
        return len(rows)

    # -- measured battery state --------------------------------------------
    # The battery tab used to integrate the meter's power into a SOC curve and
    # only pin its LAST point to the measured value. The table for the measured
    # curve existed from the start and was never written; now it is, once a
    # minute, so history, cycles and round-trip efficiency are readings.

    def insert_battery_state(self, device_key: str, ts: int, soc_pct: float,
                             power_w: float, mode: str) -> None:
        conn = self._conn()
        conn.execute(
            "INSERT OR REPLACE INTO battery_state (timestamp, device_key, soc_pct, power_w, mode) "
            "VALUES (?, ?, ?, ?, ?)",
            (int(ts), device_key, float(soc_pct), float(power_w), mode),
        )
        conn.commit()

    def query_battery_state(self, device_key: str, start_ts: int, end_ts: int) -> pd.DataFrame:
        """Measured SOC rows for a device in [start_ts, end_ts]: timestamp, soc_pct, power_w."""
        conn = self._conn()
        return pd.read_sql_query(
            "SELECT timestamp, soc_pct, power_w FROM battery_state "
            "WHERE device_key = ? AND timestamp >= ? AND timestamp <= ? ORDER BY timestamp",
            conn, params=(device_key, int(start_ts), int(end_ts)),
        )

    def query_co2_intensity(
        self,
        zone: str,
        start_ts: int,
        end_ts: int,
    ) -> pd.DataFrame:
        """Return CO₂ intensity rows for a zone in [start_ts, end_ts).

        Columns: hour_ts, zone, intensity_g_per_kwh, source, fetched_at.
        """
        conn = self._conn()
        df = pd.read_sql_query(
            "SELECT hour_ts, zone, intensity_g_per_kwh, source, fetched_at "
            "FROM co2_intensity "
            "WHERE zone = ? AND hour_ts >= ? AND hour_ts < ? "
            "ORDER BY hour_ts",
            conn,
            params=(zone, start_ts, end_ts),
        )
        return df

    def latest_co2_ts(self, zone: str) -> Optional[int]:
        """Return the most recent hour_ts for a zone, or None."""
        conn = self._conn()
        row = conn.execute(
            "SELECT MAX(hour_ts) FROM co2_intensity WHERE zone = ?",
            (zone,),
        ).fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def upsert_fuel_mix(self, hour_ts: int, zone: str, mix: Dict[str, float]) -> None:
        """Store a fuel mix snapshot for a given hour."""
        if not mix:
            return
        conn = self._conn()
        rows = [(hour_ts, zone, fuel, mw) for fuel, mw in mix.items()]
        with self._write_lock:
            with conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO co2_fuel_mix (hour_ts, zone, fuel, mw) "
                    "VALUES (?, ?, ?, ?)",
                    rows,
                )

    def fuel_mix_coverage(self, zone: str, start_ts: int, end_ts: int) -> Tuple[int, int]:
        """Return (hours_with_mix, total_hours) in the given range."""
        conn = self._conn()
        total = max(1, (end_ts - start_ts) // 3600)
        row = conn.execute(
            "SELECT COUNT(DISTINCT hour_ts) FROM co2_fuel_mix "
            "WHERE zone = ? AND hour_ts >= ? AND hour_ts < ?",
            (zone, start_ts, end_ts),
        ).fetchone()
        covered = int(row[0]) if row and row[0] else 0
        return covered, total

    def query_latest_fuel_mix(self, zone: str) -> Tuple[Optional[int], Dict[str, float]]:
        """Return the most recent fuel mix for a zone.

        Returns (hour_ts, {fuel: mw}) or (None, {}) if no data.
        """
        conn = self._conn()
        row = conn.execute(
            "SELECT MAX(hour_ts) FROM co2_fuel_mix WHERE zone = ?",
            (zone,),
        ).fetchone()
        if not row or row[0] is None:
            return None, {}
        hour_ts = int(row[0])
        rows = conn.execute(
            "SELECT fuel, mw FROM co2_fuel_mix WHERE hour_ts = ? AND zone = ?",
            (hour_ts, zone),
        ).fetchall()
        return hour_ts, {r[0]: float(r[1]) for r in rows}

    def oldest_measurement_ts(self) -> Optional[int]:
        """Return the oldest timestamp across all energy measurement tables."""
        conn = self._conn()
        candidates: list = []
        for sql in (
            "SELECT MIN(timestamp) FROM samples",
            "SELECT MIN(hour_ts) FROM hourly_energy",
            "SELECT MIN(month_ts) FROM monthly_energy",
        ):
            try:
                row = conn.execute(sql).fetchone()
                if row and row[0] is not None:
                    candidates.append(int(row[0]))
            except Exception:
                pass
        return min(candidates) if candidates else None

    def delete_estimated_co2(self, zone: str, before_ts: int) -> int:
        """Delete placeholder CO₂ rows (estimated or forecast-backfilled)
        older than *before_ts*. Real provider rows are kept.

        Returns the number of rows deleted.
        """
        conn = self._conn()
        with self._write_lock:
            with conn:
                cur = conn.execute(
                    "DELETE FROM co2_intensity "
                    "WHERE zone = ? AND source IN ('estimated','forecast') "
                    "AND hour_ts < ?",
                    (zone, before_ts),
                )
                return cur.rowcount

    def delete_forecast_co2(self, zone: str, after_ts: int = 0) -> int:
        """Delete forecast-source CO₂ rows for a zone (>= after_ts).

        Used to refresh the rolling forecast window without touching real
        provider rows.
        """
        conn = self._conn()
        with self._write_lock:
            with conn:
                cur = conn.execute(
                    "DELETE FROM co2_intensity "
                    "WHERE zone = ? AND source = 'forecast' AND hour_ts >= ?",
                    (zone, after_ts),
                )
                return cur.rowcount

    def oldest_co2_ts(self, zone: str) -> Optional[int]:
        """Return the oldest hour_ts for a zone, or None."""
        conn = self._conn()
        row = conn.execute(
            "SELECT MIN(hour_ts) FROM co2_intensity WHERE zone = ?",
            (zone,),
        ).fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def find_co2_gaps(
        self,
        zone: str,
        start_ts: int,
        end_ts: int,
        include_estimated: bool = False,
    ) -> List[Tuple[int, int]]:
        """Find missing hourly slots in [start_ts, end_ts) and return gap ranges.

        If *include_estimated* is True, hours with ``source='estimated'`` are
        also treated as gaps (useful for re-fetching real data).

        Returns a list of (gap_start_ts, gap_end_ts) tuples where each range
        covers one or more consecutive missing hours.
        """
        conn = self._conn()
        if include_estimated:
            # Only count REAL provider rows as "present" — estimated AND
            # forecast-backfill rows count as gaps so the next fetch tries
            # to replace them with real data.
            existing = {
                row[0]
                for row in conn.execute(
                    "SELECT hour_ts FROM co2_intensity "
                    "WHERE zone = ? AND hour_ts >= ? AND hour_ts < ? "
                    "AND source NOT IN ('estimated','forecast')",
                    (zone, start_ts, end_ts),
                ).fetchall()
            }
        else:
            existing = {
                row[0]
                for row in conn.execute(
                    "SELECT hour_ts FROM co2_intensity "
                    "WHERE zone = ? AND hour_ts >= ? AND hour_ts < ?",
                    (zone, start_ts, end_ts),
                ).fetchall()
            }
        # Walk hourly slots and collect contiguous gaps
        gaps: List[Tuple[int, int]] = []
        ts = (start_ts // 3600) * 3600
        gap_start: Optional[int] = None
        while ts < end_ts:
            if ts not in existing:
                if gap_start is None:
                    gap_start = ts
            else:
                if gap_start is not None:
                    gaps.append((gap_start, ts))
                    gap_start = None
            ts += 3600
        if gap_start is not None:
            gaps.append((gap_start, end_ts))
        return gaps

    # ── Weather data helpers ────────────────────────────────────────────

    def upsert_weather(self, rows: List[Tuple[int, float, float, float, float, float, str, int]]) -> int:
        """Insert or replace weather data rows.

        Each row: (hour_ts, temp_c, humidity_pct, wind_speed_ms, clouds_pct, pressure_hpa, description, fetched_at).
        """
        if not rows:
            return 0
        conn = self._conn()
        with self._write_lock:
            with conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO weather_data "
                    "(hour_ts, temp_c, humidity_pct, wind_speed_ms, clouds_pct, pressure_hpa, description, fetched_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )
        return len(rows)

    def query_weather(self, start_ts: int, end_ts: int) -> pd.DataFrame:
        """Return weather data in [start_ts, end_ts)."""
        conn = self._conn()
        return pd.read_sql_query(
            "SELECT * FROM weather_data WHERE hour_ts >= ? AND hour_ts < ? ORDER BY hour_ts",
            conn,
            params=(start_ts, end_ts),
        )

    def delete_all_co2_data(self) -> int:
        """Delete all rows from the co2_intensity table. Returns rows deleted."""
        conn = self._conn()
        with self._write_lock:
            with conn:
                cur = conn.execute("DELETE FROM co2_intensity")
                return cur.rowcount

    # ── Spot price helpers ─────────────────────────────────────────────

    def upsert_spot_prices(self, rows: List[Tuple[int, str, float, int, str, int]]) -> int:
        """Insert or replace spot price rows.

        Each row: (slot_ts, zone, price_eur_mwh, resolution, source, fetched_at).
        """
        if not rows:
            return 0
        conn = self._conn()
        with self._write_lock:
            with conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO spot_prices "
                    "(slot_ts, zone, price_eur_mwh, resolution, source, fetched_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    rows,
                )
        return len(rows)

    def query_spot_prices(self, zone: str, start_ts: int, end_ts: int) -> pd.DataFrame:
        """Return spot price rows for a zone in [start_ts, end_ts)."""
        conn = self._conn()
        return pd.read_sql_query(
            "SELECT slot_ts, zone, price_eur_mwh, resolution, source, fetched_at "
            "FROM spot_prices "
            "WHERE zone = ? AND slot_ts >= ? AND slot_ts < ? "
            "ORDER BY slot_ts",
            conn,
            params=(zone, start_ts, end_ts),
        )

    def latest_spot_price_ts(self, zone: str) -> Optional[int]:
        """Return the most recent slot_ts for a zone, or None."""
        conn = self._conn()
        row = conn.execute(
            "SELECT MAX(slot_ts) FROM spot_prices WHERE zone = ?",
            (zone,),
        ).fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def find_spot_price_gaps(self, zone: str, start_ts: int, end_ts: int) -> List[Tuple[int, int]]:
        """Find missing hourly slots in [start_ts, end_ts) for spot prices.

        Returns list of (gap_start_ts, gap_end_ts) tuples.
        """
        conn = self._conn()
        existing = {
            row[0]
            for row in conn.execute(
                "SELECT DISTINCT (slot_ts / 3600) * 3600 FROM spot_prices "
                "WHERE zone = ? AND slot_ts >= ? AND slot_ts < ?",
                (zone, start_ts, end_ts),
            ).fetchall()
        }
        gaps: List[Tuple[int, int]] = []
        ts = (start_ts // 3600) * 3600
        gap_start: Optional[int] = None
        while ts < end_ts:
            if ts not in existing:
                if gap_start is None:
                    gap_start = ts
            else:
                if gap_start is not None:
                    gaps.append((gap_start, ts))
                    gap_start = None
            ts += 3600
        if gap_start is not None:
            gaps.append((gap_start, end_ts))
        return gaps

    def calc_spot_cost(
        self,
        device_key: str,
        zone: str,
        start_ts: int,
        end_ts: int,
        markup_eur_per_kwh: float,
        vat_rate: float,
        resolution: str = "hour",
        exclude_keys: Sequence[str] = (),
    ) -> Tuple[float, float, float]:
        """Calculate energy cost using spot market prices.

        Joins hourly_energy with spot_prices. For each matching hour:
            cost = kwh * ((price_eur_mwh / 1000) + markup) * (1 + vat_rate)

        Returns (total_cost_eur, total_kwh, avg_price_ct_per_kwh).
        avg_price_ct_per_kwh is the volume-weighted average spot price (net, excl. markup/VAT).

        ``exclude_keys`` only matters for ``device_key == ""`` (every device in
        the 15-minute table): devices that hang behind another meter must not be
        added to a whole-house figure, their energy is already inside it.
        """
        conn = self._conn()
        try:
            if str(resolution).lower() in ("15min", "15m", "quarter", "q"):
                _dev = "AND device_key = ?" if device_key else ""
                _ep = [start_ts, end_ts] + ([device_key] if device_key else [])
                _skip = [str(k) for k in (exclude_keys or ()) if str(k)]
                if not device_key and _skip:
                    _dev = "AND device_key NOT IN (%s)" % ",".join("?" * len(_skip))
                    _ep = _ep + _skip
                df_e = pd.read_sql_query(
                    "SELECT (timestamp / 900) * 900 AS slot_ts, "
                    "       COALESCE(SUM(energy_kwh), 0) AS kwh "
                    "FROM samples WHERE timestamp >= ? AND timestamp < ? "
                    f"{_dev} GROUP BY (timestamp / 900) * 900 ORDER BY slot_ts",
                    conn, params=_ep,
                )
                # Per-row compensation: use the factor that was in effect at each
                # slot's timestamp (the dated step function), not just today's
                # factor — otherwise historical spot costs disagree with History/
                # invoices once a device has a dated calibration history.
                if not df_e.empty:
                    _cfs = self._comp_factor_series(device_key, df_e["slot_ts"])
                    if _cfs is not None:
                        df_e["kwh"] = pd.to_numeric(df_e["kwh"], errors="coerce") * _cfs
                df_sp = pd.read_sql_query(
                    "SELECT slot_ts, price_eur_mwh FROM spot_prices "
                    "WHERE zone = ? AND slot_ts >= ? AND slot_ts < ? ORDER BY slot_ts",
                    conn, params=[zone, start_ts - 3600, end_ts],
                )
                if df_e.empty or df_sp.empty:
                    return 0.0, 0.0, 0.0
                df_e = df_e.sort_values("slot_ts")
                df_sp = df_sp.sort_values("slot_ts")
                m = pd.merge_asof(df_e, df_sp, on="slot_ts", direction="backward")
                m = m.dropna(subset=["price_eur_mwh"])
                if m.empty:
                    return 0.0, 0.0, 0.0
                _kwh = m["kwh"].astype(float)
                _pk = m["price_eur_mwh"].astype(float) / 1000.0
                _tk = float(_kwh.sum())
                _tc = float(((_pk + markup_eur_per_kwh) * (1.0 + vat_rate) * _kwh).sum())
                _ap = float((_pk * _kwh).sum() / _tk * 100.0) if _tk > 0 else 0.0
                return _tc, _tk, _ap
            df_h = pd.read_sql_query(
                "SELECT hour_ts, kwh FROM hourly_energy "
                "WHERE device_key = ? AND hour_ts >= ? AND hour_ts < ?",
                conn,
                params=(device_key, start_ts, end_ts),
            )
            if df_h.empty:
                return 0.0, 0.0, 0.0
            _cfs = self._comp_factor_series(device_key, df_h["hour_ts"])
            if _cfs is not None:
                df_h["kwh"] = pd.to_numeric(df_h["kwh"], errors="coerce") * _cfs

            # For spot prices, average 15-min slots per hour for joining
            df_sp = pd.read_sql_query(
                "SELECT (slot_ts / 3600) * 3600 AS hour_ts, "
                "       AVG(price_eur_mwh) AS price_eur_mwh "
                "FROM spot_prices "
                "WHERE zone = ? AND slot_ts >= ? AND slot_ts < ? "
                "GROUP BY (slot_ts / 3600) * 3600",
                conn,
                params=(zone, start_ts, end_ts),
            )
            if df_sp.empty:
                return 0.0, 0.0, 0.0

            merged = pd.merge(df_h, df_sp, on="hour_ts", how="inner")
            if merged.empty:
                return 0.0, 0.0, 0.0

            kwh = merged["kwh"].astype(float)
            price_eur_kwh = merged["price_eur_mwh"].astype(float) / 1000.0

            total_kwh = float(kwh.sum())
            total_cost = float(((price_eur_kwh + markup_eur_per_kwh) * (1.0 + vat_rate) * kwh).sum())

            avg_price_ct = float((price_eur_kwh * kwh).sum() / total_kwh * 100.0) if total_kwh > 0 else 0.0

            return total_cost, total_kwh, avg_price_ct
        except Exception as e:
            logger.debug("calc_spot_cost error: %s", e)
            return 0.0, 0.0, 0.0
