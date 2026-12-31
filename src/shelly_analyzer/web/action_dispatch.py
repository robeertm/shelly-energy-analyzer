"""Action dispatcher for web API requests.

Extracted from ui/mixins/liveweb.py — handles remote actions from the web
dashboard without any tkinter dependency.
"""
from __future__ import annotations

import calendar
import io
import json
import math
import re
import time
import threading
import logging
from collections import defaultdict, deque
from dataclasses import replace, asdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo
from zipfile import ZipFile, ZIP_DEFLATED

import pandas as pd
import numpy as np

from shelly_analyzer import __version__
from shelly_analyzer.core.memory import release_free_memory
from shelly_analyzer.io.config import AppConfig, save_config
from shelly_analyzer.io.storage import NoDataError, Storage
from shelly_analyzer.io.http import (
    ShellyHttp, HttpConfig, get_shelly_status, get_switch_status, set_switch_state,
    get_light_status, set_light_state, get_cover_status,
    cover_open, cover_close, cover_stop, cover_go_to_position,
)
from shelly_analyzer.i18n import t as _t, format_date_local, format_number_local
from shelly_analyzer.core.energy import filter_by_time, calculate_energy
from shelly_analyzer.core.stats import daily_kwh, weekly_kwh, monthly_kwh
from shelly_analyzer.services.compute import ComputedDevice, load_device, summarize
from shelly_analyzer.services.sync import sync_all
from shelly_analyzer.services.webdash import LiveStateStore
from shelly_analyzer.services.export import (
    ReportTotals,
    InvoiceLine,
    export_to_excel,
    export_pdf_summary,
    export_pdf_invoice,
    export_figure_png,
)
from shelly_analyzer.web.utils import _parse_date_flexible, _period_bounds

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helper: extract switch on/off from Shelly RPC / REST payloads
# ---------------------------------------------------------------------------

def _extract_switch_on(raw: Dict[str, Any]) -> Optional[bool]:
    """Best-effort extraction of on/off from Switch.GetStatus payload."""
    if not isinstance(raw, dict):
        return None

    def _coerce(v: Any) -> Optional[bool]:
        if v is None:
            return None
        if isinstance(v, bool):
            return v
        if isinstance(v, (int, float)):
            return bool(v)
        if isinstance(v, str):
            s = v.strip().lower()
            if s in ("on", "true", "1", "yes", "ein"):
                return True
            if s in ("off", "false", "0", "no", "aus"):
                return False
            return bool(s)
        try:
            return bool(v)
        except Exception:
            return None

    # 1) Direct keys (typical for RPC responses)
    for k in ("output", "on", "ison", "is_on", "state"):
        if k in raw:
            return _coerce(raw.get(k))

    # 2) Gen1 /status response nests relay state under `relays` (list).
    try:
        relays = raw.get("relays")
        if isinstance(relays, list) and relays:
            vals: List[Optional[bool]] = []
            for item in relays:
                if not isinstance(item, dict):
                    continue
                for k in ("ison", "on", "state"):
                    if k in item:
                        vals.append(_coerce(item.get(k)))
                        break
            if any(v is True for v in vals):
                return True
            if any(v is False for v in vals):
                return False
    except Exception:
        pass

    # 3) Some devices nest under `status` or `result` (or expose arrays).
    for parent in ("status", "result"):
        try:
            d = raw.get(parent)
            if isinstance(d, dict):
                for k in ("output", "on", "ison", "is_on", "state"):
                    if k in d:
                        return _coerce(d.get(k))
                for arr_key in ("switches", "relays"):
                    arr = d.get(arr_key)
                    if isinstance(arr, list) and arr:
                        vals2: List[Optional[bool]] = []
                        for item in arr:
                            if not isinstance(item, dict):
                                continue
                            for kk in ("output", "ison", "on", "is_on", "state"):
                                if kk in item:
                                    vals2.append(_coerce(item.get(kk)))
                                    break
                        if any(v is True for v in vals2):
                            return True
                        if any(v is False for v in vals2):
                            return False
        except Exception:
            pass

    # 4) RPC map-style payloads (e.g. {"switch:0": {"output": true, ...}}).
    try:
        vals3: List[Optional[bool]] = []
        for k, v in raw.items():
            if not (isinstance(k, str) and isinstance(v, dict)):
                continue
            if not (k.startswith("switch:") or k.startswith("relay:")):
                continue
            for kk in ("output", "on", "ison", "is_on", "state"):
                if kk in v:
                    vals3.append(_coerce(v.get(kk)))
                    break
        if any(v is True for v in vals3):
            return True
        if any(v is False for v in vals3):
            return False
    except Exception:
        pass

    return None


def month_days_with_data(now: datetime, month_start: datetime, oldest_ts: Optional[int]) -> float:
    """Days of this month that can hold measurements (divisor of a month projection).

    A fresh installation measured since the 20th must not divide its month by 20
    calendar days it never saw; it divides by the days since its first sample.
    Never below one day so a first-hour projection does not explode.
    """
    start = month_start
    try:
        if oldest_ts is not None:
            first = datetime.fromtimestamp(int(oldest_ts), tz=month_start.tzinfo) if month_start.tzinfo else datetime.fromtimestamp(int(oldest_ts))
            if first > start:
                start = first
    except Exception:
        pass
    return max(1.0, (now - start).total_seconds() / 86400.0)


def _oldest_ts_safe(storage: Any) -> Optional[int]:
    try:
        return storage.db.oldest_measurement_ts()
    except Exception:
        return None


class ActionDispatcher:
    """Handles web dashboard actions independently of tkinter.

    This is a direct extraction of LiveWebMixin._web_action_dispatch with
    self.xxx references replaced by explicit attributes.
    """

    def __init__(
        self,
        cfg: AppConfig,
        storage: Storage,
        live_store: Optional[LiveStateStore],
        *,
        out_dir: Path,
        cfg_path: Optional[Path] = None,
        lang: str = "de",
    ) -> None:
        self.cfg = cfg
        self.storage = storage
        self.live_store = live_store
        self.out_dir = out_dir
        self.cfg_path = cfg_path
        self.lang = lang
        self._live_frozen_state = False
        # Per-charge curve cache: a finished charge never changes, and the panel
        # is opened and closed while the tab keeps refreshing behind it.
        self._ev_curve_cache: Dict[tuple, tuple] = {}
        self._ev_curve_lock = threading.Lock()
        # Anomaly log (populated externally or by on-demand detection)
        self._anomaly_log: list = []
        # Cache of computed devices (loaded on demand)
        self._computed: Dict[str, ComputedDevice] = {}
        self._computed_lock = threading.Lock()
        self._computed_ts: float = 0.0  # time.time() when cache was populated
        self._computed_ttl: float = 600.0  # auto-refresh every 10 min — full device history
        # re-read is expensive on slower disks; live values still flow via background._today_state.
        # Mapping text from last _wva_series call (debug aid)
        self._last_wva_mapping_text = ""
        # EV-Log 24-month consumption cache: dev_key -> (built_at, monthly_kwh).
        # Sub-second response on filter-bar toggles in the EV-Log tab.
        self._ev_monthly_cache: Dict[str, tuple] = {}
        self._ev_monthly_lock = threading.Lock()
        self._ev_monthly_ttl: float = 600.0  # 10 min — hourly_energy grows once per hour
        # EV-Log window DataFrame cache: (dev_key, days) -> (db_max_ts, built_at, df).
        # read_device_df pulls the full raw wallbox window (SELECT * over 7..730
        # days) on EVERY /api/ev_sessions call and was the dominant cost (~tens of
        # seconds) — the detection itself is already memoised.  We key the cached
        # frame on the device's latest DB timestamp (cheap PK-indexed MAX query),
        # so it survives filter-bar toggles and quiet refreshes but busts the
        # instant new samples land.  The in-progress session stays live because
        # the cheap live-store tail is re-appended on top of the cached frame.
        self._ev_window_cache: Dict[tuple, tuple] = {}
        self._ev_window_lock = threading.Lock()
        self._ev_window_ttl: float = 900.0  # 15 min backstop (calibration/config edits)
        # EV-Log full-response cache: cache_key -> (freshness_token, built_at, data).
        # Serves the whole payload instantly on idle re-loads (tab switches,
        # quiet auto-refresh, toggling the window back and forth).  Freshness
        # folds in the live-store tail so an active charge always recomputes.
        self._ev_resp_cache: Dict[tuple, tuple] = {}
        self._ev_resp_lock = threading.Lock()
        self._ev_resp_ttl: float = 900.0
        # Anomalies response cache: (built_at, token, data).  When the shared
        # _anomaly_log is empty the endpoint recomputes detection over the FULL
        # history of EVERY device (load_device per device) on every /api/anomalies
        # call — the dominant cost and, until now, entirely uncached, so each tab
        # activation and quiet refresh re-ran it.  Detection over full history
        # barely moves minute-to-minute, so we memoise the whole payload with a
        # short TTL and a token that busts on config/log changes.
        self._anomaly_resp_cache: tuple = ()
        self._anomaly_resp_lock = threading.Lock()
        self._anomaly_resp_ttl: float = 300.0  # 5 min
        # Costs response cache: (built_at, data).  The /api/costs payload is one
        # of the heaviest recomputes on the dashboard — it walks the full hourly
        # history of every device across today/week/month/year, builds the
        # solar/CO₂ blend and the spot chart on every call.  The Costs tab both
        # re-fetches on every activation and auto-refreshes every few seconds, so
        # without a cache each click paid the whole recompute → the tab showed a
        # spinner and "reloaded from scratch" every time.  Aggregated costs barely
        # move minute-to-minute (today's partial is the only live part), so we
        # memoise the whole payload with a short TTL.  Config edits bust it via
        # reload().
        self._costs_resp_cache: tuple = ()
        self._costs_resp_lock = threading.Lock()
        # 5 min.  The warm thread below refreshes this payload roughly every
        # 90 s, so the TTL only has to outlive one warm cycle; it is no longer
        # the thing a clicking user waits for.
        self._costs_resp_ttl: float = 300.0
        # ── Background cache warming ─────────────────────────────────────
        # Every heavy tab (costs, anomalies, EV log, reports) ultimately reads
        # `computed`, the full per-device history.  Rebuilding that means
        # re-reading every sample a device ever recorded: on a year of data
        # (~476k rows x 61 columns per meter) it measured 32 s of pure SQLite
        # reads, and it happened *inline* on the first request after the TTL
        # expired.  Whoever clicked at that moment waited a minute — and since
        # the dashboard loads its tabs through one serial queue, the whole UI
        # froze behind it.  A daemon thread now keeps the caches warm and
        # refreshes them INCREMENTALLY (only the rows newer than the newest one
        # already cached), so a request never pays for a rebuild.
        self._computed_meta: Dict[str, tuple] = {}  # key -> (row_count, max_ts)
        self._computed_build_lock = threading.Lock()
        self._warm_interval: float = 90.0
        self._warm_stop = threading.Event()
        self._warm_thread: Optional[threading.Thread] = None
        self._start_warm_thread()

    def _current_tariff_price_eur_kwh(self) -> float:
        """Mirror of ``LiveFeedLoop._current_tariff_price`` for use inside the
        action dispatcher — picks the dynamic spot price if a dynamic tariff
        is active, otherwise the scheduled fixed tariff for today (gross),
        with a final fallback to the static config value."""
        from datetime import date as _date
        try:
            sp = getattr(self.cfg, "spot_price", None)
            if (sp and getattr(sp, "enabled", False)
                    and str(getattr(sp, "tariff_type", "fixed")) == "dynamic"):
                # Mirror background._current_spot_price -> _spot_prices()[1].
                # Falls through to the fixed path on any failure.
                from shelly_analyzer.web.background import LiveFeedLoop  # noqa
                # Instead of standing up a LiveFeedLoop just for one number,
                # use the same shape: latest spot row in DB, apply markup+VAT.
                # Kept conservative — if anything is missing we drop down.
        except Exception:
            pass
        try:
            return float(self.cfg.pricing.effective_pricing_for_date(
                _date.today()).unit_price_gross())
        except Exception:
            return float(getattr(self.cfg.pricing,
                                 "electricity_price_eur_per_kwh", 0.30) or 0.30)

    def _ev_monthly_kwh(self, device_key: str) -> Dict[str, object]:
        """Rolling window of *real* wallbox charging, plus the consumer tariff
        used to price them.

        Only hours where ``max_power_w`` reached the configured charging
        threshold (default 1500 W, from ``ev_charging.detection_threshold_w``)
        contribute — this strips the wallbox's permanent standby base load
        (~30 kWh/month at ~50 W).

        Window: starts at the first month with detected charging within the
        last 24 months, ends at the current month, max 24 months. If charging
        history is older than 24 months the window rolls to the most recent
        24; if there's no charging at all the result is empty.
        """
        import time as _t
        with self._ev_monthly_lock:
            cached = self._ev_monthly_cache.get(device_key)
            if cached and (_t.time() - cached[0]) < self._ev_monthly_ttl:
                return dict(cached[1])

        price_eur_kwh = self._current_tariff_price_eur_kwh()
        threshold_w = float(getattr(self.cfg.ev_charging, "detection_threshold_w", 1500.0))

        months_data: List[Dict[str, object]] = []
        try:
            from datetime import date as _date, datetime as _dt, timezone as _tz
            import pandas as _pd
            today = _date.today()
            # 24-month candidate range, oldest first.
            candidate_labels: List[str] = []
            for i in range(23, -1, -1):
                y, m = today.year, today.month - i
                while m <= 0:
                    y -= 1
                    m += 12
                candidate_labels.append(f"{y:04d}-{m:02d}")
            fy, fm = int(candidate_labels[0][:4]), int(candidate_labels[0][5:])
            range_start = int(_dt(fy, fm, 1, tzinfo=_tz.utc).timestamp())
            df_h = self.storage.db.query_hourly(
                device_key, start_ts=range_start, end_ts=int(_t.time())
            )
            by_month: Dict[str, float] = {}
            if df_h is not None and not df_h.empty \
                    and "kwh" in df_h.columns and "max_power_w" in df_h.columns:
                df_h = df_h[df_h["max_power_w"] >= threshold_w]
                if not df_h.empty:
                    ts = _pd.to_datetime(df_h["hour_ts"], unit="s", utc=True)
                    df_h = df_h.assign(_ym=ts.dt.strftime("%Y-%m"))
                    by_month = df_h.groupby("_ym")["kwh"].sum().to_dict()
            # Trim leading zero-months: window starts at the first month with
            # actual charging within the candidate range. If no month qualifies
            # the chart stays empty rather than showing 24 flat baselines.
            first_idx = next(
                (i for i, m in enumerate(candidate_labels) if by_month.get(m, 0.0) > 0.0),
                None,
            )
            month_labels = candidate_labels[first_idx:] if first_idx is not None else []
            for m in month_labels:
                kwh = round(float(by_month.get(m, 0.0)), 2)
                months_data.append({
                    "month": m,
                    "kwh": kwh,
                    "cost": round(kwh * price_eur_kwh, 2),
                })
        except Exception:
            months_data = []

        result: Dict[str, object] = {
            "months": months_data,
            "price_eur_kwh": round(price_eur_kwh, 4),
            "threshold_w": int(threshold_w),
        }
        with self._ev_monthly_lock:
            self._ev_monthly_cache[device_key] = (_t.time(), result)
        return result

    def _ev_extend_with_live(self, df: pd.DataFrame, dev_key: str) -> pd.DataFrame:
        """Append in-memory live-store points after the last persisted sample.

        The ``samples`` table only grows on the autosync cadence (default 1 h),
        so a session in progress — or one that ended in the last sync window —
        is invisible to ``detect_charging_sessions`` until the next CSV pull.
        That made the EV log understate the latest session by exactly the
        unsynced minutes (e.g. a 68-min, 10.5 kW charge displayed as ~6 kWh
        when the user looked 35 min in). The live store carries ~2 s
        resolution power readings; we project the post-cutoff slice into
        synthetic ``(timestamp, total_power, energy_kwh)`` rows so the
        detector sees the whole story.
        """
        if self.live_store is None:
            return df
        try:
            snap = self.live_store.snapshot()
            pts = snap.get(dev_key) or []
            if not pts:
                return df
        except Exception:
            return df

        cutoff_ts: Optional[int] = None
        if df is not None and not df.empty and "timestamp" in df.columns:
            try:
                ts_col = df["timestamp"]
                if pd.api.types.is_datetime64_any_dtype(ts_col):
                    last = ts_col.max()
                    cutoff_ts = int(pd.Timestamp(last).timestamp())
                else:
                    cutoff_ts = int(pd.to_numeric(ts_col, errors="coerce").fillna(0).max())
            except Exception:
                cutoff_ts = None

        new_pts = []
        for p in pts:
            try:
                ts_i = int(p.get("ts") or 0)
            except Exception:
                continue
            if ts_i <= 0:
                continue
            if cutoff_ts is not None and ts_i <= cutoff_ts:
                continue
            try:
                pw = float(p.get("power_total_w") or 0.0)
            except Exception:
                pw = 0.0
            new_pts.append((ts_i, pw))
        if not new_pts:
            return df
        new_pts.sort(key=lambda r: r[0])

        ts_arr = np.array([r[0] for r in new_pts], dtype="int64")
        power_arr = np.array([r[1] for r in new_pts], dtype="float64")
        prev_ts_seed = cutoff_ts if cutoff_ts is not None else int(ts_arr[0])
        # Seed prev_power with the first live power so the leading trapezoid
        # is a rectangle (avg == power). The DB tail's total_power is often
        # NaN for the wallbox after a sync, so deriving from there is brittle.
        prev_ts = np.concatenate([[prev_ts_seed], ts_arr[:-1]])
        prev_power = np.concatenate([[power_arr[0]], power_arr[:-1]])
        # Cap at 10 min so a long gap to the last DB sample (or a missed live
        # window) cannot inflate energy. Matches _compute_energy_row's
        # _MAX_DELTA_S guard at ingest time.
        delta_s = np.clip(ts_arr - prev_ts, 0, 600).astype("float64")
        avg_p = (power_arr + prev_power) / 2.0
        energy_kwh = (avg_p * (delta_s / 3600.0)) / 1000.0

        tail_df = pd.DataFrame({
            "timestamp": pd.to_datetime(ts_arr, unit="s"),
            "total_power": power_arr,
            "energy_kwh": energy_kwh,
        })
        if df is None or df.empty:
            return tail_df
        return pd.concat([df, tail_df], ignore_index=True)

    def _ev_live_head_gap(self, df: pd.DataFrame, dev_key: str,
                          max_gap_s: int) -> "Optional[Dict[str, int]]":
        """Hole between the last stored sample and the first live point used.

        ``_ev_extend_with_live`` only appends live points AFTER the last stored
        sample. When the stored data ends long before the live store begins
        (long auto-sync interval, live store keeps only a few hours), a charge
        that started inside that hole is seen only from the first live point on:
        it looks shorter and smaller than it was, yet complete. Returns
        ``{"from_ts", "to_ts", "tol_s"}`` when the hole is wider than
        ``max_gap_s``, else ``None``. ``tol_s`` is how close to ``to_ts`` a
        session must start to count as "start not seen" (twice the live poll
        interval, at least 120 s). Same time convention as the extension.
        """
        if self.live_store is None or df is None or df.empty or "timestamp" not in df.columns:
            return None
        try:
            pts = self.live_store.snapshot().get(dev_key) or []
            ts_col = df["timestamp"]
            if pd.api.types.is_datetime64_any_dtype(ts_col):
                cutoff = int(pd.Timestamp(ts_col.max()).timestamp())
            else:
                cutoff = int(pd.to_numeric(ts_col, errors="coerce").fillna(0).max())
            live = sorted({int(p.get("ts") or 0) for p in pts} - {0})
            live = [t for t in live if t > cutoff]
        except Exception:
            return None
        if not live or cutoff <= 0:
            return None
        first = live[0]
        if first - cutoff <= int(max_gap_s):
            return None
        diffs = sorted(b - a for a, b in zip(live[:21], live[1:21]) if b > a)
        step = diffs[len(diffs) // 2] if diffs else 0
        return {"from_ts": cutoff, "to_ts": first, "tol_s": max(120, 2 * int(step))}

    def _ev_read_window_df(self, dev_key: str, days: int,
                           start_ts: "int | None" = None,
                           end_ts: "int | None" = None) -> "pd.DataFrame":
        """Cached raw-window read for the EV log.

        Returns the persisted samples for ``dev_key`` over the last ``days``
        days, reusing a memoised DataFrame while the device's newest DB
        timestamp is unchanged.  This is the hot path: ``read_device_df`` runs a
        ``SELECT *`` over the whole window on every EV-Log request, which
        dominated the endpoint's latency.  The cached frame is treated
        read-only by all callers (``_ev_extend_with_live`` concatenates a new
        object; ``detect_charging_sessions`` sorts into a copy), so returning
        the shared instance is safe.
        """
        import time as _t
        try:
            db_max = self.storage.db.max_timestamp(dev_key)
        except Exception:
            db_max = None
        # A rolling window is keyed by its LENGTH, not by its start: the start
        # moves every second, which would make the cache miss on every call.
        # An explicit range is fixed, so it is keyed by its own bounds.
        key = (dev_key, int(days)) if start_ts is None else (dev_key, int(start_ts), int(end_ts or 0))
        now = _t.time()
        with self._ev_window_lock:
            cached = self._ev_window_cache.get(key)
            if (
                cached is not None
                and cached[0] == db_max
                and (now - cached[1]) < self._ev_window_ttl
            ):
                return cached[2]

        if start_ts is None:
            start_ts = int(now) - int(days) * 86400
            df = self.storage.read_device_df(dev_key, start_ts=start_ts)
        else:
            df = self.storage.read_device_df(dev_key, start_ts=int(start_ts),
                                             end_ts=int(end_ts) if end_ts else None)
        with self._ev_window_lock:
            self._ev_window_cache[key] = (db_max, now, df)
        return df

    @staticmethod
    def _ev_power_arrays(df: "pd.DataFrame"):
        """``(ts[], watt[])`` from the wallbox frame the EV log already holds.

        The source split needs the consumer's own power series; reading it a
        second time would double the endpoint's heaviest query for data that is
        already in hand — including the live tail, so a charge still running is
        attributed up to the current second.
        """
        import numpy as _np
        if df is None or getattr(df, "empty", True):
            return None, None
        col = "total_power" if "total_power" in df.columns else None
        if col is None or "timestamp" not in df.columns:
            return None, None
        ts = df["timestamp"]
        if pd.api.types.is_datetime64_any_dtype(ts):
            if getattr(ts.dt, "tz", None) is not None:
                ts = ts.dt.tz_convert("UTC").dt.tz_localize(None)
            ts = ts.astype("datetime64[s]").astype("int64").to_numpy()
        else:
            ts = pd.to_numeric(ts, errors="coerce").fillna(0).astype("int64").to_numpy()
        w = pd.to_numeric(df[col], errors="coerce").fillna(0.0).to_numpy(dtype=float)
        if ts.size == 0:
            return None, None
        order = _np.argsort(ts, kind="stable")
        return ts[order], w[order]

    def _ev_live_fingerprint(self, dev_key: str) -> tuple:
        """Cheap fingerprint of the live-store tail for ``dev_key``.

        Folds into the response-cache freshness token so an in-progress charge
        (live points arriving every ~2 s) always recomputes, while an idle
        wallbox keeps hitting the cache.
        """
        if self.live_store is None:
            return (0, 0)
        try:
            pts = self.live_store.snapshot().get(dev_key) or []
        except Exception:
            return (0, 0)
        if not pts:
            return (0, 0)
        # Only the *charging* tail may bust the cache.  The live store ticks
        # every ~2 s whether or not a car is plugged in — an idle wallbox
        # reports 0 W, and counting those points moved the fingerprint on every
        # single call, so the response cache never hit once.  Measured on a live
        # installation: /api/ev_sessions stayed at 9.92 / 3.07 / 3.53 s over
        # three consecutive requests, while every other cached endpoint dropped
        # to under 0.15 s on its second.  A sample below the detection threshold
        # can neither start nor extend a session, so ignoring it changes no
        # result — it only stops the cache from being thrown away for nothing.
        schwelle = 1500.0
        try:
            schwelle = float(getattr(self.cfg.ev_charging,
                                     "detection_threshold_w", 1500.0) or 1500.0)
        except Exception:
            pass
        laden = []
        for p in pts:
            try:
                if float(p.get("power_total_w") or 0.0) >= schwelle:
                    laden.append(int(p.get("ts") or 0))
            except Exception:
                continue
        if not laden:
            return (0, 0)
        return (len(laden), max(laden))

    def _resolve_customer(self, device_key: str) -> Dict[str, object]:
        """Return customer data for an invoice — tenant data if available, else billing.customer fallback."""
        for tenant in (getattr(self.cfg.tenant, "tenants", []) or []):
            if device_key in (getattr(tenant, "device_keys", []) or []):
                addr = getattr(tenant, "address", "") or ""
                return {
                    "name": getattr(tenant, "name", "") or "",
                    "address_lines": [ln.strip() for ln in addr.split("\n") if ln.strip()] if addr else [],
                    "email": getattr(tenant, "email", "") or "",
                    "phone": getattr(tenant, "phone", "") or "",
                    "vat_id": getattr(tenant, "vat_id", "") or "",
                }
        return {
            "name": self.cfg.billing.customer.name,
            "address_lines": self.cfg.billing.customer.address_lines,
        }

    # ------------------------------------------------------------------
    # Lazy computed device cache
    # ------------------------------------------------------------------

    @property
    def computed(self) -> Dict[str, ComputedDevice]:
        """Per-device history, served from a background-refreshed snapshot.

        Readers always get the snapshot that is currently in memory — they never
        rebuild it themselves.  The warm thread swaps in a fresh one.  Only a
        request that arrives before the very first build has to wait for it.
        """
        with self._computed_lock:
            if self._computed:
                return self._computed
        self._start_warm_thread()
        self._refresh_computed()
        with self._computed_lock:
            if self._computed:
                return self._computed
        # The very first build was already running (the warm thread starts one
        # right after boot).  Wait for it instead of answering with an empty
        # snapshot — that would render the tab as "no data".
        with self._computed_build_lock:
            pass
        with self._computed_lock:
            return self._computed

    # ------------------------------------------------------------------
    # Background cache warming
    # ------------------------------------------------------------------

    def _start_warm_thread(self) -> None:
        """Start the (single, daemon) cache-warming thread if it isn't running."""
        if self._warm_thread is not None and self._warm_thread.is_alive():
            return
        try:
            th = threading.Thread(target=self._warm_loop, name="sea-warm", daemon=True)
            th.start()
            self._warm_thread = th
        except Exception:
            logger.debug("cache warm thread could not be started", exc_info=True)
            self._warm_thread = None

    def _warm_loop(self) -> None:
        # Let the app finish booting before the first (full) build competes with
        # the live poller and the start-up sync for the DB.
        if self._warm_stop.wait(20.0):
            return
        cycle = 0
        while not self._warm_stop.is_set():
            try:
                self._refresh_computed()
            except Exception:
                logger.debug("computed refresh failed", exc_info=True)
            # Refreshing the history is cheap once it is incremental; rebuilding
            # the response payloads on top of it is not, and it competes with
            # request threads for the GIL. Every second cycle still lands well
            # inside the payload TTLs, so nothing ever expires.
            if cycle % 2 == 0:
                try:
                    self._warm_payloads()
                except Exception:
                    logger.debug("payload warm failed", exc_info=True)
            cycle += 1
            # The rebuilds above free large temporary frames; give the pages
            # back so the resident size does not stay at the build's peak.
            release_free_memory()
            if self._warm_stop.wait(self._warm_interval):
                return

    def _warm_payloads(self) -> None:
        """Pre-compute the response payloads users wait on the longest.

        Each of these memoises its result, so doing it here means the request
        that follows is a dictionary lookup instead of a recompute.
        """
        for action, params in (("costs", {}), ("anomalies", {}), ("ev_sessions", {"days": "30"})):
            if self._warm_stop.is_set():
                return
            try:
                self.dispatch(action, dict(params))
            except Exception:
                logger.debug("warming '%s' failed", action, exc_info=True)

    def _refresh_computed(self, force: bool = False) -> None:
        """Rebuild the computed-device snapshot without blocking readers.

        The new snapshot is assembled into a local dict and swapped in at the
        end, so `computed` keeps serving the previous one for the whole
        (possibly slow) build.  ``force`` skips the incremental path — used
        after a config change, where history may have been re-scaled.
        """
        if not self._computed_build_lock.acquire(blocking=False):
            return  # a build is already running; its result will be swapped in
        try:
            with self._computed_lock:
                current = dict(self._computed)
                meta = dict(self._computed_meta)
            fresh: Dict[str, ComputedDevice] = {}
            fresh_meta: Dict[str, tuple] = {}
            for d in self.cfg.devices:
                prev = None if force else current.get(d.key)
                prev_meta = None if force else meta.get(d.key)
                try:
                    cd, cd_meta = self._load_device_cached(d, prev, prev_meta)
                except Exception:
                    logger.debug("device '%s' could not be (re)loaded", d.key, exc_info=True)
                    # Keep the previous frame rather than dropping the device
                    # out of the snapshot on a transient read error.
                    cd, cd_meta = prev, prev_meta
                if cd is not None:
                    fresh[d.key] = cd
                    if cd_meta is not None:
                        fresh_meta[d.key] = cd_meta
            with self._computed_lock:
                self._computed = fresh
                self._computed_meta = fresh_meta
                self._computed_ts = time.time()
        finally:
            self._computed_build_lock.release()

    def _load_device_cached(self, d, prev, prev_meta):
        """Return (ComputedDevice, (rows_up_to_ts, ts)) for one device.

        Appends only the samples that landed since the cached frame was built.
        The meta is a watermark plus the exact number of rows at or below it, so
        the check stays correct while the live poller keeps writing: rows added
        *above* the watermark cannot change that count.  A mismatch means older
        rows were rewritten (a sync import, a retention compression) and we fall
        back to a full read.  ``calculate_energy`` re-runs over the combined
        frame — every value it produces derives from the raw columns, so the
        result is identical to a full rebuild; only the expensive SQL is saved.
        """
        db = self.storage.db
        if prev is not None and prev_meta is not None and getattr(prev, "df", None) is not None and not prev.df.empty:
            rows_prev, ts_prev = prev_meta
            # "power-sum" derives total_power by summing every power column,
            # which on a second pass would pick up the derived total_power —
            # the one branch that is not idempotent, so never append into it.
            method = ""
            try:
                if "calc_method" in prev.df.columns and len(prev.df):
                    method = str(prev.df["calc_method"].iloc[-1])
            except Exception:
                method = ""
            if ts_prev is not None and method != "power-sum":
                try:
                    unchanged = int(db.count_samples(d.key, end_ts=int(ts_prev))) == int(rows_prev)
                except Exception:
                    unchanged = False
                if unchanged:
                    try:
                        tail = self.storage.read_device_df(d.key, start_ts=int(ts_prev) + 1)
                    except Exception:
                        tail = None
                    if tail is None or tail.empty:
                        return prev, prev_meta                 # nothing new
                    base = prev.df.drop(
                        columns=[c for c in ("delta_s", "calc_method") if c in prev.df.columns]
                    )
                    merged = pd.concat([base, tail], ignore_index=True)
                    df = calculate_energy(merged)
                    df["energy_kwh"] = pd.to_numeric(df["energy_kwh"], errors="coerce").fillna(0.0)
                    if "total_power" in df.columns:
                        df["total_power"] = pd.to_numeric(df["total_power"], errors="coerce").fillna(0.0)
                    else:
                        df["total_power"] = pd.Series(0.0, index=df.index, dtype="float64")
                    ts_new = ts_prev
                    try:
                        ts_new = int(pd.Timestamp(tail["timestamp"].max()).timestamp())
                    except Exception:
                        pass
                    return (
                        ComputedDevice(device_key=d.key, device_name=d.name, df=df),
                        (int(rows_prev) + len(tail), ts_new),
                    )

        t0 = time.time()
        cd = load_device(self.storage, d)
        meta = None
        try:
            ts_now = db.max_timestamp(d.key)
            if ts_now is not None:
                meta = (int(db.count_samples(d.key, end_ts=int(ts_now))), int(ts_now))
        except Exception:
            meta = None
        logger.info("full history rebuild for '%s' took %.1fs", d.key, time.time() - t0)
        # A full read builds the whole history once more than it keeps; without
        # this the next device's read stacks on top of the freed pages and the
        # start-up peak grows with every device.
        release_free_memory()
        return cd, meta

    def reload(self, cfg: AppConfig, lang: Optional[str] = None) -> None:
        """Hot-reload configuration."""
        self.cfg = cfg
        if lang is not None:
            self.lang = lang
        with self._computed_lock:
            self._computed.clear()
            self._computed_meta.clear()
        # Config changed (devices, pricing, tariff schedule, compensation …) →
        # drop the memoised costs payload so the next /api/costs recomputes.
        with self._costs_resp_lock:
            self._costs_resp_cache = ()
        # Rebuild from scratch off the request thread: compensation history can
        # re-scale the whole past, so the incremental path is not valid here.
        # Until it finishes, `computed` builds on demand as it always did.
        try:
            threading.Thread(
                target=lambda: self._refresh_computed(force=True),
                name="sea-warm-reload",
                daemon=True,
            ).start()
        except Exception:
            logger.debug("post-reload rebuild could not be started", exc_info=True)

    # ------------------------------------------------------------------
    # i18n helper
    # ------------------------------------------------------------------

    def t(self, key: str, **kw) -> str:
        return _t(self.lang, key, **kw)

    # ------------------------------------------------------------------
    # Tariff helpers (ported from core.py)
    # ------------------------------------------------------------------

    def _is_dynamic_tariff(self) -> bool:
        spot_cfg = getattr(self.cfg, "spot_price", None)
        if not spot_cfg or not getattr(spot_cfg, "enabled", False):
            return False
        return str(getattr(spot_cfg, "tariff_type", "fixed")) == "dynamic"

    def _get_effective_unit_price(self) -> float:
        """Return the effective unit price in EUR/kWh for the current hour."""
        if self._is_dynamic_tariff():
            now_ts = int(time.time())
            hour_ts = (now_ts // 3600) * 3600
            spot_cfg = getattr(self.cfg, "spot_price", None)
            zone = getattr(spot_cfg, "bidding_zone", "DE-LU") or "DE-LU"
            markup = float(spot_cfg.total_markup_ct()) / 100.0
            pricing = getattr(self.cfg, "pricing", None)
            vat_rate = pricing.vat_rate() if getattr(spot_cfg, "include_vat", True) and pricing else 0.0
            try:
                df = self.storage.db.query_spot_prices(zone, now_ts - 10800, now_ts + 3600)
                if not df.empty:
                    _cur = df[df["slot_ts"] <= now_ts]
                    _row = _cur.iloc[-1] if not _cur.empty else df.iloc[0]
                    raw_eur = float(_row["price_eur_mwh"]) / 1000.0
                    return (raw_eur + markup) * (1.0 + vat_rate)
            except Exception:
                pass
        pricing = getattr(self.cfg, "pricing", None)
        if pricing:
            return float(pricing.unit_price_gross())
        return 0.30

    # ------------------------------------------------------------------
    # Compare helpers (ported from compare.py)
    # ------------------------------------------------------------------

    def _cmp_load_daily(
        self,
        device_key: str,
        from_date: date,
        to_date: date,
        use_eur: bool,
        price_kwh: float,
    ) -> Dict[str, float]:
        """Load daily kWh/EUR totals for *device_key* between two dates."""
        try:
            start_ts = int(datetime(from_date.year, from_date.month, from_date.day).timestamp())
            to_plus = to_date + timedelta(days=1)
            end_ts = int(datetime(to_plus.year, to_plus.month, to_plus.day).timestamp())

            def _aggregate(ts_series, kwh_series) -> Dict[str, float]:
                local_dates = ts_series.apply(
                    lambda ts: datetime.fromtimestamp(int(ts)).date()
                )
                tmp = pd.DataFrame({"_date": local_dates, "_kwh": kwh_series.fillna(0.0)})
                daily = tmp.groupby("_date")["_kwh"].sum()
                out: Dict[str, float] = {}
                for d, kwh in daily.items():
                    if from_date <= d <= to_date:
                        val = float(kwh) * price_kwh if use_eur else float(kwh)
                        out[d.strftime("%Y-%m-%d")] = max(0.0, val)
                return out

            try:
                hourly_df = self.storage.db.query_hourly(
                    device_key, start_ts=start_ts, end_ts=end_ts
                )
                if hourly_df is not None and not hourly_df.empty and "kwh" in hourly_df.columns:
                    result = _aggregate(hourly_df["hour_ts"], hourly_df["kwh"])
                    if result:
                        return result
            except Exception as e:
                logger.debug("_cmp_load_daily hourly path error for '%s': %s", device_key, e)

            df = self.storage.read_device_df(device_key, start_ts=start_ts, end_ts=end_ts)
            if df is None or df.empty or "energy_kwh" not in df.columns:
                return {}

            ts_col = "timestamp" if "timestamp" in df.columns else "ts"
            df = df.copy()
            for col_name in ("timestamp", "ts"):
                if col_name not in df.columns:
                    continue
                col = df[col_name]
                if hasattr(col.dtype, "tz") or pd.api.types.is_datetime64_any_dtype(col):
                    df[col_name] = col.astype("int64") // 10 ** 9

            return _aggregate(df[ts_col], df["energy_kwh"])

        except NoDataError:
            # Fresh installation without samples: an empty compare is the answer.
            return {}
        except Exception as e:
            logger.warning("_cmp_load_daily error for '%s': %s", device_key, e, exc_info=True)
            return {}

    def _cmp_load_daily_spot(
        self,
        device_key: str,
        from_date: date,
        to_date: date,
    ) -> Dict[str, float]:
        """Load daily spot-price costs for a device between two dates."""
        try:
            spot_cfg = getattr(self.cfg, "spot_price", None)
            if not spot_cfg or not getattr(spot_cfg, "enabled", False):
                return {}

            zone = getattr(spot_cfg, "bidding_zone", "DE-LU") or "DE-LU"
            markup = float(spot_cfg.total_markup_ct() if hasattr(spot_cfg, "total_markup_ct") else getattr(spot_cfg, "markup_ct_per_kwh", 16.0)) / 100.0
            pricing = getattr(self.cfg, "pricing", None)
            if getattr(spot_cfg, "include_vat", True) and pricing:
                vat_rate = pricing.vat_rate()
            else:
                vat_rate = 0.0

            db = self.storage.db
            out: Dict[str, float] = {}
            d = from_date
            while d <= to_date:
                start_ts = int(datetime(d.year, d.month, d.day).timestamp())
                end_ts = start_ts + 86400
                cost, kwh, avg = db.calc_spot_cost(
                    device_key, zone, start_ts, end_ts, markup, vat_rate,
                    resolution=str(getattr(self.cfg.spot_price, "price_resolution", "15min") or "15min"),
                )
                if cost > 0:
                    out[d.strftime("%Y-%m-%d")] = cost
                d += timedelta(days=1)
            return out
        except Exception as e:
            logger.warning("_cmp_load_daily_spot error: %s", e, exc_info=True)
            return {}

    def _cmp_align_daily(
        self,
        daily_a: Dict[str, float],
        from_a: date,
        to_a: date,
        daily_b: Dict[str, float],
        from_b: date,
        to_b: date,
    ) -> Tuple[List[float], List[float], List[str]]:
        n_a = (to_a - from_a).days + 1
        n_b = (to_b - from_b).days + 1
        n = max(n_a, n_b)
        vals_a, vals_b, x_labels = [], [], []
        for i in range(n):
            d_a = from_a + timedelta(days=i)
            d_b = from_b + timedelta(days=i)
            va = daily_a.get(d_a.strftime("%Y-%m-%d"), 0.0) if i < n_a else 0.0
            vb = daily_b.get(d_b.strftime("%Y-%m-%d"), 0.0) if i < n_b else 0.0
            vals_a.append(va)
            vals_b.append(vb)
            x_labels.append(f"+{i}d")
        return vals_a, vals_b, x_labels

    def _cmp_align_weekly(
        self,
        daily_a: Dict[str, float],
        from_a: date,
        to_a: date,
        daily_b: Dict[str, float],
        from_b: date,
        to_b: date,
    ) -> Tuple[List[float], List[float], List[str]]:
        def _weekly(daily: Dict[str, float], from_d: date, to_d: date):
            w: Dict[Tuple[int, int], float] = defaultdict(float)
            d = from_d
            while d <= to_d:
                iso = d.isocalendar()
                w[(iso[0], iso[1])] += daily.get(d.strftime("%Y-%m-%d"), 0.0)
                d += timedelta(days=1)
            return dict(w)

        w_a = _weekly(daily_a, from_a, to_a)
        w_b = _weekly(daily_b, from_b, to_b)
        keys_a = sorted(w_a)
        keys_b = sorted(w_b)
        n = max(len(keys_a), len(keys_b), 1)
        vals_a, vals_b, x_labels = [], [], []
        for i in range(n):
            ka = keys_a[i] if i < len(keys_a) else None
            kb = keys_b[i] if i < len(keys_b) else None
            vals_a.append(w_a.get(ka, 0.0) if ka else 0.0)
            vals_b.append(w_b.get(kb, 0.0) if kb else 0.0)
            lbl = f"W{ka[1]:02d}" if ka else (f"W{kb[1]:02d}" if kb else "–")
            x_labels.append(lbl)
        return vals_a, vals_b, x_labels

    def _cmp_align_monthly(
        self,
        daily_a: Dict[str, float],
        from_a: date,
        to_a: date,
        daily_b: Dict[str, float],
        from_b: date,
        to_b: date,
    ) -> Tuple[List[float], List[float], List[str]]:
        def _monthly(daily: Dict[str, float], from_d: date, to_d: date):
            m: Dict[Tuple[int, int], float] = defaultdict(float)
            d = from_d
            while d <= to_d:
                m[(d.year, d.month)] += daily.get(d.strftime("%Y-%m-%d"), 0.0)
                d += timedelta(days=1)
            return dict(m)

        m_a = _monthly(daily_a, from_a, to_a)
        m_b = _monthly(daily_b, from_b, to_b)
        keys_a = sorted(m_a)
        keys_b = sorted(m_b)
        n = max(len(keys_a), len(keys_b))
        vals_a, vals_b, x_labels = [], [], []
        for i in range(n):
            ka = keys_a[i] if i < len(keys_a) else None
            kb = keys_b[i] if i < len(keys_b) else None
            vals_a.append(m_a.get(ka, 0.0) if ka else 0.0)
            vals_b.append(m_b.get(kb, 0.0) if kb else 0.0)
            lbl = f"{ka[0]}-{ka[1]:02d}" if ka else (f"{kb[0]}-{kb[1]:02d}" if kb else "–")
            x_labels.append(lbl)
        return vals_a, vals_b, x_labels

    # ------------------------------------------------------------------
    # _stats_series (ported from core.py)
    # ------------------------------------------------------------------

    def _stats_series(self, df: Optional[pd.DataFrame], mode: str) -> Tuple[List[str], List[float]]:
        """Return (labels, kWh_values) for stats bar charts."""
        mode = str(mode or "days").lower().strip()
        unit = mode
        limit_n = None
        if ':' in mode:
            try:
                unit, n_raw = mode.split(':', 1)
                unit = unit.strip()
                limit_n = int(float(n_raw.strip()))
                if limit_n <= 0:
                    limit_n = None
            except Exception:
                unit = mode
                limit_n = None
        if df is None or df.empty:
            return ([], [])
        try:
            df2 = calculate_energy(df, method="auto")
        except Exception:
            return ([], [])

        s = pd.to_numeric(df2.get("energy_kwh"), errors="coerce").fillna(0.0)
        ts = pd.to_datetime(df2.get("timestamp"), errors="coerce")
        # Stored timestamps are UTC (tz-stripped by query_samples). Convert to
        # local tz (Europe/Berlin) so hour/day/week/month buckets line up with
        # what the user sees on their clock.
        try:
            _tz_local = "Europe/Berlin"
            if getattr(ts, "dt", None) is not None:
                if ts.dt.tz is None:
                    ts = ts.dt.tz_localize("UTC").dt.tz_convert(_tz_local).dt.tz_localize(None)
                else:
                    ts = ts.dt.tz_convert(_tz_local).dt.tz_localize(None)
        except Exception:
            pass
        tmp = pd.DataFrame({"timestamp": ts, "energy_kwh": s}).dropna(subset=["timestamp"]).sort_values("timestamp")
        if tmp.empty:
            return ([], [])
        tmp = tmp.set_index("timestamp")

        return self._bucket_energy(tmp, unit, limit_n)

    def _bucket_energy(self, tmp: "pd.DataFrame", unit: str,
                       limit_n: Optional[int]) -> Tuple[List[str], List[float]]:
        """Resample a local-time-indexed ``energy_kwh`` frame into bar-chart
        buckets. Shared by the raw-sample path (``_stats_series``) and the fast
        hourly-rollup path (``_stats_series_hourly``) so both bucket identically."""
        if unit == "all":
            return (["Total"], [float(tmp["energy_kwh"].sum())])
        if unit == "hours":
            hr = tmp["energy_kwh"].resample("h").sum()
            if limit_n is not None:
                hr = hr.tail(int(limit_n))
            return ([pd.Timestamp(x).strftime("%Y-%m-%d %H:00") for x in hr.index],
                    [float(v) for v in hr.values])
        if unit == "weeks":
            wk = tmp["energy_kwh"].resample("W-MON").sum()
            if limit_n is not None:
                wk = wk.tail(int(limit_n))
            return ([f"{int(x.isocalendar().year)}-W{int(x.isocalendar().week):02d}" for x in wk.index],
                    [float(v) for v in wk.values])
        if unit == "months":
            mo = tmp["energy_kwh"].resample("MS").sum()
            if limit_n is not None:
                mo = mo.tail(int(limit_n))
            return ([pd.Timestamp(x).strftime("%Y-%m") for x in mo.index],
                    [float(v) for v in mo.values])
        day = tmp["energy_kwh"].resample("D").sum()
        if limit_n is not None:
            day = day.tail(int(limit_n))
        return ([pd.Timestamp(x).strftime("%Y-%m-%d") for x in day.index],
                [float(v) for v in day.values])

    def _stats_series_hourly(self, key: str, s_ts: Optional[int], e_ts: Optional[int],
                             mode: str) -> Optional[Tuple[List[str], List[float]]]:
        """Fast kWh buckets from the pre-aggregated ``hourly_energy`` rollup — far
        fewer rows than raw samples, so it stays fast even on a cold cache. Uses
        the SAME compensation (``compensate=True``, matching ``query_samples``) and
        the SAME local-time bucketing as the raw path. Returns ``(labels, values)``,
        or ``None`` to signal the caller to fall back to the raw-sample path."""
        mode = str(mode or "days").lower().strip()
        unit = mode
        limit_n: Optional[int] = None
        if ':' in mode:
            try:
                unit, n_raw = mode.split(':', 1)
                unit = unit.strip()
                limit_n = int(float(n_raw.strip()))
                if limit_n <= 0:
                    limit_n = None
            except Exception:
                unit = mode
                limit_n = None
        try:
            df = self.storage.db.query_hourly(key, start_ts=s_ts, end_ts=e_ts, compensate=True)
        except Exception:
            return None
        if df is None or df.empty or "kwh" not in df.columns or "hour_ts" not in df.columns:
            return None
        kwh = pd.to_numeric(df["kwh"], errors="coerce").fillna(0.0)
        # hour_ts is a UTC epoch; convert to Europe/Berlin local (tz-stripped) so
        # day/week/month boundaries match the raw path and the user's clock.
        ts = pd.to_datetime(df["hour_ts"], unit="s", errors="coerce")
        try:
            ts = ts.dt.tz_localize("UTC").dt.tz_convert("Europe/Berlin").dt.tz_localize(None)
        except Exception:
            pass
        tmp = pd.DataFrame({"timestamp": ts, "energy_kwh": kwh}).dropna(subset=["timestamp"]).sort_values("timestamp")
        if tmp.empty:
            return None
        tmp = tmp.set_index("timestamp")
        return self._bucket_energy(tmp, unit, limit_n)

    # ------------------------------------------------------------------
    # _wva_series (ported from core.py — W/V/A timeseries for web plots)
    # ------------------------------------------------------------------

    def _wva_series(self, df: pd.DataFrame, metric: str) -> Tuple[pd.Series, str]:
        if df is None or df.empty:
            return pd.Series(dtype=float), metric

        metric_u = (metric or '').upper()
        cols_lower = {c.lower(): c for c in df.columns}

        # Timestamp source
        if 'timestamp' in cols_lower:
            ts_raw = df[cols_lower['timestamp']]
            if pd.api.types.is_numeric_dtype(ts_raw):
                ts_num = pd.to_numeric(ts_raw, errors='coerce')
                mx = float(ts_num.dropna().max()) if ts_num.notna().any() else 0.0
                unit = 's'
                if mx > 1e15:
                    unit = 'ns'
                elif mx > 1e12:
                    unit = 'ms'
                ts = pd.to_datetime(ts_num, unit=unit, errors='coerce')
            else:
                ts = pd.to_datetime(ts_raw, errors='coerce')
        elif isinstance(df.index, pd.DatetimeIndex):
            ts = pd.to_datetime(df.index, errors='coerce')
        elif 'ts' in cols_lower:
            ts_num = pd.to_numeric(df[cols_lower['ts']], errors='coerce')
            mx = float(ts_num.dropna().max()) if ts_num.notna().any() else 0.0
            unit = 's'
            if mx > 1e15:
                unit = 'ns'
            elif mx > 1e12:
                unit = 'ms'
            elif mx > 1e9:
                unit = 's'
            ts = pd.to_datetime(ts_num, unit=unit, errors='coerce')
        else:
            return pd.Series(dtype=float), metric

        def first_col(candidates):
            for n in candidates:
                key = n.lower()
                if key in cols_lower:
                    return cols_lower[key]
            return None

        def phase_cols(kind: str, phase_tokens=None):
            out = []
            phase_re = re.compile(r"(^|_)(l1|l2|l3|phase1|phase2|phase3|phase_a|phase_b|phase_c|a|b|c)(_|$)")
            for c in df.columns:
                cl = str(c).lower()
                if not phase_re.search(cl):
                    continue
                if any(bad in cl for bad in ['price', 'kwh', 'energy', 'cost', 'total_kwh']):
                    continue
                if kind == 'power':
                    if ('power' in cl) or ('watt' in cl) or ('active_power' in cl) or ('apower' in cl) or cl.endswith('_p') or cl.startswith('p_'):
                        out.append(c)
                elif kind == 'voltage':
                    if ('voltage' in cl) or ('volt' in cl) or cl == 'u' or cl.startswith('u_') or cl.endswith('_u'):
                        out.append(c)
                elif kind == 'current':
                    if ('current' in cl) or ('amp' in cl) or ('amps' in cl) or cl == 'i' or cl.startswith('i_') or cl.endswith('_i'):
                        if 'angle' not in cl:
                            out.append(c)
            return out

        def _collapse_phase_stat_cols(cols, kind: str):
            def _phase_label(col: str):
                cl = str(col).lower()
                for token, lab in (
                    ('phase_a', 'L1'), ('phase_b', 'L2'), ('phase_c', 'L3'),
                    ('phase1', 'L1'), ('phase2', 'L2'), ('phase3', 'L3'),
                    ('l1', 'L1'), ('l2', 'L2'), ('l3', 'L3'),
                ):
                    if re.search(rf'(^|_)({token})(_|$)', cl):
                        return lab
                if cl.startswith('a_') or re.search(r'(^|_)(a)(_|$)', cl):
                    return 'L1'
                if cl.startswith('b_') or re.search(r'(^|_)(b)(_|$)', cl):
                    return 'L2'
                if cl.startswith('c_') or re.search(r'(^|_)(c)(_|$)', cl):
                    return 'L3'
                return None

            groups = {'L1': [], 'L2': [], 'L3': []}
            for c in cols:
                lab = _phase_label(c)
                if lab in groups:
                    groups[lab].append(c)

            if kind == 'current':
                avg_tag, max_tag, min_tag = 'avg_current', 'max_current', 'min_current'
                plain_re_local = re.compile(r'(^|_)current(_|$)')
            elif kind == 'voltage':
                avg_tag, max_tag, min_tag = 'avg_voltage', 'max_voltage', 'min_voltage'
                plain_re_local = re.compile(r'(^|_)voltage(_|$)|(^|_)volt(_|$)|(^|_)u(_|$)')
            elif kind == 'power':
                avg_tag, max_tag, min_tag = 'avg_power', 'max_power', 'min_power'
                plain_re_local = re.compile(r'(^|_)(act_power|active_power|apower|power|watts|w)(_|$)')
            else:
                avg_tag, max_tag, min_tag = 'avg', 'max', 'min'
                plain_re_local = re.compile(r'.*')

            def _num(col):
                return pd.to_numeric(df[col], errors='coerce')

            out_c = {}
            for lab, cols2 in groups.items():
                if not cols2:
                    continue

                if kind == "power":
                    try:
                        cols_act = [
                            c for c in cols2
                            if (
                                ("act_power" in str(c).lower())
                                or ("active_power" in str(c).lower())
                                or (("apower" in str(c).lower()) and ("aprt" not in str(c).lower()))
                            )
                            and ("aprt" not in str(c).lower())
                            and ("apparent" not in str(c).lower())
                        ]
                        cols_non_apparent = [c for c in cols2 if ("aprt" not in str(c).lower()) and ("apparent" not in str(c).lower())]
                        if cols_act:
                            cols2 = cols_act
                        elif cols_non_apparent:
                            cols2 = cols_non_apparent
                    except Exception:
                        pass

                    def _is_active_power(cl: str) -> bool:
                        cl = cl or ""
                        if ("aprt" in cl) or ("apparent" in cl):
                            return False
                        return ("act_power" in cl) or ("active_power" in cl) or (("apower" in cl) and ("aprt" not in cl)) or bool(re.search(r"(^|_)power(_|$)", cl))

                    try:
                        cols_active = [c for c in cols2 if _is_active_power(str(c).lower())]
                        if cols_active:
                            cols2 = cols_active
                    except Exception:
                        pass

                    cavg = next((c for c in cols2 if ("avg" in str(c).lower() or "_mean" in str(c).lower()) and _is_active_power(str(c).lower())), None)
                    if cavg is not None:
                        out_c[lab] = _num(cavg)
                        continue

                    cmax = next((c for c in cols2 if ("max" in str(c).lower()) and _is_active_power(str(c).lower())), None)
                    cmin = next((c for c in cols2 if ("min" in str(c).lower()) and _is_active_power(str(c).lower())), None)
                    if cmax is not None and cmin is not None:
                        out_c[lab] = (_num(cmax) + _num(cmin)) / 2.0
                        continue

                    cplain = next((c for c in cols2 if _is_active_power(str(c).lower()) and not any(tag in str(c).lower() for tag in ["avg", "max", "min"])), None)
                    if cplain is not None:
                        out_c[lab] = _num(cplain)
                        continue

                cols2_l = [str(c).lower() for c in cols2]
                for c in cols2:
                    if avg_tag in str(c).lower():
                        out_c[lab] = _num(c)
                        break
                if lab in out_c:
                    continue

                plain = []
                for c in cols2:
                    cl = str(c).lower()
                    if (avg_tag in cl) or (max_tag in cl) or (min_tag in cl):
                        continue
                    if plain_re_local.search(cl):
                        plain.append(c)
                if plain:
                    out_c[lab] = _num(plain[0])
                    continue

                cmax_f = None
                cmin_f = None
                for c in cols2:
                    cl = str(c).lower()
                    if (max_tag in cl) and cmax_f is None:
                        cmax_f = c
                    elif (min_tag in cl) and cmin_f is None:
                        cmin_f = c
                if cmax_f is not None and cmin_f is not None:
                    out_c[lab] = (_num(cmax_f) + _num(cmin_f)) / 2.0
                elif cmax_f is not None:
                    out_c[lab] = _num(cmax_f)
                elif cmin_f is not None:
                    out_c[lab] = _num(cmin_f)

            return out_c

        ylab = metric_u
        mapping_text = ""

        if metric_u == 'W':
            ylab = 'W'
            power_col = first_col([
                'power_total_w',
                'total_act_power', 'total_active_power', 'total_apower',
                'total_power', 'total_w', 'total_power_w', 'total_act_power_w',
                'total_act_power_ph', 'total_power_ph',
                'avg_power', 'avg_active_power', 'avg_act_power', 'avg_apower', 'avg_w',
                'active_power', 'act_power', 'apower',
                'power', 'watts', 'w', 'power_w'
            ])
            if power_col:
                y = pd.to_numeric(df[power_col], errors='coerce')
                mapping_text = f"W: total={power_col}"
            else:
                pcs = phase_cols(
                    'power',
                    ['l1', 'l2', 'l3', 'phase1', 'phase2', 'phase3', 'phase_a', 'phase_b', 'phase_c', 'a_', '_a', 'b_', '_b', 'c_', '_c'],
                )
                if not pcs:
                    for c in df.columns:
                        cl = c.lower()
                        if ('power' in cl or cl.startswith('p')) and any(tag in cl for tag in ['1', '2', '3']):
                            if not any(bad in cl for bad in ['price', 'kwh', 'energy']):
                                pcs.append(c)
                if pcs:
                    collapsed = _collapse_phase_stat_cols(pcs, 'power')
                    if collapsed:
                        num = pd.DataFrame(collapsed)
                        y = num.sum(axis=1, min_count=1)
                        try:
                            mapping_text = "W: phases=" + ", ".join(
                                [f"{k}:{v.name if hasattr(v,'name') and v.name else '<calc>'}" for k, v in collapsed.items()]
                            ) + " | sum"
                        except Exception:
                            mapping_text = "W: phases=" + ", ".join(list(collapsed.keys())) + " | sum"
                    else:
                        num = df[pcs].apply(lambda s: pd.to_numeric(s, errors='coerce'))
                        y = num.sum(axis=1, min_count=1)
                        mapping_text = "W: sum(" + ", ".join(map(str, pcs)) + ")"
                else:
                    vcol = first_col(['avg_voltage', 'voltage', 'u', 'v', 'total_voltage'])
                    icol = first_col(['avg_current', 'total_current', 'current', 'amps', 'a', 'i'])
                    if vcol and icol:
                        y = pd.to_numeric(df[vcol], errors='coerce') * pd.to_numeric(df[icol], errors='coerce')
                        mapping_text = f"W: {vcol}*{icol}"
                    else:
                        y = pd.Series([0.0] * len(df), index=df.index)
                        mapping_text = "W: (no columns)"

        elif metric_u in {'VAR', 'Q', 'COSPHI', 'PF', 'POWERFACTOR'}:
            want_pf = metric_u in {'COSPHI', 'PF', 'POWERFACTOR'}
            ylab = 'cos \u03c6' if want_pf else 'VAR'

            def _num_series(colname: str) -> pd.Series:
                return pd.to_numeric(df[colname], errors='coerce')

            def _active_total_series() -> Tuple[pd.Series, str]:
                col = first_col([
                    'power_total_w',
                    'total_act_power', 'total_active_power', 'total_apower',
                    'total_power', 'total_w', 'total_power_w', 'total_act_power_w',
                    'avg_power', 'avg_active_power', 'avg_act_power', 'avg_apower', 'avg_w',
                    'active_power', 'act_power', 'apower',
                    'power', 'watts', 'w', 'power_w',
                ])
                if col:
                    return _num_series(col), f"P(total)={col}"
                pcs_a = phase_cols('power', ['l1','l2','l3','phase1','phase2','phase3','phase_a','phase_b','phase_c','a_','_a','b_','_b','c_','_c'])
                if pcs_a:
                    collapsed = _collapse_phase_stat_cols(pcs_a, 'power')
                    if collapsed:
                        num = pd.DataFrame(collapsed)
                        return num.sum(axis=1, min_count=1), "P(phases)=" + ", ".join(list(collapsed.keys()))
                    num = df[pcs_a].apply(lambda s: pd.to_numeric(s, errors='coerce'))
                    return num.sum(axis=1, min_count=1), "P(sum)=" + ", ".join(map(str, pcs_a))
                return pd.Series([0.0]*len(df), index=df.index, dtype="float64"), "P(no cols)"

            def _apparent_total_series() -> Tuple[pd.Series, str]:
                col = first_col([
                    'total_aprt_power', 'total_apparent_power', 'total_va', 'va_total',
                    'aprt_power', 'apparent_power', 'va',
                ])
                if col:
                    return _num_series(col), f"S(total)={col}"

                pcs_s = [c for c in df.columns if (
                    re.search(r'(^|_)(l1|l2|l3|phase1|phase2|phase3|phase_a|phase_b|phase_c|a|b|c)(_|$)', str(c).lower())
                    and (('aprt_power' in str(c).lower()) or ('apparent' in str(c).lower()) or re.search(r'(^|_)va(_|$)', str(c).lower()))
                )]

                def _collapse_apparent(cols_ap) -> Dict[str, pd.Series]:
                    def _phase_label_ap(c):
                        cl = str(c).lower()
                        for token, lab in (
                            ('phase_a','L1'),('phase_b','L2'),('phase_c','L3'),
                            ('phase1','L1'),('phase2','L2'),('phase3','L3'),
                            ('l1','L1'),('l2','L2'),('l3','L3'),
                        ):
                            if re.search(rf'(^|_)({token})(_|$)', cl):
                                return lab
                        if cl.startswith('a_') or re.search(r'(^|_)(a)(_|$)', cl): return 'L1'
                        if cl.startswith('b_') or re.search(r'(^|_)(b)(_|$)', cl): return 'L2'
                        if cl.startswith('c_') or re.search(r'(^|_)(c)(_|$)', cl): return 'L3'
                        return None

                    groups_ap={'L1':[], 'L2':[], 'L3':[]}
                    for c in cols_ap:
                        lab=_phase_label_ap(c)
                        if lab in groups_ap:
                            groups_ap[lab].append(c)

                    out_ap={}
                    for lab, cols2 in groups_ap.items():
                        if not cols2:
                            continue
                        cavg = next((c for c in cols2 if 'avg' in str(c).lower()), None)
                        if cavg is not None:
                            out_ap[lab] = pd.to_numeric(df[cavg], errors='coerce')
                            continue
                        cmax = next((c for c in cols2 if 'max' in str(c).lower()), None)
                        cmin = next((c for c in cols2 if 'min' in str(c).lower()), None)
                        if cmax is not None and cmin is not None:
                            out_ap[lab] = (pd.to_numeric(df[cmax], errors='coerce') + pd.to_numeric(df[cmin], errors='coerce'))/2.0
                            continue
                        cplain = next((c for c in cols2 if not any(t in str(c).lower() for t in ['avg','max','min'])), None)
                        if cplain is not None:
                            out_ap[lab] = pd.to_numeric(df[cplain], errors='coerce')
                            continue
                        out_ap[lab] = pd.to_numeric(df[cols2[0]], errors='coerce')
                    return out_ap

                collapsed_s = _collapse_apparent(pcs_s) if pcs_s else {}
                if collapsed_s:
                    num = pd.DataFrame(collapsed_s)
                    return num.sum(axis=1, min_count=1), "S(phases)=" + ", ".join(list(collapsed_s.keys()))
                if pcs_s:
                    num = df[pcs_s].apply(lambda s: pd.to_numeric(s, errors='coerce'))
                    return num.sum(axis=1, min_count=1), "S(sum)=" + ", ".join(map(str, pcs_s))
                return pd.Series([0.0]*len(df), index=df.index, dtype="float64"), "S(no cols)"

            def _reactive_sign_series() -> Tuple[pd.Series, str]:
                lag_col = first_col(['total_lag_react_energy','lag_react_energy','lag_reactive_energy'])
                lead_col = first_col(['total_lead_react_energy','lead_react_energy','lead_reactive_energy'])
                if lag_col and lead_col:
                    lag = pd.to_numeric(df[lag_col], errors='coerce')
                    lead = pd.to_numeric(df[lead_col], errors='coerce')
                    src = f"sign: d({lag_col})-d({lead_col})"
                else:
                    lag_cols = [c for c in df.columns if ('lag_react_energy' in str(c).lower())]
                    lead_cols = [c for c in df.columns if ('lead_react_energy' in str(c).lower())]
                    if lag_cols and lead_cols:
                        lag = df[lag_cols].apply(lambda s: pd.to_numeric(s, errors='coerce')).sum(axis=1, min_count=1)
                        lead = df[lead_cols].apply(lambda s: pd.to_numeric(s, errors='coerce')).sum(axis=1, min_count=1)
                        src = "sign: d(lag_sum)-d(lead_sum)"
                    else:
                        return pd.Series([1.0]*len(df), index=df.index, dtype="float64"), "sign: default(+)"
                d = lag.diff().fillna(0.0) - lead.diff().fillna(0.0)
                sgn = d.apply(lambda x: 1.0 if x > 0 else (-1.0 if x < 0 else float('nan')))
                sgn = sgn.ffill().fillna(1.0)
                return sgn, src

            P, mapP = _active_total_series()
            S, mapS = _apparent_total_series()
            sgn, mapSign = _reactive_sign_series()
            Qmag = (S.astype('float64')**2 - P.astype('float64')**2).clip(lower=0.0) ** 0.5
            Q = sgn * Qmag

            if want_pf:
                denom = (P.astype('float64')**2 + Q.astype('float64')**2) ** 0.5
                pf = (P.abs() / denom).replace([np.inf, -np.inf], np.nan).fillna(0.0)
                pf = pf.clip(lower=0.0, upper=1.0)
                y = pf
                mapping_text = f"cos\u03c6: {mapP}; {mapS}; {mapSign}"
            else:
                y = Q
                mapping_text = f"VAR: {mapP}; {mapS}; {mapSign}"

            if "S(no cols)" in mapping_text or mapS == "S(no cols)":
                if want_pf:
                    _pf_col = first_col(["cosphi_total", "pf_total", "power_factor_total", "cos_phi_total", "cosphi", "pf"])
                    if _pf_col:
                        y = pd.to_numeric(df[_pf_col], errors="coerce")
                        mapping_text = f"cos\u03c6: direct={_pf_col}"
                    else:
                        _pfa = first_col(["pfa", "pf_a", "cosphi_a", "a_cosphi", "a_pf"])
                        _pfb = first_col(["pfb", "pf_b", "cosphi_b", "b_cosphi", "b_pf"])
                        _pfc = first_col(["pfc", "pf_c", "cosphi_c", "c_cosphi", "c_pf"])
                        _pf_cols = [c for c in (_pfa, _pfb, _pfc) if c]
                        if _pf_cols:
                            _num_pf = pd.to_numeric(df[_pf_cols[0]], errors="coerce")
                            if len(_pf_cols) > 1:
                                for _c in _pf_cols[1:]:
                                    _num_pf = _num_pf + pd.to_numeric(df[_c], errors="coerce")
                                _num_pf = _num_pf / float(len(_pf_cols))
                            y = _num_pf
                            mapping_text = f"cos\u03c6: mean({','.join(_pf_cols)})"
                else:
                    _q_col = first_col(["q_total_var", "reactive_var_total", "total_reactive_var", "var_total", "q_total"])
                    if _q_col:
                        y = pd.to_numeric(df[_q_col], errors="coerce")
                        mapping_text = f"VAR: direct={_q_col}"
                    else:
                        _qa = first_col(["qa", "q_a", "reactive_var_a", "a_reactive_var", "a_var", "a_q"])
                        _qb = first_col(["qb", "q_b", "reactive_var_b", "b_reactive_var", "b_var", "b_q"])
                        _qc = first_col(["qc", "q_c", "reactive_var_c", "c_reactive_var", "c_var", "c_q"])
                        _q_cols = [c for c in (_qa, _qb, _qc) if c]
                        if _q_cols:
                            _num_q = pd.to_numeric(df[_q_cols[0]], errors="coerce")
                            for _c in _q_cols[1:]:
                                _num_q = _num_q + pd.to_numeric(df[_c], errors="coerce")
                            y = _num_q
                            mapping_text = f"VAR: sum({','.join(_q_cols)})"

        elif metric_u == 'V':
            ylab = 'V'
            vcol = first_col(['avg_voltage', 'voltage', 'u', 'v', 'total_voltage'])
            if vcol:
                y = pd.to_numeric(df[vcol], errors='coerce')
                mapping_text = f"V: total={vcol}"
            else:
                vcols = phase_cols(
                    'voltage',
                    ['l1', 'l2', 'l3', 'phase1', 'phase2', 'phase3', 'phase_a', 'phase_b', 'phase_c', 'a_', '_a', 'b_', '_b', 'c_', '_c'],
                )
                if vcols:
                    collapsed = _collapse_phase_stat_cols(vcols, 'voltage')
                    if collapsed:
                        num = pd.DataFrame(collapsed)
                        try:
                            mapping_text = "V: phases=" + ", ".join([f"{k}:{v.name if hasattr(v,'name') and v.name else '<calc>'}" for k, v in collapsed.items()])
                        except Exception:
                            mapping_text = "V: phases=" + ", ".join([f"{k}" for k in collapsed.keys()])
                    else:
                        num = df[vcols].apply(lambda s: pd.to_numeric(s, errors='coerce'))
                        mapping_text = "V: mean(" + ", ".join(map(str, vcols)) + ")"
                    if num.shape[1] > 1:
                        num = num.mask(num.abs() < 1e-6)
                    y = num.mean(axis=1, skipna=True)
                else:
                    y = pd.Series([0.0] * len(df), index=df.index)
                    mapping_text = "V: (no columns)"

        elif metric_u == 'A':
            ylab = 'A'

            icols = phase_cols(
                'current',
                ['l1', 'l2', 'l3', 'phase1', 'phase2', 'phase3', 'phase_a', 'phase_b', 'phase_c', 'a_', '_a', 'b_', '_b', 'c_', '_c'],
            )
            if not icols:
                for c in df.columns:
                    cl = c.lower()
                    if ('current' in cl or cl.startswith('i')) and any(tag in cl for tag in ['1', '2', '3']):
                        if not any(bad in cl for bad in ['price', 'kwh', 'energy']):
                            icols.append(c)

            if icols:
                collapsed = _collapse_phase_stat_cols(icols, 'current')
                if collapsed:
                    num = pd.DataFrame(collapsed)
                    try:
                        mapping_text = "A: phases=" + ", ".join([f"{k}:{v.name if hasattr(v,'name') and v.name else '<calc>'}" for k, v in collapsed.items()])
                    except Exception:
                        mapping_text = "A: phases=" + ", ".join([f"{k}" for k in collapsed.keys()])
                else:
                    num = df[icols].apply(lambda s: pd.to_numeric(s, errors='coerce'))
                    mapping_text = "A: sum(" + ", ".join(map(str, icols)) + ")"

                dup_phases = False
                true_multiphase = False

                try:
                    p_total_col = first_col(['total_power', 'power', 'watts', 'w', 'active_power', 'apower', 'power_w'])
                    pcs_dup = phase_cols(
                        'power',
                        ['l1', 'l2', 'l3', 'phase1', 'phase2', 'phase3', 'phase_a', 'phase_b', 'phase_c', 'a_', '_a', 'b_', '_b', 'c_', '_c'],
                    )
                    if p_total_col and pcs_dup and len(pcs_dup) >= 2:
                        p_total = pd.to_numeric(df[p_total_col], errors='coerce')
                        p_num = df[pcs_dup].apply(lambda s: pd.to_numeric(s, errors='coerce'))
                        p_sum = p_num.sum(axis=1, min_count=1)
                        p_mean = p_num.mean(axis=1, skipna=True)

                        denom_d = p_total.abs().where(p_total.abs() > 1e-6)
                        rel_sum = (p_total - p_sum).abs() / denom_d
                        rel_mean = (p_total - p_mean).abs() / denom_d

                        m_sum = rel_sum.dropna().median() if rel_sum.notna().any() else float('nan')
                        m_mean = rel_mean.dropna().median() if rel_mean.notna().any() else float('nan')

                        if pd.notna(m_sum) and m_sum < 0.08:
                            true_multiphase = True

                        if (not true_multiphase) and pd.notna(m_mean) and pd.notna(m_sum):
                            if (m_mean < 0.05) and (m_mean < m_sum * 0.5):
                                dup_phases = True

                    if (not dup_phases) and (not true_multiphase) and num.shape[1] >= 2:
                        base = num.iloc[:, 0]
                        diffs = []
                        for j in range(1, num.shape[1]):
                            other = num.iloc[:, j]
                            denom_dd = base.abs().combine(other.abs(), max)
                            denom_dd = denom_dd.where(denom_dd > 1e-6)
                            diffs.append(((base - other).abs() / denom_dd))
                        if diffs:
                            rel_d = pd.concat(diffs, axis=1).median(axis=1, skipna=True)
                            rel_d = rel_d.dropna()
                            if len(rel_d) >= 20 and pd.notna(rel_d.median()) and float(rel_d.median()) < 0.02:
                                dup_phases = True

                        if not dup_phases:
                            row_max = num.max(axis=1, skipna=True)
                            row_min = num.min(axis=1, skipna=True)
                            denom_rr = row_max.abs().where(row_max.abs() > 1e-6)
                            rr = ((row_max - row_min).abs() / denom_rr).dropna()
                            if len(rr) >= 20 and pd.notna(rr.median()) and float(rr.median()) < 0.02:
                                dup_phases = True

                except Exception:
                    dup_phases = False
                    true_multiphase = False

                if dup_phases:
                    y = num.max(axis=1, skipna=True)
                    mapping_text += " | dup->max"
                else:
                    y = num.sum(axis=1, min_count=1)
                    mapping_text += " | sum"

            else:
                icol = first_col(['avg_current', 'total_current', 'current', 'amps', 'a', 'i'])
                if icol:
                    y = pd.to_numeric(df[icol], errors='coerce')
                    mapping_text = f"A: total={icol}"
                else:
                    y = pd.Series([0.0] * len(df), index=df.index)
                    mapping_text = "A: (no columns)"

        elif metric_u in {"HZ", "FREQ", "FREQUENCY"}:
            ylab = "Hz"
            fq_col = first_col(["freq_hz", "avg_freq_hz", "frequency", "freq", "hz"])
            if fq_col:
                y = pd.to_numeric(df[fq_col], errors="coerce")
                # Grid frequency is never 0 – treat 0 as missing (NaN) so old
                # rows without Hz data appear as gaps instead of a 0-line.
                y = y.where(y > 1.0)
                mapping_text = f"Hz: {fq_col}"
            else:
                y = pd.Series([float("nan")] * len(df), index=df.index)
                mapping_text = "Hz(no cols)"

        else:
            y = pd.Series([0.0] * len(df), index=df.index)

        # Ensure y length matches index ts (defensive – early returns may leave
        # y empty while ts has df-length)
        if len(y) != len(ts):
            y = pd.Series([float("nan")] * len(ts), index=range(len(ts)))
        out = pd.Series(y.to_numpy(), index=ts, name=metric_u)
        try:
            out.index = pd.to_datetime(out.index, errors='coerce')
        except Exception:
            pass
        # Convert stored UTC index → local time (Europe/Berlin) so timeseries
        # x-axis shows user-clock hours.
        try:
            idx = out.index
            if isinstance(idx, pd.DatetimeIndex):
                if idx.tz is None:
                    out.index = idx.tz_localize("UTC").tz_convert("Europe/Berlin").tz_localize(None)
                else:
                    out.index = idx.tz_convert("Europe/Berlin").tz_localize(None)
        except Exception:
            pass
        try:
            out = out[~pd.isna(out.index)]
        except Exception:
            pass
        out = out.sort_index()
        if out.index.has_duplicates:
            out = out.groupby(level=0).mean()
        self._last_wva_mapping_text = str(mapping_text)
        return out, ylab

    # ------------------------------------------------------------------
    # _wva_phase_series (ported from core.py)
    # ------------------------------------------------------------------

    def _wva_phase_series(self, df: pd.DataFrame, metric: str) -> Dict[str, pd.Series]:
        """Return per-phase series for W/V/A if available."""
        out: Dict[str, pd.Series] = {}
        if df is None or df.empty:
            return out

        metric_u = (metric or "").upper().strip()
        if metric_u not in {"W", "V", "A", "VAR", "Q", "COSPHI", "PF", "POWERFACTOR"}:
            return out

        # Derived metrics: Reactive power (VAR) and power factor (cos phi)
        if metric_u in {"VAR", "Q", "COSPHI", "PF", "POWERFACTOR"}:
            want_pf = metric_u in {"COSPHI", "PF", "POWERFACTOR"}

            try:
                cols_lut2 = {str(c).lower(): c for c in df.columns}
                direct_map = {
                    "L1": (["pfa", "pf_a", "cosphi_a", "a_cosphi", "a_pf"] if want_pf else ["qa", "q_a", "reactive_var_a", "a_reactive_var", "a_var", "a_q"]),
                    "L2": (["pfb", "pf_b", "cosphi_b", "b_cosphi", "b_pf"] if want_pf else ["qb", "q_b", "reactive_var_b", "b_reactive_var", "b_var", "b_q"]),
                    "L3": (["pfc", "pf_c", "cosphi_c", "c_cosphi", "c_pf"] if want_pf else ["qc", "q_c", "reactive_var_c", "c_reactive_var", "c_var", "c_q"]),
                }
                for lab, cands in direct_map.items():
                    col = None
                    for cc in cands:
                        if str(cc).lower() in cols_lut2:
                            col = cols_lut2[str(cc).lower()]
                            break
                    if col is not None:
                        out[lab] = pd.to_numeric(df[col], errors="coerce")
                if out:
                    return out
            except Exception:
                pass

            cols_all = list(df.columns)
            cols_lut = {str(c).lower(): c for c in cols_all}

            PHASES = [
                ("L1", ["a", "l1", "phase_a", "phase1"]),
                ("L2", ["b", "l2", "phase_b", "phase2"]),
                ("L3", ["c", "l3", "phase_c", "phase3"]),
            ]

            def _first_existing(cands):
                for cc in cands:
                    ccl = str(cc).lower()
                    if ccl in cols_lut:
                        return cols_lut[ccl]
                return None

            def _num(col):
                return pd.to_numeric(df[col], errors="coerce")

            def _series_for_phase(token_list, kind: str) -> Tuple[Optional[pd.Series], str]:
                avg_cands = []
                max_cands = []
                min_cands = []
                plain_cands = []
                for t in token_list:
                    if kind == "act":
                        avg_cands += [f"{t}_avg_act_power", f"{t}_avg_active_power", f"{t}_avg_power", f"{t}_act_power_avg", f"avg_act_power_{t}"]
                        max_cands += [f"{t}_max_act_power", f"{t}_max_active_power", f"{t}_max_power"]
                        min_cands += [f"{t}_min_act_power", f"{t}_min_active_power", f"{t}_min_power"]
                        plain_cands += [f"{t}_act_power", f"{t}_active_power", f"{t}_power", f"act_power_{t}", f"active_power_{t}", f"power_{t}"]
                    else:
                        avg_cands += [f"{t}_avg_aprt_power", f"{t}_avg_apparent_power", f"{t}_aprt_power_avg", f"avg_aprt_power_{t}", f"avg_apparent_power_{t}"]
                        max_cands += [f"{t}_max_aprt_power", f"{t}_max_apparent_power"]
                        min_cands += [f"{t}_min_aprt_power", f"{t}_min_apparent_power"]
                        plain_cands += [f"{t}_aprt_power", f"{t}_apparent_power", f"aprt_power_{t}", f"apparent_power_{t}"]
                    if kind == "act":
                        plain_cands += [f"{t}_act_power", f"{t}_active_power"]
                    else:
                        plain_cands += [f"{t}_aprt_power", f"{t}_apparent_power"]

                c_avg = _first_existing(avg_cands)
                if c_avg:
                    return _num(c_avg), f"avg:{c_avg}"
                c_max = _first_existing(max_cands)
                c_min = _first_existing(min_cands)
                if c_max and c_min:
                    return (_num(c_max) + _num(c_min)) / 2.0, f"(max+min)/2:{c_max},{c_min}"
                c_plain = _first_existing(plain_cands)
                if c_plain:
                    return _num(c_plain), f"plain:{c_plain}"
                return None, "missing"

            def _reactive_sign_for_phase(token_list) -> Tuple[pd.Series, str]:
                lag_cands = []
                lead_cands = []
                for t in token_list:
                    lag_cands += [f"{t}_lag_react_energy", f"{t}_lag_reactive_energy", f"lag_react_energy_{t}", f"lag_reactive_energy_{t}"]
                    lead_cands += [f"{t}_lead_react_energy", f"{t}_lead_reactive_energy", f"lead_react_energy_{t}", f"lead_reactive_energy_{t}"]
                c_lag = _first_existing(lag_cands)
                c_lead = _first_existing(lead_cands)
                if c_lag and c_lead:
                    d = (_num(c_lag).diff() - _num(c_lead).diff())
                    s = d.apply(lambda x: 1.0 if pd.isna(x) or x == 0 else (1.0 if x > 0 else -1.0))
                    s = s.replace(0, np.nan).ffill().fillna(1.0)
                    return s, f"sign:diff({c_lag}-{c_lead})"
                return pd.Series(1.0, index=df.index, dtype=float), "sign:default(+)"

            for lab, tokens in PHASES:
                P_ph, mapP = _series_for_phase(tokens, "act")
                S_ph, mapS = _series_for_phase(tokens, "aprt")
                if P_ph is None or S_ph is None:
                    continue
                S_abs = S_ph.abs()
                pf_ph = (P_ph.abs() / S_abs).replace([np.inf, -np.inf], np.nan)
                pf_ph = pf_ph.clip(lower=0.0, upper=1.0)
                if want_pf:
                    out[lab] = pf_ph
                else:
                    mag = np.sqrt(np.maximum((S_ph.astype(float) ** 2) - (P_ph.astype(float) ** 2), 0.0))
                    sgn, mapSign = _reactive_sign_for_phase(tokens)
                    q = pd.Series(mag, index=P_ph.index, dtype=float) * pd.to_numeric(sgn, errors="coerce").fillna(1.0)
                    out[lab] = q

            return out

        # W / V / A
        cand = []
        kind = None
        avg_tag = max_tag = min_tag = None
        cols_all = list(df.columns)

        if metric_u == "W":
            kind = "power"
            cand = [
                c for c in cols_all
                if (
                    ("power" in str(c).lower())
                    or ("apower" in str(c).lower())
                    or re.search(r"(^|_)w(_|$)", str(c).lower())
                    or ("watt" in str(c).lower())
                )
            ]
        elif metric_u == "V":
            kind = "voltage"
            avg_tag, max_tag, min_tag = "avg_voltage", "max_voltage", "min_voltage"
            cand = [
                c for c in cols_all
                if (
                    ("voltage" in str(c).lower())
                    or re.search(r"(^|_)v(_|$)", str(c).lower())
                    or ("volt" in str(c).lower())
                )
            ]
        else:  # A
            kind = "current"
            avg_tag, max_tag, min_tag = "avg_current", "max_current", "min_current"
            cand = [
                c for c in cols_all
                if (
                    ("current" in str(c).lower())
                    or re.search(r"(^|_)a(_|$)", str(c).lower())
                    or ("amp" in str(c).lower())
                )
            ]

        if not cand:
            return out

        phase_re_p = re.compile(r"(^|_)(l1|l2|l3|phase1|phase2|phase3|phase_a|phase_b|phase_c|a|b|c)(_|$)")

        def _phase_label(col: str):
            cl = str(col).lower()
            for token, lab in (
                ("phase_a", "L1"), ("phase_b", "L2"), ("phase_c", "L3"),
                ("phase1", "L1"), ("phase2", "L2"), ("phase3", "L3"),
                ("l1", "L1"), ("l2", "L2"), ("l3", "L3"),
                ("a", "L1"), ("b", "L2"), ("c", "L3"),
            ):
                if re.search(rf"(^|_)({token})(_|$)", cl):
                    return lab
            return None

        groups: Dict[str, list] = {"L1": [], "L2": [], "L3": []}
        for c in cand:
            cl = str(c).lower()
            if not phase_re_p.search(cl):
                continue
            lab = _phase_label(cl)
            if lab in groups:
                groups[lab].append(c)

        def _num_ph(col):
            return pd.to_numeric(df.get(col), errors="coerce")

        def _is_avg(cl: str) -> bool:
            if kind == "power":
                return ("avg" in cl) and ("power" in cl or "act_power" in cl or "active_power" in cl or "apower" in cl or bool(re.search(r"(^|_)w(_|$)", cl)))
            return avg_tag in cl if avg_tag else False

        def _is_max(cl: str) -> bool:
            if kind == "power":
                return ("max" in cl) and ("power" in cl)
            return max_tag in cl if max_tag else False

        def _is_min(cl: str) -> bool:
            if kind == "power":
                return ("min" in cl) and ("power" in cl)
            return min_tag in cl if min_tag else False

        for lab, cols_g in groups.items():
            if not cols_g:
                continue

            if kind == "power":
                try:
                    cols_act = [
                        c for c in cols_g
                        if (
                            ("act_power" in str(c).lower())
                            or ("active_power" in str(c).lower())
                            or (("apower" in str(c).lower()) and ("aprt" not in str(c).lower()))
                        )
                        and ("aprt" not in str(c).lower())
                        and ("apparent" not in str(c).lower())
                    ]
                    cols_non_apparent = [c for c in cols_g if ("aprt" not in str(c).lower()) and ("apparent" not in str(c).lower())]
                    if cols_act:
                        cols_g = cols_act
                    elif cols_non_apparent:
                        cols_g = cols_non_apparent
                except Exception:
                    pass

            chosen = None
            for c in cols_g:
                if _is_avg(str(c).lower()):
                    chosen = c
                    break
            if chosen is not None:
                out[lab] = _num_ph(chosen)
                continue

            plain = []
            for c in cols_g:
                cl = str(c).lower()
                if _is_avg(cl) or _is_max(cl) or _is_min(cl):
                    continue
                plain.append(c)
            if plain:
                out[lab] = _num_ph(plain[0])
                continue

            cmax = None
            cmin = None
            for c in cols_g:
                cl = str(c).lower()
                if _is_max(cl) and cmax is None:
                    cmax = c
                elif _is_min(cl) and cmin is None:
                    cmin = c
            if cmax is not None and cmin is not None:
                out[lab] = (_num_ph(cmax) + _num_ph(cmin)) / 2.0
            elif cmax is not None:
                out[lab] = _num_ph(cmax)
            elif cmin is not None:
                out[lab] = _num_ph(cmin)

        # Ensure per-phase series are time-indexed
        try:
            if "timestamp" in df.columns:
                ts_idx = pd.to_datetime(df["timestamp"], errors="coerce")
            elif "ts" in df.columns:
                ts_idx = pd.to_datetime(df["ts"], errors="coerce")
            else:
                ts_idx = None
            if ts_idx is not None:
                ts_idx = pd.DatetimeIndex(ts_idx)
                msk = ~pd.isna(ts_idx)
                for kk in list(out.keys()):
                    s = out.get(kk)
                    if s is None:
                        continue
                    try:
                        s2 = pd.Series(pd.to_numeric(s, errors="coerce").to_numpy(), index=ts_idx)
                        s2 = s2[msk]
                        s2 = s2.dropna().sort_index()
                        if s2.index.has_duplicates:
                            s2 = s2.groupby(level=0).mean()
                        out[kk] = s2
                    except Exception:
                        pass
        except Exception:
            pass

        # Add neutral conductor current for "A" metric
        if kind == "current":
            if "L1" in out and "L2" in out and "L3" in out:
                try:
                    ia = pd.to_numeric(out["L1"], errors="coerce").fillna(0.0)
                    ib = pd.to_numeric(out["L2"], errors="coerce").fillna(0.0)
                    ic = pd.to_numeric(out["L3"], errors="coerce").fillna(0.0)
                    n_calc = np.sqrt(np.maximum(ia**2 + ib**2 + ic**2 - ia*ib - ia*ic - ib*ic, 0.0))
                    out["N"] = n_calc
                except Exception:
                    pass

        result = {k: out[k] for k in ("L1", "L2", "L3") if k in out}
        if "N" in out:
            result["N"] = out["N"]
        return result

    # ==================================================================
    # MAIN DISPATCH
    # ==================================================================

    def _configured_co2_g(self) -> float:
        """The CO₂ intensity set under Settings → Prices (g/kWh).

        The one fallback for every place that has no live grid mix (no
        ENTSO-E/Electricity Maps data and no forecast yet): the CO₂ tab, its
        device cards, the energy flow and the balance all use this value, so
        they never disagree and nothing reads "0 g/kWh" for "unknown".
        """
        try:
            v = float(getattr(getattr(self.cfg, "pricing", None), "co2_intensity_g_per_kwh", 380.0) or 0.0)
        except Exception:
            v = 0.0
        return v if v > 0 else 380.0

    def dispatch(
        self,
        action: str,
        params: Dict[str, Any],
        progress: Optional[Callable[[str, int, int, str], None]] = None,
    ) -> Dict[str, Any]:
        """Handle a web action -- direct copy of _web_action_dispatch logic."""
        action = str(action or "").strip()
        params = params if isinstance(params, dict) else {}
        # Export root: ui.export_directory (absolute path) overrides the
        # legacy ``out_dir/exports`` default if set. Falls back silently if
        # the configured path can't be created (no surprise crashes on a
        # disconnected NAS mount — exports land in the default dir instead).
        configured = str(getattr(self.cfg.ui, "export_directory", "") or "").strip()
        if configured:
            try:
                _candidate = Path(configured).expanduser().resolve()
                _candidate.mkdir(parents=True, exist_ok=True)
                out_root = _candidate
            except Exception:
                out_root = (self.out_dir / "exports").resolve()
                out_root.mkdir(parents=True, exist_ok=True)
        else:
            out_root = (self.out_dir / "exports").resolve()
            out_root.mkdir(parents=True, exist_ok=True)

        def _pdate(x: Any) -> Optional[pd.Timestamp]:
            try:
                return _parse_date_flexible(str(x or "").strip())
            except Exception:
                return None

        # --- Plotly plots data (JSON) ---
        if action == "plots_data":
            return self._web_plots_data(params)

        # --- Live Freeze ---
        if action in {"get_freeze", "set_freeze", "toggle_freeze"}:
            cur = bool(self._live_frozen_state)
            if action == "get_freeze":
                return {"ok": True, "freeze": cur}

            if action == "set_freeze":
                if "freeze" in params:
                    desired = bool(params.get("freeze"))
                elif "on" in params:
                    desired = bool(params.get("on"))
                else:
                    return {"ok": False, "error": "missing freeze"}
                self._live_frozen_state = desired
                return {"ok": True, "freeze": bool(desired)}

            # toggle
            desired = (not cur)
            self._live_frozen_state = desired
            return {"ok": True, "freeze": bool(desired)}

        # --- Switch control (Gen2/Plus/Pro) ---
        if action in {"get_switch", "set_switch", "toggle_switch"}:
            device_key = str(params.get("device_key") or "").strip()
            dev = next((d for d in self.cfg.devices if d.key == device_key), None)
            if dev is None:
                return {"ok": False, "error": "unknown device"}
            if str(getattr(dev, "kind", "")) != "switch":
                return {"ok": False, "error": "not a switch"}

            http = ShellyHttp(
                HttpConfig(
                    timeout_seconds=float(self.cfg.download.timeout_seconds),
                    retries=int(self.cfg.download.retries),
                    backoff_base_seconds=float(self.cfg.download.backoff_base_seconds),
                )
            )
            _pw = getattr(dev, "password", "") or ""
            if _pw:
                http.set_credentials(dev.host, getattr(dev, "username", "admin") or "admin", _pw)

            try:
                st = get_switch_status(http, dev.host, int(dev.em_id))
                cur_on = _extract_switch_on(st)
                if cur_on is not True:
                    try:
                        full = get_shelly_status(http, dev.host)
                        any_on = _extract_switch_on(full)
                        if any_on is True:
                            cur_on = True
                    except Exception:
                        pass
            except Exception as e:
                return {"ok": False, "error": str(e)}
            if action == "get_switch":
                return {"ok": True, "on": bool(cur_on)}

            target_on: Optional[bool] = None
            if action == "set_switch":
                if "on" not in params:
                    return {"ok": False, "error": "missing on"}
                target_on = bool(params.get("on"))
            else:
                target_on = (not bool(cur_on))

            try:
                set_switch_state(http, dev.host, int(dev.em_id), bool(target_on))
                st2 = get_switch_status(http, dev.host, int(dev.em_id))
                on2 = _extract_switch_on(st2)
                return {"ok": True, "on": bool(on2)}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Light / Dimmer control ---
        if action in {"get_light", "set_light"}:
            device_key = str(params.get("device_key") or "").strip()
            dev = next((d for d in self.cfg.devices if d.key == device_key), None)
            if dev is None:
                return {"ok": False, "error": "unknown device"}

            http = ShellyHttp(
                HttpConfig(
                    timeout_seconds=float(self.cfg.download.timeout_seconds),
                    retries=int(self.cfg.download.retries),
                    backoff_base_seconds=float(self.cfg.download.backoff_base_seconds),
                )
            )
            _pw = getattr(dev, "password", "") or ""
            if _pw:
                http.set_credentials(dev.host, getattr(dev, "username", "admin") or "admin", _pw)

            lid = int(params.get("light_id", dev.em_id) or 0)
            if action == "get_light":
                try:
                    st = get_light_status(http, dev.host, lid)
                    return {"ok": True, "status": st}
                except Exception as e:
                    return {"ok": False, "error": str(e)}

            # set_light
            kwargs: dict = {}
            if "on" in params:
                kwargs["on"] = bool(params["on"])
            if "brightness" in params:
                kwargs["brightness"] = int(params["brightness"])
            if "rgb" in params:
                rgb = params["rgb"]
                if isinstance(rgb, (list, tuple)) and len(rgb) >= 3:
                    kwargs["rgb"] = (int(rgb[0]), int(rgb[1]), int(rgb[2]))
            if "white" in params:
                kwargs["white"] = int(params["white"])
            if "temp" in params:
                kwargs["temp"] = int(params["temp"])
            try:
                set_light_state(http, dev.host, lid, **kwargs)
                st = get_light_status(http, dev.host, lid)
                return {"ok": True, "status": st}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Cover / Roller shutter control ---
        if action in {"get_cover", "cover_open", "cover_close", "cover_stop", "cover_position"}:
            device_key = str(params.get("device_key") or "").strip()
            dev = next((d for d in self.cfg.devices if d.key == device_key), None)
            if dev is None:
                return {"ok": False, "error": "unknown device"}

            http = ShellyHttp(
                HttpConfig(
                    timeout_seconds=float(self.cfg.download.timeout_seconds),
                    retries=int(self.cfg.download.retries),
                    backoff_base_seconds=float(self.cfg.download.backoff_base_seconds),
                )
            )
            _pw = getattr(dev, "password", "") or ""
            if _pw:
                http.set_credentials(dev.host, getattr(dev, "username", "admin") or "admin", _pw)

            cid = int(params.get("cover_id", dev.em_id) or 0)
            try:
                if action == "get_cover":
                    st = get_cover_status(http, dev.host, cid)
                    return {"ok": True, "status": st}
                if action == "cover_open":
                    cover_open(http, dev.host, cid)
                elif action == "cover_close":
                    cover_close(http, dev.host, cid)
                elif action == "cover_stop":
                    cover_stop(http, dev.host, cid)
                elif action == "cover_position":
                    pos = int(params.get("position", 50))
                    cover_go_to_position(http, dev.host, cid, pos)
                st = get_cover_status(http, dev.host, cid)
                return {"ok": True, "status": st}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "sync":
            mode = str(params.get("mode") or "incremental")
            start_date = str(params.get("start_date") or "").strip()
            now = int(time.time())
            range_override: Optional[Tuple[int, int]] = None
            label = mode
            if mode == "custom":
                if not start_date:
                    raise ValueError("custom requires start_date (TT.MM.JJJJ)")
                dt = datetime.strptime(start_date, "%d.%m.%Y").replace(tzinfo=ZoneInfo("Europe/Berlin"))
                a = int(dt.timestamp())
                b = now
                if b <= a:
                    b = a + 1
                range_override = (a, b)
                label = f"ab {start_date}"
            elif mode == "day":
                range_override = (max(0, now - 86400), now)
            elif mode == "week":
                range_override = (max(0, now - 7 * 86400), now)
            elif mode == "month":
                range_override = (max(0, now - 30 * 86400), now)
            else:
                range_override = None

            results = sync_all(
                self.cfg,
                self.storage,
                range_override=range_override,
                fallback_last_days=7,
                progress=progress,
            )
            summary = []
            for r in results:
                ok_chunks = sum(1 for c in r.chunks if c.ok)
                err = next((c for c in r.chunks if not c.ok), None)
                summary.append(
                    {
                        "device": r.device_name,
                        "range": [int(r.requested_range[0]), int(r.requested_range[1])],
                        "ok_chunks": int(ok_chunks),
                        "total_chunks": int(len(r.chunks)),
                        "error": err.error if err else None,
                        "updated_last_end_ts": r.updated_last_end_ts,
                    }
                )
            return {"ok": True, "mode": mode, "label": label, "results": summary}

        if action == "plots":
            mode = str(params.get("mode") or "days")
            start = _pdate(params.get("start"))
            end = _pdate(params.get("end"))
            if start is not None and end is not None and end < start:
                start, end = end, start
            from matplotlib.figure import Figure

            def _series(df_s: pd.DataFrame, m: str) -> Tuple[List[str], List[float]]:
                if df_s is None or df_s.empty:
                    return [], []
                if m == "all":
                    total = float(pd.to_numeric(df_s["energy_kwh"], errors="coerce").fillna(0.0).sum())
                    return ["Total"], [total]
                if m == "days":
                    s = daily_kwh(df_s)
                    return [pd.Timestamp(x).strftime("%Y-%m-%d") for x in s.index], [float(v) for v in s.values]
                if m == "weeks":
                    s = weekly_kwh(df_s)
                    return [str(x) for x in s.index], [float(v) for v in s.values]
                if m == "months":
                    s = monthly_kwh(df_s)
                    return [str(x) for x in s.index], [float(v) for v in s.values]
                return [], []

            def _apply_xticks(ax, labels_t: List[str]) -> None:
                if not labels_t:
                    return
                n = len(labels_t)
                max_labels = 40
                if n <= max_labels:
                    ax.set_xticks(range(n))
                    ax.set_xticklabels(labels_t, rotation=45, ha="right")
                    return
                step = int(math.ceil(n / max_labels))
                ticks = list(range(0, n, step))
                ax.set_xticks(ticks)
                ax.set_xticklabels([labels_t[i] for i in ticks], rotation=45, ha="right")

            ts_str = time.strftime("%Y%m%d_%H%M%S")
            web_dir = out_root / "web"
            web_dir.mkdir(parents=True, exist_ok=True)
            files: List[Dict[str, str]] = []

            devs2 = list(self.cfg.devices)
            total = max(1, len(devs2))
            for idx, d in enumerate(devs2, start=1):
                if progress:
                    try:
                        progress(d.key, idx-1, total, f"Plot {mode} \u2026")
                    except Exception:
                        pass
                cd = load_device(self.storage, d)
                df_use = filter_by_time(cd.df, start=start, end=end)
                labels_p, values = _series(df_use, mode)
                fig = Figure(figsize=(11, 3.6), dpi=170)
                ax = fig.add_subplot(111)
                ax.set_ylabel("kWh")
                bars = ax.bar(range(len(values)), values)
                _apply_xticks(ax, labels_p)
                ax.grid(True, axis="y", alpha=0.3)
                for b in bars:
                    try:
                        h = float(b.get_height())
                    except Exception:
                        continue
                    ax.annotate(
                        f"{h:.2f}",
                        xy=(b.get_x() + b.get_width() / 2, h),
                        xytext=(0, 3),
                        textcoords="offset points",
                        ha="center",
                        va="bottom",
                        fontsize=8,
                        rotation=90,
                    )
                rng = ""
                if start is not None or end is not None:
                    a_s = start.date().isoformat() if start is not None else "\u2026"
                    b_s = end.date().isoformat() if end is not None else "\u2026"
                    rng = f" | {a_s}\u2013{b_s}"
                fig.suptitle(f"{d.name} \u2013 {mode}{rng}", fontsize=12)
                fig.tight_layout()
                safe = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in d.name).strip("_")
                out_p = web_dir / f"plot_{safe or d.key}_{mode}_{ts_str}.png"
                export_figure_png(fig, out_p, dpi=180)
                files.append({"name": out_p.name, "url": f"/files/web/{out_p.name}"})
                if progress:
                    try:
                        progress(d.key, idx, total, "OK")
                    except Exception:
                        pass

            return {"ok": True, "files": files}

        if action == "export_summary":
            start = _pdate(params.get("start"))
            end = _pdate(params.get("end"))
            if start is not None and end is not None and end < start:
                start, end = end, start

            _tz_s = ZoneInfo("Europe/Berlin")

            if start is not None:
                start_d = pd.Timestamp(start).date()
            else:
                start_d = date.today().replace(day=1)
            if end is not None:
                end_d = pd.Timestamp(end).date()
            else:
                end_d = date.today()
            end_excl = end_d + timedelta(days=1)
            span_days = (end_excl - start_d).days

            is_monthly = span_days > 2
            report_type = "monthly" if is_monthly else "daily"

            prev_span = timedelta(days=span_days)
            prev_start_d = start_d - prev_span
            prev_end_d = start_d

            start_dt = datetime.combine(start_d, datetime.min.time(), tzinfo=_tz_s)
            end_dt = datetime.combine(end_excl, datetime.min.time(), tzinfo=_tz_s)
            prev_start_dt = datetime.combine(prev_start_d, datetime.min.time(), tzinfo=_tz_s)
            prev_end_dt = datetime.combine(prev_end_d, datetime.min.time(), tzinfo=_tz_s)

            # Skip _build_email_report_data (tkinter-dependent); use fallback path
            report_data = None

            ts_str = time.strftime("%Y%m%d_%H%M%S")
            out_f = out_root / "web" / f"summary_{ts_str}.pdf"

            if report_data is not None:
                from shelly_analyzer.services.export import export_pdf_email_daily, export_pdf_email_monthly
                if is_monthly:
                    export_pdf_email_monthly(report_data, out_f, lang=self.lang)
                else:
                    export_pdf_email_daily(report_data, out_f, lang=self.lang)
            else:
                unit_gross = float(self.cfg.pricing.unit_price_gross())
                totals: List[ReportTotals] = []
                for d in self.cfg.devices:
                    cd = load_device(self.storage, d)
                    df_s = filter_by_time(cd.df, start=pd.Timestamp(start_d), end=pd.Timestamp(end_excl))
                    kwh, avgp, maxp = summarize(df_s)
                    totals.append(ReportTotals(name=d.name, kwh_total=kwh, cost_eur=kwh * unit_gross, avg_power_w=avgp, max_power_w=maxp))
                export_pdf_summary(
                    title=self.t("pdf.summary.title"),
                    period_label=f"{start_d} \u2013 {end_d}",
                    totals=totals,
                    out_path=out_f,
                    lang=self.lang,
                )
            return {"ok": True, "files": [{"name": out_f.name, "url": f"/files/web/{out_f.name}"}]}

        if action == "export_invoices":
            start = _pdate(params.get("start"))
            end = _pdate(params.get("end"))
            period = str(params.get("period") or "custom")
            anchor = _pdate(params.get("anchor"))
            if period != "custom":
                if anchor is None and start is not None:
                    anchor = start
                if anchor is None:
                    anchor = pd.Timestamp(date.today())
                start, end = _period_bounds(anchor, period)

            inv_dir = out_root / "web" / "invoices"
            inv_dir.mkdir(parents=True, exist_ok=True)
            unit_net = float(self.cfg.pricing.unit_price_net())
            issue = date.today()
            due = issue + timedelta(days=int(self.cfg.billing.payment_terms_days))
            ts_str = time.strftime("%Y%m%d")
            files: List[Dict[str, str]] = []

            # Base-fee split: pre-compute the per-device kWh map once for the
            # whole batch so a single by_kwh invoice run sees the same totals
            # across all generated invoices (otherwise each PDF's "fairness"
            # would depend on the order they're processed in).
            split_mode = (getattr(self.cfg.pricing.base_fee_split, "mode", "off") or "off").lower()
            period_kwh_by_device: Dict[str, float] = {}
            if split_mode == "by_kwh":
                s_ts = int(pd.Timestamp(start).timestamp()) if start is not None else None
                e_ts = int(pd.Timestamp(end).timestamp()) if end is not None else None
                for _d in self.cfg.devices:
                    # A switch/plug weighs nothing in the split: it hangs behind
                    # a meter, and its own history (since 17.9) must not shift
                    # the other devices' share of the base fee.
                    if str(getattr(_d, "kind", "em")) == "switch":
                        period_kwh_by_device[_d.key] = 0.0
                        continue
                    try:
                        df_h = self.storage.db.query_hourly(_d.key, start_ts=s_ts, end_ts=e_ts)
                        if df_h is not None and not df_h.empty and "kwh" in df_h.columns:
                            period_kwh_by_device[_d.key] = float(df_h["kwh"].sum())
                        else:
                            period_kwh_by_device[_d.key] = 0.0
                    except Exception:
                        period_kwh_by_device[_d.key] = 0.0

            for d in self.cfg.devices:
                cd = load_device(self.storage, d)
                df_inv = filter_by_time(cd.df, start=start, end=end)
                kwh, _avgp, _maxp = summarize(df_inv)
                if start is None and end is None:
                    period_label = self.t("period.all")
                    suffix = "all"
                else:
                    _ell = "\u2026"
                    _start_lbl = format_date_local(self.lang, start) if start is not None else _ell
                    _end_lbl = format_date_local(self.lang, end) if end is not None else _ell
                    period_label = f"{_start_lbl} {self.t('common.to')} {_end_lbl}"
                    if period == "day" and start is not None:
                        suffix = start.strftime("%Y%m%d")
                    elif period == "week" and start is not None:
                        iso = start.isocalendar()
                        suffix = f"W{iso.week:02d}{iso.year}"
                    elif period == "month" and start is not None:
                        suffix = start.strftime("%Y%m")
                    elif period == "year" and start is not None:
                        suffix = start.strftime("%Y")
                    else:
                        suffix = f"{(start.date().isoformat() if start is not None else 'x')}-{(end.date().isoformat() if end is not None else 'y')}"

                invoice_no = f"{self.cfg.billing.invoice_prefix}-{ts_str}-{d.key}-{period}-{suffix}"
                safe = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in d.name).strip("_")
                out_inv = inv_dir / f"invoice_{invoice_no}_{safe or d.key}.pdf"
                line = InvoiceLine(
                    description=self.t("pdf.invoice.line_energy", device=d.name, period=period_label),
                    quantity=float(kwh),
                    unit="kWh",
                    unit_price_net=unit_net,
                )
                lines = [line]
                try:
                    base_year = float(getattr(self.cfg.pricing, 'base_fee_eur_per_year', 0.0))
                except Exception:
                    base_year = 0.0
                if base_year > 0:
                    if start is None and end is None:
                        if not df_inv.empty:
                            s_eff = pd.Timestamp(df_inv['timestamp'].min()).normalize()
                            e_eff = pd.Timestamp(df_inv['timestamp'].max()).normalize()
                        else:
                            s_eff = pd.Timestamp(date.today()).normalize()
                            e_eff = s_eff
                    else:
                        _have_ts = (df_inv is not None and not df_inv.empty
                                    and 'timestamp' in df_inv.columns)
                        _fb = pd.Timestamp(end if end is not None else (start if start is not None else date.today())).normalize()

                        def _edge(agg):
                            if _have_ts:
                                try:
                                    _v = pd.Timestamp(agg(df_inv['timestamp']))
                                    if pd.notna(_v):
                                        return _v.normalize()
                                except Exception:
                                    pass
                            return _fb
                        s_eff = pd.Timestamp(start).normalize() if start is not None else _edge(lambda s: s.min())
                        e_eff = pd.Timestamp(end).normalize() if end is not None else _edge(lambda s: s.max())
                    days = int((e_eff.date() - s_eff.date()).days) + 1
                    days = max(1, days)
                    base_day_net_full = float(self.cfg.pricing.base_fee_day_net())
                    # Apply the configured per-device share (1.0 in "off" mode →
                    # legacy behaviour, full base fee on each invoice).
                    share = float(self.cfg.pricing.base_fee_share_for_device(
                        d.key,
                        period_kwh_by_device if split_mode == "by_kwh" else None,
                    ))
                    base_day_net = base_day_net_full * share
                    if base_day_net > 0:
                        lines.append(InvoiceLine(description=self.t("pdf.invoice.line_base_fee", days=days), quantity=float(days), unit=self.t("unit.days"), unit_price_net=base_day_net))
                export_pdf_invoice(
                    out_path=out_inv,
                    invoice_no=invoice_no,
                    issue_date=issue,
                    due_date=due,
                    issuer={
                        "name": self.cfg.billing.issuer.name,
                        "address_lines": self.cfg.billing.issuer.address_lines,
                        "vat_id": self.cfg.billing.issuer.vat_id,
                        "email": self.cfg.billing.issuer.email,
                        "phone": self.cfg.billing.issuer.phone,
                        "iban": self.cfg.billing.issuer.iban,
                        "bic": self.cfg.billing.issuer.bic,
                    },
                    customer=self._resolve_customer(d.key),
                    lines=lines,
                    vat_rate_percent=float(self.cfg.pricing.vat_rate_percent),
                    vat_enabled=bool(self.cfg.pricing.vat_enabled),
                    lang=self.lang,
                    logo_path=getattr(self.cfg.billing, "invoice_logo_path", ""),
                )
                files.append({"name": out_inv.name, "url": f"/files/web/invoices/{out_inv.name}"})

            return {"ok": True, "files": files}

        if action == "export_excel":
            start = _pdate(params.get("start"))
            end = _pdate(params.get("end"))
            if start is not None and end is not None and end < start:
                start, end = end, start

            ts_str = time.strftime("%Y%m%d_%H%M%S")
            web_dir = out_root / "web"
            web_dir.mkdir(parents=True, exist_ok=True)
            sheets: Dict[str, Any] = {}
            for d in self.cfg.devices:
                cd = load_device(self.storage, d)
                df_ex = filter_by_time(cd.df, start=start, end=end)
                if not df_ex.empty:
                    sheets[d.name[:31]] = df_ex
            out_xl = web_dir / f"export_{ts_str}.xlsx"
            export_to_excel(sheets, out_xl)
            return {"ok": True, "files": [{"name": out_xl.name, "url": f"/files/web/{out_xl.name}"}]}

        # --- Widget data (compact JSON for iOS Scriptable) ---
        if action == "widget":
            try:
                _tz = ZoneInfo("Europe/Berlin")
                _now = datetime.now(_tz)
                _today_start = _now.replace(hour=0, minute=0, second=0, microsecond=0)
                _month_start = _today_start.replace(day=1)

                _profile_id = str(params.get("profile", "") or "").strip()
                _profile = None
                if _profile_id:
                    for wp in (getattr(self.cfg.ui, "widget_profiles", []) or []):
                        if wp.profile_id == _profile_id:
                            _profile = wp
                            break

                try:
                    _unit = float(self.cfg.pricing.effective_pricing_for_date(date.today()).unit_price_gross())
                except Exception:
                    _unit = float(getattr(getattr(self.cfg, "pricing", None), "electricity_price_eur_per_kwh", 0.30) or 0.30)
                _fixed_ct = round(_unit * 100, 2)

                _all_devs = [d for d in (self.cfg.devices or [])
                             if str(getattr(d, "kind", "em")) != "switch"]
                _widget_keys = str(getattr(_profile, "devices", "") or getattr(self.cfg.ui, "widget_devices", "") or "").strip()
                if _widget_keys:
                    _allowed = {k.strip() for k in _widget_keys.split(",") if k.strip()}
                    _three_phase = [d for d in _all_devs if d.key in _allowed]
                else:
                    _three_phase = _all_devs
                _today_kwh = 0.0
                _month_kwh = 0.0
                _per_device = []
                for d in _three_phase:
                    try:
                        cd = self.computed.get(d.key)
                        if cd is None:
                            continue
                        df_w = cd.df.copy()
                        if "timestamp" not in df_w.columns:
                            continue
                        df_w["timestamp"] = pd.to_datetime(df_w["timestamp"], errors="coerce")
                        df_w = df_w.dropna(subset=["timestamp"])
                        try:
                            if df_w["timestamp"].dt.tz is None:
                                df_w["timestamp"] = df_w["timestamp"].dt.tz_localize("UTC")
                            df_w["timestamp"] = df_w["timestamp"].dt.tz_convert(_tz)
                        except Exception:
                            pass
                        _e = pd.to_numeric(df_w["energy_kwh"], errors="coerce").fillna(0.0)
                        m_today = (df_w["timestamp"] >= _today_start) & (df_w["timestamp"] < _now)
                        _d_today = float(_e.loc[m_today].sum())
                        _today_kwh += _d_today
                        m_month = (df_w["timestamp"] >= _month_start) & (df_w["timestamp"] < _now)
                        _d_month = float(_e.loc[m_month].sum())
                        _month_kwh += _d_month
                        _d_power = 0.0
                        try:
                            if "total_power" in df_w.columns:
                                _lp = df_w["total_power"].dropna()
                                if not _lp.empty:
                                    _d_power = float(_lp.iloc[-1])
                        except Exception:
                            pass
                        _per_device.append({
                            "key": d.key, "name": d.name,
                            "power_w": round(_d_power, 0),
                            "today_kwh": round(_d_today, 3),
                            "today_eur": round(_d_today * _unit, 2),
                            "month_kwh": round(_d_month, 3),
                            "month_eur": round(_d_month * _unit, 2),
                        })
                    except Exception:
                        pass

                _today_kwh = round(_today_kwh, 3)
                _month_kwh = round(_month_kwh, 3)
                _today_eur = round(_today_kwh * _unit, 2)
                _month_eur = round(_month_kwh * _unit, 2)

                _dim = calendar.monthrange(_now.year, _now.month)[1]
                _elapsed = month_days_with_data(_now, _month_start, _oldest_ts_safe(self.storage))
                _proj_kwh = round(_month_kwh / _elapsed * _dim, 1)
                _proj_eur = round(_proj_kwh * _unit, 2)

                _widget_dev_keys = {d.key for d in _three_phase}
                _power_w = 0.0
                try:
                    snap = self.live_store.snapshot()
                    for _dk, _pts in snap.items():
                        if _dk in _widget_dev_keys and isinstance(_pts, list) and _pts:
                            _power_w += float(_pts[-1].get("power_total_w", 0) or 0)
                except Exception:
                    pass
                if _power_w == 0:
                    try:
                        for d in _three_phase:
                            cd = self.computed.get(d.key)
                            if cd and hasattr(cd, "df") and "total_power" in cd.df.columns:
                                _last_p = cd.df["total_power"].dropna()
                                if not _last_p.empty:
                                    _power_w += float(_last_p.iloc[-1])
                    except Exception:
                        pass

                _spot_cfg = getattr(self.cfg, "spot_price", None)
                _spot_enabled = getattr(_spot_cfg, "enabled", False) if _spot_cfg else False
                _current_spot_ct = None
                _spot_today_eur = None
                _spot_chart_mini = []
                if _spot_enabled:
                    try:
                        _sp_zone = getattr(_spot_cfg, "bidding_zone", "DE-LU") or "DE-LU"
                        _sp_markup = float(_spot_cfg.total_markup_ct() if hasattr(_spot_cfg, "total_markup_ct") else 16.0)
                        _sp_vat = self.cfg.pricing.vat_rate() if getattr(_spot_cfg, "include_vat", True) else 0.0

                        _now_ts_w = int(time.time())
                        _df_cur = self.storage.db.query_spot_prices(_sp_zone, _now_ts_w - 10800, _now_ts_w + 3600)
                        if not _df_cur.empty:
                            _cur2 = _df_cur[_df_cur["slot_ts"] <= _now_ts_w]
                            _rowc = _cur2.iloc[-1] if not _cur2.empty else _df_cur.iloc[0]
                            _raw = float(_rowc["price_eur_mwh"]) / 10.0
                            _current_spot_ct = round((_raw + _sp_markup) * (1.0 + _sp_vat), 1)

                        _sp_mk_eur = _sp_markup / 100.0
                        try:
                            _sc, _, _ = self.storage.db.calc_spot_cost(
                                "", _sp_zone,
                                int(_today_start.timestamp()), int(_now.timestamp()),
                                _sp_mk_eur, _sp_vat,
                                resolution=str(getattr(self.cfg.spot_price, "price_resolution", "15min") or "15min"),
                                # a switch/plug hangs behind a meter (own history since 17.9)
                                exclude_keys=[d.key for d in (self.cfg.devices or [])
                                              if str(getattr(d, "kind", "em")) == "switch"],
                            )
                            if _sc > 0:
                                _spot_today_eur = round(_sc, 2)
                        except Exception:
                            pass

                        _chart_s = int((_now - timedelta(hours=12)).timestamp())
                        _chart_e = int((_now + timedelta(hours=12)).timestamp())
                        _df_sp = self.storage.db.query_spot_prices(_sp_zone, _chart_s, _chart_e)
                        if not _df_sp.empty:
                            _df_sp = _df_sp.sort_values("slot_ts")
                            for _, _r in _df_sp.iterrows():
                                _raw_ct = float(_r["price_eur_mwh"]) / 10.0
                                _total_ct = (_raw_ct + _sp_markup) * (1.0 + _sp_vat)
                                _spot_chart_mini.append([int(_r["slot_ts"]), round(_total_ct, 1)])
                    except Exception:
                        pass

                _co2_enabled = False
                _co2_current = None
                _co2_chart_mini = []
                _co2_green_thr = 150.0
                _co2_dirty_thr = 400.0
                try:
                    _co2_cfg_w = getattr(self.cfg, "co2", None)
                    if _co2_cfg_w and getattr(_co2_cfg_w, "enabled", False):
                        _co2_enabled = True
                        _co2_zone_w = str(getattr(_co2_cfg_w, "bidding_zone", "DE_LU") or "DE_LU")
                        _co2_green_thr = float(getattr(_co2_cfg_w, "green_threshold_g_per_kwh", 150.0))
                        _co2_dirty_thr = float(getattr(_co2_cfg_w, "dirty_threshold_g_per_kwh", 400.0))
                        _now_ts_co2 = int(time.time())
                        # Query last 24h of CO2 data (historical only – no forecasts)
                        _co2_chart_s = int((_now - timedelta(hours=24)).timestamp())
                        _co2_chart_e = _now_ts_co2 + 3600
                        _df_co2_ch = self.storage.db.query_co2_intensity(_co2_zone_w, _co2_chart_s, _co2_chart_e)
                        if _df_co2_ch is not None and not _df_co2_ch.empty:
                            _df_co2_ch = _df_co2_ch.sort_values("hour_ts")
                            for _, _r_co2 in _df_co2_ch.iterrows():
                                _co2_chart_mini.append([int(_r_co2["hour_ts"]), round(float(_r_co2["intensity_g_per_kwh"]), 0)])
                            # Current = most recent available value in last 24h (handles missed fetches)
                            _co2_current = _co2_chart_mini[-1][1]
                except Exception:
                    pass

                _show_power_chart = getattr(_profile, "show_power_chart", False) if _profile else False
                _show_daily_chart = getattr(_profile, "show_daily_chart", False) if _profile else False
                _show_hourly_chart = getattr(_profile, "show_hourly_chart", False) if _profile else False

                _power_chart_data = []
                _daily_chart_data = []
                _hourly_chart_data = []

                if _show_power_chart or _show_daily_chart or _show_hourly_chart:
                    try:
                        _h24_start = int((_now - timedelta(hours=24)).timestamp())
                        _h7d_start = int((_now - timedelta(days=7)).timestamp())
                        _now_ts_ch = int(_now.timestamp())

                        for d in _three_phase:
                            _df_h = self.storage.db.query_hourly(d.key, _h24_start, _now_ts_ch)
                            if _df_h.empty:
                                continue

                            if _show_power_chart:
                                for _, _rh in _df_h.iterrows():
                                    _power_chart_data.append([
                                        int(_rh["hour_ts"]),
                                        round(float(_rh.get("avg_power_w", 0)), 1),
                                        d.key,
                                    ])

                            if _show_hourly_chart:
                                _today_ts = int(_today_start.timestamp())
                                _df_ht = _df_h[_df_h["hour_ts"] >= _today_ts]
                                for _, _rh in _df_ht.iterrows():
                                    _hourly_chart_data.append([
                                        int(_rh["hour_ts"]),
                                        round(float(_rh.get("kwh", 0)), 3),
                                        d.key,
                                    ])

                        if _show_daily_chart:
                            for d in _three_phase:
                                _df_h7 = self.storage.db.query_hourly(d.key, _h7d_start, _now_ts_ch)
                                if _df_h7.empty:
                                    continue
                                _df_h7["day"] = pd.to_datetime(_df_h7["hour_ts"], unit="s").dt.date
                                _agg = _df_h7.groupby("day").agg(kwh=("kwh", "sum")).reset_index()
                                for _, _rd in _agg.iterrows():
                                    _daily_chart_data.append([
                                        str(_rd["day"]),
                                        round(float(_rd["kwh"]), 3),
                                        d.key,
                                    ])
                    except Exception:
                        pass

                _show = {
                    "power": getattr(_profile, "show_power", True) if _profile else True,
                    "today": getattr(_profile, "show_today", True) if _profile else True,
                    "month": getattr(_profile, "show_month", True) if _profile else True,
                    "forecast": getattr(_profile, "show_forecast", True) if _profile else True,
                    "spot_price": getattr(_profile, "show_spot_price", True) if _profile else True,
                    "spot_chart": getattr(_profile, "show_spot_chart", True) if _profile else True,
                    "co2": getattr(_profile, "show_co2", True) if _profile else True,
                    "co2_chart": getattr(_profile, "show_co2_chart", True) if _profile else True,
                    "devices": getattr(_profile, "show_devices", True) if _profile else True,
                    "power_chart": _show_power_chart,
                    "daily_chart": _show_daily_chart,
                    "hourly_chart": _show_hourly_chart,
                }
                _refresh = getattr(_profile, "refresh_minutes", 5) if _profile else 5

                _result = {
                    "ok": True,
                    "ts": int(_now.timestamp()),
                    "power_w": round(_power_w, 0),
                    "today_kwh": _today_kwh,
                    "today_eur": _today_eur,
                    "month_kwh": _month_kwh,
                    "month_eur": _month_eur,
                    "proj_kwh": _proj_kwh,
                    "proj_eur": _proj_eur,
                    "fixed_ct": _fixed_ct,
                    "spot_enabled": _spot_enabled,
                    "spot_ct": _current_spot_ct,
                    "spot_today_eur": _spot_today_eur,
                    "spot_chart": _spot_chart_mini,
                    "devices": _per_device,
                    "co2_enabled": _co2_enabled,
                    "co2_current": _co2_current,
                    "co2_chart": _co2_chart_mini,
                    "co2_green_thr": _co2_green_thr,
                    "co2_dirty_thr": _co2_dirty_thr,
                    "show": _show,
                    "refresh_minutes": _refresh,
                    "profile_id": _profile_id or "",
                }
                if _power_chart_data:
                    _result["power_chart"] = _power_chart_data
                if _daily_chart_data:
                    _result["daily_chart"] = _daily_chart_data
                if _hourly_chart_data:
                    _result["hourly_chart"] = _hourly_chart_data
                return _result
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Cost data for web dashboard ---
        if action == "costs":
            # Serve the memoised payload when it is still fresh: the Costs tab
            # re-fetches on every activation and auto-refreshes on a timer, and
            # this recompute is heavy (full hourly history × 4 ranges × devices
            # + solar/CO₂ blend + spot chart).  A short TTL keeps clicks instant
            # and stops the tab "reloading from scratch"; config edits bust the
            # cache in reload().
            _cache_now = time.time()
            with self._costs_resp_lock:
                _cached = self._costs_resp_cache
            if _cached and (_cache_now - _cached[0]) < self._costs_resp_ttl:
                return _cached[1]
            try:
                _tz = ZoneInfo("Europe/Berlin")
                _now = datetime.now(_tz)
                _today_start = _now.replace(hour=0, minute=0, second=0, microsecond=0)
                _week_start = _today_start - timedelta(days=_now.weekday())
                _month_start = _today_start.replace(day=1)
                _oldest_ts = _oldest_ts_safe(self.storage)
                _year_start = _today_start.replace(month=1, day=1)
                _last_month_start = (_month_start - timedelta(days=1)).replace(day=1)

                try:
                    _unit = float(self.cfg.pricing.effective_pricing_for_date(date.today()).unit_price_gross())
                except Exception:
                    _unit = float(getattr(getattr(self.cfg, "pricing", None), "electricity_price_eur_per_kwh", 0.30) or 0.30)
                _co2_g = float(getattr(getattr(self.cfg, "pricing", None), "co2_intensity_g_per_kwh", 380.0) or 0.0)

                _co2_cfg = getattr(self.cfg, "co2", None)
                _co2_zone = getattr(_co2_cfg, "bidding_zone", "DE_LU") or "DE_LU"
                _use_entsoe = False
                try:
                    if _co2_cfg and getattr(_co2_cfg, "enabled", False) and hasattr(self.storage, "db"):
                        _use_entsoe = True
                except Exception:
                    pass

                # ── Per-device CO₂ on the one-bus supply chain ─────────────────
                #    Every consumer kWh is charged the mix of its hour (grid /
                #    direct PV / battery), owner and tenant alike — the same
                #    physics as the CO₂ tab, so the device rows add up to it.
                #    A supply meter (the grid meter) is charged its import at the
                #    grid mix. One chain over the widest range, built lazily.
                from ..services.energy_balance import (  # noqa: E402
                    build_supply_chain as _bsc_co2, device_role as _drole_co2,
                    _series_map as _smap_co2)
                _co2_chain_state: dict = {"chain": None}
                from ..services.energy_balance import _tenant_key_map as _tkm_co2  # noqa: E402
                _co2_tenant_set = set(_tkm_co2(self.cfg)[0])

                def _co2_chain():
                    if _co2_chain_state["chain"] is None:
                        s_ts = int(_year_start.timestamp())
                        e_ts = int(_now.timestamp()) + 3600
                        imap: dict = {}
                        if _use_entsoe:
                            try:
                                df_ci = self.storage.db.query_co2_intensity(_co2_zone, s_ts, e_ts)
                                if df_ci is not None and not df_ci.empty:
                                    for _h, _v in zip(df_ci["hour_ts"],
                                                      pd.to_numeric(df_ci["intensity_g_per_kwh"], errors="coerce")):
                                        if _v == _v and _v > 0:
                                            imap[int(_h)] = float(_v)
                            except Exception:
                                pass
                        _co2_chain_state["chain"] = _bsc_co2(
                            self.storage.db, self.cfg, s_ts, e_ts, imap,
                            _co2_g if _co2_g > 0 else 380.0)
                    return _co2_chain_state["chain"]

                def _calc_co2(dev_key: str, rng_s, rng_e, kwh_fb: float,
                              is_tenant: bool = False) -> float:
                    try:
                        s_ts = int(rng_s.timestamp())
                        e_ts = int(rng_e.timestamp())
                        ch = _co2_chain()
                        hk = _smap_co2(self.storage.db, dev_key, s_ts, e_ts + 3600)
                        if hk:
                            _role_c = _drole_co2(self.cfg, dev_key)
                            if _role_c in ("grid", "pv", "battery"):
                                # Supply meter: its import is grid energy, full stop.
                                return sum(max(0.0, k) * ch.grid_intensity(h) for h, k in hk.items()) / 1000.0
                            return ch.device_grams(hk, _role_c)["g"] / 1000.0
                    except Exception:
                        logger.debug("costs co2 chain failed for %s", dev_key, exc_info=True)
                    if _co2_g > 0:
                        return max(0.0, kwh_fb) * _co2_g / 1000.0
                    return 0.0

                _ranges = {
                    "today": (_today_start, _now),
                    "week": (_week_start, _now),
                    "month": (_month_start, _now),
                    "year": (_year_start, _now),
                    "last_month": (_last_month_start, _month_start),
                }

                _pricing = self.cfg.pricing
                _has_schedule = bool(getattr(_pricing, "tariff_schedule", None))

                def _calc_cost_with_schedule(df_slice, rng_start, rng_end):
                    """Calculate cost using per-day effective pricing from tariff schedule.

                    ``df_slice`` carries tz-naive UTC timestamps; localize to Europe/Berlin
                    so day buckets line up with the user's calendar before grouping.
                    """
                    if df_slice.empty or "energy_kwh" not in df_slice.columns:
                        return 0.0
                    if not _has_schedule:
                        return float(pd.to_numeric(df_slice["energy_kwh"], errors="coerce").fillna(0).sum()) * _unit
                    # Group by local date and apply effective price per day
                    try:
                        _local_ts = (
                            pd.to_datetime(df_slice["timestamp"], errors="coerce")
                            .dt.tz_localize("UTC", ambiguous="NaT", nonexistent="NaT")
                            .dt.tz_convert(_tz)
                        )
                    except Exception:
                        _local_ts = pd.to_datetime(df_slice["timestamp"], errors="coerce")
                    _dates = _local_ts.dt.date
                    _kwh = pd.to_numeric(df_slice["energy_kwh"], errors="coerce").fillna(0.0)
                    total_cost = 0.0
                    for day, grp_kwh in _kwh.groupby(_dates).sum().items():
                        try:
                            day_price = float(_pricing.effective_pricing_for_date(day).unit_price_gross())
                        except Exception:
                            day_price = _unit
                        total_cost += float(grp_kwh) * day_price
                    return total_cost

                # Every device gets its card, switches/plugs included (they have
                # a history of their own since 17.9). What is ADDED UP stays
                # the meters: see _hh_keys below. A switch hangs behind a meter
                # and its energy is already inside that meter's reading.
                _cost_devices = list(self.cfg.devices or [])
                _cost_meters = [d for d in _cost_devices
                                if str(getattr(d, "kind", "em")) != "switch"]

                _spot_cfg = getattr(self.cfg, "spot_price", None)
                _use_dynamic_web = (
                    getattr(_spot_cfg, "enabled", False) if _spot_cfg else False
                ) and str(getattr(_spot_cfg, "tariff_type", "fixed") or "fixed") == "dynamic"

                # Per-request memo for spot-cost DB calls — dynamic tariff + spot-chart
                # loops would otherwise ask the DB the same thing twice per range.
                _spot_cache: Dict[Tuple[str, str], Tuple[float, float, float]] = {}
                _sp_zone_cached = getattr(_spot_cfg, "bidding_zone", "DE-LU") or "DE-LU"
                _sp_markup_cached = float(
                    _spot_cfg.total_markup_ct() if (_spot_cfg and hasattr(_spot_cfg, "total_markup_ct")) else 16.0
                ) / 100.0
                _sp_vat_cached = self.cfg.pricing.vat_rate() if (_spot_cfg and getattr(_spot_cfg, "include_vat", True)) else 0.0

                def _get_spot_cost(dev_key_: str, rng_key_: str, rs_: datetime, re_: datetime):
                    _ck = (dev_key_, rng_key_)
                    if _ck in _spot_cache:
                        return _spot_cache[_ck]
                    try:
                        res = self.storage.db.calc_spot_cost(
                            dev_key_, _sp_zone_cached,
                            int(rs_.timestamp()), int(re_.timestamp()),
                            _sp_markup_cached, _sp_vat_cached,
                            resolution=str(getattr(self.cfg.spot_price, "price_resolution", "15min") or "15min"),
                        )
                    except Exception:
                        res = (0.0, 0.0, 0.0)
                    _spot_cache[_ck] = res
                    return res

                # Pre-compute tz-naive UTC bounds once — df timestamps live in UTC-naive,
                # so we compare there instead of tz-converting every device frame.
                _ranges_utc: Dict[str, Tuple[pd.Timestamp, pd.Timestamp]] = {}
                for _rk, (_rs, _re) in _ranges.items():
                    try:
                        _rs_u = pd.Timestamp(_rs).tz_convert("UTC").tz_localize(None)
                        _re_u = pd.Timestamp(_re).tz_convert("UTC").tz_localize(None)
                    except Exception:
                        _rs_u, _re_u = pd.Timestamp(_rs), pd.Timestamp(_re)
                    _ranges_utc[_rk] = (_rs_u, _re_u)

                devices_out = []
                for d in _cost_devices:
                    dev_data: Dict[str, Any] = {"key": d.key, "name": d.name, "host": d.host}
                    # Use the cached computed DataFrame as a view — no full copy/tz-conversion
                    # per request, which was the main cost-tab hotspot.
                    _dev_df = None
                    try:
                        cd = self.computed.get(d.key)
                        if cd is not None and cd.df is not None and not cd.df.empty and "timestamp" in cd.df.columns:
                            _dev_df = cd.df
                    except Exception:
                        _dev_df = None

                    for rng_key, (rng_start, rng_end) in _ranges.items():
                        kwh = 0.0
                        cost = 0.0
                        _df_slice = None
                        try:
                            if _dev_df is not None:
                                rs_u, re_u = _ranges_utc[rng_key]
                                m = (_dev_df["timestamp"] >= rs_u) & (_dev_df["timestamp"] < re_u)
                                _df_slice = _dev_df.loc[m]
                                kwh = float(pd.to_numeric(_df_slice["energy_kwh"], errors="coerce").fillna(0.0).sum())
                        except Exception:
                            pass
                        dev_data[rng_key + "_kwh"] = round(kwh, 3)
                        if _use_dynamic_web:
                            _dyn_c, _dyn_k, _dyn_a = _get_spot_cost(d.key, rng_key, rng_start, rng_end)
                            dev_data[rng_key + "_eur"] = round(_dyn_c if _dyn_c > 0 else kwh * _unit, 2)
                        else:
                            # Use tariff-schedule-aware cost calculation
                            if _has_schedule and _df_slice is not None and not _df_slice.empty:
                                cost = _calc_cost_with_schedule(_df_slice, rng_start, rng_end)
                                dev_data[rng_key + "_eur"] = round(cost, 2)
                            else:
                                dev_data[rng_key + "_eur"] = round(kwh * _unit, 2)
                        dev_data[rng_key + "_co2_kg"] = round(
                            _calc_co2(d.key, rng_start, rng_end, kwh,
                                      is_tenant=(d.key in _co2_tenant_set)), 3)

                    # ── Live-delta from background._today_state ─────────────────
                    # The Live tab shows `base_kwh + live_kwh` (trapezoid-integrated
                    # from poll samples since the last synced hour). The Costs tab
                    # only sees synced rows from the computed DataFrame, so it's
                    # always a bit behind. Mirror the Live tab's value here so both
                    # match to the last digit.
                    try:
                        _bg = getattr(self, "_bg", None)
                        _tstate = getattr(_bg, "_today_state", None) if _bg is not None else None
                        if _tstate is not None:
                            _live = _tstate.get(d.key)
                            if _live and _live.get("date") == _now.date():
                                _live_total = float(_live.get("base_kwh") or 0.0) + float(_live.get("live_kwh") or 0.0)
                                _df_today = float(dev_data.get("today_kwh", 0.0) or 0.0)
                                _delta = _live_total - _df_today
                                if _delta != 0.0:
                                    # Price the live delta with the same basis as
                                    # the range cost: the current spot price under a
                                    # dynamic tariff, else the fixed unit price.
                                    _delta_price = (self._get_effective_unit_price()
                                                    if _use_dynamic_web else _unit)
                                    # TOU on: the delta is energy of the current
                                    # hour, so the active TOU window prices it.
                                    _tou = getattr(self.cfg, "tou", None)
                                    if not _use_dynamic_web and _tou is not None and _tou.enabled:
                                        _tp = _tou.price_at(datetime.now())
                                        if _tp is not None:
                                            _delta_price = float(self.cfg.pricing.gross_from_entered(_tp))
                                    # Delta is today's portion, so it belongs to every
                                    # range that includes today (today/week/month/year).
                                    for _rk in ("today", "week", "month", "year"):
                                        dev_data[_rk + "_kwh"] = round(
                                            float(dev_data.get(_rk + "_kwh", 0.0)) + _delta, 3
                                        )
                                        dev_data[_rk + "_eur"] = round(
                                            float(dev_data.get(_rk + "_eur", 0.0)) + _delta * _delta_price, 2
                                        )
                    except Exception:
                        pass

                    try:
                        _dim = calendar.monthrange(_now.year, _now.month)[1]
                        _elapsed = month_days_with_data(_now, _month_start, _oldest_ts)
                        _mk = dev_data.get("month_kwh", 0.0)
                        dev_data["proj_kwh"] = round(_mk / _elapsed * _dim, 1)
                        dev_data["proj_eur"] = round(dev_data["proj_kwh"] * _unit, 2)
                        _month_co2 = _calc_co2(d.key, _month_start, _now, _mk,
                                               is_tenant=(d.key in _co2_tenant_set))
                        dev_data["proj_co2_kg"] = round(_month_co2 / _elapsed * _dim, 2) if _month_co2 > 0 else 0.0
                    except Exception:
                        dev_data["proj_kwh"] = 0.0
                        dev_data["proj_eur"] = 0.0
                        dev_data["proj_co2_kg"] = 0.0

                    _lm = dev_data.get("last_month_kwh", 0.0)
                    _cm = dev_data.get("month_kwh", 0.0)
                    if _lm > 0:
                        dev_data["vs_last_pct"] = round((_cm - _lm) / _lm * 100, 1)
                    else:
                        dev_data["vs_last_pct"] = None
                    dev_data["last_month_kwh"] = round(_lm, 3)
                    dev_data["last_month_eur"] = round(_lm * _unit, 2)

                    devices_out.append(dev_data)

                # Net "meter behind meter": a parent shown net of a flagged
                # child (the house net of the wallbox) is net here too, in kWh,
                # € and CO₂ alike — otherwise the house row and the wallbox row
                # both carried the car and the summary counted it twice.
                try:
                    from shelly_analyzer.services.net_display import net_display_children
                    _nd_map = net_display_children(_cost_meters)
                    _by_key = {str(d.get("key", "")): d for d in devices_out}
                    for _pk_nd, _kids_nd in _nd_map.items():
                        _pd = _by_key.get(_pk_nd)
                        if _pd is None:
                            continue
                        for _ck_nd in _kids_nd:
                            _cd = _by_key.get(_ck_nd)
                            if _cd is None:
                                continue
                            for _rk in ("today", "week", "month", "year", "last_month"):
                                for _suf in ("_kwh", "_eur", "_co2_kg"):
                                    _k = _rk + _suf
                                    if _k in _pd and _k in _cd:
                                        _pd[_k] = round(max(0.0, float(_pd[_k]) - float(_cd[_k])), 3 if _suf != "_eur" else 2)
                            for _k in ("proj_kwh", "proj_eur", "proj_co2_kg"):
                                if _k in _pd and _k in _cd:
                                    _pd[_k] = round(max(0.0, float(_pd[_k]) - float(_cd[_k])), 2)
                        _pd["net_of"] = list(_kids_nd)
                        _lm2 = float(_pd.get("last_month_kwh", 0.0) or 0.0)
                        _cm2 = float(_pd.get("month_kwh", 0.0) or 0.0)
                        _pd["vs_last_pct"] = round((_cm2 - _lm2) / _lm2 * 100, 1) if _lm2 > 0 else None
                except Exception:
                    logger.debug("costs net display failed", exc_info=True)

                # Avoided CO₂ this month — the CO₂ tab's own figures, so the
                # Costs tab never tells a different story than the CO₂ tab.
                _solar_co2_saved_month_kg = 0.0
                _solar_co2_export_saved_month_kg = 0.0
                _month_co2_breakdown: Dict[str, Any] = {}
                try:
                    from shelly_analyzer.services.energy_balance import compute_co2 as _cco2_c
                    _ch_c = _co2_chain()
                    if _ch_c.has_supply:
                        _r_c = _cco2_c(self.storage.db, self.cfg, int(_month_start.timestamp()),
                                       int(_now.timestamp()), _ch_c.intensity_by_hour,
                                       _ch_c.default_intensity)
                        _solar_co2_saved_month_kg = float(_r_c.solar_saved_kg)
                        _solar_co2_export_saved_month_kg = float(_r_c.export_saved_kg)
                        _month_co2_breakdown = _r_c.as_dict()
                except Exception:
                    logger.debug("costs month co2 failed", exc_info=True)

                # ── Energy balance: grid import cost, feed-in revenue, self-
                #    consumption savings, battery, tenant billing. Only emitted
                #    when a PV or grid source exists; else the classic per-device
                #    table stands alone. Universal — no site-specific keys. ─────
                _balance_ranges: Dict[str, Any] = {}
                _balance_present = False
                _plugs_balance: Dict[str, Any] = {}
                _solar_bc = getattr(self.cfg, "solar", None)
                _feed_in_tariff = (
                    float(_solar_bc.effective_feed_in_for_date(date.today()))
                    if _solar_bc is not None else 0.082
                )
                def _savings_for(rs, re_):
                    """Savings of one range off the supply chain the CO₂
                    figures already use (built once, year-to-date); a range
                    reaching before it (last month in January) gets its own."""
                    from shelly_analyzer.services.energy_balance import (
                        solar_savings, build_supply_chain as _bsc_sv)
                    _s, _e = int(rs.timestamp()), int(re_.timestamp())
                    if _s >= int(_year_start.timestamp()):
                        _ch = _co2_chain()
                    else:
                        _ch = _bsc_sv(self.storage.db, self.cfg, _s, _e + 3600)
                    return solar_savings(_ch, _unit, _s, _e)

                try:
                    from shelly_analyzer.services.energy_balance import compute_balance
                    # Live "today" per-device kWh — real sub-meters (tenant Shellys)
                    # only reach the DB on sync, so the balance would read ~0 for
                    # today. The live store carries the current daily total.
                    _live_today: Dict[str, float] = {}
                    try:
                        for _k, _pts in (self.live_store.snapshot() or {}).items():
                            if isinstance(_pts, list) and _pts:
                                _lt = _pts[-1].get("kwh_today")
                                if _lt is not None:
                                    _live_today[str(_k)] = float(_lt)
                    except Exception:
                        pass
                    _today_start_ts = (int(_ranges["today"][0].timestamp())
                                       if "today" in _ranges else None)
                    for _rk, (_rs, _re) in _ranges.items():
                        _b = compute_balance(
                            self.storage.db, self.cfg,
                            int(_rs.timestamp()), int(_re.timestamp()),
                            live_today_kwh=_live_today,
                            today_start_ts=_today_start_ts,
                        )
                        if not (_b.has_pv or _b.has_grid_meter):
                            continue
                        _balance_present = True
                        _bd = _b.as_dict()
                        _grid_cost = _b.grid_import_kwh * _unit
                        _feed_rev = _b.grid_export_kwh * _feed_in_tariff
                        # Savings: THE rule shared with the Solar tab
                        # (energy_balance.solar_savings) — PV used directly
                        # plus battery discharge; PV put into the battery
                        # counts when it comes back out, not when it goes in.
                        try:
                            _sv = _savings_for(_rs, _re)
                        except Exception:
                            # No chain: the same rule on the range totals.
                            logger.debug("costs savings chain failed", exc_info=True)
                            from shelly_analyzer.services.energy_balance import solar_served_kwh
                            _pd_ = max(0.0, _b.self_consumption_kwh - _b.battery_charge_kwh)
                            _sv = {"pv_direct_kwh": _pd_,
                                   "served_kwh": solar_served_kwh(_pd_, _b.battery_discharge_kwh),
                                   "battery_savings_eur": _b.battery_discharge_kwh * _unit}
                            _sv["savings_eur"] = _sv["served_kwh"] * _unit
                        _self_save = _sv["savings_eur"]
                        _batt_save = _sv["battery_savings_eur"]
                        _tenant_bill = _b.tenant_load_kwh * _unit
                        _bd.update({
                            "grid_import_eur": round(_grid_cost, 2),
                            "feed_in_revenue_eur": round(_feed_rev, 2),
                            "served_kwh": round(_sv["served_kwh"], 3),
                            "pv_direct_kwh": round(_sv["pv_direct_kwh"], 3),
                            "savings_eur": round(_self_save, 2),
                            # Kept under its old name for API/export readers;
                            # same number as savings_eur (one savings rule).
                            "self_consumption_savings_eur": round(_self_save, 2),
                            "battery_savings_eur": round(_batt_save, 2),
                            "tenant_billed_eur": round(_tenant_bill, 2),
                            # What the owner actually pays: grid drawn − feed-in earned.
                            "net_cost_eur": round(_grid_cost - _feed_rev, 2),
                            # Everything PV/battery/feed-in kept off the bill.
                            "total_savings_eur": round(_self_save + _feed_rev, 2),
                        })
                        _balance_ranges[_rk] = _bd
                except Exception:
                    logger.debug("cost balance failed", exc_info=True)

                # ── Effective (solar-aware) per-device cost ─────────────────
                # Self-consumed PV/battery energy is not bought from the grid,
                # so owner devices are priced at the *effective* €/kWh after
                # solar = (net grid bill) / (owner consumption). The grid meter
                # card shows its real net position (import cost − feed-in
                # revenue); tenant circuits always pay the full tariff.
                if _balance_present:
                    _grid_dev_key = ""
                    if _solar_bc:
                        _grid_dev_key = (str(getattr(_solar_bc, "grid_meter_device_key", "") or "")
                                         or str(getattr(_solar_bc, "pv_meter_device_key", "") or ""))
                    _tenant_keys_c = set()
                    _tcfg_c = getattr(self.cfg, "tenant", None)
                    if _tcfg_c is not None and getattr(_tcfg_c, "enabled", False):
                        for _td in (getattr(_tcfg_c, "tenants", []) or []):
                            for _tk in (getattr(_td, "device_keys", []) or []):
                                _tenant_keys_c.add(str(_tk))
                    _eff_price: Dict[str, float] = {}
                    for _rk, _bd in _balance_ranges.items():
                        _owner_load = max(0.0, float(_bd.get("total_load_kwh", 0.0))
                                          - float(_bd.get("tenant_load_kwh", 0.0)))
                        _net = float(_bd.get("net_cost_eur", 0.0))
                        # Clamp to [0, full tariff]: self-consumed solar can only
                        # ever make a kWh *cheaper* than the grid, never dearer.
                        # This also keeps the price sane when the PV-production
                        # history is still thin (supply-side load understated →
                        # tiny denominator would otherwise explode the price); it
                        # then degrades gracefully to the full tariff.
                        if _owner_load > 0:
                            _eff_price[_rk] = min(_unit, max(0.0, _net / _owner_load))
                        else:
                            _eff_price[_rk] = _unit
                    for dev_data in devices_out:
                        _k = dev_data["key"]
                        if _grid_dev_key and _k == _grid_dev_key:
                            _role = "grid"
                        elif _k in _tenant_keys_c:
                            _role = "tenant"
                        else:
                            _role = "owner"
                        dev_data["cost_role"] = _role
                        for _rk in ("today", "week", "month", "year", "last_month"):
                            _kwh = float(dev_data.get(_rk + "_kwh", 0.0))
                            _base = float(dev_data.get(_rk + "_eur", 0.0))
                            if _role == "grid":
                                _bd = _balance_ranges.get(_rk)
                                dev_data[_rk + "_eff_eur"] = round(
                                    float(_bd.get("net_cost_eur", _base)) if _bd else _base, 2)
                            elif _role == "tenant":
                                dev_data[_rk + "_eff_eur"] = round(_base, 2)
                            else:
                                dev_data[_rk + "_eff_eur"] = round(_kwh * _eff_price.get(_rk, _unit), 2)
                        # Projection (PROGNOSE) mirrors the month basis.
                        _proj_kwh = float(dev_data.get("proj_kwh", 0.0))
                        _proj_full = float(dev_data.get("proj_eur", 0.0))
                        if _role == "grid":
                            _mf = float(dev_data.get("month_eur", 0.0))
                            _me = float(dev_data.get("month_eff_eur", _mf))
                            dev_data["proj_eff_eur"] = round(_proj_full * (_me / _mf), 2) if _mf > 0 else round(_proj_full, 2)
                        elif _role == "tenant":
                            dev_data["proj_eff_eur"] = round(_proj_full, 2)
                        else:
                            dev_data["proj_eff_eur"] = round(_proj_kwh * _eff_price.get("month", _unit), 2)

                _spot_enabled = getattr(_spot_cfg, "enabled", False) if _spot_cfg else False
                if _spot_enabled:
                    for dev_data in devices_out:
                        for rng_key, (rng_start, rng_end) in _ranges.items():
                            _sc, _sk, _sa = _get_spot_cost(dev_data["key"], rng_key, rng_start, rng_end)
                            dev_data[rng_key + "_spot_eur"] = round(_sc, 2)
                        try:
                            _sp_month = dev_data.get("month_spot_eur", 0.0)
                            if _sp_month > 0:
                                _dim2 = calendar.monthrange(_now.year, _now.month)[1]
                                _el2 = max(1, (_now - _month_start).total_seconds() / 86400.0)
                                dev_data["proj_spot_eur"] = round(_sp_month / _el2 * _dim2, 2)
                            else:
                                dev_data["proj_spot_eur"] = 0.0
                        except Exception:
                            dev_data["proj_spot_eur"] = 0.0

                _tariff_sched = [
                    {"start_date": tp.start_date, "price": tp.electricity_price_eur_per_kwh, "base_fee": tp.base_fee_eur_per_year}
                    for tp in getattr(self.cfg.pricing, "tariff_schedule", []) or []
                ]

                _spot_chart = []
                if _spot_enabled:
                    try:
                        _sp_zone2 = getattr(_spot_cfg, "bidding_zone", "DE-LU") or "DE-LU"
                        _sp_markup2 = float(_spot_cfg.total_markup_ct() if hasattr(_spot_cfg, "total_markup_ct") else getattr(_spot_cfg, "markup_ct_per_kwh", 16.0))
                        _sp_vat2 = (self.cfg.pricing.vat_rate() if getattr(_spot_cfg, "include_vat", True) else 0.0)
                        _chart_start = int((_now - timedelta(hours=24)).timestamp())
                        _chart_end = int((_now + timedelta(hours=24)).timestamp())
                        _df_sp = self.storage.db.query_spot_prices(_sp_zone2, _chart_start, _chart_end)
                        if not _df_sp.empty:
                            _df_sp_h = _df_sp.sort_values("slot_ts")
                            for _, _r in _df_sp_h.iterrows():
                                _raw_ct = float(_r["price_eur_mwh"]) / 10.0
                                _total_ct = (_raw_ct + _sp_markup2) * (1.0 + _sp_vat2)
                                _spot_chart.append({
                                    "ts": int(_r["slot_ts"]),
                                    "raw_ct": round(_raw_ct, 2),
                                    "total_ct": round(_total_ct, 2),
                                })
                    except Exception:
                        pass

                _current_spot_ct = None
                if _spot_chart:
                    _now_ts2 = int(_now.timestamp())
                    _past = [_e for _e in _spot_chart if int(_e["ts"]) <= _now_ts2]
                    if _past:
                        _current_spot_ct = _past[-1]["total_ct"]

                # Build summary from device totals — counting each METER once.
                # A sub-meter's energy is already inside its parent's reading, so
                # adding both double-counted the house: measured 22.558 kWh where
                # the true figure was 11.311, and the euro columns with it.
                # And counting only CONSUMERS: the meter on the grid connection
                # (signed, − when exporting) is a supply meter, not a load — with
                # the house wired "behind" it, the old wiring set dropped the
                # house and summed the grid meter instead, so a solar home read
                # 23 kWh for the year and 100 kWh for the month.
                try:
                    from shelly_analyzer.services.net_display import household_keys
                    from shelly_analyzer.services.energy_balance import consumer_keys as _ck_cost
                    _hh_keys = set(_ck_cost(self.cfg)) & {str(getattr(d, "key", "")) for d in _cost_meters}
                    if not _hh_keys:
                        _hh_keys = household_keys(_cost_meters)
                    if not _hh_keys:
                        # No meter at all (an installation of plugs only): the
                        # plugs that hang behind nothing are the house.
                        _hh_keys = household_keys(_cost_devices)
                except Exception:
                    _hh_keys = None
                _summable = [d for d in devices_out
                             if _hh_keys is None or str(d.get("key", "")) in _hh_keys]
                _s = {}
                for rk in ["today", "week", "month", "year", "last_month"]:
                    _s[rk + "_kwh"] = round(sum(d.get(rk + "_kwh", 0) for d in _summable), 3)
                    _s[rk + "_eur"] = round(sum(d.get(rk + "_eur", 0) for d in _summable), 2)
                _s["submeters_excluded"] = sorted(
                    str(d.get("key", "")) for d in devices_out if d not in _summable)
                try:
                    _dim_s = calendar.monthrange(_now.year, _now.month)[1]
                    _el_s = month_days_with_data(_now, _month_start, _oldest_ts)
                    _s["proj_kwh"] = round(_s["month_kwh"] / _el_s * _dim_s, 1)
                    _s["proj_eur"] = round(_s["month_eur"] / _el_s * _dim_s, 2)
                    # Days the month average divides by, and whether that history
                    # is short (fresh installation) so the page can say so.
                    _s["data_days"] = round(_el_s, 1)
                    _s["short_history"] = bool(_el_s < 7 and _el_s < (_now - _month_start).total_seconds() / 86400.0 - 0.5)
                except Exception:
                    _s["proj_kwh"] = 0
                    _s["proj_eur"] = 0

                # No meter at all (an installation of plugs only): the balance is
                # what the plugs drew, what it cost and what it emitted — the
                # Summary card's own kWh and euros (so the page never says two
                # things about one quantity) plus the CO₂ of the grid mix of the
                # hours they drew it in. No grid import, no feed-in is claimed.
                try:
                    from shelly_analyzer.services.energy_balance import plug_only_keys as _pok_costs
                    _plug_keys_costs = _pok_costs(self.cfg)
                    if _plug_keys_costs:
                        for _rk in ("today", "week", "month", "year"):
                            _rs, _re = _ranges[_rk]
                            _g_sum = _kwh_sum = 0.0
                            for _pk_id in _plug_keys_costs:
                                _hk_p = _smap_co2(self.storage.db, str(_pk_id), int(_rs.timestamp()),
                                                  int(_re.timestamp()) + 3600)
                                _gp = _co2_chain().device_grams(_hk_p, _drole_co2(self.cfg, str(_pk_id)))
                                _g_sum += _gp["g"]
                                _kwh_sum += _gp["kwh"]
                            _g_per_kwh = (_g_sum / _kwh_sum) if _kwh_sum > 0 else (_co2_g if _co2_g > 0 else 380.0)
                            _plugs_balance[_rk] = {
                                "total_load_kwh": _s[_rk + "_kwh"],
                                "net_cost_eur": _s[_rk + "_eur"],
                                "co2_kg": round(_s[_rk + "_kwh"] * _g_per_kwh / 1000.0, 3),
                            }
                except Exception:
                    _plugs_balance = {}
                    logger.debug("costs plugs balance failed", exc_info=True)

                _costs_payload = {
                    "ok": True, "devices": devices_out, "unit_eur": _unit,
                    "summary": _s,
                    "co2_g_per_kwh": _co2_g,
                    "solar_co2_saved_month_kg": round(_solar_co2_saved_month_kg, 3),
                    "solar_co2_export_saved_month_kg": round(_solar_co2_export_saved_month_kg, 3),
                    "month_co2": _month_co2_breakdown,
                    "balance": _balance_ranges,
                    "balance_present": _balance_present,
                    "feed_in_tariff": round(_feed_in_tariff, 4),
                    "tariff_schedule": _tariff_sched,
                    "spot_enabled": _spot_enabled,
                    "spot_chart": _spot_chart,
                    "fixed_ct_per_kwh": round(_unit * 100, 2),
                    "current_spot_ct": _current_spot_ct,
                }
                if _plugs_balance:
                    _costs_payload["plugs_only"] = True       # only then: a meter's payload is unchanged
                    _costs_payload["plugs_balance"] = _plugs_balance
                with self._costs_resp_lock:
                    self._costs_resp_cache = (time.time(), _costs_payload)
                return _costs_payload
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Report Button ---
        if action == "report":
            period = str(params.get("period") or params.get("kind") or "day").strip().lower()
            anchor = _pdate(params.get("anchor"))
            if anchor is None:
                anchor = pd.Timestamp(date.today())
            anchor = pd.Timestamp(anchor)

            _tz_r = ZoneInfo("Europe/Berlin")

            is_monthly = period in {"month", "mon", "m"}

            if is_monthly:
                start_d = anchor.replace(day=1).date()
                if start_d.month == 12:
                    end_d = date(start_d.year + 1, 1, 1)
                else:
                    end_d = date(start_d.year, start_d.month + 1, 1)
                fname = f"energy_report_month_{start_d.strftime('%Y%m')}_{time.strftime('%H%M%S')}.pdf"
                prev_end_d = start_d
                prev_start_d = (start_d - timedelta(days=1)).replace(day=1)
                report_type = "monthly"
            else:
                start_d = anchor.date()
                end_d = start_d + timedelta(days=1)
                fname = f"energy_report_day_{start_d.strftime('%Y%m%d')}_{time.strftime('%H%M%S')}.pdf"
                prev_start_d = start_d - timedelta(days=1)
                prev_end_d = start_d
                report_type = "daily"

            start_dt = datetime.combine(start_d, datetime.min.time(), tzinfo=_tz_r)
            end_dt = datetime.combine(end_d, datetime.min.time(), tzinfo=_tz_r)
            prev_start_dt = datetime.combine(prev_start_d, datetime.min.time(), tzinfo=_tz_r)
            prev_end_dt = datetime.combine(prev_end_d, datetime.min.time(), tzinfo=_tz_r)

            if progress:
                try:
                    progress("report", 0, 3, "Daten sammeln \u2026")
                except Exception:
                    pass

            # 🔴 Bis 17.4 baute diese Aktion ihr EIGENES PDF aus rohen
            # Geraete-Reihen — ein dritter Zahlenweg neben Digest-Text und
            # Digest-PDF, und ebenso mit der Summe ueber alle Zaehler. Jetzt
            # dieselben Erzeuger wie der geplante Bericht, damit ein von Hand
            # geholter Bericht nicht anders rechnet als der gemailte.
            report_data = None
            bg = getattr(self, "_bg", None)

            if progress:
                try:
                    progress("report", 1, 3, "PDF erzeugen \u2026")
                except Exception:
                    pass

            rep_dir = out_root / "web" / "reports"
            rep_dir.mkdir(parents=True, exist_ok=True)
            out_path_r = rep_dir / fname

            gebaut = False
            if bg is not None:
                try:
                    _tag = anchor.date() if hasattr(anchor, "date") else anchor
                    daten = (bg._build_monthly_data(_tag) if is_monthly
                             else bg._build_daily_data(_tag))
                    gebaut = bool(bg._generate_summary_pdf(
                        report_type, daten, out=out_path_r, lang=self.lang))
                except Exception:
                    logger.exception("report action: shared builder failed, "
                                     "falling back to the per-device layout")
                    gebaut = False
            if gebaut:
                pass
            elif report_data is not None:
                from shelly_analyzer.services.export import export_pdf_email_daily, export_pdf_email_monthly
                if is_monthly:
                    export_pdf_email_monthly(report_data, out_path_r, lang=self.lang)
                else:
                    export_pdf_email_daily(report_data, out_path_r, lang=self.lang)
            else:
                from shelly_analyzer.services.export import export_pdf_energy_report_variant1
                devices_payload: List[Tuple[str, str, pd.DataFrame]] = []
                for d in self.cfg.devices:
                    # this report adds every device up: a switch/plug hangs
                    # behind a meter and would be counted twice
                    if str(getattr(d, "kind", "em")) == "switch":
                        continue
                    cd = load_device(self.storage, d)
                    df_use = filter_by_time(cd.df, start=pd.Timestamp(start_d), end=pd.Timestamp(end_d))
                    devices_payload.append((d.key, d.name, df_use))
                try:
                    unit_gross = float(self.cfg.pricing.unit_price_gross())
                except Exception:
                    unit_gross = 0.30
                export_pdf_energy_report_variant1(
                    out_path=out_path_r,
                    title=self.t("pdf.report.title.month") if is_monthly else self.t("pdf.report.title.day"),
                    period_label=f"{start_d} \u2013 {end_d}",
                    pricing_note="",
                    unit_price_gross=unit_gross,
                    devices=devices_payload,
                    lang=self.lang,
                )

            if progress:
                try:
                    progress("report", 3, 3, "OK")
                except Exception:
                    pass

            period_label = f"{format_date_local(self.lang, pd.Timestamp(start_d))} \u2013 {format_date_local(self.lang, pd.Timestamp(end_d - timedelta(days=1)))}"
            return {
                "ok": True,
                "period": period,
                "period_label": period_label,
                "files": [{"name": out_path_r.name, "url": f"/files/web/reports/{out_path_r.name}"}],
            }

        if action == "bundle":
            try:
                hours = int(params.get("hours") or 48)
            except Exception:
                hours = 48
            hours = max(1, min(24 * 365, hours))
            since = time.time() - (hours * 3600)

            web_dir = out_root / "web"
            web_dir.mkdir(parents=True, exist_ok=True)
            ts_str = time.strftime("%Y%m%d_%H%M%S")
            zpath = web_dir / f"bundle_{ts_str}.zip"

            exp_root = out_root
            wanted_ext = {".pdf", ".png", ".jpg", ".jpeg", ".xlsx", ".csv", ".json", ".txt", ".log"}
            paths: List[Path] = []
            for p in exp_root.rglob("*"):
                try:
                    if not p.is_file():
                        continue
                    if p.suffix.lower() not in wanted_ext:
                        continue
                    if p.name.startswith("bundle_") and p.suffix.lower() == ".zip":
                        continue
                    if p.stat().st_mtime < since:
                        continue
                    paths.append(p)
                except Exception:
                    continue
            paths.sort(key=lambda x: x.stat().st_mtime if x.exists() else 0.0, reverse=True)

            total = max(1, len(paths))
            done = 0
            if progress:
                try:
                    progress("bundle", 0, total, f"ZIP (letzte {hours}h) \u2026")
                except Exception:
                    pass

            with ZipFile(zpath, "w", compression=ZIP_DEFLATED) as zf:
                try:
                    snap = {
                        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                        "hours": hours,
                        "version": __version__,
                        "pricing": {
                            "unit_price_gross": float(self.cfg.pricing.unit_price_gross()),
                            "unit_price_net": float(self.cfg.pricing.unit_price_net()),
                            "vat_enabled": bool(self.cfg.pricing.vat_enabled),
                            "vat_rate_percent": float(self.cfg.pricing.vat_rate_percent),
                            "price_includes_vat": bool(self.cfg.pricing.price_includes_vat),
                        },
                        "devices": [{"key": d.key, "name": d.name, "host": d.host} for d in self.cfg.devices],
                    }
                    zf.writestr("config_snapshot.json", json.dumps(snap, indent=2, ensure_ascii=False))
                except Exception:
                    pass

                for p in paths:
                    rel = p.relative_to(exp_root)
                    try:
                        zf.write(p, arcname=str(rel))
                    except Exception:
                        pass
                    done += 1
                    if progress and (done % 5 == 0 or done == total):
                        try:
                            progress("bundle", done, total, f"{done}/{total} Dateien")
                        except Exception:
                            pass

            if progress:
                try:
                    progress("bundle", total, total, "OK")
                except Exception:
                    pass

            return {"ok": True, "files": [{"name": zpath.name, "url": f"/files/web/{zpath.name}"}], "count": len(paths), "hours": hours}

        # --- Heatmap data ---
        if action == "heatmap":
            try:
                device_key = str(params.get("device") or "").strip()
                try:
                    year = int(params.get("year") or datetime.now().year)
                except Exception:
                    year = datetime.now().year
                unit_h = str(params.get("unit") or "kWh").strip()
                use_eur = (unit_h.lower() in ("eur", "\u20ac", "euro"))
                use_co2 = (unit_h.lower() in ("co2", "g co\u2082", "gco2"))
                try:
                    _unit_price = float(self.cfg.pricing.unit_price_gross())
                except Exception:
                    _unit_price = 0.30

                if not device_key and self.cfg.devices:
                    device_key = self.cfg.devices[0].key
                if not device_key:
                    return {"ok": False, "error": "no device"}

                start_ts = int(datetime(year, 1, 1).timestamp())
                end_ts = int(datetime(year, 12, 31, 23, 59, 59).timestamp())

                try:
                    hourly_df = self.storage.db.query_hourly(device_key, start_ts=start_ts, end_ts=end_ts)
                except Exception:
                    hourly_df = None

                # Net "meter behind meter": if this device has children wired
                # behind it (subtract_from_parent_display), subtract their hourly
                # kWh so the heatmap matches the netted Live/Plots values (e.g. the
                # house meter net of the wallbox). ?raw=1 shows gross. Pure display
                # transform — stored data untouched. hour_ts grids align exactly.
                _raw_hm = str(params.get("raw", "")).strip().lower() in ("1", "true", "yes", "on")
                _hm_net_children: List[str] = []
                _child_hourly: Dict[int, float] = {}
                if not _raw_hm:
                    try:
                        from shelly_analyzer.services.net_display import net_display_children
                        _kids_hm = net_display_children(list(self.cfg.devices)).get(device_key) or []
                        for _ck in _kids_hm:
                            try:
                                _cdf = self.storage.db.query_hourly(_ck, start_ts=start_ts, end_ts=end_ts)
                            except Exception:
                                _cdf = None
                            if _cdf is None or _cdf.empty or "hour_ts" not in _cdf.columns or "kwh" not in _cdf.columns:
                                continue
                            _applied = False
                            for _ct, _ckwh in zip(_cdf["hour_ts"].to_numpy(), _cdf["kwh"].to_numpy()):
                                try:
                                    _child_hourly[int(_ct)] = _child_hourly.get(int(_ct), 0.0) + float(_ckwh or 0.0)
                                    _applied = True
                                except Exception:
                                    continue
                            if _applied and _ck not in _hm_net_children:
                                _hm_net_children.append(_ck)
                    except Exception:
                        _child_hourly = {}
                        _hm_net_children = []

                co2_intensity_map: Dict[int, float] = {}
                _co2_fallback_g = 0.0
                if use_co2:
                    try:
                        _co2_fallback_g = float(getattr(getattr(self.cfg, "pricing", None), "co2_intensity_g_per_kwh", 380.0) or 380.0)
                    except Exception:
                        _co2_fallback_g = 380.0
                    try:
                        _co2_cfg_hm = getattr(self.cfg, "co2", None)
                        _zone_hm = getattr(_co2_cfg_hm, "bidding_zone", "DE_LU") or "DE_LU"
                        if _co2_cfg_hm and getattr(_co2_cfg_hm, "enabled", False) and hasattr(self.storage, "db"):
                            df_co2_hm = self.storage.db.query_co2_intensity(_zone_hm, start_ts, end_ts + 3600)
                            if not df_co2_hm.empty:
                                for _, r in df_co2_hm.iterrows():
                                    co2_intensity_map[int(r["hour_ts"])] = float(r["intensity_g_per_kwh"])
                    except Exception:
                        pass
                    # A consumer's hour is charged the house's mix of that hour
                    # (grid / PV / battery), the same rule as every other tab;
                    # a supply meter keeps the grid mix for its import.
                    try:
                        from shelly_analyzer.services.energy_balance import (
                            build_supply_chain as _bsc_hm, device_role as _drole_hm)
                        _ch_hm = _bsc_hm(self.storage.db, self.cfg, start_ts, end_ts + 3600,
                                         co2_intensity_map, _co2_fallback_g)
                        _role_hm = _drole_hm(self.cfg, device_key)
                        if _ch_hm.has_supply and _role_hm in ("owner", "tenant"):
                            for _h_hm in list(_ch_hm.hours):
                                co2_intensity_map[_h_hm] = _ch_hm.intensity(_h_hm, _role_hm)
                    except Exception:
                        logger.debug("heatmap co2 chain failed", exc_info=True)

                calendar_data: List[Dict[str, Any]] = []
                hourly_matrix: Dict[int, Dict[int, float]] = {wd: {h: 0.0 for h in range(24)} for wd in range(7)}
                hourly_counts: Dict[int, Dict[int, int]] = {wd: {h: 0 for h in range(24)} for wd in range(7)}

                if hourly_df is not None and not hourly_df.empty and "hour_ts" in hourly_df.columns and "kwh" in hourly_df.columns:
                    daily_totals: Dict[str, float] = {}
                    for _, row in hourly_df.iterrows():
                        try:
                            ts_val = int(row["hour_ts"])
                            kwh_val = float(row["kwh"] or 0.0)
                            if _child_hourly:
                                # net of children wired behind this meter (>=0)
                                kwh_val = max(0.0, kwh_val - _child_hourly.get(ts_val, 0.0))
                            dt_local = datetime.fromtimestamp(ts_val)
                            date_str = dt_local.strftime("%Y-%m-%d")

                            if use_co2:
                                intensity = co2_intensity_map.get(ts_val, _co2_fallback_g)
                                val_h = kwh_val * intensity
                            else:
                                val_h = kwh_val

                            daily_totals[date_str] = daily_totals.get(date_str, 0.0) + val_h
                            wd = dt_local.weekday()
                            h = dt_local.hour
                            hourly_matrix[wd][h] += val_h
                            hourly_counts[wd][h] += 1
                        except Exception:
                            continue

                    for date_str, total_val in daily_totals.items():
                        if use_eur:
                            val = total_val * _unit_price
                        elif use_co2:
                            val = total_val
                        else:
                            val = total_val
                        calendar_data.append({"date": date_str, "value": round(val, 3)})

                hourly_out: Dict[str, Dict[str, float]] = {}
                for wd in range(7):
                    hourly_out[str(wd)] = {}
                    for h in range(24):
                        cnt = hourly_counts[wd][h]
                        avg_val = (hourly_matrix[wd][h] / cnt) if cnt > 0 else 0.0
                        if use_eur and not use_co2:
                            val = avg_val * _unit_price
                        else:
                            val = avg_val
                        hourly_out[str(wd)][str(h)] = round(val, 4)

                # ── Summary statistics ─────────────────────────────────────
                cal_vals = [c["value"] for c in calendar_data if c["value"] > 0]
                total_val = sum(cal_vals) if cal_vals else 0
                avg_daily = total_val / len(cal_vals) if cal_vals else 0
                peak_day = max(calendar_data, key=lambda c: c["value"]) if calendar_data else None
                min_day = min((c for c in calendar_data if c["value"] > 0), key=lambda c: c["value"], default=None)

                # Monthly totals
                monthly_totals: Dict[int, float] = {}
                for c in calendar_data:
                    m = int(c["date"][5:7])
                    monthly_totals[m] = monthly_totals.get(m, 0) + c["value"]

                # Weekday averages (from hourly matrix)
                weekday_avgs: Dict[int, float] = {}
                for wd in range(7):
                    wd_total = sum(hourly_out[str(wd)].get(str(h), 0) for h in range(24))
                    weekday_avgs[wd] = round(wd_total, 3)

                # Peak hour (from hourly averages across all days)
                hour_totals = {}
                for h in range(24):
                    hour_totals[h] = sum(float(hourly_out[str(wd)].get(str(h), 0)) for wd in range(7)) / 7
                peak_hour = max(hour_totals, key=hour_totals.get) if hour_totals else 0

                # Weekday vs weekend
                wd_avg = sum(weekday_avgs.get(d, 0) for d in range(5)) / 5 if any(weekday_avgs.get(d, 0) > 0 for d in range(5)) else 0
                we_avg = sum(weekday_avgs.get(d, 0) for d in range(5, 7)) / 2 if any(weekday_avgs.get(d, 0) > 0 for d in range(5, 7)) else 0

                summary = {
                    "total": round(total_val, 2),
                    "avg_daily": round(avg_daily, 3),
                    "days_with_data": len(cal_vals),
                    "peak_day": peak_day,
                    "min_day": min_day,
                    "peak_hour": peak_hour,
                    "peak_hour_avg": round(hour_totals.get(peak_hour, 0), 4),
                    "weekday_avg": round(wd_avg, 3),
                    "weekend_avg": round(we_avg, 3),
                    "monthly": {str(m): round(v, 2) for m, v in sorted(monthly_totals.items())},
                    "weekday_avgs": {str(wd): weekday_avgs[wd] for wd in range(7)},
                }

                # Device list with flow_role so the frontend can colour each
                # source logically (grid import/feed-in, PV generation, battery
                # charge/discharge) and offer PV + battery as heatmap sources.
                try:
                    from shelly_analyzer.services.energy_balance import (
                        _resolve_source_keys, _tenant_key_map)
                    _grid_k, _pv_k, _batt_k = _resolve_source_keys(self.cfg)
                    _ten_keys, _ = _tenant_key_map(self.cfg)
                    _ten_set = set(_ten_keys)
                except Exception:
                    _grid_k = _pv_k = _batt_k = ""
                    _ten_set = set()
                # The *visible* grid meter can differ from the cost meter: the cost
                # may come from the accurate external grid_ext (EMMA) while a Shelly
                # stays the coloured "Netz" tile (grid_display_device_key). Colour
                # BOTH as grid (mirrors the live view's _flow_role).
                _solar_hm = getattr(self.cfg, "solar", None)
                _grid_disp_k = ""
                if _solar_hm:
                    _grid_disp_k = (str(getattr(_solar_hm, "grid_display_device_key", "") or "")
                                    or str(getattr(_solar_hm, "grid_meter_device_key", "") or ""))
                _grid_role_keys = {k for k in (_grid_k, _grid_disp_k) if k}

                def _role_for(_k: str) -> str:
                    if _k in _grid_role_keys:
                        return "grid"
                    if _pv_k and _k == _pv_k:
                        return "pv"
                    if _batt_k and _k == _batt_k:
                        return "battery"
                    if _k in _ten_set:
                        return "tenant"
                    return "owner"

                _cfg_keys = {d.key for d in self.cfg.devices}
                devices_list = [{"key": d.key, "name": d.name, "flow_role": _role_for(d.key)}
                                for d in self.cfg.devices]
                # Append the synthetic PV/battery series (from the external PV
                # source) when they exist and aren't already configured devices.
                # The synthetic grid_ext is a cost-only mirror of the visible Netz
                # tile, so it is NOT added here (would duplicate the grid device).
                try:
                    _live_names = {}
                    for _lk, _lp in (self.live_store.snapshot() or {}).items():
                        if isinstance(_lp, list) and _lp:
                            _nm = _lp[-1].get("name")
                            if _nm:
                                _live_names[str(_lk)] = str(_nm)
                except Exception:
                    _live_names = {}
                for _sk, _srole, _sname in ((_pv_k, "pv", "PV"),
                                            (_batt_k, "battery", "Batterie")):
                    if _sk and _sk not in _cfg_keys:
                        devices_list.append({"key": _sk, "name": _live_names.get(_sk, _sname),
                                             "flow_role": _srole})
                        _cfg_keys.add(_sk)

                return {
                    "ok": True,
                    "device_key": device_key,
                    "year": year,
                    "unit": unit_h,
                    "flow_role": _role_for(device_key),
                    "calendar": calendar_data,
                    "hourly": hourly_out,
                    "devices": devices_list,
                    "summary": summary,
                    "net_of_children": _hm_net_children,
                }
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Manufacturer presets for the external PV source ---
        if action == "pv_presets":
            try:
                from shelly_analyzer.services.pv_presets import public_catalog
                return {"ok": True, "presets": public_catalog()}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Test the external PV source once and return decoded values ---
        # Reads the connection defined by the posted params (or the saved config)
        # a single time so the user can verify a preset before trusting it, and
        # see whether the battery/grid signs need flipping.
        if action == "pv_source_test":
            try:
                import types as _types
                _cur = getattr(self.cfg, "pv_source", None)

                def _p(name, default=""):
                    v = params.get(name)
                    if v is None or v == "":
                        return getattr(_cur, name, default) if _cur is not None else default
                    return v

                src = str(_p("source_type", "homeassistant")).lower()
                shim = _types.SimpleNamespace(
                    modbus_host=str(_p("modbus_host", "")),
                    modbus_port=int(float(_p("modbus_port", 502) or 502)),
                    modbus_unit_id=int(float(_p("modbus_unit_id", 1) or 1)),
                    modbus_register_map=str(_p("modbus_register_map", "sunspec")),
                    http_kind=str(_p("http_kind", "fronius_solar_api")),
                    http_base_url=str(_p("http_base_url", "")),
                )
                if src == "modbus":
                    from shelly_analyzer.services.pv_modbus import read_modbus
                    pv_w, batt_w, soc, grid_w, house_w, pv_today, counters = read_modbus(shim)
                elif src == "http":
                    from shelly_analyzer.services.pv_http import read_http
                    pv_w, batt_w, soc, grid_w, house_w, pv_today, counters = read_http(shim)
                else:
                    return {"ok": False, "error": self.t("pv_test.only_modbus_http")}

                err = counters.pop("_error", None) if isinstance(counters, dict) else None
                # Apply the same sign normalisation the poller uses, so the user
                # sees the INTERNAL convention (battery + = charge, grid + = import).
                bsign = str(_p("battery_power_sign", "charge_positive")).lower()
                gsign = str(_p("grid_power_sign", "import_positive")).lower()
                if batt_w is not None and bsign == "discharge_positive":
                    batt_w = -batt_w
                if grid_w is not None and gsign == "export_positive":
                    grid_w = -grid_w

                got = any(v is not None for v in (pv_w, batt_w, grid_w, soc))
                return {
                    "ok": bool(got),
                    "error": None if got else (err or self.t("pv_test.no_values")),
                    "pv_w": pv_w, "battery_w": batt_w, "soc_pct": soc,
                    "grid_w": grid_w, "house_w": house_w,
                    "pv_energy_total_kwh": (counters or {}).get("pv_total"),
                    "source_type": src,
                }
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Save solar config from web ---
        if action == "save_solar_config":
            try:
                import dataclasses
                from shelly_analyzer.io.config import CONFIG_LOCK
                state = getattr(getattr(self, "_bg", None), "_state", None)
                with CONFIG_LOCK:
                    base = state.cfg if state is not None else self.cfg
                    _old = base.solar
                    _new = dataclasses.replace(
                        _old,
                        enabled=bool(params.get("enabled", _old.enabled)),
                        pv_meter_device_key=str(params.get("pv_meter_device_key", _old.pv_meter_device_key) or ""),
                        grid_meter_device_key=str(params.get("grid_meter_device_key", _old.grid_meter_device_key) or ""),
                        feed_in_tariff_eur_per_kwh=float(params.get("feed_in_tariff", _old.feed_in_tariff_eur_per_kwh)),
                        kw_peak=float(params.get("kw_peak", _old.kw_peak)),
                        battery_kwh=float(params.get("battery_kwh", _old.battery_kwh)),
                        co2_production_kg_per_kwp=float(params.get("co2_production_kg_per_kwp", _old.co2_production_kg_per_kwp)),
                    )
                    new_cfg = dataclasses.replace(base, solar=_new)
                    save_config(new_cfg, self.cfg_path)
                    self.cfg = new_cfg
                    if state is not None:
                        state.reload_config(new_cfg)
                return {"ok": True}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Weather correlation ---
        if action == "weather_correlation":
            try:
                from shelly_analyzer.services import weather as _wx
                weather_cfg = getattr(self.cfg, "weather", None)
                api_key = str(getattr(weather_cfg, "api_key", "") or "") if weather_cfg else ""
                lat = float(getattr(weather_cfg, "lat", 0.0) or 0.0) if weather_cfg else 0.0
                lon = float(getattr(weather_cfg, "lon", 0.0) or 0.0) if weather_cfg else 0.0
                source = str(getattr(weather_cfg, "source", "open_meteo") or "open_meteo") if weather_cfg else "open_meteo"
                if source not in _wx.SOURCES:
                    source = "open_meteo"
                try:
                    interval_s = max(0, int(getattr(weather_cfg, "fetch_interval_minutes", 30) or 0)) * 60
                except (TypeError, ValueError):
                    interval_s = 1800
                credit = _wx.SOURCE_CREDITS.get(source, "")

                if lat == 0 and lon == 0:
                    return {"ok": False, "error": _t(self.lang, "web.weather.no_location"),
                            "source": source, "credit": credit}
                if source == "openweathermap" and not api_key.strip():
                    return {"ok": False, "error": _t(self.lang, "web.weather.no_data"),
                            "source": source, "credit": credit}

                def _wx_desc(text):
                    # Keyless sources speak one small English vocabulary;
                    # show it in the UI language. Anything else (e.g. an
                    # OpenWeatherMap text) is shown as it came.
                    k = _wx.condition_key(text)
                    return _t(self.lang, "web.weather.wx." + k) if k else str(text or "")

                # Open-Meteo also hands out the past days hour by hour: fill
                # them in so the correlation works from the first day instead
                # of after weeks of opening this tab (at most every 6 h).
                if source == "open_meteo" and _wx.history_backfill_due(lat, lon):
                    try:
                        _hist = _wx.fetch_history_openmeteo(lat, lon, past_days=30)
                        if _hist:
                            _now_i = int(time.time())
                            self.storage.db.upsert_weather([
                                (s.timestamp, s.temp_c, s.humidity_pct, s.wind_speed_ms,
                                 s.clouds_pct, s.pressure_hpa, s.description, _now_i)
                                for s in _hist
                            ])
                    except Exception:
                        logger.debug("weather history backfill failed", exc_info=True)

                current_data = None
                current_stale = False
                current_as_of = None
                try:
                    snap_w = _wx.fetch_current(source, api_key, lat, lon, min_interval_s=interval_s)
                    if snap_w:
                        current_data = {
                            "temp_c": snap_w.temp_c,
                            "feels_like_c": getattr(snap_w, "feels_like_c", snap_w.temp_c),
                            "humidity_pct": snap_w.humidity_pct,
                            "wind_speed_ms": snap_w.wind_speed_ms,
                            "clouds_pct": snap_w.clouds_pct,
                            "pressure_hpa": getattr(snap_w, "pressure_hpa", 0),
                            "description": _wx_desc(getattr(snap_w, "description", "")),
                        }
                        current_as_of = int(snap_w.timestamp)
                        hour_ts = (int(snap_w.timestamp) // 3600) * 3600
                        self.storage.db.upsert_weather([(
                            hour_ts, snap_w.temp_c, snap_w.humidity_pct,
                            snap_w.wind_speed_ms, snap_w.clouds_pct,
                            snap_w.pressure_hpa, snap_w.description,
                            int(time.time()),
                        )])
                except Exception:
                    pass

                # The live OWM call can fail or be rate-limited (free tier: 60/min,
                # 1000/day). Never leave the weather hero blank in that case — fall
                # back to the most recent stored observation and flag it as stale so
                # the user always sees *something* (Robert: "immer was anzeigen, auch
                # ältere Daten").
                if current_data is None:
                    try:
                        from shelly_analyzer.services.weather import stale_current_from_weather_df
                        _rec = self.storage.db.query_weather(
                            int(time.time()) - 14 * 86400, int(time.time()) + 3600)
                        _fallback = stale_current_from_weather_df(_rec)
                        if _fallback is not None:
                            current_data, current_as_of = _fallback
                            current_data["description"] = _wx_desc(current_data.get("description", ""))
                            current_stale = True
                    except Exception:
                        pass

                # Whose consumption is correlated with the weather. Without a
                # device_key: the whole home — every consumer counted once,
                # the same rule as costs/CO2/energy flow (a plug behind another
                # plug is inside that one's reading). Before 17.11.3 the tab
                # silently took cfg.devices[0], so a home of 8 plugs showed the
                # 4 W of the first plug instead of ~300 W.
                from shelly_analyzer.services import energy_balance as _eb
                from shelly_analyzer.services.net_display import household_keys as _hh_wc
                _all_devs_wc = list(self.cfg.devices or [])
                _devs_out_wc = [{"key": str(d.key), "name": str(getattr(d, "name", "") or d.key)}
                                for d in _all_devs_wc]
                dev_key = str(params.get("device_key", "") or "").strip()
                dev = None
                if dev_key and dev_key not in ("all", "home"):
                    dev = next((d for d in _all_devs_wc if str(d.key) == dev_key), None)
                home_keys: List[str] = []
                if dev is None:
                    try:
                        home_keys = list(_eb.consumer_keys(self.cfg))
                    except Exception:
                        home_keys = []
                    if not home_keys:
                        try:
                            home_keys = [k for k in _hh_wc(_all_devs_wc)
                                         if _eb.device_role(self.cfg, k) in ("owner", "tenant")]
                        except Exception:
                            home_keys = []
                    if not home_keys and _all_devs_wc:
                        dev = _all_devs_wc[0]
                _name_wc = {x["key"]: x["name"] for x in _devs_out_wc}
                scope_wc = {
                    "scope": "device" if dev is not None else "home",
                    "device_key": str(dev.key) if dev is not None else "",
                    "device_name": _name_wc.get(str(dev.key), str(dev.key)) if dev is not None else "",
                    "home_keys": home_keys,
                    "home_names": [_name_wc.get(k, k) for k in home_keys],
                    "device_count": len(home_keys) if dev is None else 1,
                    "devices": _devs_out_wc,
                }
                if dev is None and not home_keys:
                    return {"ok": True, "source": source, "credit": credit,
                            "current": current_data, "current_stale": current_stale,
                            "current_as_of": current_as_of, "correlation": None, "paired": [],
                            "daily": [], "humidity_corr": None, "comfort_zones": [], **scope_wc}

                now_wc = datetime.now(ZoneInfo("UTC"))
                start_ts_wc = int((now_wc - timedelta(days=30)).timestamp())
                end_ts_wc = int(now_wc.timestamp())

                weather_df = self.storage.db.query_weather(start_ts_wc, end_ts_wc)
                if dev is not None:
                    hourly_wc = self.storage.db.query_hourly(dev.key, start_ts=start_ts_wc, end_ts=end_ts_wc)
                else:
                    # Hours are the union over the consumers; an hour in which
                    # only some devices have data yet counts what was measured.
                    _sum_wc: Dict[int, float] = {}
                    for _k in home_keys:
                        for _h, _v in _eb.consumer_hourly(self.storage.db, self.cfg, _k,
                                                          start_ts_wc, end_ts_wc).items():
                            _sum_wc[int(_h)] = _sum_wc.get(int(_h), 0.0) + float(_v)
                    hourly_wc = pd.DataFrame(
                        {"hour_ts": sorted(_sum_wc), "kwh": [_sum_wc[h] for h in sorted(_sum_wc)]})

                if weather_df.empty or hourly_wc.empty:
                    return {"ok": True, "source": source, "credit": credit,
                            "current": current_data, "current_stale": current_stale,
                            "current_as_of": current_as_of, "correlation": None, "paired": [],
                            "daily": [], "humidity_corr": None, "comfort_zones": [], **scope_wc}

                # Build full weather lookup (temp + humidity + wind + pressure)
                w_full = {}
                for _, row in weather_df.iterrows():
                    h = int(row["hour_ts"])
                    if row["temp_c"] is not None:
                        w_full[h] = {
                            "temp": float(row["temp_c"]),
                            "humidity": float(row["humidity_pct"]) if row.get("humidity_pct") is not None else None,
                            "wind": float(row["wind_speed_ms"]) if row.get("wind_speed_ms") is not None else None,
                            "clouds": float(row["clouds_pct"]) if row.get("clouds_pct") is not None else None,
                            "pressure": float(row["pressure_hpa"]) if row.get("pressure_hpa") is not None else None,
                        }

                paired = []
                temps_list = []
                kwh_list = []
                humidity_list = []
                hum_kwh_list = []
                # Daily aggregation
                daily_agg = {}  # date_str -> {temps:[], kwhs:[], humids:[]}
                for _, row in hourly_wc.iterrows():
                    h = int(row["hour_ts"])
                    if h in w_full:
                        wd = w_full[h]
                        t_val = wd["temp"]
                        k_val = float(row["kwh"])
                        dt_wc = datetime.fromtimestamp(h, tz=ZoneInfo("UTC"))
                        paired.append({
                            "ts": h,
                            "temp": round(t_val, 2),
                            "kwh": round(k_val, 4),
                            "hour_of_day": dt_wc.hour,
                            "humidity": round(wd["humidity"], 1) if wd["humidity"] is not None else None,
                            "wind": round(wd["wind"], 1) if wd["wind"] is not None else None,
                            "clouds": round(wd["clouds"], 0) if wd["clouds"] is not None else None,
                        })
                        temps_list.append(t_val)
                        kwh_list.append(k_val)
                        if wd["humidity"] is not None:
                            humidity_list.append(wd["humidity"])
                            hum_kwh_list.append(k_val)
                        # Daily aggregate
                        day_str = dt_wc.strftime("%Y-%m-%d")
                        if day_str not in daily_agg:
                            daily_agg[day_str] = {"temps": [], "kwhs": [], "humids": []}
                        daily_agg[day_str]["temps"].append(t_val)
                        daily_agg[day_str]["kwhs"].append(k_val)
                        if wd["humidity"] is not None:
                            daily_agg[day_str]["humids"].append(wd["humidity"])

                # Build daily summary
                daily = []
                for day_str in sorted(daily_agg.keys()):
                    da = daily_agg[day_str]
                    daily.append({
                        "date": day_str,
                        "temp_min": round(min(da["temps"]), 1),
                        "temp_max": round(max(da["temps"]), 1),
                        "temp_avg": round(sum(da["temps"]) / len(da["temps"]), 1),
                        "kwh": round(sum(da["kwhs"]), 3),
                        "humidity_avg": round(sum(da["humids"]) / len(da["humids"]), 0) if da["humids"] else None,
                        "hours": len(da["temps"]),
                    })

                correlation = None
                humidity_corr = None
                if len(temps_list) >= 3:
                    temps_arr = np.array(temps_list)
                    kwh_arr = np.array(kwh_list)
                    r_val = float(np.corrcoef(temps_arr, kwh_arr)[0, 1]) if np.std(temps_arr) > 0 and np.std(kwh_arr) > 0 else 0.0
                    hdd = sum(max(0, 18.0 - t) / 24.0 for t in temps_list)
                    cdd = sum(max(0, t - 22.0) / 24.0 for t in temps_list)
                    total_kwh = float(kwh_arr.sum())
                    slope = None
                    intercept = None
                    if len(temps_arr) > 2:
                        z = np.polyfit(temps_arr, kwh_arr, 1)
                        slope = round(float(z[0]), 6)
                        intercept = round(float(z[1]), 6)
                    # Temperature efficiency: avg kWh at cold (<10) vs mild (10-20) vs warm (>20)
                    cold_kwh = [k for t, k in zip(temps_list, kwh_list) if t < 10]
                    mild_kwh = [k for t, k in zip(temps_list, kwh_list) if 10 <= t <= 20]
                    warm_kwh = [k for t, k in zip(temps_list, kwh_list) if t > 20]
                    correlation = {
                        "r_value": round(r_val, 4),
                        "hdd": round(hdd, 1),
                        "cdd": round(cdd, 1),
                        "kwh_per_hdd": round(total_kwh / hdd, 2) if hdd > 1 else None,
                        "kwh_per_cdd": round(total_kwh / cdd, 2) if cdd > 1 else None,
                        "slope": slope,
                        "intercept": intercept,
                        "total_kwh": round(total_kwh, 3),
                        "avg_kwh_cold": round(sum(cold_kwh) / len(cold_kwh), 4) if cold_kwh else None,
                        "avg_kwh_mild": round(sum(mild_kwh) / len(mild_kwh), 4) if mild_kwh else None,
                        "avg_kwh_warm": round(sum(warm_kwh) / len(warm_kwh), 4) if warm_kwh else None,
                        "data_points": len(temps_list),
                        "days_covered": len(daily),
                    }

                # Humidity correlation
                if len(humidity_list) >= 3:
                    hum_arr = np.array(humidity_list)
                    hkwh_arr = np.array(hum_kwh_list)
                    h_r = float(np.corrcoef(hum_arr, hkwh_arr)[0, 1]) if np.std(hum_arr) > 0 and np.std(hkwh_arr) > 0 else 0.0
                    humidity_corr = {"r_value": round(h_r, 4)}

                # Comfort zone analysis: bucket by temp ranges, show avg consumption
                comfort_zones = []
                temp_buckets = [(-99, 0, "<0"), (0, 5, "0-5"), (5, 10, "5-10"), (10, 15, "10-15"),
                                (15, 20, "15-20"), (20, 25, "20-25"), (25, 30, "25-30"), (30, 99, ">30")]
                for lo, hi, label in temp_buckets:
                    bk = [k for t, k in zip(temps_list, kwh_list) if lo <= t < hi]
                    if bk:
                        comfort_zones.append({
                            "range": label,
                            "avg_kwh": round(sum(bk) / len(bk), 4),
                            "count": len(bk),
                        })

                return {
                    "ok": True, "source": source, "credit": credit,
                    "current": current_data, "current_stale": current_stale,
                    "current_as_of": current_as_of, "correlation": correlation,
                    "paired": paired, "daily": daily,
                    "humidity_corr": humidity_corr, "comfort_zones": comfort_zones,
                    **scope_wc,
                }
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Solar data ---
        if action == "solar":
            try:
                solar_cfg = getattr(self.cfg, "solar", None)
                _all_devs_s = [{"key": d.key, "name": d.name} for d in self.cfg.devices]
                _scfg_resp = {
                    "enabled": bool(getattr(solar_cfg, "enabled", False)) if solar_cfg else False,
                    "pv_meter_device_key": str(getattr(solar_cfg, "pv_meter_device_key", "") or "") if solar_cfg else "",
                    "grid_meter_device_key": str(getattr(solar_cfg, "grid_meter_device_key", "") or "") if solar_cfg else "",
                    "feed_in_tariff": float(getattr(solar_cfg, "feed_in_tariff_eur_per_kwh", 0.082)) if solar_cfg else 0.082,
                    "kw_peak": float(getattr(solar_cfg, "kw_peak", 0.0) or 0.0) if solar_cfg else 0.0,
                    "battery_kwh": float(getattr(solar_cfg, "battery_kwh", 0.0) or 0.0) if solar_cfg else 0.0,
                    "co2_production_kg_per_kwp": float(getattr(solar_cfg, "co2_production_kg_per_kwp", 1000.0) or 1000.0) if solar_cfg else 1000.0,
                }
                from shelly_analyzer.services.solar_overview import compute_solar_overview
                period_s = str(params.get("period") or "today").strip()
                out = compute_solar_overview(self.storage.db, self.cfg, period_s)
                out["ok"] = True
                out["devices"] = _all_devs_s
                out["config"] = _scfg_resp
                return out
            except Exception as e:
                logger.debug("solar overview failed", exc_info=True)
                return {"ok": False, "error": str(e)}

        # --- Month so far against previous month and same month last year ---
        if action in ("month_compare", "year_review", "baseload", "year_export", "device_sheet"):
            try:
                from shelly_analyzer.services.month_compare import compute_month_compare
                _tzm = ZoneInfo("Europe/Berlin")
                _nowm = datetime.now(_tzm)
                try:
                    _um = float(self.cfg.pricing.effective_pricing_for_date(date.today()).unit_price_gross())
                except Exception:
                    _um = float(getattr(getattr(self.cfg, "pricing", None), "electricity_price_eur_per_kwh", 0.30) or 0.30)
                _sm = getattr(self.cfg, "solar", None)
                _fim = (float(_sm.effective_feed_in_for_date(date.today()))
                        if _sm is not None else 0.082)
                _cc = getattr(self.cfg, "co2", None)
                _zm = str(getattr(_cc, "bidding_zone", "DE_LU") or "DE_LU")
                _fallback_g = self._configured_co2_g()

                def _imap_m(s_ts, e_ts):
                    df = self.storage.db.query_co2_intensity(_zm, s_ts, e_ts + 3600)
                    if df is None or df.empty:
                        return {}, _fallback_g
                    ci = pd.to_numeric(df["intensity_g_per_kwh"], errors="coerce")
                    avg = float(ci.mean())
                    if not (avg == avg) or avg <= 0:
                        avg = _fallback_g
                    return ({int(h): float(v) for h, v in zip(df["hour_ts"], ci.fillna(avg))}, avg)

                if action == "baseload":
                    from shelly_analyzer.services.baseload import cached_baseload
                    return cached_baseload(self.storage.db, self.cfg, _nowm, unit_price=_um)
                if action == "device_sheet":
                    from shelly_analyzer.services.device_sheet import cached_device_sheet
                    return cached_device_sheet(self.storage.db, self.cfg,
                                               str(params.get("key") or ""), _nowm, unit_price=_um)
                if action == "year_export":
                    from shelly_analyzer.services import year_export as _yx
                    try:
                        _yv = int(params.get("year") or 0) or _nowm.year
                    except (TypeError, ValueError):
                        _yv = _nowm.year
                    if _yv > _nowm.year or _yv < _nowm.year - 3:
                        return {"ok": False, "error": "year out of range"}
                    _tab = _yx.build_table(self.storage.db, self.cfg, _nowm, _yv,
                                           unit_price=_um, feed_in=_fim)
                    if not _tab["has_data"]:
                        return {"ok": False, "error": "no data"}
                    _tt = lambda k: self.t(k)
                    if str(params.get("fmt", "")).lower() == "xlsx":
                        return {"ok": True, "data": {"bytes": _yx.build_xlsx(_tab, _tt),
                                "filename": f"energy-{_yv}.xlsx", "xlsx": True}}
                    return {"ok": True, "data": {"csv": _yx.build_csv(_tab, self.lang, _tt),
                            "filename": f"energy-{_yv}.csv"}}
                if action == "year_review":
                    from shelly_analyzer.services.year_review import cached_year_review
                    try:
                        _yr = int(params.get("year") or 0) or None
                    except (TypeError, ValueError):
                        _yr = None
                    return cached_year_review(self.storage.db, self.cfg, _nowm, _yr,
                                              unit_price=_um, feed_in=_fim,
                                              intensity_for=_imap_m)
                return compute_month_compare(self.storage.db, self.cfg, _nowm,
                                             unit_price=_um, feed_in=_fim,
                                             intensity_for=_imap_m)
            except Exception as e:
                logger.debug("month compare failed", exc_info=True)
                return {"ok": False, "error": str(e)}

        # --- Compare data ---
        if action == "compare":
            try:
                device_a = str(params.get("device_a") or "").strip()
                device_b = str(params.get("device_b") or "").strip()
                if not device_a and self.cfg.devices:
                    device_a = self.cfg.devices[0].key
                if not device_b and self.cfg.devices:
                    device_b = self.cfg.devices[0].key

                def _pdate4(s: Any) -> Optional[date]:
                    try:
                        return _parse_date_flexible(str(s or "").strip()).date()
                    except Exception:
                        return None

                today4 = date.today()
                jan1 = date(today4.year, 1, 1)
                jan1_last = date(today4.year - 1, 1, 1)
                dec31_last = date(today4.year - 1, 12, 31)

                from_a = _pdate4(params.get("from_a")) or jan1
                to_a = _pdate4(params.get("to_a")) or (today4 - timedelta(days=1))
                from_b = _pdate4(params.get("from_b")) or jan1_last
                to_b = _pdate4(params.get("to_b")) or dec31_last

                if to_a < from_a:
                    from_a, to_a = to_a, from_a
                if to_b < from_b:
                    from_b, to_b = to_b, from_b

                unit_c = str(params.get("unit") or "kWh").strip()
                use_eur = unit_c.lower() in ("eur", "\u20ac", "euro")
                try:
                    _price4 = float(self.cfg.pricing.unit_price_gross())
                except Exception:
                    _price4 = 0.30

                gran = str(params.get("gran") or "total").strip()

                preset = str(params.get("preset") or "").strip()
                if preset:
                    _now4 = today4
                    if preset == "month":
                        _ms = date(_now4.year, _now4.month, 1)
                        _lms = (_ms - timedelta(days=1)).replace(day=1)
                        _lme = _ms - timedelta(days=1)
                        from_a, to_a = _ms, _now4
                        from_b, to_b = _lms, _lme
                    elif preset == "quarter":
                        _q = (_now4.month - 1) // 3
                        _qs = date(_now4.year, _q * 3 + 1, 1)
                        _lqs_y = _now4.year if _q > 0 else _now4.year - 1
                        _lqs_m = (_q - 1) * 3 + 1 if _q > 0 else 10
                        _lqs = date(_lqs_y, _lqs_m, 1)
                        _lqe = _qs - timedelta(days=1)
                        from_a, to_a = _qs, _now4
                        from_b, to_b = _lqs, _lqe
                    elif preset == "halfyear":
                        _hs = date(_now4.year, 1, 1) if _now4.month <= 6 else date(_now4.year, 7, 1)
                        _lhs = (_hs - timedelta(days=1)).replace(day=1)
                        if _lhs.month > 6:
                            _lhs = date(_lhs.year, 7, 1)
                        else:
                            _lhs = date(_lhs.year, 1, 1)
                        _lhe = _hs - timedelta(days=1)
                        from_a, to_a = _hs, _now4
                        from_b, to_b = _lhs, _lhe
                    elif preset == "year":
                        from_a = date(_now4.year, 1, 1)
                        to_a = _now4
                        from_b = date(_now4.year - 1, 1, 1)
                        to_b = date(_now4.year - 1, 12, 31)

                _spot_mode4 = str(params.get("mode") or "").strip() == "spot"

                if _spot_mode4:
                    daily_a = self._cmp_load_daily(device_a, from_a, to_a, True, _price4)
                    daily_b = self._cmp_load_daily_spot(device_a, from_a, to_a)
                    from_b, to_b = from_a, to_a
                    device_b = device_a
                    use_eur = True
                else:
                    daily_a = self._cmp_load_daily(device_a, from_a, to_a, use_eur, _price4)
                    daily_b = self._cmp_load_daily(device_b, from_b, to_b, use_eur, _price4)

                total_a = sum(daily_a.values())
                total_b = sum(daily_b.values())
                delta = total_a - total_b
                delta_pct = ((delta / total_b * 100.0) if total_b > 0 else 0.0)

                if gran == "monthly":
                    vals_a, vals_b, labels_c = self._cmp_align_monthly(daily_a, from_a, to_a, daily_b, from_b, to_b)
                elif gran == "weekly":
                    vals_a, vals_b, labels_c = self._cmp_align_weekly(daily_a, from_a, to_a, daily_b, from_b, to_b)
                elif gran == "daily":
                    vals_a, vals_b, labels_c = self._cmp_align_daily(daily_a, from_a, to_a, daily_b, from_b, to_b)
                else:
                    vals_a, vals_b, labels_c = [total_a], [total_b], ["A vs B"]

                # Device names
                _name_a = device_a
                _name_b = device_b
                for _dd in self.cfg.devices:
                    if _dd.key == device_a:
                        _name_a = _dd.name
                    if _dd.key == device_b:
                        _name_b = _dd.name

                # Label: name + date range
                _la = f"{_name_a} ({from_a.strftime('%d.%m')}–{to_a.strftime('%d.%m.%y')})"
                _lb = f"{_name_b} ({from_b.strftime('%d.%m')}–{to_b.strftime('%d.%m.%y')})"
                if _spot_mode4:
                    _la = f"{_name_a} (Fix)"
                    _lb = f"{_name_a} (Spot)"

                # Daily averages
                _days_a = max(1, (to_a - from_a).days + 1)
                _days_b = max(1, (to_b - from_b).days + 1)
                _avg_a = total_a / _days_a
                _avg_b = total_b / _days_b

                return {
                    "ok": True,
                    "device_a": device_a,
                    "device_b": device_b,
                    "name_a": _name_a,
                    "name_b": _name_b,
                    "label_a": _la,
                    "label_b": _lb,
                    "from_a": from_a.isoformat(),
                    "to_a": to_a.isoformat(),
                    "from_b": from_b.isoformat(),
                    "to_b": to_b.isoformat(),
                    "days_a": _days_a,
                    "days_b": _days_b,
                    "avg_a": round(_avg_a, 3),
                    "avg_b": round(_avg_b, 3),
                    "unit": unit_c,
                    "gran": gran,
                    "labels": labels_c,
                    "values_a": [round(v, 3) for v in vals_a],
                    "values_b": [round(v, 3) for v in vals_b],
                    "total_a": round(total_a, 3),
                    "total_b": round(total_b, 3),
                    "delta": round(delta, 3),
                    "delta_pct": round(delta_pct, 1),
                }
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # --- Anomaly data ---
        if action == "anomalies":
            try:
                anom_cfg = getattr(self.cfg, "anomaly", None)
                enabled = bool(getattr(anom_cfg, "enabled", False)) if anom_cfg else False

                log = self._anomaly_log
                # Serve a recent payload instantly.  The token busts on config
                # or log changes; the TTL covers new samples landing.  Detection
                # over full device history is the slow part and only runs when
                # the shared log is empty — exactly what this cache spares.
                _anom_token = (
                    enabled,
                    len(log),
                    float(getattr(anom_cfg, "sigma_threshold", 2.0)) if anom_cfg else 2.0,
                    float(getattr(anom_cfg, "min_deviation_kwh", 0.1)) if anom_cfg else 0.1,
                    int(getattr(anom_cfg, "window_days", 30)) if anom_cfg else 30,
                )
                with self._anomaly_resp_lock:
                    _c = self._anomaly_resp_cache
                if (_c and _c[1] == _anom_token
                        and (time.time() - _c[0]) < self._anomaly_resp_ttl):
                    return _c[2]
                all_events = []
                for ev in log:
                    ts_str_a = ""
                    try:
                        ts_str_a = ev.timestamp.isoformat() if hasattr(ev.timestamp, "isoformat") else str(ev.timestamp)
                    except Exception:
                        ts_str_a = str(getattr(ev, "timestamp", ""))
                    all_events.append({
                        "event_id": ev.event_id,
                        "timestamp": ts_str_a,
                        "device_key": ev.device_key,
                        "device_name": ev.device_name,
                        "anomaly_type": ev.anomaly_type,
                        "type": ev.anomaly_type,
                        "value": round(ev.value, 3),
                        "sigma_count": round(ev.sigma_count, 2),
                        "sigma": round(ev.sigma_count, 2),
                        "description": ev.description,
                    })

                if not all_events and enabled:
                    try:
                        from shelly_analyzer.services.anomaly import detect_anomalies as _detect
                        # Read the shared snapshot — this used to call
                        # load_device() per device and re-read every sample from
                        # disk on every miss, which measured ~57 s and blocked
                        # the whole dashboard behind it.
                        _snapshot = self.computed
                        for d in self.cfg.devices:
                            # A plug switching on and off is not an anomaly of the
                            # house; keep the detector on the meters as before.
                            if str(getattr(d, "kind", "em")) == "switch":
                                continue
                            try:
                                cd = _snapshot.get(d.key)
                                if cd is None or cd.df is None or cd.df.empty:
                                    continue
                                events = _detect(
                                    cd.df, d.key, d.name,
                                    sigma=float(getattr(anom_cfg, "sigma_threshold", 2.0)),
                                    min_deviation_kwh=float(getattr(anom_cfg, "min_deviation_kwh", 0.1)),
                                    window_days=int(getattr(anom_cfg, "window_days", 30)),
                                )
                                for ev in events:
                                    all_events.append({
                                        "event_id": ev.event_id,
                                        "timestamp": ev.timestamp.isoformat() if hasattr(ev.timestamp, "isoformat") else str(ev.timestamp),
                                        "device_key": ev.device_key,
                                        "device_name": ev.device_name,
                                        "anomaly_type": ev.anomaly_type,
                                        "type": ev.anomaly_type,
                                        "value": round(ev.value, 3),
                                        "sigma_count": round(ev.sigma_count, 2),
                                        "sigma": round(ev.sigma_count, 2),
                                        "description": ev.description,
                                    })
                            except Exception:
                                continue
                    except Exception:
                        pass

                all_events.sort(key=lambda x: x.get("timestamp", ""), reverse=True)

                # Compute statistics for rich UI
                type_counts: Dict[str, int] = {}
                device_counts: Dict[str, Dict[str, Any]] = {}
                sigma_values: list = []
                for ev in all_events:
                    at = ev.get("anomaly_type", "unknown")
                    type_counts[at] = type_counts.get(at, 0) + 1
                    dk = ev.get("device_key", "")
                    dn = ev.get("device_name", dk)
                    if dk not in device_counts:
                        device_counts[dk] = {"name": dn, "count": 0, "types": {}}
                    device_counts[dk]["count"] += 1
                    device_counts[dk]["types"][at] = device_counts[dk]["types"].get(at, 0) + 1
                    sc = ev.get("sigma_count", 0)
                    if sc:
                        sigma_values.append(round(sc, 1))
                max_sigma = max(sigma_values) if sigma_values else 0
                avg_sigma = round(sum(sigma_values) / len(sigma_values), 1) if sigma_values else 0

                _anom_result = {
                    "ok": True,
                    "enabled": enabled,
                    "model": str(getattr(anom_cfg, "model", "rolling_zscore") or "rolling_zscore") if anom_cfg else "rolling_zscore",
                    "sigma_threshold": float(getattr(anom_cfg, "sigma_threshold", 2.0)) if anom_cfg else 2.0,
                    "events": all_events[:200],
                    "total_count": len(all_events),
                    "type_counts": type_counts,
                    "device_counts": device_counts,
                    "max_sigma": max_sigma,
                    "avg_sigma": avg_sigma,
                }
                with self._anomaly_resp_lock:
                    self._anomaly_resp_cache = (time.time(), _anom_token, _anom_result)
                return _anom_result
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "co2_live":
            try:
                co2_cfg = getattr(self.cfg, "co2", None)
                if not co2_cfg or not getattr(co2_cfg, "enabled", False):
                    return {"ok": True, "enabled": False}
                zone = str(getattr(co2_cfg, "bidding_zone", "DE_LU") or "DE_LU")
                green_thr = float(getattr(co2_cfg, "green_threshold_g_per_kwh", 150.0))
                dirty_thr = float(getattr(co2_cfg, "dirty_threshold_g_per_kwh", 400.0))

                now_ts = int(time.time())
                range_start = ((now_ts // 3600) - 2) * 3600
                df_now = self.storage.db.query_co2_intensity(zone, range_start, now_ts + 3600)
                ci = 0.0
                ci_hour_ts = 0
                if df_now is not None and not df_now.empty:
                    ci = float(df_now.iloc[-1].get("intensity_g_per_kwh", 0))
                    ci_hour_ts = int(df_now.iloc[-1].get("hour_ts", 0))

                forecast_points: list = []
                forecast_ts = 0
                bg = getattr(self, "_bg", None)
                forecaster = getattr(bg, "_co2_forecaster", None) if bg is not None else None
                if forecaster is not None:
                    try:
                        from shelly_analyzer.services.co2_forecast import point_to_dict
                        for p in forecaster.get_forecast(zone):
                            forecast_points.append(point_to_dict(p))
                        forecast_ts = int(forecaster.last_run_ts() or 0)
                    except Exception:
                        pass

                # Fall back to the forecast for the current hour if real
                # data is missing or stale (>1h old). Real data overwrites
                # this on the next fetch.
                ci_source = "live" if ci > 0 else "forecast"
                _now_hour_ts = (now_ts // 3600) * 3600
                if (ci <= 0 or ci_hour_ts < _now_hour_ts) and forecast_points:
                    for fp in forecast_points:
                        if fp.get("hour_ts") == _now_hour_ts:
                            ci = float(fp.get("intensity_g_per_kwh", 0) or 0)
                            ci_hour_ts = _now_hour_ts
                            ci_source = "forecast"
                            break
                    else:
                        if forecast_points:
                            fp0 = forecast_points[0]
                            ci = float(fp0.get("intensity_g_per_kwh", 0) or 0)
                            ci_hour_ts = int(fp0.get("hour_ts", _now_hour_ts) or _now_hour_ts)
                            ci_source = "forecast"

                if ci <= 0:
                    ci = self._configured_co2_g()
                    ci_hour_ts = 0
                    ci_source = "configured"

                # The sixth grid-mix path (17.1.2): this answer refreshes the
                # live table every second and used to price EVERY device — the
                # grid meter included — at the grid mix, overwriting the
                # one-bus rates /api/co2 had just rendered. Same rule here:
                # consumers only, net of a child wired behind them, at the
                # house mix of this instant (cached 10 s in the background).
                device_rates = []
                live_now = None
                if ci > 0:
                    live_snap = {}
                    try:
                        snap = self.live_store.snapshot()
                        for dk, points in snap.items():
                            if points:
                                live_snap[dk] = float(points[-1].get("power_total_w", 0.0) or 0.0)
                    except Exception:
                        pass
                    _bg_cl = getattr(self, "_bg", None)
                    try:
                        live_now = dict(_bg_cl._house_intensity_now()) if _bg_cl is not None else None
                    except Exception:
                        live_now = None
                    if not live_now:
                        # No background thread (tests, one-shot use): same rule,
                        # computed here from the live store and a 24 h chain.
                        try:
                            from shelly_analyzer.services.energy_balance import (
                                build_supply_chain as _bsc_cl, live_mix as _lm_cl, _resolve_source_keys as _rsk_cl)
                            _gk_c, _pk_c, _bk_c = _rsk_cl(self.cfg)
                            if _gk_c or _pk_c:
                                _ch_c = _bsc_cl(self.storage.db, self.cfg, now_ts - 86400, now_ts + 3600, default_intensity=ci)
                                live_now = _lm_cl(live_snap.get(_pk_c, 0.0), live_snap.get(_gk_c, 0.0), live_snap.get(_bk_c, 0.0),
                                                  ci, _ch_c.pv_mfg, _ch_c.bat_stored_last + _ch_c.bat_mfg)
                        except Exception:
                            live_now = None
                    if not live_now:
                        live_now = {"intensity": ci, "grid": 1.0, "pv": 0.0, "battery": 0.0, "load_w": 0.0}
                    try:
                        from shelly_analyzer.services.energy_balance import consumer_keys as _ck_cl, device_role as _dr_cl
                        from shelly_analyzer.services.net_display import net_display_children as _ndc_cl
                        _cons_cl = set(_ck_cl(self.cfg))
                        _kids_cl = _ndc_cl(self.cfg.devices)
                    except Exception:
                        _cons_cl, _kids_cl, _dr_cl = {d.key for d in self.cfg.devices}, {}, (lambda c, k: "owner")
                    _int_by_role_cl = {}
                    try:
                        _int_by_role_cl = (_bg_cl._role_intensities_now() if _bg_cl is not None else {}) or {}
                    except Exception:
                        _int_by_role_cl = {}
                    for d in self.cfg.devices:
                        if d.key not in _cons_cl:
                            continue
                        watts = max(0.0, live_snap.get(d.key, 0.0))
                        for ck in _kids_cl.get(d.key, []):
                            watts = max(0.0, watts - max(0.0, live_snap.get(ck, 0.0)))
                        _role_cl = _dr_cl(self.cfg, d.key)
                        _int_cl = float(_int_by_role_cl.get(_role_cl) or live_now.get("intensity") or ci)
                        device_rates.append({
                            "key": d.key,
                            "name": d.name,
                            "role": _role_cl,
                            "watts": round(watts, 0),
                            "co2_g_h": round(watts * _int_cl / 1000.0, 1),
                        })
                    live_now = {k: (round(v, 4) if k != "intensity" else round(v, 1)) for k, v in live_now.items()}

                return {
                    "ok": True,
                    "current_intensity": round(ci, 1),
                    "intensity_hour_ts": ci_hour_ts,
                    "current_source": ci_source,
                    "green_threshold": green_thr,
                    "dirty_threshold": dirty_thr,
                    "device_rates": device_rates,
                    "live_mix": live_now,
                    "forecast": forecast_points,
                    "forecast_updated_ts": forecast_ts,
                }
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "forecast":
            try:
                from shelly_analyzer.services.forecast import compute_forecast
                dk = str(params.get("device_key", "") or "")
                if not dk and self.cfg.devices:
                    dk = self.cfg.devices[0].key
                dev_name = dk
                for d in self.cfg.devices:
                    if d.key == dk:
                        dev_name = d.name
                        break
                fc_cfg = getattr(self.cfg, "forecast", None)
                price = self._get_effective_unit_price()
                r = compute_forecast(
                    self.storage.db, dk, dev_name,
                    horizon_days=int(getattr(fc_cfg, "horizon_days", 30)) if fc_cfg else 30,
                    price_eur_per_kwh=price,
                    history_days=int(getattr(fc_cfg, "history_days", 90)) if fc_cfg else 90,
                )
                if r is None:
                    return {"ok": True, "no_data": True}
                return {
                    "ok": True,
                    "device_key": r.device_key,
                    "device_name": r.device_name,
                    "avg_daily_kwh": r.avg_daily_kwh,
                    "trend_pct_per_month": r.trend_pct_per_month,
                    "forecast_next_month_kwh": r.forecast_next_month_kwh,
                    "forecast_next_month_cost": r.forecast_next_month_cost,
                    "forecast_year_kwh": r.forecast_year_kwh,
                    "forecast_year_cost": r.forecast_year_cost,
                    "history_dates": [str(d) for d in r.history_dates],
                    "history_kwh": r.history_kwh,
                    "forecast_dates": [str(d) for d in r.forecast_dates],
                    "forecast_kwh": r.forecast_kwh,
                    "forecast_upper": r.forecast_upper,
                    "forecast_lower": r.forecast_lower,
                    "weekday_profile": {str(k): v for k, v in r.weekday_profile.items()},
                    "hourly_profile": {str(k): v for k, v in r.hourly_profile.items()},
                }
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "standby":
            try:
                from shelly_analyzer.services.standby import generate_standby_report, analyze_standby_from_df
                price = self._get_effective_unit_price()
                # The grid/PV meter is not a consumer — excluding it stops the
                # net meter being reported as a standby "waster" (its base load
                # is the whole-house import, not appliance standby).
                _sc = getattr(self.cfg, "solar", None)
                _excl = set()
                if _sc is not None:
                    for _a in ("grid_meter_device_key", "pv_meter_device_key", "pv_production_device_key"):
                        _v = str(getattr(_sc, _a, "") or "")
                        if _v:
                            _excl.add(_v)
                # A switch/plug is not a meter of the house (it hangs behind one;
                # since 17.9 it has history of its own), so its standby would be
                # counted inside the meter it hangs behind as well.
                _standby_devs = [d for d in self.cfg.devices
                                 if d.key not in _excl and str(getattr(d, "kind", "em")) != "switch"]
                # An installation of plugs only has no meter to count them in:
                # there its top-level plugs ARE the consumers (the same rule as
                # the energy flow, CO₂ and the balance since 17.9.2), and their
                # minute history (17.9.1) is what the analysis reads.
                try:
                    from shelly_analyzer.services.energy_balance import plug_only_keys as _pok_sb
                    _plug_keys_sb = set(_pok_sb(self.cfg))
                except Exception:
                    _plug_keys_sb = set()
                if _plug_keys_sb:
                    _standby_devs = [d for d in self.cfg.devices if d.key in _plug_keys_sb]
                report = generate_standby_report(self.storage.db, _standby_devs, price)

                # Fallback: if DB-based analysis found nothing, use computed
                # DataFrames (CSV-based, same source as Costs tab).
                if not report.devices:
                    from shelly_analyzer.services.standby import StandbyReport
                    results = []
                    for dev in _standby_devs:
                        if str(getattr(dev, "kind", "em")) == "switch":
                            continue
                        try:
                            cd = self.computed.get(dev.key)
                            if cd is None or cd.df is None or cd.df.empty:
                                continue
                            r = analyze_standby_from_df(cd.df, dev.key, dev.name, price)
                            if r is not None:
                                results.append(r)
                        except Exception:
                            pass
                    if results:
                        results.sort(key=lambda x: x.annual_standby_cost, reverse=True)
                        report = StandbyReport(
                            devices=results,
                            total_annual_standby_kwh=round(sum(r.annual_standby_kwh for r in results), 1),
                            total_annual_standby_cost=round(sum(r.annual_standby_cost for r in results), 2),
                            analysis_days=30,
                            generated_at=datetime.now().strftime("%Y-%m-%d %H:%M"),
                        )

                return {
                    "ok": True,
                    "total_annual_standby_kwh": report.total_annual_standby_kwh,
                    "total_annual_standby_cost": report.total_annual_standby_cost,
                    "analysis_days": report.analysis_days,
                    "devices": [
                        {
                            "device_key": d.device_key,
                            "device_name": d.device_name,
                            "base_load_w": d.base_load_w,
                            "night_median_w": getattr(d, "night_median_w", 0.0),
                            "standby_pct": getattr(d, "standby_pct", 0.0),
                            "total_kwh": getattr(d, "total_kwh", 0.0),
                            "annual_standby_kwh": d.annual_standby_kwh,
                            "annual_standby_cost": d.annual_standby_cost,
                            "standby_share_pct": d.standby_share_pct,
                            "risk": d.risk,
                            "hourly_profile": d.hourly_profile,
                        }
                        for d in report.devices
                    ],
                }
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "solar_forecast":
            try:
                from shelly_analyzer.services.solar_forecast import compute_solar_outlook
                out = compute_solar_outlook(self.storage.db, self.cfg)
                if out is None:
                    return {"ok": True, "available": False, "reason": "no_pv"}
                cap = float(getattr(getattr(self.cfg, "battery", None), "capacity_kwh", 0.0) or 0.0)
                if cap > 0 and out.get("next_30_days"):
                    out["next_30_days"]["battery_cycles"] = round(out["next_30_days"]["battery_kwh"] / cap, 1)
                out["ok"] = True
                out["available"] = True
                return out
            except Exception as e:
                logger.debug("solar outlook failed", exc_info=True)
                return {"ok": False, "error": str(e)}

        if action == "energy_flow":
            try:
                from shelly_analyzer.services.energy_flow import (
                    compute_energy_flow, compute_energy_flow_live)
                period_ef = str(params.get("period", "today") or "today")
                if period_ef == "now":
                    from shelly_analyzer.services.energy_balance import build_supply_chain
                    _bg_ef = getattr(self, "_bg", None)
                    _ci_ef = float(_bg_ef._current_co2_intensity()) if _bg_ef is not None else self._configured_co2_g()
                    _now_ef = int(datetime.now().timestamp())
                    _ch_ef = build_supply_chain(self.storage.db, self.cfg, _now_ef - 86400, _now_ef + 3600,
                                                default_intensity=_ci_ef)
                    out = compute_energy_flow_live(self.cfg, self.live_store.snapshot() or {},
                                                   bat_int=_ch_ef.bat_stored_last + _ch_ef.bat_mfg,
                                                   grid_intensity=_ci_ef, pv_mfg=_ch_ef.pv_mfg)
                    try:
                        from shelly_analyzer.services.pv_source import latest_readings
                        _soc = latest_readings().get("soc_pct")
                        out["battery_soc_pct"] = round(float(_soc), 1) if _soc is not None else None
                    except Exception:
                        pass
                    return out
                _lt_ef: Dict[str, float] = {}
                try:
                    _bg_ef = getattr(self, "_bg", None)
                    _ts_ef = getattr(_bg_ef, "_today_state", None) if _bg_ef is not None else None
                    if _ts_ef:
                        _d_now = datetime.now().date()
                        for _k, _v in _ts_ef.items():
                            if _v and _v.get("date") == _d_now:
                                _lt_ef[_k] = float(_v.get("base_kwh") or 0.0) + float(_v.get("live_kwh") or 0.0)
                except Exception:
                    _lt_ef = {}
                return compute_energy_flow(self.storage.db, self.cfg, period_ef, live_today=_lt_ef or None)
            except Exception as e:
                logger.debug("energy flow failed", exc_info=True)
                return {"ok": False, "error": str(e)}

        if action == "sankey":
            # Legacy endpoint, kept for API readers and the overview's "PV now"
            # card. It used to run its own flow arithmetic (House→House loop,
            # other battery figures); now it is the Energy Flow tab's answer,
            # reshaped — one computation, so the two cannot disagree.
            try:
                from shelly_analyzer.services.sankey import sankey_from_flow
                _p_sk = dict(params)
                _p_sk["period"] = str(params.get("period", "today") or "today")
                if _p_sk["period"] == "now":
                    _p_sk["period"] = "today"     # the legacy payload is kWh, never watts
                return sankey_from_flow(self.dispatch("energy_flow", _p_sk))
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "co2":
            try:
                co2_cfg = getattr(self.cfg, "co2", None)
                enabled = bool(getattr(co2_cfg, "enabled", False)) if co2_cfg else False
                if not enabled:
                    return {"ok": True, "enabled": False}

                zone = str(getattr(co2_cfg, "bidding_zone", "DE_LU") or "DE_LU")
                green_thr = float(getattr(co2_cfg, "green_threshold_g_per_kwh", 150.0))
                dirty_thr = float(getattr(co2_cfg, "dirty_threshold_g_per_kwh", 400.0))
                cross_border = bool(getattr(co2_cfg, "cross_border_flows", False))

                _tzc = ZoneInfo("Europe/Berlin")
                _nowc = datetime.now(_tzc)
                _todayc = _nowc.replace(hour=0, minute=0, second=0, microsecond=0)
                _week_start = _todayc - timedelta(days=_nowc.weekday())
                _month_start = _todayc.replace(day=1)
                _year_start = _todayc.replace(month=1, day=1)

                today_start_ts = int(_todayc.timestamp())
                week_start_ts = int(_week_start.timestamp())
                month_start_ts = int(_month_start.timestamp())
                year_start_ts = int(_year_start.timestamp())
                now_ts = int(_nowc.timestamp())

                # Pull 6h forecast from background service (if running)
                _forecast_points: List[Dict[str, Any]] = []
                _forecast_run_ts: int = 0
                _bg_co2 = getattr(self, "_bg", None)
                _forecaster = getattr(_bg_co2, "_co2_forecaster", None) if _bg_co2 is not None else None
                if _forecaster is not None:
                    try:
                        from shelly_analyzer.services.co2_forecast import point_to_dict
                        for _p in _forecaster.get_forecast(zone):
                            _forecast_points.append(point_to_dict(_p))
                        _forecast_run_ts = int(_forecaster.last_run_ts() or 0)
                    except Exception:
                        pass

                co2_range = str(params.get("range", "24h")) if params else "24h"
                if co2_range == "7d":
                    h24_start = now_ts - 7 * 86400
                elif co2_range == "30d":
                    h24_start = now_ts - 30 * 86400
                elif co2_range == "all":
                    oldest = self.storage.db.oldest_co2_ts(zone)
                    h24_start = oldest if oldest else now_ts - 24 * 3600
                else:
                    h24_start = now_ts - 24 * 3600
                h24_start = (h24_start // 3600) * 3600
                df_24h = self.storage.db.query_co2_intensity(zone, h24_start, now_ts + 3600)

                hourly_data = []
                current_intensity = 0.0
                current_source = "unknown"
                current_hour_ts = 0
                if df_24h is not None and not df_24h.empty:
                    for _, row in df_24h.iterrows():
                        ts_v = int(row.get("hour_ts", 0))
                        intensity = float(row.get("intensity_g_per_kwh", 0))
                        source = str(row.get("source", ""))
                        if co2_range in ("7d", "30d", "all"):
                            hour_str = datetime.fromtimestamp(ts_v, tz=_tzc).strftime("%d.%m %H:%M")
                        else:
                            hour_str = datetime.fromtimestamp(ts_v, tz=_tzc).strftime("%H:%M")
                        hourly_data.append({
                            "hour": hour_str,
                            "ts": ts_v,
                            "intensity": round(intensity, 1),
                            "source": source,
                        })
                    last_row = df_24h.iloc[-1]
                    current_intensity = float(last_row.get("intensity_g_per_kwh", 0))
                    current_source = str(last_row.get("source", ""))
                    current_hour_ts = int(last_row.get("hour_ts", 0))

                # If real data is missing or stale, surface the forecast
                # value as the live one (it gets overwritten by real data
                # on the next provider fetch).
                _now_hour_ts_co2 = (now_ts // 3600) * 3600
                if (current_intensity <= 0 or current_hour_ts < _now_hour_ts_co2) and _forecast_points:
                    for _fp in _forecast_points:
                        if _fp.get("hour_ts") == _now_hour_ts_co2:
                            current_intensity = float(_fp.get("intensity_g_per_kwh", 0) or 0)
                            current_hour_ts = _now_hour_ts_co2
                            current_source = "forecast"
                            break
                    else:
                        _fp0 = _forecast_points[0]
                        current_intensity = float(_fp0.get("intensity_g_per_kwh", 0) or 0)
                        current_hour_ts = int(_fp0.get("hour_ts", _now_hour_ts_co2) or _now_hour_ts_co2)
                        current_source = "forecast"
                # Neither live data nor a forecast (no provider key): the value
                # set in the settings, said so — never "0 g/kWh".
                if current_intensity <= 0:
                    current_intensity = self._configured_co2_g()
                    current_source = "configured"
                    current_hour_ts = 0

                _solar_cfg = getattr(self.cfg, "solar", None)
                _pv_key = getattr(_solar_cfg, "pv_meter_device_key", "") if _solar_cfg else ""
                # Fall back to a signed grid meter when no dedicated PV meter is set.
                _grid_key = getattr(_solar_cfg, "grid_meter_device_key", "") if _solar_cfg else ""
                _pv_key = _pv_key or _grid_key
                _pv_on = bool(getattr(_solar_cfg, "enabled", False)) if _solar_cfg else False

                from shelly_analyzer.services.energy_balance import compute_co2

                def _intensity_map(start_ts_d, end_ts_d):
                    """(hour_ts → g/kWh, average) for the range; empty falls back."""
                    df_co2 = self.storage.db.query_co2_intensity(zone, start_ts_d, end_ts_d + 3600)
                    if df_co2 is None or df_co2.empty:
                        return {}, (current_intensity if current_intensity > 0 else 380.0)
                    _ci = pd.to_numeric(df_co2["intensity_g_per_kwh"], errors="coerce")
                    avg_int = float(_ci.mean())
                    if not (avg_int == avg_int) or avg_int <= 0:
                        avg_int = current_intensity if current_intensity > 0 else 380.0
                    imap = {int(h): float(v) for h, v in zip(df_co2["hour_ts"], _ci.fillna(avg_int))}
                    return imap, avg_int

                # Physically-consistent footprint over the whole generation chain:
                # grid import at the hourly mix, self-consumed PV and battery at
                # their embodied factors, feed-in charged NOTHING (never negative),
                # the grid-parallel tenant billed the solar-blended intensity.
                _co2_cache: Dict[str, Any] = {}

                def _prop_co2(start_ts_d, end_ts_d, _ck):
                    imap, avg_int = _intensity_map(start_ts_d, end_ts_d)
                    r = compute_co2(self.storage.db, self.cfg, start_ts_d, end_ts_d,
                                    intensity_by_hour=imap, default_intensity=avg_int)
                    _co2_cache[_ck] = r
                    return r.property_kg

                co2_today = _prop_co2(today_start_ts, now_ts, "today")
                co2_week = _prop_co2(week_start_ts, now_ts, "week")
                co2_month = _prop_co2(month_start_ts, now_ts, "month")
                co2_year = _prop_co2(year_start_ts, now_ts, "year")

                # ── Embodied CO₂ + solar footprint ──────────────────────────
                # Grid-only accounting treats self-consumed PV and battery output
                # as 0 g/kWh. Physically they carry the panels'/cells' *embodied*
                # (manufacturing) emissions amortised over their output — small,
                # but not zero. We add that here and report what solar saved vs.
                # buying the same energy from the grid. Universal: factors come
                # from SolarConfig, series from the energy balance.
                _solar_fp = getattr(self.cfg, "solar", None)
                _pv_emb_g = float(getattr(_solar_fp, "pv_embodied_g_per_kwh", 40.0) or 0.0) if _solar_fp else 0.0
                _bat_emb_g = float(getattr(_solar_fp, "battery_manufacturing_g_per_kwh", 20.0) or 0.0) if _solar_fp else 0.0

                def _avg_intensity(s_ts, e_ts):
                    try:
                        _dfi = self.storage.db.query_co2_intensity(zone, s_ts, e_ts + 3600)
                        if _dfi is not None and not _dfi.empty:
                            _m = float(pd.to_numeric(_dfi["intensity_g_per_kwh"], errors="coerce").mean())
                            if _m == _m and _m > 0:
                                return _m
                    except Exception:
                        pass
                    return current_intensity if current_intensity > 0 else 380.0

                _footprint: Dict[str, Any] = {}
                _fp_has_solar = False
                try:
                    _fp_ranges = {
                        "today": (today_start_ts, now_ts),
                        "week": (week_start_ts, now_ts),
                        "month": (month_start_ts, now_ts),
                        "year": (year_start_ts, now_ts),
                    }
                    for _fk, (_fs, _fe) in _fp_ranges.items():
                        _r = _co2_cache.get(_fk)
                        if _r is None:
                            _imap, _ai = _intensity_map(_fs, _fe)
                            _r = compute_co2(self.storage.db, self.cfg, _fs, _fe,
                                             intensity_by_hour=_imap, default_intensity=_ai)
                        if not _r.has_solar:
                            continue
                        _fp_has_solar = True
                        _footprint[_fk] = _r.as_dict()
                except Exception:
                    logger.debug("co2 footprint failed", exc_info=True)

                # ── Live rates: what each consumer emits RIGHT NOW, on the
                #    one-bus mix of this instant (grid / PV / battery), not on
                #    the grid mix regardless of where the power comes from. ──
                from shelly_analyzer.services.energy_balance import (
                    build_supply_chain, consumer_keys, consumer_hourly, device_role,
                    live_mix, _resolve_source_keys as _rsk_live)
                from shelly_analyzer.services.net_display import net_display_children
                _chain24 = build_supply_chain(self.storage.db, self.cfg, h24_start, now_ts + 3600,
                                              intensity_by_hour=_intensity_map(h24_start, now_ts)[0],
                                              default_intensity=current_intensity if current_intensity > 0 else 380.0)
                _bat_int_now = (_chain24.bat_stored_last + _chain24.bat_mfg) if _chain24.has_supply else 0.0
                device_rates = []
                live_now = None
                if current_intensity > 0:
                    live_snap = {}
                    try:
                        snap = self.live_store.snapshot()
                        for dk, points in snap.items():
                            if points:
                                live_snap[dk] = float(points[-1].get("power_total_w", 0.0) or 0.0)
                    except Exception:
                        pass
                    _gk_l, _pk_l, _bk_l = _rsk_live(self.cfg)
                    if _chain24.has_supply:
                        live_now = live_mix(live_snap.get(_pk_l, 0.0), live_snap.get(_gk_l, 0.0),
                                            live_snap.get(_bk_l, 0.0), current_intensity,
                                            _chain24.pv_mfg, _bat_int_now)
                    else:
                        live_now = {"intensity": current_intensity, "grid": 1.0, "pv": 0.0,
                                    "battery": 0.0, "load_w": 0.0}
                    _kids_l = net_display_children(self.cfg.devices)
                    _cons_l = set(consumer_keys(self.cfg))
                    from shelly_analyzer.services.energy_balance import (
                        live_mix_for_role as _lmr_l, tenant_watts_now as _twn_l)
                    _ten_w_l = _twn_l(self.cfg, live_snap)
                    for d in self.cfg.devices:
                        if d.key not in _cons_l:
                            continue
                        watts = max(0.0, live_snap.get(d.key, 0.0))
                        for ck in _kids_l.get(d.key, []):
                            watts = max(0.0, watts - max(0.0, live_snap.get(ck, 0.0)))
                        _role_l = device_role(self.cfg, d.key)
                        _int_l = live_now["intensity"]
                        if _chain24.has_supply:
                            _int_l = _lmr_l(self.cfg, _role_l, live_snap.get(_pk_l, 0.0), live_snap.get(_gk_l, 0.0),
                                            live_snap.get(_bk_l, 0.0), _ten_w_l, current_intensity,
                                            _chain24.pv_mfg, _bat_int_now)["intensity"]
                        device_rates.append({
                            "key": d.key,
                            "name": d.name,
                            "role": _role_l,
                            "watts": round(watts, 0),
                            "co2_g_h": round(watts * _int_l / 1000.0, 1),
                        })
                    live_now = {k: (round(v, 4) if k != "intensity" else round(v, 1)) for k, v in live_now.items()}

                fuel_mix = {}
                fuel_mix_hour = None
                try:
                    mix_hour, mix_data = None, {}
                    mix_hour, mix_data = self.storage.db.query_latest_fuel_mix(zone)
                    if mix_hour and mix_data:
                        fuel_mix_hour = datetime.fromtimestamp(mix_hour, tz=_tzc).strftime("%H:%M")
                        from shelly_analyzer.services.entsoe import _CO2_FACTORS, FUEL_DISPLAY_NAMES
                        total_mw = sum(mix_data.values())
                        for fuel, mw in sorted(mix_data.items(), key=lambda x: -x[1]):
                            if mw > 0:
                                fuel_mix[fuel] = {
                                    "name": FUEL_DISPLAY_NAMES.get(fuel, fuel),
                                    "mw": round(mw, 0),
                                    "share_pct": round(mw / total_mw * 100, 1) if total_mw > 0 else 0,
                                    "factor": _CO2_FACTORS.get(fuel, 400.0),
                                }
                except Exception:
                    pass

                # ── Last 24 h by origin (grid / PV / battery grams per hour) and
                #    per consumer on the same hourly mix. Supply meters are not
                #    consumers; a parent shown net of a child stays net here. ──
                sources_24h = []
                for _h in sorted(_chain24.hours):
                    _hm = _chain24.hours[_h]
                    sources_24h.append({
                        "ts": _h,
                        "hour": datetime.fromtimestamp(_h, tz=_tzc).strftime("%H:%M"),
                        "g_grid": round(_hm.g_grid, 1), "g_pv": round(_hm.g_pv, 1),
                        "g_bat": round(_hm.g_bat, 1),
                        "kwh_grid": round(_hm.gi_load, 3), "kwh_pv": round(_hm.pv_direct, 3),
                        "kwh_bat": round(_hm.bdis, 3), "kwh_export": round(_hm.ge, 3),
                        "kwh_charge": round(_hm.bch, 3),
                        "intensity": round(_hm.mix, 1), "grid_intensity": round(_hm.ci, 1),
                    })
                device_hourly_co2 = []
                for d in self.cfg.devices:
                    if d.key not in set(consumer_keys(self.cfg)):
                        continue
                    try:
                        _hk = consumer_hourly(self.storage.db, self.cfg, d.key, h24_start, now_ts + 3600)
                        if not _hk:
                            continue
                        bars = []
                        _role_b = device_role(self.cfg, d.key)
                        for hts in sorted(_hk):
                            kwh_v = max(0.0, float(_hk[hts] or 0.0))
                            fg, fp, fb = _chain24.split(hts, _role_b)
                            ci_h = _chain24.intensity(hts, _role_b)
                            _hm = _chain24.hours.get(hts)
                            bars.append({
                                "hour": datetime.fromtimestamp(hts, tz=_tzc).strftime("%H:%M"),
                                "ts": hts,
                                "kwh": round(kwh_v, 4),
                                "co2_g": round(kwh_v * ci_h, 1),
                                "g_grid": round(kwh_v * fg * (_hm.ci if _hm else ci_h), 1),
                                "g_pv": round(kwh_v * fp * _chain24.pv_mfg, 1),
                                "g_bat": round(kwh_v * fb * (_hm.bat_int if _hm else 0.0), 1),
                                "intensity": round(ci_h, 1),
                                "grid_intensity": round(_chain24.grid_intensity(hts), 1),
                            })
                        if bars:
                            device_hourly_co2.append({
                                "key": d.key,
                                "name": d.name,
                                "role": device_role(self.cfg, d.key),
                                "total_co2_g": round(sum(b["co2_g"] for b in bars), 1),
                                "total_kwh": round(sum(b["kwh"] for b in bars), 3),
                                "bars": bars,
                            })
                    except Exception:
                        logger.debug("co2 device bars failed for %s", d.key, exc_info=True)
                        continue

                tree_days = co2_month / 22.0 * 365 if co2_month > 0 else 0
                car_km = co2_month / 0.170 if co2_month > 0 else 0

                _co2_out = {
                    "ok": True,
                    "enabled": True,
                    "zone": zone,
                    "cross_border": cross_border,
                    "green_threshold": green_thr,
                    "dirty_threshold": dirty_thr,
                    "current_intensity": round(current_intensity, 1),
                    "intensity_hour_ts": current_hour_ts,
                    "current_source": current_source,
                    "co2_today_kg": round(co2_today, 3),
                    "co2_week_kg": round(co2_week, 3),
                    "co2_month_kg": round(co2_month, 3),
                    "co2_year_kg": round(co2_year, 3),
                    "footprint": _footprint,
                    "footprint_present": _fp_has_solar,
                    "pv_embodied_g_per_kwh": round(_pv_emb_g, 1),
                    "battery_embodied_g_per_kwh": round(_bat_emb_g, 1),
                    "battery_mfg_g_per_kwh": round(_chain24.bat_mfg, 1),
                    "tree_days": round(tree_days, 0),
                    "car_km": round(car_km, 0),
                    "hourly": hourly_data,
                    "device_rates": device_rates,
                    "fuel_mix": fuel_mix,
                    "fuel_mix_hour": fuel_mix_hour,
                    "device_hourly_co2": device_hourly_co2,
                    "sources_24h": sources_24h,
                    "live_mix": live_now,
                    "chain": {
                        "has_supply": bool(_chain24.has_supply),
                        "pv_mfg_g_per_kwh": round(_chain24.pv_mfg, 1),
                        "battery_mfg_g_per_kwh": round(_chain24.bat_mfg, 1),
                        "battery_intensity_now": round(_bat_int_now, 1),
                        "battery_efficiency_pct": round(_chain24.efficiency * 100.0, 1),
                    },
                    "forecast": _forecast_points,
                    "forecast_updated_ts": _forecast_run_ts,
                }
                try:
                    from shelly_analyzer.services.energy_balance import plug_only_keys as _pok_co2
                    if _pok_co2(self.cfg):
                        _co2_out["plugs_only"] = True   # only then: a meter's payload is unchanged
                except Exception:
                    pass
                return _co2_out
            except Exception as e:
                return {"ok": False, "error": str(e)}

        # -- New feature action handlers --
        if action == "smart_schedule":
            try:
                from shelly_analyzer.services.smart_schedule import find_cheapest_block
                zone = str(getattr(self.cfg.spot_price, "bidding_zone", "DE-LU") or "DE-LU")
                duration = float(params.get("duration", getattr(self.cfg.smart_schedule, "default_duration_hours", 3.0)))
                # Surcharges + VAT → real price the user will pay
                _sp_cfg = getattr(self.cfg, "spot_price", None)
                _markup_ct = 0.0
                _vat_f = 1.0
                try:
                    if _sp_cfg is not None:
                        _markup_ct = float(_sp_cfg.total_markup_ct() if hasattr(_sp_cfg, "total_markup_ct") else getattr(_sp_cfg, "markup_ct_per_kwh", 0.0))
                        if bool(getattr(_sp_cfg, "include_vat", True)):
                            _vat_f = 1.0 + float(self.cfg.pricing.vat_rate())
                except Exception:
                    pass
                _fixed_ct = round(float(self.cfg.pricing.electricity_price_eur_per_kwh) * 100.0, 2)

                _now_ts = int(time.time())
                _win_start = (_now_ts // 3600) * 3600
                _win_end = _win_start + 24 * 3600
                _df_sp = self.storage.db.query_spot_prices(zone, _win_start, _win_end)
                if _df_sp is None or _df_sp.empty:
                    return {"ok": True, "data": {"blocks": [], "duration_h": duration, "fixed_ct": _fixed_ct}}
                _prices_raw = list(zip(_df_sp["slot_ts"].astype(int), _df_sp["price_eur_mwh"].astype(float)))
                _prices_raw.sort(key=lambda x: x[0])

                def _to_real_ct(eur_mwh: float) -> float:
                    return ((eur_mwh / 10.0) + _markup_ct) * _vat_f

                # Find top-3 non-overlapping cheapest blocks
                blocks_out: List[Dict[str, Any]] = []
                remaining = list(_prices_raw)
                _all_avg_raw = sum(p for _, p in _prices_raw) / max(1, len(_prices_raw))
                _all_avg_ct = round(_to_real_ct(_all_avg_raw), 2)
                _min_p = min(p for _, p in _prices_raw)
                _max_p = max(p for _, p in _prices_raw)
                _cheapest_ct = round(_to_real_ct(_min_p), 2)
                _mostexp_ct = round(_to_real_ct(_max_p), 2)

                for _ in range(3):
                    rec = find_cheapest_block(remaining, duration, earliest_ts=_win_start, latest_ts=_win_end)
                    if rec is None:
                        break
                    _real_avg_ct = round(_to_real_ct(rec.avg_price_ct * 10.0), 2)  # rec.avg_price_ct is ct (raw), convert back to eur/MWh for helper
                    _save_vs_fixed = round((_fixed_ct - _real_avg_ct) * float(duration), 1)  # ct/kWh diff × hours (= ct saved for a 1 kW load over the block)
                    blocks_out.append({
                        "start_ts": rec.start_ts,
                        "end_ts": rec.end_ts,
                        "avg_price_ct": _real_avg_ct,
                        "savings_vs_avg_ct": round(_all_avg_ct - _real_avg_ct, 2),
                        "savings_vs_fixed_ct_per_kwh": round(_fixed_ct - _real_avg_ct, 2),
                        "block_hours": rec.block_hours,
                    })
                    # Remove block from remaining for next iteration (non-overlapping top-N)
                    remaining = [(ts, p) for (ts, p) in remaining if not (rec.start_ts <= ts < rec.end_ts)]

                return {"ok": True, "data": {
                    "blocks": blocks_out,
                    "duration_h": duration,
                    "fixed_ct": _fixed_ct,
                    "avg_24h_ct": _all_avg_ct,
                    "cheapest_hour_ct": _cheapest_ct,
                    "most_expensive_hour_ct": _mostexp_ct,
                    "window_start_ts": _win_start,
                    "window_end_ts": _win_end,
                    "zone": zone,
                }}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "ev_sessions":
            try:
                import time as _time   # NOT _t: that name is the translator, and a local binding here shadowed it across the whole method
                from shelly_analyzer.services.ev_charging_log import detect_charging_sessions, get_monthly_summary
                dev_key = str(getattr(self.cfg.ev_charging, "wallbox_device_key", "") or "")
                if not dev_key:
                    return {"ok": True, "data": {"total_sessions": 0, "total_kwh": 0, "total_cost": 0, "sessions": [], "window_days": 0}}
                # Time window.  Two shapes, because they cache differently:
                #   • rolling  — ?days=N (default 30, capped 1..730). The filter
                #     bar's presets (week / month / 3 months / 6 months) use this.
                #     Keyed by LENGTH, so the cache survives the start moving.
                #   • explicit — ?start=YYYY-MM-DD&end=YYYY-MM-DD, the bar's own
                #     range. Fixed bounds, so it is keyed by the bounds.
                # The explicit form wins when both dates parse; a half-filled or
                # reversed range falls back to the rolling window rather than
                # returning nothing.
                try:
                    days = int((params or {}).get("days", 30))
                except (TypeError, ValueError):
                    days = 30
                days = max(1, min(days, 730))

                def _tag_zu_ts(text, ende=False):
                    """'YYYY-MM-DD' -> Epoche (lokale Mitternacht; Ende = Tagesende)."""
                    import datetime as _dt
                    try:
                        d = _dt.datetime.strptime(str(text).strip()[:10], "%Y-%m-%d")
                    except (TypeError, ValueError):
                        return None
                    if ende:
                        d = d + _dt.timedelta(days=1)
                    return int(d.timestamp())

                win_start = _tag_zu_ts((params or {}).get("start"))
                win_end = _tag_zu_ts((params or {}).get("end"), ende=True)
                if win_start is None or win_end is None or win_end <= win_start:
                    win_start = win_end = None
                else:
                    # Der gemeldete Zeitraum bleibt in TAGEN lesbar, damit jede
                    # bestehende Anzeige ("letzte N Tage") weiter stimmt.
                    days = max(1, min(730, int(round((win_end - win_start) / 86400.0))))

                # --- Full-response cache -------------------------------------
                # Idle re-loads (tab switches, quiet auto-refresh, toggling the
                # window back and forth) return instantly.  The freshness token
                # folds in every input that changes the payload: the device's
                # newest DB sample, the live-store tail (so an active charge
                # always recomputes), the deletion list, and the config knobs
                # that steer detection/grouping/pricing.
                _ec = self.cfg.ev_charging
                _dp = None
                try:
                    from pathlib import Path as _Path
                    _dp = _Path(getattr(self.storage, "base_dir", ".")) / "ev_deleted_sessions.json"
                    _del_fp = (_dp.stat().st_mtime_ns, _dp.stat().st_size) if _dp.exists() else (0, 0)
                except Exception:
                    _del_fp = (0, 0)
                try:
                    _db_max = self.storage.db.max_timestamp(dev_key)
                except Exception:
                    _db_max = None
                _cfg_fp = (
                    float(getattr(_ec, "detection_threshold_w", 1500)),
                    int(getattr(_ec, "min_session_minutes", 5)),
                    float(self.cfg.pricing.electricity_price_eur_per_kwh),
                    int(getattr(_ec, "max_gap_minutes", 15)),
                    bool(getattr(_ec, "group_sessions", True)),
                    float(getattr(_ec, "group_surplus_floor_w", 0.0) or 0.0),
                    int(getattr(_ec, "group_gap_minutes", 240)),
                    str(getattr(getattr(self.cfg, "solar", None), "grid_meter_device_key", "") or ""),
                    str(getattr(_ec, "cost_source_mode", "auto") or "auto"),
                    str(getattr(_ec, "solar_cost_model", "free") or "free"),
                    float(getattr(getattr(self.cfg, "solar", None),
                                  "feed_in_tariff_eur_per_kwh", 0.0) or 0.0),
                )
                _resp_key = (dev_key, days, win_start, win_end)
                _resp_token = (_db_max, self._ev_live_fingerprint(dev_key), _del_fp, _cfg_fp)
                with self._ev_resp_lock:
                    _cached = self._ev_resp_cache.get(_resp_key)
                    if (
                        _cached is not None
                        and _cached[0] == _resp_token
                        and (_time.time() - _cached[1]) < self._ev_resp_ttl
                    ):
                        return {"ok": True, "data": _cached[2]}

                df_ev = self._ev_read_window_df(dev_key, days, win_start, win_end)
                _head_gap = self._ev_live_head_gap(
                    df_ev, dev_key,
                    int(getattr(self.cfg.ev_charging, "max_gap_minutes", 15)) * 60)
                df_ev = self._ev_extend_with_live(df_ev, dev_key)
                sessions = detect_charging_sessions(
                    df_ev, dev_key,
                    threshold_w=float(getattr(self.cfg.ev_charging, "detection_threshold_w", 1500)),
                    min_duration_s=int(getattr(self.cfg.ev_charging, "min_session_minutes", 5)) * 60,
                    price_eur_per_kwh=float(self.cfg.pricing.electricity_price_eur_per_kwh),
                    max_gap_s=int(getattr(self.cfg.ev_charging, "max_gap_minutes", 15)) * 60,
                )
                # Drop sessions the user manually deleted (persisted ignore-list).
                try:
                    import json as _json
                    from pathlib import Path as _Path
                    _dp = _Path(getattr(self.storage, "base_dir", ".")) / "ev_deleted_sessions.json"
                    _del = set(_json.loads(_dp.read_text())) if _dp.exists() else set()
                except Exception:
                    _del = set()
                if _del:
                    sessions = [s for s in sessions if s.session_id not in _del]

                # ── What the charge actually cost ────────────────────────────
                # Priced flat, a wallbox on surplus (PV) charging looks as
                # expensive as one on the grid. Split each charge into the
                # energy that came from PV, from the battery and from the grid,
                # and charge only the grid part. Same physics the Costs tab
                # already prices every owner circuit with
                # (energy_balance.compute_grid_cost_share), but evaluated on the
                # samples *inside* the charge: a surplus charge follows the sun,
                # so it collects a larger solar share than the hour's average
                # load, and a charge starting at 17:50 must not be priced with
                # the whole 17:00 hour.
                _src_mode = str(getattr(_ec, "cost_source_mode", "auto") or "auto")
                _src_priced = 0
                _src_reason = "off" if _src_mode == "flat" else "no_data"
                if sessions and _src_mode in ("auto", "split"):
                    try:
                        from shelly_analyzer.services.energy_balance import (
                            consumer_source_split, _resolve_source_keys)
                        from shelly_analyzer.services.ev_charging_log import price_by_source
                        _gk, _pk, _bk = _resolve_source_keys(self.cfg)
                        if _gk and (_pk or _bk):
                            _l_ts, _l_w = self._ev_power_arrays(df_ev)
                            _splits = consumer_source_split(
                                self.storage.db, self.cfg,
                                [(x.start_ts, x.end_ts) for x in sessions],
                                load_key=dev_key, load_ts=_l_ts, load_w=_l_w)
                            _solar_c = getattr(self.cfg, "solar", None)
                            _model = str(getattr(_ec, "solar_cost_model", "free") or "free")
                            if _model == "full":
                                _sp = float(self.cfg.pricing.electricity_price_eur_per_kwh)
                            elif _model == "feed_in" and _solar_c is not None:
                                # The tariff effective on each charge's own day —
                                # a feed-in rate that changed in 2024 must not be
                                # applied to a charge from 2023.
                                from datetime import date as _date
                                def _sp(_se, _sc=_solar_c):
                                    try:
                                        return float(_sc.effective_feed_in_for_date(
                                            _date.fromtimestamp(_se.start_ts)))
                                    except Exception:
                                        return float(getattr(_sc, "feed_in_tariff_eur_per_kwh", 0.0) or 0.0)
                            else:
                                _sp = 0.0
                            _src_priced = price_by_source(
                                sessions, _splits,
                                float(self.cfg.pricing.electricity_price_eur_per_kwh),
                                solar_price_eur_per_kwh=_sp)
                            if _src_priced:
                                _src_reason = "ok"
                        else:
                            _src_reason = "no_meter"
                    except Exception:
                        logger.debug("EV source split failed", exc_info=True)
                        _src_reason = "error"

                summary_ev = get_monthly_summary(sessions)
                # What the same energy would have cost bought entirely from the
                # grid — the reference the saving is measured against.
                summary_ev.cost_if_all_grid = round(
                    summary_ev.total_kwh * float(self.cfg.pricing.electricity_price_eur_per_kwh), 2)

                # Group fragmented sessions of ONE physical charge into a single
                # entry. Surplus (PV) charging pauses when the sun drops below the
                # car's minimum charge power, splitting a plugged-in charge into
                # many short sessions. A gap is bridged only if — where a grid
                # meter exists — the available grid export (surplus) during it was
                # too low to charge (car still plugged in, waiting for sun) and the
                # gap is within group_gap_minutes (an overnight gap stays separate).
                charges_payload = None
                _grouping_on = bool(getattr(self.cfg.ev_charging, "group_sessions", True))
                if _grouping_on and sessions:
                    try:
                        from shelly_analyzer.services.ev_charging_log import group_sessions_into_charges
                        _sfloor = float(getattr(self.cfg.ev_charging, "group_surplus_floor_w", 0.0) or 0.0)
                        if _sfloor <= 0:
                            _sfloor = float(getattr(self.cfg.ev_charging, "detection_threshold_w", 1500.0))
                        _gap_s = int(getattr(self.cfg.ev_charging, "group_gap_minutes", 240)) * 60
                        _surplus_ts = _surplus_w = None
                        _grid_key = (str(getattr(getattr(self.cfg, "solar", None), "grid_meter_device_key", "") or "")
                                     or "grid_ext")
                        # Only read the grid-export series for the SMALL gap windows
                        # that are actually merge candidates (consecutive sessions
                        # <= group gap). Reading the whole window would pull millions
                        # of rows (grid meter at a 1-2 s poll over 30-90 days) and
                        # made this endpoint take tens of seconds; the gap windows
                        # together are tiny and use an indexed range query each.
                        _ordered = sorted(sessions, key=lambda s: s.start_ts)
                        _gap_windows = [
                            (_ordered[i - 1].end_ts, _ordered[i].start_ts)
                            for i in range(1, len(_ordered))
                            if 0 <= (_ordered[i].start_ts - _ordered[i - 1].end_ts) <= _gap_s
                        ]
                        if _gap_windows:
                            _ts_parts, _w_parts = [], []
                            for _gws, _gwe in _gap_windows:
                                try:
                                    _gdf = self.storage.read_device_df(_grid_key, start_ts=_gws, end_ts=_gwe)
                                    if _gdf is None or _gdf.empty or "total_power" not in _gdf.columns or "timestamp" not in _gdf.columns:
                                        continue
                                    _gts = _gdf["timestamp"]
                                    if pd.api.types.is_datetime64_any_dtype(_gts):
                                        if getattr(_gts.dt, "tz", None) is not None:
                                            _gts = _gts.dt.tz_convert("UTC").dt.tz_localize(None)
                                        _tsa = _gts.astype("datetime64[s]").astype("int64").to_numpy()
                                    else:
                                        _tsa = pd.to_numeric(_gts, errors="coerce").fillna(0).astype("int64").to_numpy()
                                    _wa = np.maximum(0.0, -pd.to_numeric(_gdf["total_power"], errors="coerce").fillna(0.0).to_numpy(dtype=float))
                                    _ts_parts.append(_tsa)
                                    _w_parts.append(_wa)
                                except Exception:
                                    continue
                            if _ts_parts:
                                _surplus_ts = np.concatenate(_ts_parts)
                                _surplus_w = np.concatenate(_w_parts)
                        _charges = group_sessions_into_charges(
                            sessions, max_gap_s=_gap_s,
                            surplus_ts=_surplus_ts, surplus_export_w=_surplus_w,
                            min_charge_w=_sfloor,
                        )
                        charges_payload = [
                            {"group_id": g.group_id, "start_ts": g.start_ts, "end_ts": g.end_ts,
                             "energy_kwh": g.energy_kwh, "peak_power_w": g.peak_power_w,
                             "avg_power_w": g.avg_power_w, "cost_eur": g.cost_eur,
                             "session_count": g.session_count,
                             "solar_kwh": g.solar_kwh, "battery_kwh": g.battery_kwh,
                             "grid_kwh": g.grid_kwh, "cost_model": g.cost_model,
                             "sessions": [
                                 {"session_id": s.session_id, "start_ts": s.start_ts, "end_ts": s.end_ts,
                                  "energy_kwh": s.energy_kwh, "peak_power_w": s.peak_power_w,
                                  "avg_power_w": s.avg_power_w, "cost_eur": s.cost_eur,
                                  "solar_kwh": s.solar_kwh, "battery_kwh": s.battery_kwh,
                                  "grid_kwh": s.grid_kwh, "cost_model": s.cost_model,
                                  "coverage": s.source_coverage}
                                 for s in g.sessions],
                             }
                            for g in _charges
                        ]
                    except Exception:
                        charges_payload = None

                # Energy the meters did not cover: it counts in total_kwh but has
                # no source, so the three parts would otherwise silently miss the
                # total. The tab names the remainder instead of hiding it.
                _src_unpriced_kwh = round(
                    max(0.0, summary_ev.total_kwh - (summary_ev.total_solar_kwh
                                                     + summary_ev.total_battery_kwh
                                                     + summary_ev.total_grid_kwh)), 3)
                _src_charges_priced = (
                    sum(1 for c in charges_payload if c.get("cost_model") == "source")
                    if charges_payload is not None else _src_priced)

                # Wallbox real-charging consumption per month, last 24 months.
                # Filters out the wallbox's permanent standby base load so the
                # chart only shows months with actual EV charging activity.
                # Cached 10 min per device so filter-bar toggles stay quick.
                monthly = self._ev_monthly_kwh(dev_key)

                _payload = {
                    "total_sessions": summary_ev.total_sessions,
                    "total_kwh": summary_ev.total_kwh,
                    "total_cost": summary_ev.total_cost,
                    "avg_kwh_per_session": summary_ev.avg_kwh_per_session,
                    "avg_duration_min": summary_ev.avg_duration_min,
                    "window_days": days,
                    # Only set for an explicit range, so the UI can tell a custom
                    # period from a rolling one without guessing from the dates.
                    "window_start": (None if win_start is None else
                                     _time.strftime("%Y-%m-%d", _time.localtime(win_start))),
                    "window_end": (None if win_end is None else
                                   _time.strftime("%Y-%m-%d", _time.localtime(win_end - 1))),
                    "grouping_enabled": _grouping_on,
                    "charge_count": len(charges_payload) if charges_payload is not None else None,
                    "charges": charges_payload,
                    "monthly_kwh": monthly.get("months", []),
                    "monthly_price_eur_kwh": monthly.get("price_eur_kwh"),
                    "monthly_threshold_w": monthly.get("threshold_w"),
                    "total_solar_kwh": summary_ev.total_solar_kwh,
                    "total_battery_kwh": summary_ev.total_battery_kwh,
                    "total_grid_kwh": summary_ev.total_grid_kwh,
                    "cost_if_all_grid": summary_ev.cost_if_all_grid,
                    "source_pricing": {
                        "mode": _src_mode,
                        "active": bool(_src_priced),
                        # Counted in the units the tab actually lists — charges
                        # when they are grouped, sessions otherwise. Reporting
                        # sessions against a charge count read "32 of 29".
                        "priced": (_src_charges_priced if charges_payload is not None
                                   else _src_priced),
                        "entries": (len(charges_payload) if charges_payload is not None
                                    else len(sessions)),
                        "unpriced_kwh": round(_src_unpriced_kwh, 2),
                        "reason": _src_reason,
                        "solar_cost_model": str(getattr(_ec, "solar_cost_model", "free") or "free"),
                        "price_eur_kwh": float(self.cfg.pricing.electricity_price_eur_per_kwh),
                    },
                    "sessions": [
                        {"session_id": s.session_id, "start_ts": s.start_ts, "end_ts": s.end_ts,
                         "energy_kwh": s.energy_kwh, "peak_power_w": s.peak_power_w,
                         "avg_power_w": s.avg_power_w, "cost_eur": s.cost_eur,
                         "solar_kwh": s.solar_kwh, "battery_kwh": s.battery_kwh,
                         "grid_kwh": s.grid_kwh, "cost_model": s.cost_model,
                         "coverage": s.source_coverage}
                        for s in sessions
                    ],
                }
                # A charge that begins right at the first live point after a hole
                # in the stored data has lost its beginning: say so, per session
                # and per group (a group is as unknown as its first session).
                _payload["coverage_gap"] = (
                    None if _head_gap is None
                    else {"from_ts": _head_gap["from_ts"], "to_ts": _head_gap["to_ts"]})

                def _head_cut(_t):
                    return (_head_gap is not None
                            and _head_gap["to_ts"] - 1 <= int(_t) <= _head_gap["to_ts"] + _head_gap["tol_s"])
                if _head_gap is not None:
                    for _s in _payload["sessions"]:
                        _s["head_unknown"] = _head_cut(_s["start_ts"])
                    for _c in (charges_payload or []):
                        _first = min([int(x["start_ts"]) for x in _c["sessions"]]
                                     or [int(_c["start_ts"])])
                        _c["head_unknown"] = _head_cut(_first)
                        for _s in _c["sessions"]:
                            _s["head_unknown"] = _head_cut(_s["start_ts"])
                with self._ev_resp_lock:
                    self._ev_resp_cache[_resp_key] = (_resp_token, _time.time(), _payload)
                return {"ok": True, "data": _payload}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "ev_export":
            # CSV of the charges the EV log tab lists for the same period. Built
            # from the ev_sessions payload, so the sum row equals the tab.
            try:
                from shelly_analyzer.services.ev_export import build_csv
                res = self.dispatch("ev_sessions", params)
                if not (isinstance(res, dict) and res.get("ok")):
                    return res
                data = res["data"]
                per = "day" if str((params or {}).get("per", "")).lower() == "day" else "session"
                text = build_csv(data, self.lang, lambda k: self.t(k), per)
                a = data.get("window_start") or time.strftime("%Y-%m-%d")
                b = data.get("window_end") or a
                name = f"wallbox-{'days' if per == 'day' else 'charges'}_{a}_{b}.csv"
                return {"ok": True, "data": {"csv": text, "filename": name}}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "ev_charge_curve":
            # One charge, as a curve: the wallbox power over the charge, split
            # into the watts that came from sun, battery and grid at each
            # moment. Same attribution the price uses (energy_balance._attribute),
            # so the picture and the number under it cannot disagree.
            try:
                import time as _time
                dev_key = str(getattr(self.cfg.ev_charging, "wallbox_device_key", "") or "")
                if not dev_key:
                    return {"ok": False, "error": "no wallbox configured"}
                try:
                    a = int(float((params or {}).get("start", 0)))
                    b = int(float((params or {}).get("end", 0)))
                except (TypeError, ValueError):
                    return {"ok": False, "error": "bad window"}
                # A charge is at most a couple of days; anything wider is a
                # mistyped request, not a charge, and would read the whole DB.
                if not (0 < a < b) or (b - a) > 3 * 86400:
                    return {"ok": False, "error": "bad window"}

                _ck = (dev_key, a, b,
                       str(getattr(getattr(self.cfg, "solar", None),
                                   "grid_meter_device_key", "") or ""))
                with self._ev_curve_lock:
                    hit = self._ev_curve_cache.get(_ck)
                    if hit is not None and (_time.time() - hit[0]) < 300:
                        return {"ok": True, "data": hit[1]}

                from shelly_analyzer.services.energy_balance import consumer_source_series
                df = self.storage.read_device_df(dev_key, start_ts=a, end_ts=b)
                df = self._ev_extend_with_live(df, dev_key)
                l_ts, l_w = self._ev_power_arrays(df)
                curve = consumer_source_series(self.storage.db, self.cfg, a, b,
                                               load_key=dev_key, load_ts=l_ts, load_w=l_w)
                if curve is None:
                    return {"ok": True, "data": {"available": False,
                                                 "start_ts": a, "end_ts": b}}
                curve.update({"available": True, "start_ts": a, "end_ts": b})
                with self._ev_curve_lock:
                    if len(self._ev_curve_cache) > 32:
                        self._ev_curve_cache.clear()
                    self._ev_curve_cache[_ck] = (_time.time(), curve)
                return {"ok": True, "data": curve}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "ev_session_delete":
            try:
                import json as _json
                from pathlib import Path as _Path
                sid = str((params.get("id") or params.get("session_id") or "")).strip()
                if not sid:
                    return {"ok": False, "error": "missing session id"}
                _dp = _Path(getattr(self.storage, "base_dir", ".")) / "ev_deleted_sessions.json"
                try:
                    _ids = set(_json.loads(_dp.read_text())) if _dp.exists() else set()
                except Exception:
                    _ids = set()
                _ids.add(sid)
                _dp.parent.mkdir(parents=True, exist_ok=True)
                _dp.write_text(_json.dumps(sorted(_ids)))
                return {"ok": True, "data": {"deleted": sid, "count": len(_ids)}}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "tariff_compare":
            try:
                from shelly_analyzer.services.tariff_compare import compare_tariffs, _country_from_zone
                from shelly_analyzer.services.zones import spot_zone_currency
                zone = getattr(self.cfg.spot_price, "bidding_zone", "") or ""
                country = _country_from_zone(zone)
                currency = spot_zone_currency(zone)
                results = compare_tariffs(
                    self.storage.db, self.cfg,
                    current_price_eur_per_kwh=float(self.cfg.pricing.electricity_price_eur_per_kwh),
                    current_base_fee_eur_per_year=float(self.cfg.pricing.base_fee_eur_per_year),
                )
                return {"ok": True, "data": {
                    "country": country,
                    "currency": currency,
                    "zone": zone,
                    "results": [
                        {"name": r.name, "provider": r.provider, "tariff_type": r.tariff_type,
                         "annual_cost_eur": r.annual_cost_eur, "monthly_avg_eur": r.monthly_avg_eur,
                         "effective_price_ct": r.effective_price_ct,
                         "savings_vs_current_eur": r.savings_vs_current_eur, "is_current": r.is_current}
                        for r in results
                    ],
                }}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "battery":
            try:
                from shelly_analyzer.services.battery import get_battery_status
                batt_cfg = self.cfg.battery
                pvs = getattr(self.cfg, "pv_source", None)
                _has_ext_batt = (
                    pvs is not None and getattr(pvs, "enabled", False)
                    and (bool(getattr(pvs, "battery_power_entity", ""))
                         or bool(getattr(pvs, "mqtt_battery_power_topic", "")))
                )
                _no_shelly_batt = (not getattr(batt_cfg, "enabled", False)) or (not getattr(batt_cfg, "device_key", ""))
                # External battery fallback: analyse the synthetic "battery"
                # device fed by the external PV source when no Shelly battery is
                # configured.
                if _no_shelly_batt and _has_ext_batt:
                    from shelly_analyzer.io.config import BatteryConfig
                    _cap = float(getattr(self.cfg.solar, "battery_kwh", 0.0) or 0.0)
                    batt_cfg = BatteryConfig(
                        enabled=True, device_key="battery",
                        capacity_kwh=_cap if _cap > 0 else 10.0,
                    )
                status = get_battery_status(self.storage.db, batt_cfg)
                # Prefer a real state-of-charge entity over the integrated estimate.
                # A curve that ends on a stored measurement is measured too (the
                # last battery_state row is at most a minute old).
                _soc_source = "measured" if int(getattr(status, "measured_since_ts", 0) or 0) else "estimated"
                try:
                    from shelly_analyzer.services.pv_source import latest_readings
                    _lr = latest_readings()
                    if _lr.get("soc_pct") is not None:
                        status.soc_pct = round(float(_lr["soc_pct"]), 1)
                        _soc_source = "measured"
                    if _lr.get("battery_w") is not None:
                        status.power_w = float(_lr["battery_w"])
                        status.mode = ("charging" if status.power_w > 50
                                       else ("discharging" if status.power_w < -50 else "idle"))
                except Exception:
                    pass
                # Today's charge/discharge from the external source's daily
                # accumulators (kWh in/out since local midnight).
                _today_in = _today_out = 0.0
                try:
                    from shelly_analyzer.services.pv_source import daily_readings
                    _bd = (daily_readings() or {}).get("battery") or {}
                    _today_in = round(float(_bd.get("charge", 0.0) or 0.0), 3)
                    _today_out = round(float(_bd.get("discharge", 0.0) or 0.0), 3)
                except Exception:
                    pass
                _cap = float(status.capacity_kwh or 0.0)
                _stored = round(_cap * (status.soc_pct or 0.0) / 100.0, 2) if _cap > 0 else 0.0
                # Where the stored energy came from (the same chain the CO₂
                # tab runs): grid-charged share over the window, what a kWh
                # out of the battery carries in grams, what its use avoided.
                _origin = None
                try:
                    from shelly_analyzer.services.energy_balance import build_supply_chain
                    _now_b = int(datetime.now().timestamp())
                    _bg_b = getattr(self, "_bg", None)
                    _ci_b = float(_bg_b._current_co2_intensity()) if _bg_b is not None else self._configured_co2_g()
                    _chb = build_supply_chain(self.storage.db, self.cfg, _now_b - 7 * 86400, _now_b + 3600,
                                              default_intensity=_ci_b)
                    if _chb.has_supply:
                        _bch = sum(h.bch for h in _chb.hours.values())
                        _bgr = sum(h.bch_grid for h in _chb.hours.values())
                        _bdis = sum(h.bdis for h in _chb.hours.values())
                        _g = sum(h.g_bat for h in _chb.hours.values())
                        _avoid = sum(max(0.0, h.bdis * h.ci - h.g_bat) for h in _chb.hours.values())
                        _load = sum(h.load for h in _chb.hours.values())
                        _origin = {
                            "grid_charged_kwh": round(_bgr, 2), "pv_charged_kwh": round(max(0.0, _bch - _bgr), 2),
                            "grid_share_pct": round(_bgr / _bch * 100.0, 1) if _bch > 0 else 0.0,
                            "intensity_g_per_kwh": round(_g / _bdis, 1) if _bdis > 0 else round(_chb.bat_stored_last + _chb.bat_mfg, 1),
                            "stored_now_g_per_kwh": round(_chb.bat_stored_last + _chb.bat_mfg, 1),
                            "co2_kg": round(_g / 1000.0, 3), "avoided_kg": round(_avoid / 1000.0, 3),
                            "share_of_load_pct": round(_bdis / _load * 100.0, 1) if _load > 0 else 0.0,
                            "manufacturing_g_per_kwh": round(_chb.bat_mfg, 1),
                        }
                except Exception:
                    logger.debug("battery origin failed", exc_info=True)
                # Days, hours of the day, cycles, euros — the tab beyond "now".
                _ins = {}
                try:
                    from shelly_analyzer.services.battery_insights import compute_battery_insights
                    _ins = compute_battery_insights(self.storage.db, self.cfg, status)
                except Exception:
                    logger.debug("battery insights failed", exc_info=True)
                return {"ok": True, "data": {
                    "origin": _origin,
                    "insights": _ins,
                    "power_24h": getattr(status, "power_24h", []),
                    "soc_pct": status.soc_pct, "power_w": status.power_w,
                    "mode": status.mode, "cycle_count": status.cycle_count,
                    "equivalent_cycles": status.equivalent_cycles,
                    "total_charged_kwh": status.total_charged_kwh,
                    "total_discharged_kwh": status.total_discharged_kwh,
                    "today_charged_kwh": _today_in,
                    "today_discharged_kwh": _today_out,
                    "avg_efficiency_pct": status.avg_efficiency_pct,
                    "efficiency_measured": status.efficiency_measured,
                    "capacity_kwh": status.capacity_kwh,
                    "stored_kwh": _stored,
                    "window_days": 7,
                    "soc_timeline": status.soc_timeline,
                    "soc_source": _soc_source,
                    "measured_since_ts": int(getattr(status, "measured_since_ts", 0) or 0),
                }}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "advisor":
            try:
                from shelly_analyzer.services.ai_advisor import get_advisor_tips
                result = get_advisor_tips(self.storage.db, self.cfg, self.storage)
                return {"ok": True, "data": result}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        if action == "goals":
            try:
                from shelly_analyzer.services.gamification import get_gamification_status
                result = get_gamification_status(self.storage.db, self.cfg)
                return {"ok": True, "data": result}
            except Exception as e:
                return {"ok": False, "error": str(e)}

        raise ValueError(f"Unknown action: {action}")

    # ==================================================================
    # _web_plots_data (Plotly JSON builder)
    # ==================================================================

    def _web_plots_data(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Build JSON payload for the Plotly /plots page."""
        try:
            view = str(params.get("view") or "timeseries")
            devices_raw = str(params.get("devices") or "")
            dev_keys_in = [k.strip() for k in devices_raw.split(",") if k and str(k).strip()]
            lang = str(params.get("lang") or self.lang or "de")

            dev_cfgs = {d.key: d for d in self.cfg.devices}

            # Net "meter behind meter" display: subtract a device wired behind
            # another from its parent's series (Live + Plots share this map).
            # ?raw=1 shows the gross values again. Pure display transform.
            _raw_view = str(params.get("raw", "")).strip().lower() in ("1", "true", "yes", "on")
            try:
                from shelly_analyzer.services.net_display import net_display_children
                _submap = {} if _raw_view else net_display_children(list(self.cfg.devices))
            except Exception:
                _submap = {}

            def _norm(s: str) -> str:
                s = (s or "").strip().lower()
                s = s.replace("\u00e4", "ae").replace("\u00f6", "oe").replace("\u00fc", "ue").replace("\u00df", "ss")
                for ch in [" ", "-", "_", "."]:
                    s = s.replace(ch, "")
                return s

            alias: Dict[str, str] = {}
            for d in self.cfg.devices:
                alias[_norm(getattr(d, "key", ""))] = d.key
                alias[_norm(getattr(d, "name", ""))] = d.key
            dev_keys: List[str] = []
            for raw in dev_keys_in:
                k = alias.get(_norm(raw), raw)
                if k and k not in dev_keys:
                    dev_keys.append(k)

            try:
                self.storage.ensure_data_for_devices(
                    [{"key": d.key, "host": getattr(d, "host", ""), "name": getattr(d, "name", d.key),
                      "kind": str(getattr(d, "kind", "em") or "em")} for d in self.cfg.devices]
                )
            except Exception:
                pass

            if not dev_keys:
                dev_keys = [d.key for d in self.cfg.devices if getattr(d, "key", None)]

            start = None
            end = None
            try:
                if str(params.get("start") or "").strip():
                    start = _parse_date_flexible(str(params.get("start")))
                if str(params.get("end") or "").strip():
                    end = _parse_date_flexible(str(params.get("end")))
            except Exception:
                start = None
                end = None

            def _df_for(key: str, s_ts: Optional[int] = None, e_ts: Optional[int] = None) -> pd.DataFrame:
                try:
                    return self.storage.read_device_df(key, start_ts=s_ts, end_ts=e_ts)
                except Exception:
                    return pd.DataFrame()

            # Precompute DB-level range pushdown for explicit start/end.
            _range_start_ts: Optional[int] = None
            _range_end_ts: Optional[int] = None
            if start is not None:
                try:
                    _range_start_ts = int(pd.Timestamp(start).timestamp())
                except Exception:
                    _range_start_ts = None
            if end is not None:
                try:
                    _range_end_ts = int(pd.Timestamp(end).timestamp())
                except Exception:
                    _range_end_ts = None

            if view == "kwh":
                mode = str(params.get("mode") or "days")
                # Fast path: aggregate from the pre-built hourly_energy rollup
                # (far fewer rows than raw samples → fast even on a cold cache).
                # ?src=raw forces the legacy raw-sample path (for verification).
                _use_raw_src = str(params.get("src", "")).lower() == "raw"

                try:
                    if start is None and end is None and str(params.get("len") or "").strip():
                        try:
                            ln_kwh = float(params.get("len") or 24.0)
                        except Exception:
                            ln_kwh = 24.0
                        unit_kwh = str(params.get("unit") or "hours")
                        delta_kwh = pd.Timedelta(hours=ln_kwh)
                        if unit_kwh.startswith("min"):
                            delta_kwh = pd.Timedelta(minutes=ln_kwh)
                        elif unit_kwh.startswith("day"):
                            delta_kwh = pd.Timedelta(days=ln_kwh)
                        _kwh_preset = {"delta": delta_kwh}
                    else:
                        _kwh_preset = None
                except Exception:
                    _kwh_preset = None
                # 🔴 ONE window for the whole chart, not one per device.
                #
                # The preset ("last 30 days") used to be anchored on each
                # device's OWN newest row. A device that stopped reporting in
                # January therefore got the 30 days before ITS last row, and
                # the chart's axis became the union: nine months wide, with
                # the real 30 days squeezed into the right-hand quarter and a
                # lone block of ancient bars at the far left. Measured on a
                # real install: 784 buckets spanning 2026-01-13 to 2026-10-03
                # for a 30-day request, because two switches had 64 hours of
                # data from January and nothing since.
                #
                # The anchor stays the newest row rather than the wall clock
                # on purpose — a system that has been off for a day should
                # still show its last 30 days of data, not 30 days of
                # emptiness. It is now the newest row across the SELECTED
                # devices, so every series on one chart covers one period.
                # A device with nothing in that period simply has no bars,
                # which is the honest answer and makes "unplugged since
                # January" visible instead of smearing the axis.
                _preset_anchor_ts: Optional[int] = None
                if _kwh_preset is not None and _range_start_ts is None and _range_end_ts is None:
                    for _ak in dev_keys:
                        try:
                            _amt = self.storage.db.max_timestamp(_ak)
                        except Exception:
                            _amt = None
                        if _amt is not None and (_preset_anchor_ts is None or _amt > _preset_anchor_ts):
                            _preset_anchor_ts = int(_amt)

                labels: List[str] = []
                traces: List[Dict[str, Any]] = []
                diag: Dict[str, Any] = {
                    "requested_devices": dev_keys,
                    "counts": {},
                    "data": getattr(self.storage, "last_data_diag", {}),
                    "base_dir": str(getattr(self.storage, "base_dir", "")),
                }
                for k in dev_keys:
                    # Push time range into the DB query so we only pull relevant
                    # rows (huge speed win on slow disks / VMs).
                    _s_ts = _range_start_ts
                    _e_ts = _range_end_ts
                    if _s_ts is None and _e_ts is None and _preset_anchor_ts is not None:
                        _delta_s = int(_kwh_preset["delta"].total_seconds())
                        _s_ts = _preset_anchor_ts - _delta_s
                        _e_ts = _preset_anchor_ts
                    _hres = None if _use_raw_src else self._stats_series_hourly(k, _s_ts, _e_ts, mode)
                    if _hres is not None:
                        lbls, vals = _hres
                        diag["counts"][k] = len(lbls)
                    else:
                        df = _df_for(k, _s_ts, _e_ts)
                        if df is None or len(df) == 0:
                            diag["counts"][k] = 0
                            continue
                        diag["counts"][k] = int(len(df))
                        lbls, vals = self._stats_series(df, mode)
                    s = pd.Series(vals, index=[str(x) for x in lbls], dtype="float64")

                    idx = [str(x) for x in s.index.tolist()]
                    if not labels:
                        labels = idx
                    else:
                        all_lab = sorted(set(labels).union(idx))
                        labels = all_lab
                    name = dev_cfgs.get(k).name if k in dev_cfgs else k
                    traces.append({"key": k, "name": name, "series": s})

                # Net "meter behind meter": subtract each flagged child's kWh from
                # its parent's series, label-aligned onto the parent's own buckets
                # (never adding child-only buckets). Children outside the current
                # selection are fetched on demand so the parent is always net.
                if _submap:
                    _kwh_cache: Dict[str, "pd.Series"] = {tr["key"]: tr["series"] for tr in traces}

                    def _kwh_series_for(_k: str) -> "pd.Series":
                        if _k in _kwh_cache:
                            return _kwh_cache[_k]
                        _cs = _range_start_ts
                        _ce = _range_end_ts
                        if _cs is None and _ce is None and _preset_anchor_ts is not None:
                            # Same single window as the main series above —
                            # the netting children must cover the same period
                            # as the parent they are subtracted from.
                            _cs = _preset_anchor_ts - int(_kwh_preset["delta"].total_seconds())
                            _ce = _preset_anchor_ts
                        _hr = None if _use_raw_src else self._stats_series_hourly(_k, _cs, _ce, mode)
                        if _hr is not None:
                            _lb, _vv = _hr
                            _sv = pd.Series(_vv, index=[str(x) for x in _lb], dtype="float64")
                        else:
                            _df = _df_for(_k, _cs, _ce)
                            if _df is None or len(_df) == 0:
                                _sv = pd.Series(dtype="float64")
                            else:
                                _lb, _vv = self._stats_series(_df, mode)
                                _sv = pd.Series(_vv, index=[str(x) for x in _lb], dtype="float64")
                        _kwh_cache[_k] = _sv
                        return _sv

                    for _parent, _kids in _submap.items():
                        if _parent not in _kwh_cache:
                            continue
                        _base = _kwh_cache[_parent]
                        for _c in _kids:
                            _cs = _kwh_series_for(_c)
                            _base = _base.subtract(_cs.reindex(_base.index).fillna(0.0))
                        _kwh_cache[_parent] = _base
                    for tr in traces:
                        if tr["key"] in _kwh_cache:
                            tr["series"] = _kwh_cache[tr["key"]]

                out_traces: List[Dict[str, Any]] = []
                for tr in traces:
                    s = tr["series"]
                    y = []
                    for lab in labels:
                        try:
                            y.append(float(s.get(lab, 0.0)))
                        except Exception:
                            y.append(0.0)
                    out_traces.append({"key": tr["key"], "name": tr["name"], "y": y})

                # Parse bucket unit from mode ("hours" / "days" / "weeks" / "months" / "hours:24" …)
                _mode_s = str(mode or "days").lower().strip()
                unit = _mode_s.split(":", 1)[0].strip() if ":" in _mode_s else _mode_s

                # Total kWh per label bucket (sum across all devices)
                total_per_label: List[float] = []
                for i, _ in enumerate(labels):
                    s_tot = 0.0
                    for tr in out_traces:
                        try:
                            s_tot += float(tr["y"][i])
                        except Exception:
                            pass
                    total_per_label.append(s_tot)

                # CO2 (g) and price (EUR) aggregated per bucket, using db tables
                def _label_to_ts_range(lab: str, u: str):
                    """Return (start_ts, end_ts) seconds for a bucket label.
                    Labels are local time (Europe/Berlin) – localize before
                    getting the UTC POSIX timestamp."""
                    try:
                        if u == "hours":
                            t0 = pd.Timestamp(lab + ":00")
                            t1 = t0 + pd.Timedelta(hours=1)
                        elif u == "weeks":
                            # "YYYY-Wxx" → Monday of ISO week
                            yr, wk = lab.split("-W")
                            t0 = pd.Timestamp.fromisocalendar(int(yr), int(wk), 1)
                            t1 = t0 + pd.Timedelta(days=7)
                        elif u == "months":
                            t0 = pd.Timestamp(lab + "-01")
                            t1 = (t0 + pd.offsets.MonthBegin(1)).normalize() if False else (t0 + pd.DateOffset(months=1))
                        else:  # days
                            t0 = pd.Timestamp(lab).normalize()
                            t1 = t0 + pd.Timedelta(days=1)
                        try:
                            t0 = t0.tz_localize("Europe/Berlin", nonexistent="shift_forward", ambiguous="NaT")
                            t1 = t1.tz_localize("Europe/Berlin", nonexistent="shift_forward", ambiguous="NaT")
                        except Exception:
                            pass
                        return int(t0.timestamp()), int(t1.timestamp())
                    except Exception:
                        return None, None

                co2_intensity: List[Optional[float]] = [None] * len(labels)
                price_ct_kwh: List[Optional[float]] = [None] * len(labels)
                co2_zone = None
                price_zone = None
                co2_green_thr = 150.0
                co2_dirty_thr = 400.0
                # Include spot-price surcharges (grid fee, tax, VAT) – default on
                include_surcharges = str(params.get("include_surcharges", "1")).lower() not in {"0", "false", "no"}
                surcharge_markup_ct = 0.0
                vat_factor = 1.0
                try:
                    co2_cfg = getattr(self.cfg, "co2", None)
                    if co2_cfg and getattr(co2_cfg, "enabled", False):
                        co2_zone = str(getattr(co2_cfg, "bidding_zone", "DE_LU") or "DE_LU")
                        co2_green_thr = float(getattr(co2_cfg, "green_threshold_g_per_kwh", 150.0))
                        co2_dirty_thr = float(getattr(co2_cfg, "dirty_threshold_g_per_kwh", 400.0))
                except Exception:
                    co2_zone = None
                try:
                    spot_cfg = getattr(self.cfg, "spot_price", None)
                    if spot_cfg and getattr(spot_cfg, "enabled", False):
                        price_zone = str(getattr(spot_cfg, "bidding_zone", "DE-LU") or "DE-LU")
                        if include_surcharges:
                            try:
                                surcharge_markup_ct = float(spot_cfg.total_markup_ct())
                            except Exception:
                                surcharge_markup_ct = 0.0
                            if bool(getattr(spot_cfg, "include_vat", True)):
                                vat_factor = 1.19
                except Exception:
                    price_zone = None

                try:
                    ranges = [_label_to_ts_range(lab, unit) for lab in labels]
                    valid = [r for r in ranges if r[0] is not None]
                    if valid and (co2_zone or price_zone):
                        rng_start = min(r[0] for r in valid)
                        rng_end = max(r[1] for r in valid)
                        co2_df = None
                        price_df = None
                        try:
                            if co2_zone:
                                co2_df = self.storage.db.query_co2_intensity(co2_zone, rng_start, rng_end)
                        except Exception:
                            co2_df = None
                        try:
                            if price_zone:
                                price_df = self.storage.db.query_spot_prices(price_zone, rng_start, rng_end)
                        except Exception:
                            price_df = None

                        def _avg_in_range(df: "pd.DataFrame", col: str, ts_col: str, a: int, b: int):
                            if df is None or df.empty:
                                return None
                            try:
                                m = (df[ts_col] >= a) & (df[ts_col] < b)
                                sub = df.loc[m, col]
                                if sub.empty:
                                    return None
                                v = float(sub.mean())
                                return v if v == v else None
                            except Exception:
                                return None

                        for i, (a, b) in enumerate(ranges):
                            if a is None:
                                continue
                            if co2_df is not None:
                                avg_g = _avg_in_range(co2_df, "intensity_g_per_kwh", "hour_ts", a, b)
                                if avg_g is not None:
                                    co2_intensity[i] = round(avg_g, 1)
                            if price_df is not None:
                                avg_eur_mwh = _avg_in_range(price_df, "price_eur_mwh", "slot_ts", a, b)
                                if avg_eur_mwh is not None:
                                    # Spot wholesale ct/kWh (gross) incl. surcharges + VAT if configured
                                    base_ct = avg_eur_mwh * 0.1  # €/MWh → ct/kWh
                                    final_ct = (base_ct + surcharge_markup_ct) * vat_factor
                                    price_ct_kwh[i] = round(final_ct, 2)
                except Exception:
                    pass

                _mode_lbl = _t(lang, "plots.mode." + str(mode))
                if _mode_lbl == "plots.mode." + str(mode):
                    _mode_lbl = str(mode)
                title = f"{_t(lang, 'web.unit.kwh')} \u2022 {_mode_lbl}"
                # Fixed tariff price (€/kWh, gross) from PricingConfig
                fixed_ct_kwh: Optional[float] = None
                try:
                    pricing_cfg = getattr(self.cfg, "pricing", None)
                    if pricing_cfg is not None:
                        p_eur = float(getattr(pricing_cfg, "electricity_price_eur_per_kwh", 0.0) or 0.0)
                        incl_vat = bool(getattr(pricing_cfg, "price_includes_vat", True))
                        vat_enabled = bool(getattr(pricing_cfg, "vat_enabled", True))
                        vat_pct = float(getattr(pricing_cfg, "vat_rate_percent", 19.0) or 19.0)
                        # Normalize to gross ct/kWh
                        if not incl_vat and vat_enabled:
                            p_eur = p_eur * (1.0 + vat_pct / 100.0)
                        fixed_ct_kwh = round(p_eur * 100.0, 3) if p_eur > 0 else None
                except Exception:
                    fixed_ct_kwh = None

                # Feed-in tariff (ct/kWh): exported energy (a bucket with negative
                # kWh, i.e. a signed grid meter feeding in) is credited at the
                # feed-in tariff — NOT the consumer price — and emits no CO₂.
                _solar_pl = getattr(self.cfg, "solar", None)
                _feed_ct = (float(_solar_pl.effective_feed_in_for_date(date.today())) * 100.0
                            if _solar_pl is not None else 8.2)
                # Per-bucket feed-in rate: a scheduled feed-in change only affects
                # buckets on/after its start date — older buckets keep the old
                # tariff (mirrors the per-day import pricing). Uses each bucket's
                # own local date; falls back to the flat current rate on error.
                _feed_ct_arr = None
                if _solar_pl is not None:
                    try:
                        from datetime import datetime as _dtm_fi
                        _tz_fi = ZoneInfo("Europe/Berlin")
                        _feed_ct_arr = []
                        for _rg_fi in ranges:
                            _bts_fi = _rg_fi[0] if _rg_fi else None
                            if _bts_fi:
                                _d_fi = _dtm_fi.fromtimestamp(int(_bts_fi), _tz_fi).date()
                                _feed_ct_arr.append(
                                    float(_solar_pl.effective_feed_in_for_date(_d_fi)) * 100.0)
                            else:
                                _feed_ct_arr.append(_feed_ct)
                    except Exception:
                        _feed_ct_arr = None

                # Battery/PV-aware owner pricing: energy an owner circuit drew
                # from the battery or directly from PV in a bucket was NOT bought
                # from the grid, so it must not be priced at the full tariff.
                # `_grid_share_b[i]` = fraction of that bucket's load served by the
                # grid (a battery night ⇒ ~0). Applied to owner devices only; the
                # grid meter keeps its real import/feed-in position and tenant
                # circuits always pay the full tariff.
                _grid_share_b = None
                try:
                    from shelly_analyzer.services.energy_balance import compute_grid_cost_share
                    _grid_share_b = compute_grid_cost_share(self.storage.db, self.cfg, ranges)
                except Exception:
                    _grid_share_b = None
                _grid_dev_key_p = ""
                if _solar_pl:
                    _grid_dev_key_p = (str(getattr(_solar_pl, "grid_meter_device_key", "") or "")
                                       or str(getattr(_solar_pl, "pv_meter_device_key", "") or ""))
                _tenant_keys_p = set()
                _tcfg_p = getattr(self.cfg, "tenant", None)
                if _tcfg_p is not None and getattr(_tcfg_p, "enabled", False):
                    for _td in (getattr(_tcfg_p, "tenants", []) or []):
                        for _tk in (getattr(_td, "device_keys", []) or []):
                            _tenant_keys_p.add(str(_tk))

                # Per-device CO₂ on the one-bus supply chain: every consumer
                # bucket is the sum of its hours × the house mix of that hour
                # (grid / direct PV / battery), owner and tenant alike; the grid
                # meter's import stays at the grid mix. Hour-exact, so a bucket's
                # g/kWh is the load-weighted mix, not an average of averages.
                _co2_chain_p = None
                _co2_hourly_p: Dict[str, Dict[int, float]] = {}
                if co2_zone and ranges:
                    try:
                        from shelly_analyzer.services.energy_balance import (
                            build_supply_chain as _bsc_p, consumer_hourly as _ch_p,
                            _series_map as _sm_p, device_role as _dr_p)
                        _valid_p = [(a, b) for (a, b) in ranges if a is not None and b is not None]
                        if _valid_p:
                            _lo_p = min(a for a, b in _valid_p)
                            _hi_p = max(b for a, b in _valid_p)
                            _imap_p: Dict[int, float] = {}
                            try:
                                _dfc_p = self.storage.db.query_co2_intensity(co2_zone, _lo_p, _hi_p)
                                if _dfc_p is not None and not _dfc_p.empty:
                                    for _h, _v in zip(_dfc_p["hour_ts"], pd.to_numeric(_dfc_p["intensity_g_per_kwh"], errors="coerce")):
                                        if _v == _v and _v > 0:
                                            _imap_p[int(_h)] = float(_v)
                            except Exception:
                                pass
                            _fb_p = float(getattr(getattr(self.cfg, "pricing", None), "co2_intensity_g_per_kwh", 380.0) or 380.0)
                            _co2_chain_p = _bsc_p(self.storage.db, self.cfg, _lo_p, _hi_p, _imap_p, _fb_p)
                            for tr in out_traces:
                                _k_p = str(tr.get("key", ""))
                                if _submap:
                                    _co2_hourly_p[_k_p] = _ch_p(self.storage.db, self.cfg, _k_p, _lo_p, _hi_p)
                                else:
                                    _co2_hourly_p[_k_p] = _sm_p(self.storage.db, _k_p, _lo_p, _hi_p)
                    except Exception:
                        logger.debug("plots co2 chain failed", exc_info=True)
                        _co2_chain_p = None

                # Per-device CO2 (g) and price (EUR) aggregations
                co2_per_device: List[Dict[str, Any]] = []
                price_per_device: List[Dict[str, Any]] = []
                for tr in out_traces:
                    y_dev = tr.get("y") or []
                    _dkey = str(tr.get("key", ""))
                    _is_grid_dev = bool(_grid_dev_key_p) and _dkey == _grid_dev_key_p
                    _is_tenant_dev = _dkey in _tenant_keys_p
                    # Only owner circuits get the solar/battery discount; grid meter
                    # and tenant keep the full market/tariff price.
                    _owner_priced = (_grid_share_b is not None
                                     and not _is_grid_dev and not _is_tenant_dev)
                    _chain_gk = None
                    if _co2_chain_p is not None and _dkey in _co2_hourly_p:
                        _role_p = _dr_p(self.cfg, _dkey)
                        _chain_gk = _co2_chain_p.bucket_grams_kwh(
                            _co2_hourly_p[_dkey], ranges,
                            grid_only=_role_p in ("grid", "pv", "battery"), role=_role_p)
                    g_arr: List[Optional[float]] = []
                    gi_arr: List[Optional[float]] = []
                    eur_arr: List[Optional[float]] = []
                    fixed_eur_arr: List[Optional[float]] = []
                    for i in range(len(labels)):
                        try:
                            kwh_dev = float(y_dev[i]) if i < len(y_dev) else 0.0
                        except Exception:
                            kwh_dev = 0.0
                        gi = co2_intensity[i] if i < len(co2_intensity) else None
                        ci = price_ct_kwh[i] if i < len(price_ct_kwh) else None
                        # CO₂: only consumed (positive) energy counts; feed-in = 0 g.
                        _kwh_co2 = kwh_dev if kwh_dev > 0 else 0.0
                        if _chain_gk is not None and i < len(_chain_gk) and _chain_gk[i][0] is not None:
                            _g_b, _k_b = _chain_gk[i]
                            g_arr.append(_g_b)
                            gi_arr.append(round(_g_b / _k_b, 1) if _k_b and _k_b > 0 else gi)
                        else:
                            gi_arr.append(gi)
                            g_arr.append(round(gi * _kwh_co2, 1) if gi is not None else None)
                        if kwh_dev < 0:
                            # Export → credit at the FIXED feed-in tariff (negative
                            # € = revenue). There is no dynamic/spot feed-in rate,
                            # so the dynamic trace stays empty for export — only the
                            # fixed feed-in value is shown.
                            eur_arr.append(None)
                            _rate_ct = (_feed_ct_arr[i] if (_feed_ct_arr is not None
                                        and i < len(_feed_ct_arr)) else _feed_ct)
                            fixed_eur_arr.append(round(_rate_ct * kwh_dev / 100.0, 2))
                        else:
                            # Owner consumption is discounted by the grid-served
                            # share of the bucket (battery/PV = 0 cost).
                            _shr = 1.0
                            if _owner_priced and i < len(_grid_share_b):
                                _shr = float(_grid_share_b[i])
                            _ci_eff = (ci * _shr) if ci is not None else None
                            _fx_eff = (fixed_ct_kwh * _shr) if fixed_ct_kwh is not None else None
                            # ct/kWh × kWh / 100 = €
                            eur_arr.append(round(_ci_eff * kwh_dev / 100.0, 2) if _ci_eff is not None else None)
                            fixed_eur_arr.append(round(_fx_eff * kwh_dev / 100.0, 2)
                                                 if _fx_eff is not None else None)
                    co2_per_device.append({"key": tr["key"], "name": tr["name"],
                                           "g": g_arr, "gi": gi_arr})
                    price_per_device.append({"key": tr["key"], "name": tr["name"], "eur": eur_arr, "eur_fixed": fixed_eur_arr})

                return {
                    "ok": True, "view": "kwh",
                    "labels": labels, "traces": out_traces,
                    "total_kwh": total_per_label,
                    "co2_intensity_g_per_kwh": co2_intensity,
                    "co2_house_intensity_g_per_kwh": (_co2_chain_p.bucket_intensity(ranges)
                                                      if (_co2_chain_p is not None and _co2_chain_p.has_supply)
                                                      else None),
                    "co2_green_thr": co2_green_thr, "co2_dirty_thr": co2_dirty_thr,
                    "co2_per_device": co2_per_device,
                    "price_ct_kwh": price_ct_kwh,
                    "price_fixed_ct_kwh": fixed_ct_kwh,
                    "feed_in_ct": round(_feed_ct, 2),
                    "price_per_device": price_per_device,
                    "price_surcharges_included": include_surcharges and (surcharge_markup_ct > 0 or vat_factor != 1.0),
                    "price_surcharge_ct": round(surcharge_markup_ct, 3),
                    "price_vat_pct": round((vat_factor - 1.0) * 100, 0),
                    "co2_zone": co2_zone, "price_zone": price_zone,
                    "unit": unit, "title": title, "diag": diag,
                    # Per-bucket solar share (0..1) and the tenant device keys, so
                    # the Plots view can colour a tenant series green (PV-covered)
                    # vs red (from the grid) over time — same signal as the Live
                    # tenant sparkline. solar_share = 1 − the grid-served share.
                    "solar_share": ([round(max(0.0, min(1.0, 1.0 - float(g))), 3)
                                     for g in _grid_share_b]
                                    if _grid_share_b is not None else None),
                    "tenant_keys": sorted(_tenant_keys_p),
                }

            # timeseries
            metric = str(params.get("metric") or "W").upper().strip()
            metric_norm = metric
            metric_label = {'W':'W','V':'V','A':'A','VAR':'VAR','Q':'VAR','COSPHI':'cos \u03c6','PF':'cos \u03c6','POWERFACTOR':'cos \u03c6'}.get(metric_norm, metric_norm)

            series = str(params.get("series") or "total").lower().strip()
            series_mode = 'phases' if series.startswith('phase') else 'total'

            try:
                ln = float(params.get("len") or 24.0)
            except Exception:
                ln = 24.0
            unit_ts = str(params.get("unit") or "hours")
            delta = pd.Timedelta(hours=ln)
            if unit_ts.startswith("min"):
                delta = pd.Timedelta(minutes=ln)
            elif unit_ts.startswith("day"):
                delta = pd.Timedelta(days=ln)

            out_devs: List[Dict[str, Any]] = []
            diag_ts: Dict[str, Any] = {
                "requested_devices": dev_keys,
                "counts": {},
                "data": getattr(self.storage, "last_data_diag", {}),
                "base_dir": str(getattr(self.storage, "base_dir", "")),
            }
            _delta_s = int(delta.total_seconds())
            for k in dev_keys:
                _s_ts = _range_start_ts
                _e_ts = _range_end_ts
                if _s_ts is None and _e_ts is None:
                    try:
                        _max_ts = self.storage.db.max_timestamp(k)
                        if _max_ts is not None:
                            _s_ts = _max_ts - _delta_s
                            _e_ts = _max_ts
                    except Exception:
                        pass
                df = _df_for(k, _s_ts, _e_ts)
                if df is None or len(df) == 0:
                    diag_ts["counts"][k] = 0
                    continue
                diag_ts["counts"][k] = int(len(df))
                dff = df

                s_total, ylab = self._wva_series(dff, metric)
                phases = self._wva_phase_series(dff, metric)
                try:
                    if not isinstance(s_total.index, pd.DatetimeIndex) and 'timestamp' in dff.columns:
                        ts_idx = pd.to_datetime(dff['timestamp'], errors='coerce')
                        s_total = pd.Series(pd.to_numeric(s_total, errors='coerce').to_numpy(), index=pd.DatetimeIndex(ts_idx)).dropna().sort_index()
                        if s_total.index.has_duplicates:
                            s_total = s_total.groupby(level=0).mean()
                    if isinstance(phases, dict) and phases and 'timestamp' in dff.columns:
                        ts_idx = pd.DatetimeIndex(pd.to_datetime(dff['timestamp'], errors='coerce'))
                        msk = ~pd.isna(ts_idx)
                        for kk in list(phases.keys()):
                            try:
                                ps = phases.get(kk)
                                if ps is None:
                                    continue
                                if not isinstance(ps.index, pd.DatetimeIndex):
                                    ps = pd.Series(pd.to_numeric(ps, errors='coerce').to_numpy(), index=ts_idx)
                                ps = ps[msk].dropna().sort_index()
                                if ps.index.has_duplicates:
                                    ps = ps.groupby(level=0).mean()
                                phases[kk] = ps
                            except Exception:
                                continue
                except Exception:
                    phases = {}

                try:
                    if int(getattr(dev_cfgs.get(k), "phases", 3) or 3) <= 1:
                        phases = {"L1": phases.get("L1")} if ("L1" in phases) else {}
                except Exception:
                    pass

                def _downsample(s: pd.Series) -> pd.Series:
                    try:
                        if len(s) <= 2500:
                            return s
                        span = (s.index.max() - s.index.min()) if len(s) else pd.Timedelta(hours=0)
                        rule = "1min"
                        if span > pd.Timedelta(days=14):
                            rule = "30min"
                        elif span > pd.Timedelta(days=3):
                            rule = "10min"
                        elif span > pd.Timedelta(hours=12):
                            rule = "2min"
                        return s.resample(rule).mean().dropna()
                    except Exception:
                        return s

                s_total = _downsample(s_total)
                _idx = pd.to_datetime(getattr(s_total, "index", []), errors="coerce")

                def _iso_ts(x: Any) -> str:
                    try:
                        if x is pd.NaT or x != x:
                            return ""
                        ts_v = pd.Timestamp(x)
                        try:
                            return ts_v.to_pydatetime(warn=False).isoformat()
                        except TypeError:
                            try:
                                ts_v = ts_v.floor("us")
                            except Exception:
                                pass
                            return ts_v.isoformat()
                    except Exception:
                        return ""

                xs = [_iso_ts(x) for x in _idx]
                ys = [float(v) if v == v else 0.0 for v in s_total.values.tolist()]
                dev_name = dev_cfgs.get(k).name if k in dev_cfgs else k
                out_d: Dict[str, Any] = {"key": k, "name": dev_name, "x": xs, "y": ys}
                if series_mode == "phases":
                    try:
                        out_d.pop("y", None)
                    except Exception:
                        pass
                try:
                    out_d["mapping"] = str(self._last_wva_mapping_text)
                except Exception:
                    out_d["mapping"] = ""
                if phases:
                    ph_out: Dict[str, Any] = {}
                    for pk, ps in phases.items():
                        ps = _downsample(ps)
                        ph_out[pk] = {
                            "x": [_iso_ts(x) for x in pd.to_datetime(getattr(ps, "index", []), errors="coerce")],
                            "y": [float(v) if v == v else 0.0 for v in ps.values.tolist()],
                        }
                    if series_mode == "phases":
                        out_d["phases"] = ph_out
                out_devs.append(out_d)

            # Net "meter behind meter": for the power-over-time total (W) view,
            # subtract each flagged child's series from its parent's, aligned by
            # nearest timestamp. Only meaningful for power totals \u2014 voltages,
            # currents etc. are never netted. Fully guarded: any failure leaves
            # the gross series untouched.
            if _submap and series_mode == "total" and metric_norm == "W":
                try:
                    _by_ts = {d["key"]: d for d in out_devs}

                    def _ts_series_for(_k: str) -> "pd.Series":
                        _d = _by_ts.get(_k)
                        if _d is not None:
                            _ix = pd.to_datetime(_d.get("x") or [], errors="coerce")
                            return pd.Series(_d.get("y") or [], index=_ix).dropna().sort_index()
                        _s2 = _range_start_ts
                        _e2 = _range_end_ts
                        if _s2 is None and _e2 is None:
                            try:
                                _mt = self.storage.db.max_timestamp(_k)
                                if _mt is not None:
                                    _s2 = _mt - _delta_s
                                    _e2 = _mt
                            except Exception:
                                pass
                        _df = _df_for(_k, _s2, _e2)
                        if _df is None or len(_df) == 0:
                            return pd.Series(dtype="float64")
                        _st, _ = self._wva_series(_df, metric)
                        if not isinstance(_st.index, pd.DatetimeIndex) and "timestamp" in _df.columns:
                            _st = pd.Series(
                                pd.to_numeric(_st, errors="coerce").to_numpy(),
                                index=pd.DatetimeIndex(pd.to_datetime(_df["timestamp"], errors="coerce")),
                            ).dropna().sort_index()
                        return _downsample(_st)

                    for _parent, _kids in _submap.items():
                        _pd = _by_ts.get(_parent)
                        if _pd is None:
                            continue
                        _base = _ts_series_for(_parent)
                        if _base.empty:
                            continue
                        for _c in _kids:
                            _cs = _ts_series_for(_c)
                            if _cs.empty:
                                continue
                            _aligned = _cs.reindex(_base.index, method="nearest",
                                                   tolerance=pd.Timedelta("180s")).fillna(0.0)
                            _base = _base.subtract(_aligned)
                        _pd["y"] = [float(v) if v == v else 0.0 for v in _base.values.tolist()]
                        _pd["net_of_children"] = list(_kids)
                except Exception:
                    pass

            title = f"{metric_label} \u2022 {ln:g} {unit_ts}"
            return {"ok": True, "view": "timeseries", "metric": metric, "metric_label": metric_label, "series": series_mode, "devices": out_devs, "title": title, "diag": diag_ts}
        except Exception as e:
            return {"ok": False, "error": str(e)}
