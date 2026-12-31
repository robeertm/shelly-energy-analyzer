"""Background service manager for the Flask web app.

Starts and manages all background services (live polling, scheduler, MQTT,
InfluxDB export, auto-sync, alert notifications) alongside the Flask server.
"""
from __future__ import annotations

import json
import logging
import math
import re
import threading
import time
import urllib.parse
import urllib.request
import urllib.error
from datetime import datetime, date, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from shelly_analyzer.i18n import (format_datetime_local, format_number_local,
                                  month_name_local, normalize_lang,
                                  weekday_name_local, weekday_names_local,
                                  t as _t)
from shelly_analyzer.io.config import AppConfig
from shelly_analyzer.io.storage import Storage
from shelly_analyzer.services.webdash import LivePoint, LiveStateStore

logger = logging.getLogger(__name__)

# How often the Live-tab buffer is snapshotted to data/runtime/live_history.json.gz.
# Stops and updates write a final snapshot of their own, so this only bounds
# what a hard kill can lose from the restart cache (never database history).
LIVE_HISTORY_SAVE_SECONDS = 300.0


def live_history_path(out_dir: "Path") -> "Path":
    return Path(out_dir) / "data" / "runtime" / "live_history.json.gz"


def legacy_live_history_path(out_dir: "Path") -> "Path":
    """Uncompressed format-1 file written up to 17.10.4; still read once."""
    return Path(out_dir) / "data" / "runtime" / "live_history.json"


def remove_orphaned_live_history_tmp(out_dir: "Path", older_than_s: float = 3600.0) -> int:
    """Delete half-written snapshots a crash left behind.

    ``dump_to_path`` writes to ``.live_history.<random>.tmp`` and renames it;
    a kill in between leaves the temporary file, and nothing ever removed it
    (a 6 MB one from months before was found on a running installation). A
    save takes seconds, so a file older than an hour belongs to no save in
    progress. Returns the number of files removed."""
    runtime = Path(out_dir) / "data" / "runtime"
    removed = 0
    try:
        now = time.time()
        for p in runtime.glob(".live_history.*.tmp"):
            try:
                if p.is_file() and now - p.stat().st_mtime > older_than_s:
                    p.unlink()
                    removed += 1
            except OSError:
                pass
    except OSError:
        pass
    if removed:
        logger.info("Removed %d orphaned live-history temp file(s)", removed)
    return removed


class BackgroundServiceManager:
    """Manages all background services that run alongside Flask."""

    def __init__(
        self,
        cfg: AppConfig,
        storage: Storage,
        live_store: LiveStateStore,
        *,
        out_dir: Path,
        on_action: Optional[Callable] = None,
    ) -> None:
        self.cfg = cfg
        self.storage = storage
        self.live_store = live_store
        self.out_dir = out_dir
        self.on_action = on_action

        self._live_poller = None
        self._scheduler = None
        self._auto_scheduler = None
        self._mqtt_publisher = None
        self._influxdb_exporter = None
        self._co2_fetcher = None
        self._co2_forecaster = None
        self._spot_fetcher = None
        self._pv_source = None
        self._feed_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._autosync_thread: Optional[threading.Thread] = None

        # Latest result from the periodic GitHub update check. Written by the
        # update-check thread, read by /api/updates/cached for the Live-tab
        # banner. None means "not checked yet".
        self._update_check_state: Optional[Dict[str, Any]] = None
        self._update_check_thread: Optional[threading.Thread] = None

        # Today kWh tracking per device (trapezoid integration of power samples)
        # state[device_key] = {"date": date, "kwh": float, "last_ts": int, "last_p": float}
        self._today_state: Dict[str, Dict[str, Any]] = {}
        self._today_kwh_lock = threading.Lock()

        # Minute history for switches/plugs (no EMData): written from the live
        # feed. Created on first use and kept across hot reloads.
        self._live_history_rec: Optional[Any] = None
        self._live_history_rec_lock = threading.Lock()

        # NILM (non-intrusive load monitoring) transition learners per device
        self._nilm_learners: Dict[str, Any] = {}
        self._nilm_last_cluster_ts: float = 0.0
        self._nilm_cluster_interval: float = 300.0  # re-cluster every 5 min

        # Alert rule evaluation state: {rule_id: {start_ts, triggered, last_trigger_ts}}
        self._alert_state: Dict[str, Dict[str, Any]] = {}
        # Summary scheduling thread
        self._summary_thread: Optional[threading.Thread] = None
        self._summary_last_daily: str = ""   # YYYY-MM-DD
        self._summary_last_monthly: str = ""  # YYYY-MM

    def start_all(self) -> None:
        """Start all enabled background services."""
        # A fresh stop signal per start. Clearing the old one let a thread
        # that was busy (the live feed waits in queue.get, not on the event)
        # miss the stop of a reload, so every device save left one more
        # thread running (issue #23 follow-up). Threads capture the event
        # they were started with.
        self._stop_event = threading.Event()
        self._init_nilm_learners()
        self._start_live_poller()
        self._start_scheduler()
        self._start_auto_scheduler()
        self._start_mqtt()
        self._start_influxdb()
        self._start_autosync()
        self._start_co2_fetcher()
        self._start_co2_forecaster()
        self._start_spot_fetcher()
        self._start_pv_source()
        self._start_urdb_refresh()
        self._start_summary_scheduler()
        self._start_update_checker()
        self._start_live_history_saver()
        self._write_runtime_devices_meta()
        logger.info("All background services started")

    def stop_all(self) -> None:
        """Gracefully stop all background services."""
        self._stop_event.set()
        if self._live_poller:
            try:
                self._live_poller.stop()
            except Exception:
                pass
        if self._scheduler:
            try:
                self._scheduler.stop()
            except Exception:
                pass
        if self._auto_scheduler:
            try:
                self._auto_scheduler.stop()
            except Exception:
                pass
        if self._mqtt_publisher:
            try:
                self._mqtt_publisher.stop()
            except Exception:
                pass
        if self._influxdb_exporter:
            try:
                self._influxdb_exporter.stop()
            except Exception:
                pass
        if self._co2_fetcher:
            try:
                self._co2_fetcher.stop()
            except Exception:
                pass
        if self._co2_forecaster:
            try:
                self._co2_forecaster.stop()
            except Exception:
                pass
        if self._spot_fetcher:
            try:
                self._spot_fetcher.stop()
            except Exception:
                pass
        if self._pv_source:
            try:
                self._pv_source.stop()
            except Exception:
                pass
        # Flush NILM state so nothing learned is lost on shutdown/reload
        for lrn in self._nilm_learners.values():
            try:
                lrn.flush()
            except Exception:
                pass
        # Switches/plugs: write the minute that is still open.
        self._flush_switch_history()
        # Final live-history snapshot so an in-app update or clean shutdown
        # captures everything the periodic saver may have missed.
        try:
            self._save_live_history()
        except Exception as e:
            logger.debug("Final live-history save failed: %s", e)
        logger.info("All background services stopped")

    def reload(self, cfg: AppConfig) -> None:
        """Hot-reload configuration."""
        self.cfg = cfg
        # Restart services that depend on config
        self.stop_all()
        self.start_all()

    # ── Live Polling ───────────────────────────────────────────────────

    def _start_live_poller(self) -> None:
        """Start multi-device live polling and feed into LiveStateStore."""
        if not self.cfg.devices:
            logger.info("No devices configured, skipping live poller")
            return

        try:
            from shelly_analyzer.services.live import MultiLivePoller, DemoMultiLivePoller

            # Demo devices have no reachable host (``demo://…``); polling them
            # over HTTP yields nothing but timeouts, so the live view stays
            # empty forever. Route those to the generator instead.
            devices = list(self.cfg.devices)
            demo_devices = [d for d in devices
                            if str(getattr(d, "host", "")).startswith("demo://")]
            if demo_devices and len(demo_devices) == len(devices):
                self._live_poller = DemoMultiLivePoller(
                    devices=devices,
                    demo_cfg=self.cfg.demo,
                    poll_seconds=float(self.cfg.ui.live_poll_seconds),
                )
            else:
                self._live_poller = MultiLivePoller(
                    devices=devices,
                    download_cfg=self.cfg.download,
                    poll_seconds=float(self.cfg.ui.live_poll_seconds),
                )
            self._live_poller.start()

            # Start feed thread: reads from poller queue and feeds LiveStateStore.
            # It gets its own poller and stop signal: after a reload the old
            # thread must end, not start draining the new poller as well.
            self._feed_thread = threading.Thread(
                target=self._feed_loop, args=(self._live_poller, self._stop_event),
                name="LiveFeed", daemon=True)
            self._feed_thread.start()
            logger.info("Live poller started for %d devices", len(self.cfg.devices))
        except Exception as e:
            logger.error("Failed to start live poller: %s", e)

    def _feed_loop(self, poller: Any = None, stop: Optional[threading.Event] = None) -> None:
        """Drain live samples from poller queue into LiveStateStore."""
        import queue
        if poller is None:
            poller = self._live_poller
        if stop is None:
            stop = self._stop_event
        from datetime import datetime, date as _date

        # Cache the effective price per date so we both honor the tariff schedule
        # and pick up config hot-reloads without an app restart.
        _price_cache: Dict[_date, float] = {}

        def _price_for(day: _date) -> float:
            p = _price_cache.get(day)
            if p is not None:
                return p
            try:
                p = float(self.cfg.pricing.effective_pricing_for_date(day).unit_price_gross())
            except Exception:
                p = float(getattr(self.cfg.pricing, "electricity_price_eur_per_kwh", 0.30) or 0.30)
            _price_cache[day] = p
            # Keep cache small: only today + yesterday are ever needed.
            if len(_price_cache) > 4:
                for old in list(_price_cache.keys()):
                    if old != day:
                        _price_cache.pop(old, None)
            return p

        while not stop.is_set():
            try:
                sample = poller.samples.get(timeout=1.0)
            except queue.Empty:
                continue
            except Exception:
                break

            try:
                p = sample.power_w or {}
                v = sample.voltage_v or {}
                c = sample.current_a or {}
                r = sample.reactive_var or {}
                cp = sample.cosphi or {}
                f = sample.freq_hz or {}
                raw = sample.raw or {}

                # kWh-today: trapezoidal integration of power_w.total since start
                # of local day. Reset accumulator at midnight.
                ts_i = int(sample.ts or time.time())
                _cf = self._comp_factor(sample.device_key)
                power_total = float(p.get("total", 0) or 0) * _cf
                kwh_today = self._accumulate_today_kwh(sample.device_key, ts_i, power_total)
                cost_today = kwh_today * _price_for(datetime.fromtimestamp(ts_i).date())
                # Feed NILM learner
                self._observe_nilm(sample.device_key, ts_i, power_total)

                point = LivePoint(
                    ts=int(sample.ts or time.time()),
                    power_total_w=power_total,
                    va=float(v.get("a", 0) or 0),
                    vb=float(v.get("b", 0) or 0),
                    vc=float(v.get("c", 0) or 0),
                    ia=float(c.get("a", 0) or 0),
                    ib=float(c.get("b", 0) or 0),
                    ic=float(c.get("c", 0) or 0),
                    pa=float(p.get("a", 0) or 0) * _cf,
                    pb=float(p.get("b", 0) or 0) * _cf,
                    pc=float(p.get("c", 0) or 0) * _cf,
                    q_total_var=float(r.get("total", 0) or 0),
                    qa=float(r.get("a", 0) or 0),
                    qb=float(r.get("b", 0) or 0),
                    qc=float(r.get("c", 0) or 0),
                    cosphi_total=float(cp.get("total", 0) or 0),
                    pfa=float(cp.get("a", 0) or 0),
                    pfb=float(cp.get("b", 0) or 0),
                    pfc=float(cp.get("c", 0) or 0),
                    kwh_today=kwh_today,
                    cost_today=cost_today,
                    freq_hz=float(f.get("total", 50) or 50),
                    i_n=float(raw.get("i_n", 0) or 0),
                    raw=raw,
                )
                self.live_store.update(sample.device_key, point)

                # Switches/plugs have no EMData history: write theirs from the
                # live feed (raw power, not the compensated one). A database
                # problem must never disturb MQTT or the alarms below.
                try:
                    self._record_switch_history(sample)
                except Exception:
                    logger.debug("Switch history record failed", exc_info=True)

                # Wire the MqttPublisher into the live feed: publish each sample
                # so Home Assistant MQTT auto-discovery actually receives data.
                if self._mqtt_publisher is not None:
                    try:
                        _dn = sample.device_key
                        for _d in (getattr(self.cfg, "devices", []) or []):
                            _k = _d.get("key") if isinstance(_d, dict) else getattr(_d, "key", None)
                            if _k == sample.device_key:
                                _nm = _d.get("name") if isinstance(_d, dict) else getattr(_d, "name", None)
                                _dn = _nm or sample.device_key
                                break
                        self._mqtt_publisher.publish_device_data(
                            sample.device_key, _dn,
                            {
                                "power_w": point.power_total_w,
                                "power_l1": point.pa, "power_l2": point.pb, "power_l3": point.pc,
                                "voltage_v": point.va,
                                "voltage_l1": point.va, "voltage_l2": point.vb, "voltage_l3": point.vc,
                                "current_a": (point.ia + point.ib + point.ic),
                                "current_l1": point.ia, "current_l2": point.ib, "current_l3": point.ic,
                                "energy_kwh": self._mqtt_energy_today(sample.device_key, point.kwh_today),
                                "freq_hz": point.freq_hz,
                                "cosphi": point.cosphi_total,
                                "co2_g_per_h": round((max(0.0, point.power_total_w) / 1000.0) * self._device_intensity_now(sample.device_key), 1),
                                "cost_eur_today": self._mqtt_daily_monotonic(
                                    sample.device_key + "::cost", round(point.cost_today, 2)),
                            },
                        )
                    except Exception:
                        logger.debug("MQTT publish_device_data failed", exc_info=True)

                if self._mqtt_publisher is not None:
                    try:
                        self._mqtt_publisher.publish_grid_data({
                            "spot_price_eur_kwh": self._current_spot_price(),
                            "spot_price_net_eur_kwh": self._current_spot_price_net(),
                            "tariff_price_eur_kwh": round(self._current_tariff_price(), 4),
                            "co2_intensity_g_per_kwh": round(
                                self._current_co2_intensity(), 1),
                            "co2_intensity_house_g_per_kwh": round(
                                float(self._house_intensity_now().get("intensity") or 0.0), 1),
                        })
                    except Exception:
                        logger.debug("MQTT publish_grid_data failed", exc_info=True)

                # Evaluate alert rules against this sample
                try:
                    self._alerts_process_sample(sample)
                except Exception:
                    pass
            except Exception as e:
                logger.debug("Feed loop error: %s", e)

    def _comp_factor(self, device_key: str) -> float:
        """Measurement-compensation factor for a device (1 + percent/100) at
        the *current* time. 0 % -> 1.0 -> no-op. With a calibration history,
        the latest history entry wins; without it, the legacy scalar applies."""
        try:
            for d in (self.cfg.devices or []):
                if d.key != device_key:
                    continue
                hist = getattr(d, "compensation_history", ()) or ()
                if hist:
                    last = hist[-1]
                    return 1.0 + float(getattr(last, "percent", 0.0) or 0.0) / 100.0
                return 1.0 + float(getattr(d, "compensation_percent", 0.0) or 0.0) / 100.0
        except Exception:
            pass
        return 1.0

    # ── Switch/plug history (no EMData) ─────────────────────────────────

    def _device_cfg(self, device_key: str) -> Any:
        """The configured device for a key (looked up each time: hot reload)."""
        for d in (getattr(self.cfg, "devices", None) or []):
            if (d.get("key") if isinstance(d, dict) else getattr(d, "key", None)) == device_key:
                return d
        return None

    def _records_switch_history(self, device_key: str) -> bool:
        from shelly_analyzer.services.live_history import records_history
        return records_history(self._device_cfg(device_key))

    def _switch_history_recorder(self) -> Optional[Any]:
        rec = self._live_history_rec
        if rec is not None:
            return rec
        db = getattr(getattr(self, "storage", None), "db", None)
        if db is None:
            return None
        with self._live_history_rec_lock:
            if self._live_history_rec is None:
                from shelly_analyzer.services.live_history import LiveHistoryRecorder
                self._live_history_rec = LiveHistoryRecorder(db)
            return self._live_history_rec

    def _record_switch_history(self, sample: Any) -> None:
        """Feed one live sample of a switch/plug into its minute history.

        Only real ``kind == "switch"`` devices (never meters, never demo hosts).
        The raw power goes in, not the compensated value: the calibration is
        applied when the history is read.
        """
        if not self._records_switch_history(sample.device_key):
            return
        rec = self._switch_history_recorder()
        if rec is None:
            return
        from shelly_analyzer.services.live_history import counter_wh_from_status
        p = sample.power_w or {}
        v = sample.voltage_v or {}
        c = sample.current_a or {}
        rec.observe(
            sample.device_key,
            int(sample.ts or time.time()),
            float(p.get("total", 0) or 0),
            float(v.get("a", 0) or 0),
            float(c.get("a", 0) or 0),
            counter_wh_from_status(sample.raw),
        )

    def _flush_switch_history(self) -> None:
        rec = self._live_history_rec
        if rec is None:
            return
        try:
            rec.flush()
        except Exception as e:
            logger.debug("Final switch-history flush failed: %s", e)

    def _mqtt_daily_monotonic(self, key: str, raw: float) -> float:
        """Clamp a daily-resetting cumulative value (energy or cost) so it is
        monotonic non-decreasing *within the local day*, resetting only at the
        calendar-day boundary.

        Daily totals only rise; the sole legitimate decrease is the midnight
        reset. Home Assistant's ``total_increasing`` treats *any* decrease as a
        meter reset and re-adds the whole accumulated value, double-counting it.
        v16.32.2 suppressed that with a value threshold (``raw < 0.05``), but
        small / intermittent loads (e.g. the boiler) momentarily report a
        near-zero daily figure mid-day, which the threshold mistook for the
        midnight reset -> the running high collapsed and the day was counted
        twice. We therefore reset strictly on a change of calendar day."""
        try:
            raw = float(raw)
        except (TypeError, ValueError):
            return raw
        store = getattr(self, "_daily_mono", None)
        if store is None:
            store = {}
            self._daily_mono = store
        today = date.today()
        rec = store.get(key)
        if rec is None:
            store[key] = (today, raw)
            return raw
        prev_date, hi = rec
        if prev_date != today:
            # New calendar day. Refuse to carry yesterday's high water mark
            # into today even if the upstream accumulator briefly returns a
            # stale value (see _accumulate_today_kwh midnight rollover). If
            # raw still looks like yesterday's running total (>= 50 % of the
            # prior high), suppress the publish by returning hi unchanged so
            # the upstream gets a chance to reset before we lock in a value.
            if hi > 0.05 and raw >= hi * 0.5:
                return hi
            store[key] = (today, raw)
            return raw
        if raw > hi:
            hi = raw
        store[key] = (today, hi)
        return hi

    def _mqtt_energy_today(self, device_key: str, raw: float) -> float:
        """Monotonic daily energy per device (see _mqtt_daily_monotonic)."""
        return self._mqtt_daily_monotonic(device_key, raw)

    def _load_today_baseline(self, device_key: str, day_start_ts: int) -> tuple:
        """Read already-imported kWh for *today* from the computed cache
        (same source as the Costs tab) so both show identical values.

        Falls back to the DB hourly table if computed data is unavailable.

        Returns (baseline_kwh, baseline_last_ts) where baseline_last_ts is the
        end of the latest data row we have, so live accumulation only
        starts after it (no double counting after a sync).
        """
        import pandas as pd

        # Primary: use computed DataFrame (same as Costs tab)
        try:
            dispatcher = getattr(self, "_dispatcher", None)
            if dispatcher is not None:
                cd = dispatcher.computed.get(device_key)
                if cd is not None and cd.df is not None and not cd.df.empty:
                    df = cd.df.copy()
                    if "timestamp" in df.columns and "energy_kwh" in df.columns:
                        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
                        df = df.dropna(subset=["timestamp"])
                        try:
                            if df["timestamp"].dt.tz is None:
                                df["timestamp"] = df["timestamp"].dt.tz_localize("UTC")
                            from datetime import datetime, timezone
                            local_tz = datetime.now().astimezone().tzinfo
                            df["timestamp"] = df["timestamp"].dt.tz_convert(local_tz)
                        except Exception:
                            pass
                        day_start_dt = pd.Timestamp.fromtimestamp(day_start_ts)
                        try:
                            day_start_dt = day_start_dt.tz_localize(df["timestamp"].dt.tz)
                        except Exception:
                            pass
                        mask = df["timestamp"] >= day_start_dt
                        ekwh = pd.to_numeric(df.loc[mask, "energy_kwh"], errors="coerce").fillna(0.0)
                        total = float(ekwh.sum())
                        if not df.loc[mask].empty:
                            last_ts = int(df.loc[mask, "timestamp"].max().timestamp())
                        else:
                            last_ts = int(day_start_ts)
                        return total, last_ts
        except Exception as e:
            logger.debug("Computed baseline lookup failed for %s: %s", device_key, e)

        # Fallback: DB hourly table
        try:
            db = getattr(self.storage, "db", None)
            if db is None:
                return 0.0, 0
            df = db.query_hourly(device_key, start_ts=int(day_start_ts), end_ts=int(time.time()))
            if df is None or df.empty:
                return 0.0, int(day_start_ts)
            total = float(df["kwh"].fillna(0).sum())
            last_hour = int(df["hour_ts"].max())
            last_end = last_hour + 3600
            return total, last_end
        except Exception as e:
            logger.debug("Baseline lookup failed for %s: %s", device_key, e)
            return 0.0, int(day_start_ts)

    def _load_today_baseline_recorded(self, device_key: str, day_start_ts: int) -> tuple:
        """Today's kWh a switch/plug already has in its history from an EARLIER
        run (its own minute rows), and where those rows end.

        Read straight from the samples at minute precision, never from the
        hourly roll-up: that one ends on the hour, which would switch the live
        accumulation off until the next hour. ``baseline_last_ts`` is the start
        of the last row; a row never holds energy after its own last sample, and
        a run that restarts inside that minute continues the row (the recorder
        keeps what was written), so nothing is counted twice.
        """
        import pandas as pd

        kwh, last_ts = 0.0, int(day_start_ts)
        try:
            db = self.storage.db
            df = db.query_samples(device_key, start_ts=int(day_start_ts), columns=["energy_kwh"])
            if df is not None and not df.empty and "energy_kwh" in df.columns:
                kwh = float(pd.to_numeric(df["energy_kwh"], errors="coerce").fillna(0.0).sum())
                # query_samples hands out UTC-naive timestamps; pandas reads those as UTC.
                last_ts = max(int(pd.Timestamp(df["timestamp"].max()).timestamp()), int(day_start_ts))
        except Exception as e:
            logger.debug("Switch baseline lookup failed for %s: %s", device_key, e)

        # What the previous run showed for today, restored with the persisted
        # live window. On the first start with a history it is the only record
        # of the day so far (the plug had no rows before), and it keeps the
        # value from dropping to zero when the app restarts for an update. It
        # already contains everything up to its own timestamp, so it replaces
        # the rows when it is the larger of the two and live accumulation
        # resumes after the later of the two timestamps: nothing is counted
        # twice either way.
        r_kwh, r_ts = self._restored_today_kwh(device_key, int(day_start_ts))
        if r_kwh > kwh:
            return r_kwh, max(r_ts, last_ts)
        return kwh, last_ts

    def _restored_today_kwh(self, device_key: str, day_start_ts: int) -> tuple:
        """(kWh today, timestamp) of the newest live point of a device if that
        point is from today — i.e. what the previous run last showed."""
        try:
            pts = self.live_store.latest_snapshot().get(device_key) or []
            if not pts:
                return 0.0, 0
            ts = int(pts[-1].get("ts") or 0)
            if ts < int(day_start_ts):
                return 0.0, 0
            return max(0.0, float(pts[-1].get("kwh_today") or 0.0)), ts
        except Exception as e:
            logger.debug("Restored kWh lookup failed for %s: %s", device_key, e)
            return 0.0, 0

    def _accumulate_today_kwh(self, device_key: str, ts: int, power_w: float) -> float:
        """Trapezoid-integrate power (W) samples into kWh for the current local day,
        starting from the DB baseline (already-synced hours of today).

        Resets automatically at local midnight. Returns total kWh for today.
        """
        from datetime import datetime

        ts_dt = datetime.fromtimestamp(int(ts))
        day = ts_dt.date()
        day_start = int(datetime(day.year, day.month, day.day).timestamp())

        # A switch/plug writes its own history from this very feed, so the live
        # sum already holds everything the history gets after start-up. Reading
        # the history back on the 10-minute refresh would drop part of it (the
        # rows lag behind the samples) or count it twice.
        recorded = self._records_switch_history(device_key)

        with self._today_kwh_lock:
            st = self._today_state.get(device_key)
            if not st or st.get("date") != day:
                # When we cross midnight while running, the DB baseline can still
                # contain hourly buckets that belong to yesterday's tail (hour rows
                # are timestamped at hour-start and the 23:00 row gets written
                # after the auto-sync that follows midnight). Treat the first hour
                # of a new day as zero-baseline; the periodic refresh will pick up
                # the real DB once today's 00:00 bucket is settled.
                live_rollover = (
                    st is not None
                    and st.get("date") is not None
                    and st.get("date") != day
                    and (ts_dt - datetime(day.year, day.month, day.day)).total_seconds() < 3600
                )
                if live_rollover:
                    base_kwh, base_last_ts = 0.0, day_start
                elif recorded:
                    base_kwh, base_last_ts = self._load_today_baseline_recorded(device_key, day_start)
                else:
                    base_kwh, base_last_ts = self._load_today_baseline(device_key, day_start)
                st = {
                    "date": day,
                    "base_kwh": float(base_kwh),
                    "base_last_ts": int(base_last_ts),
                    "live_kwh": 0.0,
                    "last_ts": None,
                    "last_p": None,
                    "baseline_refreshed_at": int(time.time()),
                }
                self._today_state[device_key] = st

            # Periodically refresh baseline from DB (after each auto-sync the DB has
            # grown; we must pick that up and reset live accumulator to avoid double counting).
            if not recorded and int(time.time()) - int(st.get("baseline_refreshed_at", 0)) > 600:
                base_kwh, base_last_ts = self._load_today_baseline(device_key, day_start)
                old_last = int(st.get("base_last_ts", 0))
                if int(base_last_ts) > old_last:
                    # DB advanced beyond where we were accumulating → drop overlapping live portion
                    st["base_kwh"] = float(base_kwh)
                    st["base_last_ts"] = int(base_last_ts)
                    st["live_kwh"] = 0.0
                    st["last_ts"] = None
                    st["last_p"] = None
                st["baseline_refreshed_at"] = int(time.time())

            base_last_ts = int(st.get("base_last_ts", day_start))

            # Only accumulate samples after the DB baseline end
            if int(ts) <= base_last_ts:
                st["last_ts"] = int(ts)
                st["last_p"] = float(power_w)
            else:
                last_ts = st.get("last_ts")
                last_p = st.get("last_p")
                # If previous sample was within the baseline window, restart from here
                if last_ts is None or last_p is None or int(last_ts) <= base_last_ts:
                    st["last_ts"] = int(ts)
                    st["last_p"] = float(power_w)
                else:
                    dt = float(int(ts) - int(last_ts))
                    if 0 < dt <= 300:
                        wh = (float(last_p) + float(power_w)) / 2.0 * (dt / 3600.0)
                        st["live_kwh"] = float(st.get("live_kwh", 0.0) or 0.0) + (wh / 1000.0)
                    st["last_ts"] = int(ts)
                    st["last_p"] = float(power_w)

            return float(st.get("base_kwh", 0.0) or 0.0) + float(st.get("live_kwh", 0.0) or 0.0)

    # ── NILM ───────────────────────────────────────────────────────────

    def _init_nilm_learners(self) -> None:
        """Create one TransitionLearner per 3-phase EM device; load persisted clusters."""
        try:
            from shelly_analyzer.services.appliance_detector import TransitionLearner
        except Exception as e:
            logger.debug("NILM disabled: %s", e)
            return
        runtime_dir = self.out_dir / "data" / "runtime" / "nilm"
        try:
            runtime_dir.mkdir(parents=True, exist_ok=True)
        except Exception:
            pass
        # Flush existing learners before replacing (e.g. after config reload)
        for lrn in list(self._nilm_learners.values()):
            try:
                lrn.flush()
            except Exception:
                pass
        self._nilm_learners = {}
        self._nilm_hints: Dict[str, str] = {}
        try:
            from shelly_analyzer.services.energy_balance import device_role as _nilm_role
        except Exception:
            _nilm_role = None
        _wb_key = str(getattr(getattr(self.cfg, "ev_charging", None), "wallbox_device_key", "") or "")
        for d in self.cfg.devices:
            # Only track 3-phase EM devices (switches have no meaningful NILM)
            if int(getattr(d, "phases", 3) or 3) < 3:
                continue
            if str(getattr(d, "kind", "em")) == "switch":
                continue
            # A supply meter (grid connection, PV, battery) steps with the
            # weather and the inverter, not with appliances — it produced
            # thousands of phantom "fans" a day.
            try:
                if _nilm_role is not None and _nilm_role(self.cfg, d.key) not in ("owner", "tenant"):
                    continue
            except Exception:
                pass
            self._nilm_hints[d.key] = (str(getattr(d, "name", "") or "") + " " + str(d.key)
                                       + (" wallbox" if d.key == _wb_key else "")).lower()
            try:
                persist = runtime_dir / f"{d.key}.json"
                self._nilm_learners[d.key] = TransitionLearner(
                    min_step_w=50.0,
                    max_clusters=20,
                    persist_path=persist,
                )
            except Exception as e:
                logger.debug("NILM learner init failed for %s: %s", d.key, e)
        # Seed store with persisted clusters immediately (so UI doesn't say "waiting")
        self._push_nilm_to_store()
        logger.info("NILM learners initialized for %d devices", len(self._nilm_learners))

    def _observe_nilm(self, device_key: str, ts: int, power_w: float) -> None:
        learner = self._nilm_learners.get(device_key)
        if learner is None:
            return
        try:
            learner.observe(device_key, float(ts), float(power_w))
        except Exception:
            pass
        # Periodically re-cluster and push to store
        now = time.time()
        if (now - self._nilm_last_cluster_ts) >= self._nilm_cluster_interval:
            self._nilm_last_cluster_ts = now
            self._push_nilm_to_store()

    def _push_nilm_to_store(self) -> None:
        try:
            all_clusters = []
            all_transitions: list = []
            total_trans = 0
            for dk, lrn in self._nilm_learners.items():
                try:
                    cls = lrn.cluster(device_hint=getattr(self, "_nilm_hints", {}).get(dk, ""))
                    # cluster() already saves when a save is due; the stop path
                    # flushes the rest (it used to write the file twice here,
                    # every five minutes).
                    trans_count = int(lrn.get_transition_count())
                    total_trans += trans_count
                    for c in cls:
                        all_clusters.append({
                            "matched_appliance": getattr(c, "matched_appliance", "") or "",
                            "count": int(getattr(c, "count", 0)),
                            "centroid_w": float(getattr(c, "centroid_w", 0.0)),
                            "std_w": float(getattr(c, "std_w", 0.0)),
                            "typical_hour": int(getattr(c, "typical_hour", 12)),
                            "avg_duration_min": float(getattr(c, "avg_duration_min", 0.0)),
                            "icon": getattr(c, "icon", "") or "🔌",
                            "label": getattr(c, "label", "") or "",
                            "device_key": dk,
                            "confidence": float(getattr(c, "confidence", 0.0) or 0.0),
                            "candidates": list(getattr(c, "candidates", []) or []),
                            "median_duration_min": getattr(c, "median_duration_min", None),
                            "paired": int(getattr(c, "paired", 0) or 0),
                            "runs_per_day": float(getattr(c, "runs_per_day", 0.0) or 0.0),
                            "night_share": float(getattr(c, "night_share", 0.0) or 0.0),
                            "hour_hist": list(getattr(c, "hour_hist", []) or []),
                        })
                    # Collect last 500 transitions for timeline/plots
                    with lrn._lock:
                        for tr in lrn._transitions[-500:]:
                            all_transitions.append({
                                "ts": tr.timestamp,
                                "device_key": tr.device_key,
                                "delta_w": round(tr.delta_w, 1),
                                "power_before": round(tr.power_before, 1),
                                "power_after": round(tr.power_after, 1),
                            })
                except Exception:
                    continue
            all_transitions.sort(key=lambda x: x["ts"], reverse=True)
            store = self.live_store
            if store is not None:
                store._nilm_clusters = all_clusters  # type: ignore[attr-defined]
                store._nilm_transition_count = total_trans  # type: ignore[attr-defined]
                store._nilm_transitions = all_transitions[:500]  # type: ignore[attr-defined]
                store._nilm_device_count = len(self._nilm_learners)  # type: ignore[attr-defined]
        except Exception as e:
            logger.debug("NILM push failed: %s", e)

    # ── Scheduler ──────────────────────────────────────────────────────

    def _start_scheduler(self) -> None:
        """Start the local device scheduler."""
        try:
            from shelly_analyzer.services.scheduler import LocalScheduler
            from shelly_analyzer.io.http import ShellyHttp, HttpConfig

            http_client = ShellyHttp(HttpConfig(
                timeout_seconds=float(self.cfg.download.timeout_seconds),
                retries=int(self.cfg.download.retries),
                backoff_base_seconds=float(self.cfg.download.backoff_base_seconds),
            ))
            for _d in self.cfg.devices:
                _pw = getattr(_d, "password", "") or ""
                if _pw:
                    http_client.set_credentials(
                        _d.host,
                        getattr(_d, "username", "admin") or "admin",
                        _pw,
                    )
            self._scheduler = LocalScheduler(
                get_config=lambda: self.cfg,
                get_http=lambda: http_client,
            )
            self._scheduler.start()
        except Exception as e:
            logger.debug("Scheduler not started: %s", e)

    # ── Auto-Scheduler (spot-price-driven) ─────────────────────────────

    def _start_auto_scheduler(self) -> None:
        """Start the spot-price auto-scheduler.

        The scheduler always runs so the user can see decisions in dry-run
        mode even without the global toggle on. The global toggle only
        gates actual switching (handled inside the controller itself)."""
        try:
            from shelly_analyzer.services.auto_schedule import AutoSchedulerController
            from shelly_analyzer.io.http import ShellyHttp, HttpConfig, set_switch_state

            http_client = ShellyHttp(HttpConfig(
                timeout_seconds=float(self.cfg.download.timeout_seconds),
                retries=int(self.cfg.download.retries),
                backoff_base_seconds=float(self.cfg.download.backoff_base_seconds),
            ))
            for _d in self.cfg.devices:
                _pw = getattr(_d, "password", "") or ""
                if _pw:
                    http_client.set_credentials(
                        _d.host,
                        getattr(_d, "username", "admin") or "admin",
                        _pw,
                    )

            dev_map = {d.key: d for d in self.cfg.devices}

            def _switch(device_key: str, switch_id: int, on: bool) -> None:
                dev = dev_map.get(device_key)
                if dev is None or not getattr(dev, "host", ""):
                    raise RuntimeError(f"device {device_key!r} not found or no host")
                set_switch_state(http_client, dev.host, int(switch_id), bool(on))

            def _get_prices(zone: str, start_ts: int, end_ts: int):
                return self.storage.db.query_spot_prices(zone, start_ts, end_ts)

            self._auto_scheduler = AutoSchedulerController(
                get_config=lambda: self.cfg,
                get_spot_prices=_get_prices,
                switch_callback=_switch,
            )
            self._auto_scheduler.start()
        except Exception as e:
            logger.debug("AutoScheduler not started: %s", e)

    # ── MQTT ───────────────────────────────────────────────────────────

    def _start_mqtt(self) -> None:
        """Start MQTT Home Assistant publisher if enabled."""
        mqtt_cfg = getattr(self.cfg, "mqtt", None)
        if not mqtt_cfg or not getattr(mqtt_cfg, "enabled", False):
            return
        try:
            from shelly_analyzer.services.mqtt_ha import MqttPublisher
            self._mqtt_publisher = MqttPublisher(config=mqtt_cfg)
            self._mqtt_publisher.start()
        except Exception as e:
            logger.debug("MQTT not started: %s", e)

    # ── InfluxDB ───────────────────────────────────────────────────────

    def _start_influxdb(self) -> None:
        """Start InfluxDB exporter if enabled."""
        influx_cfg = getattr(self.cfg, "influxdb", None)
        if not influx_cfg or not getattr(influx_cfg, "enabled", False):
            return
        try:
            from shelly_analyzer.services.influxdb_export import InfluxDBExporter
            # Attach devices to storage for InfluxDBExporter
            try:
                self.storage.devices = list(self.cfg.devices)
            except Exception:
                pass
            self._influxdb_exporter = InfluxDBExporter(cfg=influx_cfg, storage=self.storage)
            self._influxdb_exporter.start()
        except Exception as e:
            logger.debug("InfluxDB exporter not started: %s", e)

    # ── Auto-sync ──────────────────────────────────────────────────────

    def _start_autosync(self) -> None:
        """Start periodic auto-sync. An immediate one-shot sync is triggered
        on startup regardless of whether periodic auto-sync is enabled, so the
        Plots tab has fresh data as soon as the user opens the dashboard.
        """
        periodic_enabled = bool(getattr(self.cfg.ui, "autosync_enabled", False))

        interval_m = int(getattr(self.cfg.ui, "autosync_interval_minutes", 0) or 0)
        interval_h = int(getattr(self.cfg.ui, "autosync_interval_hours", 12) or 12)
        if interval_m > 0:
            interval_s = max(60, interval_m * 60)  # minimum 1 minute
        else:
            interval_s = max(300, interval_h * 3600)  # minimum 5 minutes

        mode_cfg = str(getattr(self.cfg.ui, "autosync_mode", "incremental") or "incremental")

        def _run_sync(label: str) -> None:
            try:
                from shelly_analyzer.services.sync import sync_all
                now = int(time.time())
                range_override = None
                if mode_cfg == "day":
                    range_override = (max(0, now - 86400), now)
                elif mode_cfg == "week":
                    range_override = (max(0, now - 7 * 86400), now)
                elif mode_cfg == "month":
                    range_override = (max(0, now - 30 * 86400), now)
                sync_all(self.cfg, self.storage, range_override=range_override, fallback_last_days=7)
                logger.info("%s completed", label)
            except Exception as e:
                logger.warning("%s failed: %s", label, e)

        stop = self._stop_event

        def _sync_loop():
            # Immediate initial sync after a short warm-up (3 s) so the web
            # server is already accepting requests while sync runs.
            if stop.wait(3.0):
                return
            _run_sync("Initial sync on startup")
            if not periodic_enabled:
                return
            while not stop.is_set():
                if stop.wait(interval_s):
                    break
                _run_sync("Auto-sync")

        self._autosync_thread = threading.Thread(target=_sync_loop, daemon=True)
        self._autosync_thread.start()
        if periodic_enabled:
            logger.info("Auto-sync enabled (interval: %d s) + initial sync on startup", interval_s)
        else:
            logger.info("Auto-sync disabled, but running one-shot initial sync on startup")

    # ── CO2 / Spot fetchers ────────────────────────────────────────────

    def _current_co2_intensity(self) -> float:
        """Most recent grid CO2 intensity (g/kWh) for the configured zone.

        Cached for 60s. Falls back to pricing.co2_intensity_g_per_kwh (380).
        """
        import time as _t
        now = _t.time()
        cached = getattr(self, "_co2_intensity_cache", None)
        if cached and (now - cached[0]) < 60:
            return cached[1]
        val = 0.0
        try:
            co2_cfg = getattr(self.cfg, "co2", None)
            if co2_cfg and getattr(co2_cfg, "enabled", False):
                zone = str(getattr(co2_cfg, "bidding_zone", "DE_LU") or "DE_LU")
                db = getattr(self.storage, "db", None)
                if db is not None:
                    now_i = int(now)
                    df = db.query_co2_intensity(zone, now_i - 10800, now_i + 3600)
                    if df is not None and not df.empty:
                        cur = df[df["hour_ts"] <= now_i]
                        row = cur.iloc[-1] if not cur.empty else df.iloc[0]
                        val = float(row["intensity_g_per_kwh"])
        except Exception:
            logger.debug("co2 intensity lookup failed", exc_info=True)
        if val <= 0:
            try:
                val = float(getattr(getattr(self.cfg, "pricing", None),
                                    "co2_intensity_g_per_kwh", 380.0) or 380.0)
            except Exception:
                val = 380.0
        self._co2_intensity_cache = (now, val)
        return val

    def _house_intensity_now(self) -> Dict[str, float]:
        """What a kWh drawn from the house bus emits RIGHT NOW (g/kWh) — the
        one-bus mix of this instant (grid / direct PV / battery), the same
        rule the CO₂ tab uses. Falls back to the grid mix for a home without
        a PV/grid source. The battery's stored origin is refreshed hourly from
        the supply chain; the instant mix every 10 s from the live store.
        """
        import time as _t
        now = _t.time()
        cached = getattr(self, "_house_mix_cache", None)
        if cached and (now - cached[0]) < 10:
            return cached[1]
        ci = self._current_co2_intensity()
        out = {"intensity": ci, "grid": 1.0, "pv": 0.0, "battery": 0.0, "load_w": 0.0}
        try:
            from shelly_analyzer.services.energy_balance import (
                _resolve_source_keys, build_supply_chain, live_mix)
            gk, pk, bk = _resolve_source_keys(self.cfg)
            if gk or pk:
                bat_cached = getattr(self, "_house_bat_int_cache", None)
                if not bat_cached or (now - bat_cached[0]) > 3600:
                    db = getattr(self.storage, "db", None)
                    bat_int = 0.0
                    if db is not None:
                        ch = build_supply_chain(db, self.cfg, int(now) - 86400, int(now) + 3600,
                                                default_intensity=ci)
                        bat_int = ch.bat_stored_last + ch.bat_mfg
                        pv_mfg = ch.pv_mfg
                    else:
                        pv_mfg = 40.0
                    bat_cached = (now, bat_int, pv_mfg)
                    self._house_bat_int_cache = bat_cached
                snap = self.live_store.snapshot()

                def _w(k):
                    pts = snap.get(k) if k else None
                    return float(pts[-1].get("power_total_w") or 0.0) if isinstance(pts, list) and pts else 0.0

                out = live_mix(_w(pk), _w(gk), _w(bk), ci, bat_cached[2], bat_cached[1])
                # The circuits' own buses: a grid-parallel tenant sees export
                # and grid only, the owner the rest (see live_mix_for_role).
                try:
                    from shelly_analyzer.services.energy_balance import (
                        live_mix_for_role, _tenant_key_map)
                    tks, _ = _tenant_key_map(self.cfg)
                    ten_w = sum(max(0.0, _w(k)) for k in tks)
                    roles = {}
                    for role in ("owner", "tenant"):
                        roles[role] = float(live_mix_for_role(
                            self.cfg, role, _w(pk), _w(gk), _w(bk), ten_w, ci,
                            bat_cached[2], bat_cached[1]).get("intensity") or 0.0)
                    self._role_mix_cache = (now, roles)
                except Exception:
                    logger.debug("role intensity lookup failed", exc_info=True)
        except Exception:
            logger.debug("house intensity lookup failed", exc_info=True)
        self._house_mix_cache = (now, out)
        return out

    def _role_intensities_now(self) -> Dict[str, float]:
        """``{'owner': g/kWh, 'tenant': g/kWh}`` of this instant (the house
        mix for both on a one-bus home); refreshed with the house mix."""
        self._house_intensity_now()
        cached = getattr(self, "_role_mix_cache", None)
        return dict(cached[1]) if cached else {}

    def _device_intensity_now(self, device_key: str) -> float:
        """g/kWh for a device's draw right now: consumers get their bus's
        mix (owner / tenant), a supply meter (grid/PV/battery series) the
        grid mix for its import."""
        try:
            from shelly_analyzer.services.energy_balance import device_role
            role = device_role(self.cfg, device_key)
            if role in ("owner", "tenant"):
                house = float(self._house_intensity_now().get("intensity") or 0.0)
                return float(self._role_intensities_now().get(role) or house)
        except Exception:
            pass
        return self._current_co2_intensity()

    def _spot_prices(self):
        """(net, effective) day-ahead price EUR/kWh, configured spot zone, 60s
        cache. effective = (net + total_markup_ct/100) * (1.19 if include_vat
        else 1.0) — mirrors the analyzer's own surcharge+VAT handling."""
        import time as _t
        now = _t.time()
        cached = getattr(self, "_spot_price_cache", None)
        if cached and (now - cached[0]) < 60:
            return cached[1], cached[2]
        net = 0.0
        have = False
        sp_cfg = getattr(self.cfg, "spot_price", None)
        try:
            if sp_cfg and getattr(sp_cfg, "enabled", False):
                zone = str(getattr(sp_cfg, "bidding_zone", "DE-LU") or "DE-LU")
                db = getattr(self.storage, "db", None)
                if db is not None:
                    now_i = int(now)
                    df = db.query_spot_prices(zone, now_i - 10800, now_i + 3600)
                    if df is not None and not df.empty:
                        cur = df[df["slot_ts"] <= now_i]
                        row = cur.iloc[-1] if not cur.empty else df.iloc[0]
                        net = float(row["price_eur_mwh"]) / 1000.0
                        have = True
        except Exception:
            logger.debug("spot price lookup failed", exc_info=True)
        eff = net
        if have and sp_cfg is not None:
            try:
                markup = float(sp_cfg.total_markup_ct()) / 100.0
                vat = 1.19 if bool(getattr(sp_cfg, "include_vat", True)) else 1.0
                eff = (net + markup) * vat
            except Exception:
                eff = net
        self._spot_price_cache = (now, round(net, 4), round(eff, 4))
        return self._spot_price_cache[1], self._spot_price_cache[2]

    def _current_spot_price(self) -> float:
        """Effective consumer day-ahead price (EUR/kWh) incl. grid fee, taxes,
        surcharges and VAT from the spot-price settings."""
        return self._spot_prices()[1]

    def _current_spot_price_net(self) -> float:
        """Raw EPEX day-ahead exchange price (EUR/kWh, net, excl. surcharges)."""
        return self._spot_prices()[0]

    def _current_tariff_price(self) -> float:
        """Current effective consumer unit price (EUR/kWh, gross) the analyzer
        actually bills with — published so Home Assistant can use it as the
        Energy dashboard's ``entity_energy_price`` and always match the
        analyzer. If a dynamic tariff is active it is the spot price of the
        current hour; with TOU on, the price of the active TOU window (the
        Costs tab totals still use the flat tariff then); otherwise the
        fixed/scheduled tariff for today (mirrors
        the Costs tab's ``_get_effective_unit_price``)."""
        try:
            sp = getattr(self.cfg, "spot_price", None)
            if (sp and getattr(sp, "enabled", False)
                    and str(getattr(sp, "tariff_type", "fixed")) == "dynamic"):
                v = self._current_spot_price()
                if v:
                    return float(v)
        except Exception:
            pass
        try:
            tou = getattr(self.cfg, "tou", None)
            if tou is not None and getattr(tou, "enabled", False):
                v = tou.price_at(datetime.now())
                if v is not None:
                    # TOU prices are entered like the main price (same VAT flag).
                    return float(self.cfg.pricing.gross_from_entered(v))
        except Exception:
            pass
        try:
            return float(self.cfg.pricing.effective_pricing_for_date(
                date.today()).unit_price_gross())
        except Exception:
            return float(getattr(self.cfg.pricing,
                                 "electricity_price_eur_per_kwh", 0.30) or 0.30)

    def _start_co2_fetcher(self) -> None:
        """Start periodic CO₂ intensity fetch if enabled. Dispatches to
        Electricity Maps for global zones (hyphen form, API key set) or
        ENTSO-E for EU zones (underscore form)."""
        co2_cfg = getattr(self.cfg, "co2", None)
        if co2_cfg is None or not getattr(co2_cfg, "enabled", False):
            logger.debug("CO2 fetcher disabled")
            return

        zone = str(getattr(co2_cfg, "bidding_zone", "") or "")
        em_key = str(getattr(co2_cfg, "electricity_maps_api_key", "") or "")
        entsoe_token = str(getattr(co2_cfg, "entso_e_api_token", "") or "")

        # Electricity Maps zones are hyphen-coded (no underscores). If the
        # zone looks global and a key is present, use Electricity Maps
        # instead of ENTSO-E.
        use_electricity_maps = bool(em_key) and ("_" not in zone) and zone
        if use_electricity_maps:
            try:
                from shelly_analyzer.services.electricity_maps import ElectricityMapsFetchService
                self._co2_fetcher = ElectricityMapsFetchService(
                    db=self.storage.db,
                    get_config=lambda: self.cfg,
                )
                self._co2_fetcher.start()
                self._co2_fetcher.trigger_now()
                logger.info("CO2 fetcher started via Electricity Maps (zone=%s)", zone)
                return
            except Exception as e:
                logger.exception("Electricity Maps fetcher failed to start: %s", e)

        if not entsoe_token:
            logger.warning(
                "CO2 enabled but no provider available: zone=%s, entso_e_token=%s, em_key=%s",
                zone, bool(entsoe_token), bool(em_key),
            )
            return
        try:
            from shelly_analyzer.services.entsoe import Co2FetchService
            self._co2_fetcher = Co2FetchService(
                db=self.storage.db,
                get_config=lambda: self.cfg,
            )
            self._co2_fetcher.start()
            # Trigger immediately so we have data shortly after startup
            self._co2_fetcher.trigger_now()
            logger.info("CO2 fetcher started via ENTSO-E (zone=%s, interval=%sh)",
                        zone or "?",
                        getattr(co2_cfg, "fetch_interval_hours", 1))
        except Exception as e:
            logger.exception("CO2 fetcher failed to start: %s", e)

    def _start_co2_forecaster(self) -> None:
        """Start the 6h CO2 forecast + recent-gap backfill service
        (trend + Open-Meteo weather)."""
        co2_cfg = getattr(self.cfg, "co2", None)
        if co2_cfg is None or not getattr(co2_cfg, "enabled", False):
            return
        try:
            from shelly_analyzer.services.co2_forecast import Co2ForecastService
            self._co2_forecaster = Co2ForecastService(
                db=self.storage.db,
                get_config=lambda: self.cfg,
            )
            self._co2_forecaster.start()
            # Trigger an immediate run so backfill + forward forecast are
            # populated within seconds of startup, not after the 25s warmup.
            try:
                threading.Timer(2.0, self._co2_forecaster.trigger_now).start()
            except Exception:
                pass
            logger.info("CO2 forecaster started (zone=%s)",
                        getattr(co2_cfg, "bidding_zone", "?"))
        except Exception as e:
            logger.exception("CO2 forecaster failed to start: %s", e)

    def _start_spot_fetcher(self) -> None:
        """Start periodic spot-price fetch if enabled."""
        spot_cfg = getattr(self.cfg, "spot_price", None)
        if spot_cfg is None or not getattr(spot_cfg, "enabled", False):
            logger.debug("Spot-price fetcher disabled")
            return
        try:
            from shelly_analyzer.services.spot_price import SpotPriceFetchService
            self._spot_fetcher = SpotPriceFetchService(
                db=self.storage.db,
                get_config=lambda: self.cfg,
            )
            self._spot_fetcher.start()
            self._spot_fetcher.trigger_now()
            logger.info("Spot-price fetcher started (zone=%s)",
                        getattr(spot_cfg, "bidding_zone", "?"))
        except Exception as e:
            logger.exception("Spot-price fetcher failed to start: %s", e)

    def _start_pv_source(self) -> None:
        """Start the external PV/battery/grid data source if enabled."""
        pv_cfg = getattr(self.cfg, "pv_source", None)
        if pv_cfg is None or not getattr(pv_cfg, "enabled", False):
            logger.debug("PV source disabled")
            return
        try:
            from shelly_analyzer.services.pv_source import PvSourceService
            self._pv_source = PvSourceService(
                storage=self.storage,
                live_store=self.live_store,
                get_config=lambda: self.cfg,
            )
            self._pv_source.start()
            logger.info("PV source started (type=%s)",
                        getattr(pv_cfg, "source_type", "?"))
        except Exception as e:
            logger.exception("PV source failed to start: %s", e)

    def _start_urdb_refresh(self) -> None:
        """Rebuild the TOU windows from the configured URDB rate about once a
        day (services/urdb.py). The loop is idle while no URDB rate is set."""
        state = getattr(self, "_state", None)
        if state is None:
            return
        from shelly_analyzer.services.urdb import refresh_loop
        threading.Thread(target=refresh_loop, args=(state, self._stop_event),
                         name="UrdbTouRefresh", daemon=True).start()

    # ── Periodic Update Check ──────────────────────────────────────────

    def _start_update_checker(self) -> None:
        """Periodically query GitHub for the latest release and cache the
        result so the Live-tab banner can surface new versions without
        hitting the network on every page load."""
        from shelly_analyzer.io.config import update_channel
        channel = update_channel()
        if channel != "app":
            # As a Home-Assistant add-on updates come through the add-on
            # (rebuild), in the Docker image through a new image — the in-app
            # self-updater applies to neither. Don't start the checker (no
            # new-version banner nagging about a self-update that can't
            # succeed here).
            logger.info("%s mode: in-app update checker disabled (%s)",
                        "Add-on" if channel == "addon" else "Docker",
                        "updates are managed via the Home-Assistant add-on"
                        if channel == "addon" else
                        "updates come with the container image")
            return
        upd_cfg = getattr(self.cfg, "updates", None)
        if upd_cfg is None or not getattr(upd_cfg, "check_on_start", True):
            logger.debug("Update checker disabled via config")
            return
        self._update_check_thread = threading.Thread(
            target=self._update_check_loop, args=(self._stop_event,),
            name="UpdateChecker", daemon=True,
        )
        self._update_check_thread.start()
        logger.info("Update checker started")

    def _update_check_loop(self, stop: Optional[threading.Event] = None) -> None:
        """Periodically query GitHub for the latest release.

        - Default interval: 30 minutes (= 2 requests/hour, well under GitHub's
          60/hour unauthenticated rate limit).
        - On HTTP 403 (rate limit) or repeated failure, back off exponentially
          up to 1 hour so we stop hammering GitHub.
        """
        if stop is None:
            stop = self._stop_event
        from shelly_analyzer import __version__
        from shelly_analyzer.io.config import update_channel
        from shelly_analyzer.services.updater import check_latest_release, is_newer

        if update_channel() != "app":
            # Safety net: never poll GitHub for self-updates in add-on or
            # Docker mode.
            return

        NORMAL_INTERVAL_S = 1800     # 30 min
        MIN_BACKOFF_S = 900          # 15 min
        MAX_BACKOFF_S = 3600         # 1 h
        consecutive_failures = 0

        # Short delay so the app is up before we hit the network.
        if stop.wait(5.0):
            return

        while not stop.is_set():
            rate_limited = False
            try:
                repo = str(getattr(getattr(self.cfg, "updates", None), "repo", "") or "").strip()
                if not repo:
                    self._update_check_state = {
                        "ok": False, "error": "updates.repo not configured",
                        "current": __version__,
                        "checked_at": int(time.time()),
                    }
                else:
                    info = check_latest_release(repo)
                    # Detect 403 rate limit from the status message
                    status_lower = (info.status or "").lower()
                    if not info.reachable and ("403" in status_lower or "rate limit" in status_lower):
                        rate_limited = True
                        consecutive_failures += 1
                    elif not info.reachable:
                        consecutive_failures += 1
                    else:
                        consecutive_failures = 0
                    self._update_check_state = {
                        "ok": True,
                        "current": __version__,
                        "repo": repo,
                        "reachable": info.reachable,
                        "status": info.status,
                        "latest_tag": info.latest_tag,
                        "has_update": bool(
                            info.latest_tag and is_newer(info.latest_tag, __version__)
                        ),
                        "asset_url": info.asset_url,
                        "asset_name": info.asset_name,
                        "checked_at": int(time.time()),
                        "rate_limited": rate_limited,
                    }
                    if self._update_check_state.get("has_update"):
                        logger.info(
                            "Update available: %s (current %s)",
                            info.latest_tag, __version__,
                        )
            except Exception as e:
                consecutive_failures += 1
                logger.warning("Update check failed: %s", e)
                self._update_check_state = {
                    "ok": False, "error": str(e),
                    "current": __version__,
                    "checked_at": int(time.time()),
                }

            # Choose next interval: normal on success, exponential backoff otherwise.
            if consecutive_failures == 0:
                wait_s = NORMAL_INTERVAL_S
            else:
                wait_s = min(MAX_BACKOFF_S, MIN_BACKOFF_S * (2 ** min(consecutive_failures - 1, 3)))
                if rate_limited:
                    logger.info("GitHub rate limited; backing off %ds", wait_s)

            if stop.wait(wait_s):
                return

    # ── Live history persistence ──────────────────────────────────────

    def _live_history_path(self) -> "Path":
        return live_history_path(self.out_dir)

    def _save_live_history(self) -> None:
        """Snapshot the rolling Live-tab buffer to disk.

        Called both periodically by the saver thread and one final time
        from `stop_all()` so an in-app update can't lose the last few
        seconds of data captured after the previous periodic save."""
        if self.live_store is None:
            return
        try:
            if self.live_store.dump_to_path(self._live_history_path()):
                # The uncompressed file of releases before 17.10.5 is
                # superseded once the new one exists.
                legacy = legacy_live_history_path(self.out_dir)
                if legacy.exists():
                    legacy.unlink()
        except Exception as e:
            logger.debug("Live history save failed: %s", e)

    def _start_live_history_saver(self) -> None:
        """Persist the live buffer every ``LIVE_HISTORY_SAVE_SECONDS``.

        Survival benefit: after an in-app update the Live tab comes back
        with the full window pre-populated instead of an empty chart that
        has to refill from scratch. A clean stop, the in-app update and
        SIGTERM write a final snapshot anyway, so the periodic save only
        covers a hard kill; that is why it runs every few minutes and not
        every 30 s. (At a 1 s poll and the 2 h window the buffer of eight
        devices holds ~58,000 samples; written every 30 s in the old format
        that was 30–60 GB of disk writes a day — issue #20.)"""
        stop = self._stop_event

        def _loop():
            # First save 5 s after start so we don't immediately write an
            # empty file on a fresh boot (lets the load-on-startup path
            # survive if the previous shutdown didn't get a chance to save).
            if stop.wait(5.0):
                return
            remove_orphaned_live_history_tmp(self.out_dir)
            while not stop.is_set():
                self._save_live_history()
                if stop.wait(LIVE_HISTORY_SAVE_SECONDS):
                    return
        t = threading.Thread(target=_loop, name="LiveHistorySaver", daemon=True)
        t.start()

    # ── Runtime metadata ───────────────────────────────────────────────

    def _write_runtime_devices_meta(self) -> None:
        """Write device metadata to a runtime file for recovery."""
        try:
            runtime_dir = self.out_dir / "data" / "runtime"
            runtime_dir.mkdir(parents=True, exist_ok=True)
            meta = [
                {"key": d.key, "name": d.name, "kind": str(getattr(d, "kind", "") or ""), "phases": int(getattr(d, "phases", 3))}
                for d in self.cfg.devices
            ]
            (runtime_dir / "devices_meta.json").write_text(
                json.dumps({"devices_meta": meta}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except Exception as e:
            logger.debug("Failed to write devices_meta.json: %s", e)

    # ── Alert Evaluation ──────────────────────────────────────────────

    def _alerts_value(self, s: Any, metric: str) -> float:
        """Extract a numeric metric value from a live sample."""
        m0 = (metric or "W").strip().upper()
        m = m0.replace(" ", "").replace("Φ", "PHI")

        phase = None
        if m.endswith("_L1"):
            phase = "a"; base = m[:-3]
        elif m.endswith("_L2"):
            phase = "b"; base = m[:-3]
        elif m.endswith("_L3"):
            phase = "c"; base = m[:-3]
        else:
            base = m

        def _mean_abc(d: dict) -> float:
            vals = [float(d.get(k, 0) or 0) for k in ("a", "b", "c") if float(d.get(k, 0) or 0) != 0]
            if vals:
                return sum(vals) / len(vals)
            return float(d.get("total", 0) or 0)

        def _sum_abc(d: dict) -> float:
            s = sum(float(d.get(k, 0) or 0) for k in ("a", "b", "c"))
            return s if s != 0 else float(d.get("total", 0) or 0)

        if base in {"W", "P", "POWER"}:
            d = getattr(s, "power_w", {}) or {}
            return float(d.get(phase, 0) or 0) if phase else float(d.get("total", 0) or 0)
        if base in {"V", "VOLT", "VOLTAGE"}:
            d = getattr(s, "voltage_v", {}) or {}
            return float(d.get(phase, 0) or 0) if phase else _mean_abc(d)
        if base in {"A", "AMP", "CURRENT"}:
            d = getattr(s, "current_a", {}) or {}
            if m0 == "A_N":
                try:
                    ia = float(d.get("a", 0) or 0)
                    ib = float(d.get("b", 0) or 0)
                    ic = float(d.get("c", 0) or 0)
                    if ia > 0 or ib > 0 or ic > 0:
                        inner = ia**2 + ib**2 + ic**2 - ia*ib - ib*ic - ia*ic
                        return math.sqrt(max(0, inner))
                except Exception:
                    pass
                return 0.0
            return float(d.get(phase, 0) or 0) if phase else _sum_abc(d)
        if base in {"VAR", "Q", "REACTIVE"}:
            d = getattr(s, "reactive_var", {}) or {}
            return float(d.get(phase, 0) or 0) if phase else float(d.get("total", 0) or 0)
        if base in {"COSPHI", "PF", "POWERFACTOR"}:
            d = getattr(s, "cosphi", {}) or {}
            return float(d.get(phase, 0) or 0) if phase else float(d.get("total", 0) or 0)
        if base in {"HZ", "FREQ", "FREQUENCY"}:
            return float((getattr(s, "freq_hz", {}) or {}).get("total", 0) or 0)
        return float((getattr(s, "power_w", {}) or {}).get("total", 0) or 0)

    def _alerts_process_sample(self, s: Any) -> None:
        """Evaluate all configured alert rules against a live sample."""
        rules = list(getattr(self.cfg, "alerts", []) or [])
        if not rules:
            return
        logger.debug("Evaluating %d alert rules for %s", len(rules), getattr(s, "device_key", "?"))

        for r in rules:
            try:
                if not getattr(r, "enabled", True):
                    continue
                devk = str(getattr(r, "device_key", "*") or "*").strip()
                if devk not in {"*", getattr(s, "device_key", "")}:
                    continue

                rid = str(getattr(r, "rule_id", "") or "") or f"{devk}:{getattr(r, 'metric', 'W')}"
                op = str(getattr(r, "op", ">") or ">").strip()
                thr = float(getattr(r, "threshold", 0) or 0)
                dur = int(getattr(r, "duration_seconds", 10) or 0)
                cd = int(getattr(r, "cooldown_seconds", 120) or 0)
                metric = str(getattr(r, "metric", "W") or "W")
                val = self._alerts_value(s, metric)

                cond = (
                    (val > thr) if op == ">" else
                    (val < thr) if op == "<" else
                    (val >= thr) if op in {">=", "=>"} else
                    (val <= thr) if op in {"<=", "=<"} else
                    (val == thr) if op in {"=", "=="} else
                    (val > thr)
                )

                st = self._alert_state.setdefault(rid, {"start_ts": None, "triggered": False, "last_trigger_ts": 0})
                if not cond:
                    st["start_ts"] = None
                    st["triggered"] = False
                    continue
                if st["start_ts"] is None:
                    st["start_ts"] = int(getattr(s, "ts", 0) or 0)
                if st.get("triggered"):
                    continue
                now_ts = int(getattr(s, "ts", 0) or 0)
                if dur > 0 and (now_ts - int(st["start_ts"] or now_ts)) < dur:
                    continue
                if cd > 0 and (now_ts - int(st.get("last_trigger_ts", 0) or 0)) < cd:
                    continue

                st["triggered"] = True
                st["last_trigger_ts"] = now_ts
                logger.info("Alert FIRED: rule=%s metric=%s val=%s %s %s", rid, metric, round(val, 2), op, thr)

                devname = str(getattr(s, "device_name", getattr(s, "device_key", "")) or getattr(s, "device_key", ""))
                msg_custom = str(getattr(r, "message", "") or "").strip()
                msg = msg_custom or f"Alert: {devname} – {metric} {op} {thr} (value: {round(val, 2)})"

                # Build detailed message
                ts_str = datetime.fromtimestamp(now_ts).strftime("%Y-%m-%d %H:%M:%S")
                detail_msg = (
                    f"🚨 Shelly Alert\n"
                    f"Time: {ts_str}\n"
                    f"Device: {devname} ({getattr(s, 'device_key', devk)})\n"
                    f"Rule: {metric} {op} {thr} (duration {dur}s, cooldown {cd}s)\n"
                    f"Value: {round(val, 4)}"
                )
                if msg_custom:
                    detail_msg += f"\nInfo: {msg_custom}"

                if bool(getattr(r, "action_telegram", False)):
                    threading.Thread(
                        target=self._telegram_send, args=(detail_msg,), daemon=True
                    ).start()

                if bool(getattr(r, "action_webhook", False)):
                    payload = {
                        "type": "alarm", "timestamp": ts_str, "rule_id": rid,
                        "device_key": str(getattr(s, "device_key", "") or devk),
                        "device_name": devname, "metric": metric,
                        "value": round(val, 4), "op": op, "threshold": round(thr, 4),
                        "message": msg, "source": "shelly-energy-analyzer",
                    }
                    threading.Thread(
                        target=self._webhook_send, args=(payload,), daemon=True
                    ).start()

                if bool(getattr(r, "action_email", False)):
                    subj = f"[Shelly Alert] {metric} {op} {thr} – {devname}"
                    threading.Thread(
                        target=self._email_send, args=(subj, detail_msg), daemon=True
                    ).start()

            except Exception as e:
                logger.debug("Alert rule evaluation error: %s", e)

    # ── Telegram ──────────────────────────────────────────────────────

    def _telegram_send(self, text: str) -> bool:
        """Send a Telegram message. Returns True on success."""
        try:
            ui = self.cfg.ui
            if not getattr(ui, "telegram_enabled", False):
                logger.debug("Telegram disabled in config")
                return False
            token = str(getattr(ui, "telegram_bot_token", "") or "").strip()
            chat_id = str(getattr(ui, "telegram_chat_id", "") or "").strip()
            if not token or not chat_id:
                logger.warning("Telegram token or chat_id missing")
                return False
        except Exception:
            return False

        try:
            import requests as req
            # Split into chunks if > 4000 chars
            chunks = []
            if len(text) <= 4000:
                chunks = [text]
            else:
                lines = text.split("\n")
                chunk = ""
                for line in lines:
                    if len(chunk) + len(line) + 1 > 4000:
                        chunks.append(chunk)
                        chunk = line
                    else:
                        chunk = chunk + "\n" + line if chunk else line
                if chunk:
                    chunks.append(chunk)

            ok = True
            verify = bool(getattr(ui, "telegram_verify_ssl", True))
            for chunk in chunks:
                resp = req.post(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    json={"chat_id": chat_id, "text": chunk},
                    timeout=10,
                    verify=verify,
                )
                if resp.status_code != 200:
                    logger.warning("Telegram send failed: %s %s", resp.status_code, resp.text[:200])
                    ok = False
            return ok
        except Exception as e:
            logger.warning("Telegram send error: %s", e)
            return False

    def _telegram_send_photo(self, photo_path: Path, caption: str = "") -> bool:
        """Send a photo via Telegram. Returns True on success."""
        try:
            ui = self.cfg.ui
            if not getattr(ui, "telegram_enabled", False):
                return False
            token = str(getattr(ui, "telegram_bot_token", "") or "").strip()
            chat_id = str(getattr(ui, "telegram_chat_id", "") or "").strip()
            if not token or not chat_id:
                return False
        except Exception:
            return False
        try:
            import requests as req
            with open(photo_path, "rb") as f:
                data = {"chat_id": chat_id}
                if caption:
                    data["caption"] = caption[:1024]
                resp = req.post(
                    f"https://api.telegram.org/bot{token}/sendPhoto",
                    data=data,
                    files={"photo": f},
                    timeout=15,
                    verify=bool(getattr(ui, "telegram_verify_ssl", True)),
                )
            ok = resp.status_code == 200
            if not ok:
                logger.warning("Telegram photo failed: %s %s", resp.status_code, resp.text[:200])
            return ok
        except Exception as e:
            logger.warning("Telegram photo error: %s", e)
            return False

    # ── Webhook ───────────────────────────────────────────────────────

    def _webhook_send(self, payload: dict) -> bool:
        """Send a JSON webhook POST. Returns True on success."""
        try:
            ui = self.cfg.ui
            if not getattr(ui, "webhook_enabled", False):
                return False
            url = str(getattr(ui, "webhook_url", "") or "").strip()
            if not url:
                return False
        except Exception:
            return False

        try:
            body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            r = urllib.request.Request(url, data=body, method="POST")
            r.add_header("Content-Type", "application/json")
            r.add_header("User-Agent", "ShellyEnergyAnalyzer")
            # Custom headers
            headers_str = str(getattr(ui, "webhook_custom_headers", "") or "").strip()
            if headers_str:
                try:
                    for k, v in json.loads(headers_str).items():
                        r.add_header(str(k), str(v))
                except Exception:
                    pass
            with urllib.request.urlopen(r, timeout=10) as resp:
                resp.read()
            return True
        except Exception as e:
            logger.warning("Webhook send error: %s", e)
            return False

    # ── Email ─────────────────────────────────────────────────────────

    def _email_send(
        self,
        subject: str,
        body: str,
        attachments: Optional[List[Path]] = None,
        html_body: Optional[str] = None,
        inline_images: Optional[Dict[str, Path]] = None,
    ) -> bool:
        """Send an email via SMTP. Returns True on success.

        If ``html_body`` is provided, the email is sent as a multipart/alternative
        message: clients that prefer HTML get the rich layout, clients that only
        support plain text fall back to ``body``. ``inline_images`` maps a
        ``Content-ID`` (e.g. ``"chart.png"``) to a file path — those files are
        attached as inline related parts so the HTML body can reference them as
        ``<img src="cid:chart.png">`` without breaking preview apps.
        """
        try:
            ui = self.cfg.ui
            if not getattr(ui, "email_enabled", False):
                return False
            server = str(getattr(ui, "email_smtp_server", "") or "").strip()
            if not server:
                return False
            port = int(getattr(ui, "email_smtp_port", 587))
            user = str(getattr(ui, "email_smtp_user", "") or "").strip()
            password = str(getattr(ui, "email_smtp_password", "") or "").strip()
            from_addr = str(getattr(ui, "email_from_address", "") or "").strip() or user
            if not from_addr:
                return False
            recipients = [a.strip() for a in str(getattr(ui, "email_recipients", "") or "").split(",") if a.strip()]
            if not recipients:
                return False
            use_tls = bool(getattr(ui, "email_use_tls", True))
        except Exception:
            return False

        try:
            import smtplib
            import ssl as _ssl
            from email.mime.multipart import MIMEMultipart
            from email.mime.text import MIMEText
            from email.mime.base import MIMEBase
            from email.mime.image import MIMEImage
            from email import encoders

            # Outer container: "mixed" lets us attach files + HTML/plain/inline
            # parts together. Inside, we use "related" → "alternative" so
            # inline images travel with the HTML and plain-text fallback works.
            msg = MIMEMultipart("mixed")
            msg["From"] = from_addr
            msg["To"] = ", ".join(recipients)
            msg["Subject"] = subject

            if html_body:
                related = MIMEMultipart("related")
                alt = MIMEMultipart("alternative")
                alt.attach(MIMEText(body, "plain", "utf-8"))
                alt.attach(MIMEText(html_body, "html", "utf-8"))
                related.attach(alt)
                for cid, img_path in (inline_images or {}).items():
                    try:
                        p = Path(img_path)
                        if p.exists() and p.is_file():
                            img = MIMEImage(p.read_bytes())
                            img.add_header("Content-ID", f"<{cid}>")
                            img.add_header("Content-Disposition", "inline", filename=p.name)
                            related.attach(img)
                    except Exception:
                        pass
                msg.attach(related)
            else:
                msg.attach(MIMEText(body, "plain", "utf-8"))

            for att_path in (attachments or []):
                try:
                    p = Path(att_path)
                    if p.exists() and p.is_file():
                        part = MIMEBase("application", "octet-stream")
                        part.set_payload(p.read_bytes())
                        encoders.encode_base64(part)
                        part.add_header("Content-Disposition", f'attachment; filename="{p.name}"')
                        msg.attach(part)
                except Exception:
                    pass

            if use_tls:
                ctx = _ssl.create_default_context()
                if port == 465:
                    with smtplib.SMTP_SSL(server, port, context=ctx, timeout=15) as smtp:
                        if user and password:
                            smtp.login(user, password)
                        smtp.sendmail(from_addr, recipients, msg.as_string())
                else:
                    with smtplib.SMTP(server, port, timeout=15) as smtp:
                        smtp.ehlo()
                        smtp.starttls(context=ctx)
                        smtp.ehlo()
                        if user and password:
                            smtp.login(user, password)
                        smtp.sendmail(from_addr, recipients, msg.as_string())
            else:
                with smtplib.SMTP(server, port, timeout=15) as smtp:
                    smtp.ehlo()
                    if user and password:
                        smtp.login(user, password)
                    smtp.sendmail(from_addr, recipients, msg.as_string())
            return True
        except Exception as e:
            logger.warning("Email send error: %s", e)
            return False

    # ── Scheduled Summaries (Telegram + Email + Webhook) ──────────────

    def _start_summary_scheduler(self) -> None:
        """Start a background thread that checks for scheduled summaries."""
        from zoneinfo import ZoneInfo
        tz = ZoneInfo("Europe/Berlin")
        now = datetime.now(tz)
        # Initialise to today so we don't immediately fire on startup.
        # The summary will only be sent once per day, *after* the scheduled time,
        # on the *next* day boundary that hasn't been sent yet.
        self._summary_last_daily = now.strftime("%Y-%m-%d")
        self._summary_last_monthly = now.strftime("%Y-%m")
        # Restore persisted last-sent dates from config (survives restarts)
        try:
            ui = self.cfg.ui
            saved_d = str(getattr(ui, "telegram_daily_summary_last_sent", "") or "").strip()
            saved_m = str(getattr(ui, "telegram_monthly_summary_last_sent", "") or "").strip()
            if saved_d:
                self._summary_last_daily = saved_d
            if saved_m:
                self._summary_last_monthly = saved_m
        except Exception:
            pass
        self._summary_thread = threading.Thread(target=self._summary_loop,
                                                args=(self._stop_event,), daemon=True)
        self._summary_thread.start()
        logger.info("Summary scheduler started (last_daily=%s, last_monthly=%s)",
                     self._summary_last_daily, self._summary_last_monthly)

    def _parse_hhmm(self, s: str) -> tuple:
        """Parse 'HH:MM' string into (hour, minute)."""
        try:
            m = re.match(r"^(\d{1,2})\s*:\s*(\d{1,2})$", (s or "").strip())
            if not m:
                return 0, 0
            return max(0, min(23, int(m.group(1)))), max(0, min(59, int(m.group(2))))
        except Exception:
            return 0, 0

    def _query_device_kwh(self, device_key: str, start_ts: int, end_ts: int) -> float:
        """Query hourly kWh for ONE device in a time range (signed sum).

        ⚠️ Never sum this over ``cfg.devices`` to get a household total. A meter
        behind a meter is already inside it, a PV series is generation and a grid
        meter is the supply — that sum is the bug 17.5 removed from the reports.
        Use :func:`services.energy_balance.report_consumption` instead.
        """
        try:
            import pandas as pd
            df = self.storage.db.query_hourly(device_key, start_ts=start_ts, end_ts=end_ts)
            if df is not None and not df.empty and "kwh" in df.columns:
                return float(pd.to_numeric(df["kwh"], errors="coerce").fillna(0).sum())
        except Exception:
            pass
        return 0.0

    def _query_device_hourly(self, device_key: str, start_ts: int, end_ts: int):
        """Query hourly data for a device. Returns DataFrame with kwh, avg_power_w, hour_ts."""
        try:
            import pandas as pd
            df = self.storage.db.query_hourly(device_key, start_ts=start_ts, end_ts=end_ts)
            if df is not None and not df.empty:
                return df
        except Exception:
            pass
        return None

    def _build_daily_data(self, anchor: Optional[date] = None) -> Dict[str, Any]:
        """Collect a rich daily stat dict used by text, HTML and chart builders.

        One query pass over the DB → fed into every output format. Cuts
        down duplicated work and keeps the three report shapes in sync.

        ``anchor`` picks the day to report on; without it, yesterday — what the
        scheduled digest sends. A download for an older day takes the same path,
        so a report pulled by hand cannot differ from the one that was mailed.
        """
        import calendar
        from zoneinfo import ZoneInfo

        tz = ZoneInfo("Europe/Berlin")
        now = datetime.now(tz)
        if anchor is not None:
            yesterday = datetime(anchor.year, anchor.month, anchor.day, tzinfo=tz)
        else:
            yesterday = now - timedelta(days=1)
        day_before = yesterday - timedelta(days=1)
        # Same weekday one week ago for weekday-matched comparison.
        same_wd_last_week = yesterday - timedelta(days=7)

        unit_price = 0.30
        try:
            unit_price = float(self.cfg.pricing.unit_price_gross())
        except Exception:
            pass

        y_start = int(yesterday.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
        y_end = y_start + 86400
        db_start = int(day_before.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
        sw_start = int(same_wd_last_week.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
        sw_end = sw_start + 86400

        # 🔴 Die Summe ueber ALLE Geraete war falsch, sobald es mehr als einen
        # Zaehler gibt: ein Zaehler hinter einem Zaehler steckt schon in dessen
        # Messung, eine PV-Reihe ist ERZEUGUNG und kein Verbrauch, der
        # Netzzaehler ist die Versorgung, und ein Mieterkreis ist fremder
        # Verbrauch. Genau diesen Doppelzaehler hat `household_keys` fuer den
        # Kosten-Tab abgestellt (16.57) — die Berichte haben die Korrektur nie
        # bekommen. Auf einer Anlage ohne PV und ohne Unterzaehler stimmte die
        # naive Summe zufaellig, deshalb fiel es nie auf.
        # Ab 17.5 fuehrt EINE Engstelle alle drei Berichtsformen:
        from shelly_analyzer.services.energy_balance import measured_hours, report_consumption
        from shelly_analyzer.services.month_compare import comparable_hours, comparable_windows

        feed_in = 0.0
        try:
            feed_in = float(getattr(getattr(self.cfg, "solar", None),
                                    "feed_in_tariff_eur_per_kwh", 0.0) or 0.0)
        except Exception:
            pass

        def _rc(a: int, b: int, nur_summe: bool = False):
            # [a, b): the hourly query includes its upper bound, so the hour
            # starting at b belongs to the next period.
            return report_consumption(self.storage.db, self.cfg, a, b - 1,
                                      unit_price=unit_price,
                                      feed_in_tariff=feed_in,
                                      totals_only=nur_summe)

        rc = _rc(y_start, y_end)
        rc_prev = _rc(db_start, y_start)
        rc_swd = _rc(sw_start, sw_end, nur_summe=True)

        total_kwh = rc.total_kwh
        total_prev = rc_prev.total_kwh
        total_same_wd = rc_swd.total_kwh

        # Verglichen wird nur, was in vergleichbarem Umfang gemessen ist —
        # dieselbe Regel wie auf der Seite. Sonst 0.0 = kein Vergleich, und
        # der Bericht nennt, womit er nicht vergleichen kann.
        no_compare: List[str] = []
        if not comparable_windows(self.storage.db, self.cfg,
                                  (y_start, y_end), (db_start, y_start)):
            total_prev = 0.0
            no_compare.append("prev_day")
        if not comparable_windows(self.storage.db, self.cfg,
                                  (y_start, y_end), (sw_start, sw_end)):
            total_same_wd = 0.0
            no_compare.append("same_wd")

        # Das Stundenprofil kommt aus derselben Rechnung wie die Gesamtmenge —
        # sonst widersprechen sich Kopfzahl und Diagramm.
        hourly_total = [0.0] * 24
        for _h_ts, _v in (rc.hours_total or {}).items():
            try:
                hourly_total[datetime.fromtimestamp(int(_h_ts), tz=tz).hour] += float(_v)
            except Exception:
                pass

        namen = {str(getattr(d, "key", "")): (getattr(d, "name", "")
                                              or str(getattr(d, "key", "")))
                 for d in (self.cfg.devices or [])}
        dev_data: List[Dict[str, Any]] = []
        hourly_per_device: Dict[str, List[float]] = {}
        max_power_w = 0.0
        max_power_hour = -1

        for _key in rc.keys:
            kwh = float(rc.kwh_by_key.get(_key, 0.0))
            vals = [0.0] * 24
            for _h_ts, _v in (rc.hours_by_key.get(_key) or {}).items():
                try:
                    vals[datetime.fromtimestamp(int(_h_ts), tz=tz).hour] += max(0.0, float(_v))
                except Exception:
                    pass
            peak_w = 0.0
            peak_hour = -1
            hdf = self._query_device_hourly(_key, y_start, y_end - 1)
            if hdf is not None and not hdf.empty and "avg_power_w" in hdf.columns:
                for _, row in hdf.iterrows():
                    try:
                        pw = float(row.get("avg_power_w", 0) or 0)
                        if pw > peak_w:
                            peak_w = pw
                            peak_hour = datetime.fromtimestamp(
                                int(row.get("hour_ts", 0)), tz=tz).hour
                    except Exception:
                        pass
            if peak_w > max_power_w:
                max_power_w = peak_w
                max_power_hour = peak_hour
            if kwh <= 0:
                continue
            name = namen.get(_key, _key)
            # Je Geraet dieselbe Regel: ein spaeter dazugekommener Zaehler hat
            # auch dann keinen Vortag, wenn das Haus einen hat.
            messstunden = len(rc.hours_by_key.get(_key) or {})
            dev_data.append({
                "name": name, "kwh": kwh,
                "prev": (float(rc_prev.kwh_by_key.get(_key, 0.0))
                         if "prev_day" not in no_compare and comparable_hours(
                             messstunden, len(rc_prev.hours_by_key.get(_key) or {}))
                         else 0.0),
                "same_wd": float(rc_swd.kwh_by_key.get(_key, 0.0)),
                # Jeder Kreis wird bepreist wie seine Kachel im Kosten-Tab:
                # Mieter voll, Eigner nur der netzbediente Anteil.
                "cost": rc.cost_for(_key, kwh),
                "peak_w": peak_w, "peak_hour": peak_hour,
                "share_pct": 0.0,  # filled in below
                "role": "tenant" if _key in rc.tenant_keys else "owner",
            })
            hourly_per_device[name] = vals

        dev_data.sort(key=lambda x: x["kwh"], reverse=True)
        for dd in dev_data:
            dd["share_pct"] = (dd["kwh"] / total_kwh * 100) if total_kwh > 0 else 0.0
            if dd["prev"] > 0:
                dd["delta_pct"] = ((dd["kwh"] - dd["prev"]) / dd["prev"]) * 100
            else:
                dd["delta_pct"] = None

        # Biggest mover (absolute kWh change vs previous day)
        biggest_mover: Optional[Dict[str, Any]] = None
        for dd in dev_data:
            if dd["prev"] > 0:
                diff = dd["kwh"] - dd["prev"]
                if biggest_mover is None or abs(diff) > abs(biggest_mover.get("diff", 0)):
                    biggest_mover = {"name": dd["name"], "diff": diff, "from": dd["prev"], "to": dd["kwh"]}

        # Kosten kommen aus der Kette: mit Netzzaehler die Netzposition
        # (Bezug x Tarif - Einspeisung x Verguetung), sonst Kreise x Anteil.
        # `total_kwh * unit_price` hat auf Erzeugung und auf Doppelzaehler
        # vollen Verbrauchstarif berechnet.
        total_cost = rc.total_cost
        prev_total_cost = 0.0 if "prev_day" in no_compare else rc_prev.total_cost

        # Peak hour + top-3 hours (consumption, not power)
        hours_sorted = sorted(enumerate(hourly_total), key=lambda x: -x[1])
        top_hours = [(h, v) for h, v in hours_sorted if v > 0][:3]
        peak_h = hours_sorted[0][0] if hours_sorted and hours_sorted[0][1] > 0 else -1
        peak_h_kwh = hourly_total[peak_h] if peak_h >= 0 else 0.0
        # Cheapest 3 hours (lowest non-zero consumption — useful for "when we were away")
        low_hours = [(h, v) for h, v in sorted(enumerate(hourly_total), key=lambda x: x[1]) if v > 0][:3]

        # Night base load (00–05 avg)
        night_kwh = sum(hourly_total[h] for h in range(0, 5))
        standby_w = (night_kwh / 5) * 1000 if night_kwh > 0 else 0.0
        standby_annual_kwh = standby_w * 8760 / 1000 if standby_w > 0 else 0.0
        standby_annual_cost = standby_annual_kwh * unit_price

        # Load factor: avg power / peak power (1.0 = perfectly flat)
        avg_w = (total_kwh / 24) * 1000 if total_kwh > 0 else 0.0
        load_factor = (avg_w / max_power_w) if max_power_w > 0 else 0.0

        # CO2 — solar-aware footprint over the generation chain (grid at the
        # mix, self-consumed PV / battery at embodied factors, feed-in = 0 g),
        # falling back to a flat grid-mix estimate when no PV/grid meter exists.
        co2_kg = 0.0
        co2_g_per_kwh = 0.0
        try:
            co2_cfg = getattr(self.cfg, "co2", None)
            if co2_cfg and getattr(co2_cfg, "enabled", False):
                co2_g_per_kwh = float(getattr(self.cfg.pricing, "co2_intensity_g_per_kwh", 380) or 380)
                co2_kg = total_kwh * co2_g_per_kwh / 1000
                try:
                    from shelly_analyzer.services.energy_balance import compute_co2
                    _zone = str(getattr(co2_cfg, "bidding_zone", "DE_LU") or "DE_LU")
                    _dfi = self.storage.db.query_co2_intensity(_zone, y_start, y_end + 3600)
                    _imap, _avg = {}, co2_g_per_kwh
                    if _dfi is not None and not _dfi.empty:
                        import pandas as _pd
                        _civ = _pd.to_numeric(_dfi["intensity_g_per_kwh"], errors="coerce")
                        _m = float(_civ.mean())
                        if _m == _m and _m > 0:
                            _avg = _m
                        _imap = {int(h): float(v) for h, v in zip(_dfi["hour_ts"], _civ.fillna(_avg))}
                    _r = compute_co2(self.storage.db, self.cfg, y_start, y_end - 1,
                                     intensity_by_hour=_imap, default_intensity=_avg)
                    if _r.load_kwh > 0:
                        co2_kg = _r.property_kg
                        co2_g_per_kwh = _r.effective_intensity or co2_g_per_kwh
                except Exception:
                    logger.debug("digest solar-aware co2 failed", exc_info=True)
        except Exception:
            pass

        # Month-to-date projection
        proj_kwh = 0.0
        proj_cost = 0.0
        try:
            days_in_month = calendar.monthrange(now.year, now.month)[1]
            if anchor is None and now.day > 1:
                m_start = int(now.replace(day=1, hour=0, minute=0, second=0, microsecond=0).timestamp())
                m_kwh = _rc(m_start, y_end, nur_summe=True).total_kwh
                if m_kwh > 0:
                    proj_kwh = m_kwh / (now.day - 1) * days_in_month
                    proj_cost = proj_kwh * unit_price
        except Exception:
            pass

        # Spot price savings (if dynamic)
        spot_cost = None
        try:
            zone = getattr(self.cfg.spot_price, "bidding_zone", None)
            if zone and getattr(self.cfg.spot_price, "enabled", False):
                df = self.storage.db.query_spot_prices(zone, y_start, y_end)
                if df is not None and not df.empty:
                    spot_map = {}
                    for _, r in df.iterrows():
                        spot_map[int(r["slot_ts"])] = float(r["price_eur_mwh"]) / 1000.0
                    spot_total = 0.0
                    for h in range(24):
                        slot_ts = y_start + h * 3600
                        p = spot_map.get(slot_ts)
                        if p is not None:
                            spot_total += hourly_total[h] * p
                    if spot_total > 0:
                        spot_cost = spot_total
        except Exception:
            pass

        # Laengere Bezuege: ein Vortag kann ein Ausreisser sein, ein
        # Wochenschnitt nicht. Die Tageswerte der letzten sieben Tage
        # tragen ausserdem den Verlauf im Bericht.
        last7: List[Tuple[str, float]] = []
        avg7_kwh = 0.0
        avg30_kwh = 0.0
        try:
            for zurueck in range(6, -1, -1):
                tag = yesterday - timedelta(days=zurueck)
                t0 = int(tag.replace(hour=0, minute=0, second=0,
                                     microsecond=0).timestamp())
                # Ein Tag ohne jede Messung ist kein Tag mit 0 kWh.
                if not any(measured_hours(self.storage.db, self.cfg,
                                          t0, t0 + 86400).values()):
                    continue
                summe = _rc(t0, t0 + 86400, nur_summe=True).total_kwh
                last7.append((tag.strftime("%a"), round(summe, 2)))
            t7 = int((yesterday - timedelta(days=6)).replace(
                hour=0, minute=0, second=0, microsecond=0).timestamp())
            t30 = int((yesterday - timedelta(days=29)).replace(
                hour=0, minute=0, second=0, microsecond=0).timestamp())
            if last7 and comparable_windows(self.storage.db, self.cfg,
                                            (y_start, y_end), (t7, y_end), per=7):
                avg7_kwh = sum(v for _, v in last7) / len(last7)
            else:
                no_compare.append("avg7")
            if comparable_windows(self.storage.db, self.cfg,
                                  (y_start, y_end), (t30, y_end), per=30):
                avg30_kwh = _rc(t30, y_end, nur_summe=True).total_kwh / 30.0
            else:
                no_compare.append("avg30")
        except Exception:
            logger.exception("longer-term averages failed")

        return {
            "tz": tz,
            "now": now,
            "yesterday": yesterday,
            "last7_days": last7,
            "avg7_kwh": avg7_kwh,
            "avg30_kwh": avg30_kwh,
            "y_start": y_start,
            "y_end": y_end,
            "date_label": "%s, %s" % (weekday_name_local(self.lang, yesterday),
                                      yesterday.strftime("%d.%m.%Y")),
            "unit_price": unit_price,
            "total_kwh": total_kwh,
            "total_cost": total_cost,
            "total_prev": total_prev,
            "prev_total_cost": prev_total_cost,
            "total_same_wd": total_same_wd,
            "no_compare": no_compare,
            "dev_data": dev_data,
            "hourly_total": hourly_total,
            "hourly_per_device": hourly_per_device,
            "max_power_w": max_power_w,
            "max_power_hour": max_power_hour,
            "avg_w": avg_w,
            "load_factor": load_factor,
            "peak_h": peak_h,
            "peak_h_kwh": peak_h_kwh,
            "top_hours": top_hours,
            "low_hours": low_hours,
            "night_kwh": night_kwh,
            "standby_w": standby_w,
            "standby_annual_kwh": standby_annual_kwh,
            "standby_annual_cost": standby_annual_cost,
            "co2_kg": co2_kg,
            "co2_g_per_kwh": co2_g_per_kwh,
            "proj_kwh": proj_kwh,
            "proj_cost": proj_cost,
            "spot_cost": spot_cost,
            "biggest_mover": biggest_mover,
            # Die Bilanz — damit ein Bericht nicht nur eine Zahl behauptet,
            # sondern zeigt, woher sie kommt.
            "basis": rc.basis,
            "balance": (rc.balance.as_dict() if rc.balance is not None else None),
            "owner_kwh": rc.owner_kwh,
            "tenant_kwh": rc.tenant_kwh,
            "tenant_billed_eur": rc.tenant_billed_eur,
            "grid_cost_eur": rc.grid_cost_eur,
            "feed_in_revenue_eur": rc.feed_in_revenue_eur,
            "owner_share": rc.owner_share,
            "excluded_meters": dict(rc.excluded),
            "circuits_kwh": sum(rc.kwh_by_key.values()),
        }

    def _build_daily_summary(self) -> str:
        """Build a rich daily summary text message (Telegram / webhook / plain email)."""
        data = self._build_daily_data()
        return self._format_daily_text(data)

    def _format_daily_text(self, data: Dict[str, Any]) -> str:
        """Der Tagesbericht als Telegram-/Webhook-Nachricht.

        🔴 Bis 17.5.1 stand hier jeder Text als englisches Literal, wie im
        PDF. Wer die App auf Deutsch stellte, bekam den Bericht trotzdem
        auf Englisch — und seit 17.5.2 waere die Mail sonst englisch und
        das angehaengte PDF deutsch gewesen.
        """
        T, z, vz = self._t, self._z, self._vz
        lines: List[str] = [
            "📊 %s – %s" % (T("digest.daily_title"), data["date_label"]), ""]

        lines.append("🔋 %s: %s kWh | %s €"
                     % (T("digest.total"), z(data["total_kwh"], 2),
                        z(data["total_cost"], 2)))
        if data["total_prev"] > 0:
            pct = ((data["total_kwh"] - data["total_prev"]) / data["total_prev"]) * 100
            arrow = "📈" if pct > 5 else "📉" if pct < -5 else "➡️"
            diff_eur = (data["total_kwh"] - data["total_prev"]) * data["unit_price"]
            lines.append("%s %s: %s%% (%s €)"
                         % (arrow, T("digest.vs_prev_day"), vz(pct, 1), vz(diff_eur, 2)))
        if data["total_same_wd"] > 0:
            pct = ((data["total_kwh"] - data["total_same_wd"]) / data["total_same_wd"]) * 100
            arrow = "📈" if pct > 5 else "📉" if pct < -5 else "➡️"
            lines.append("%s %s: %s%%" % (arrow, T("digest.vs_same_wd"), vz(pct, 1)))
        lines.append("")

        lines.append("⚡ %s:" % T("digest.devices"))
        for dd in data["dev_data"]:
            delta = ""
            if dd["delta_pct"] is not None:
                pct = dd["delta_pct"]
                arrow = "📈" if pct > 5 else "📉" if pct < -5 else "➡️"
                delta = " %s%s%%" % (arrow, vz(pct, 0))
            peak_info = (" | " + T("digest.peak", w=z(dd["peak_w"], 0),
                                   h="%02d" % dd["peak_hour"])
                         if dd["peak_hour"] >= 0 else "")
            lines.append("  %s: %s kWh | %s € (%s%%)%s%s"
                         % (dd["name"], z(dd["kwh"], 2), z(dd["cost"], 2),
                            z(dd["share_pct"], 0), delta, peak_info))
        if not data["dev_data"]:
            lines.append("  " + T("digest.no_data"))
        lines.append("")

        mover = data["biggest_mover"]
        if mover and abs(mover["diff"]) * data["unit_price"] >= 0.20:
            arrow = "📈" if mover["diff"] > 0 else "📉"
            lines.append("%s %s: %s %s → %s kWh (%s kWh, %s €)"
                         % (arrow, T("digest.biggest_mover"), mover["name"],
                            z(mover["from"], 1), z(mover["to"], 1),
                            vz(mover["diff"], 1),
                            vz(mover["diff"] * data["unit_price"], 2)))

        if data["peak_h"] >= 0:
            lines.append("⏰ %s: %02d:00–%02d:00 (%s kWh)"
                         % (T("digest.peak_hour"), data["peak_h"],
                            data["peak_h"] + 1, z(data["peak_h_kwh"], 2)))
        if data["top_hours"]:
            tops = ", ".join("%02dh (%s kWh)" % (h, z(v, 2)) for h, v in data["top_hours"])
            lines.append("🏆 %s: %s" % (T("digest.top3"), tops))
        if data["low_hours"]:
            lows = ", ".join("%02dh (%s kWh)" % (h, z(v, 2)) for h, v in data["low_hours"])
            lines.append("💤 %s: %s" % (T("digest.low3"), lows))

        if data["max_power_w"] > 0:
            lines.append("🚀 %s: %s W @ %02d:00  (%s)"
                         % (T("digest.max_power"), z(data["max_power_w"], 0),
                            data["max_power_hour"],
                            T("digest.load_factor",
                              v=z(data["load_factor"] * 100, 0),
                              w=z(data["avg_w"], 0))))

        if data["standby_w"] > 0:
            lines.append("🌙 %s: ~%s W  (%s)"
                         % (T("digest.night_base"), z(data["standby_w"], 0),
                            T("digest.night_base_sub",
                              kwh=z(data["standby_annual_kwh"], 0),
                              eur=z(data["standby_annual_cost"], 0))))

        if data["co2_kg"] > 0:
            lines.append("🌍 CO₂: %s kg  (%s)"
                         % (z(data["co2_kg"], 1),
                            T("digest.grid_mix", v=z(data["co2_g_per_kwh"], 0))))

        if data["spot_cost"] is not None:
            delta = data["spot_cost"] - data["total_cost"]
            icon = "💚" if delta < 0 else "💔" if delta > 0 else "➡️"
            # Der Schluessel bringt seine Klammern selbst mit — sonst steht
            # dort "((−1,19 ggue. Festtarif))".
            lines.append("%s %s: %s €  %s"
                         % (icon, T("digest.spot_today"), z(data["spot_cost"], 2),
                            T("digest.vs_fixed", v=vz(delta, 2))))

        if data["proj_kwh"] > 0:
            lines.append("📅 %s: ~%s kWh | ~%s €"
                         % (T("digest.month_proj"), z(data["proj_kwh"], 0),
                            z(data["proj_cost"], 0)))

        hourly = data["hourly_total"]
        if any(v > 0 for v in hourly):
            lines.append("")
            lines.append("📊 %s:" % T("digest.profile24"))
            max_h = max(hourly) or 1
            for h in [0, 3, 6, 9, 12, 15, 18, 21]:
                val = hourly[h]
                bar_len = int(val / max_h * 12)
                bar = "█" * bar_len + "░" * (12 - bar_len)
                lines.append("  %02dh %s %s" % (h, bar, z(val, 2)))

        return "\n".join(lines)

    def _build_monthly_data(self, anchor: Optional[date] = None) -> Dict[str, Any]:
        """Collect a rich monthly stat dict used by text, HTML and chart builders.

        ``anchor`` picks any day IN the month to report on; without it, the month
        just gone — what the scheduled digest sends.
        """
        import calendar
        from zoneinfo import ZoneInfo

        tz = ZoneInfo("Europe/Berlin")
        now = datetime.now(tz)
        if anchor is not None:
            last_month_start = datetime(anchor.year, anchor.month, 1, tzinfo=tz)
            if anchor.month == 12:
                last_month_end = datetime(anchor.year + 1, 1, 1, tzinfo=tz)
            else:
                last_month_end = datetime(anchor.year, anchor.month + 1, 1, tzinfo=tz)
        else:
            last_month_end = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            last_month_start = (last_month_end - timedelta(days=1)).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        prev_month_start = (last_month_start - timedelta(days=1)).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        month_label = "%s %d" % (month_name_local(self.lang,
                                                  last_month_start.month),
                                 last_month_start.year)
        days_in_month = calendar.monthrange(last_month_start.year, last_month_start.month)[1]

        unit_price = 0.30
        try:
            unit_price = float(self.cfg.pricing.unit_price_gross())
        except Exception:
            pass

        ms_ts = int(last_month_start.timestamp())
        me_ts = int(last_month_end.timestamp())
        ps_ts = int(prev_month_start.timestamp())

        total_kwh = 0.0
        total_prev = 0.0
        dev_data: List[Dict[str, Any]] = []
        # day number (1..N) -> kwh
        daily_totals: Dict[int, float] = {}
        # weekday 0=Mon..6=Sun -> list of daily kwh
        weekday_totals: Dict[int, List[float]] = {i: [] for i in range(7)}
        # hour-of-day 0..23 -> cumulative kwh across the whole month
        hour_totals = [0.0] * 24

        # Dieselbe Engstelle wie im Tagesbericht — siehe dort, warum die Summe
        # ueber alle Geraete falsch war.
        from shelly_analyzer.services.energy_balance import report_consumption
        from shelly_analyzer.services.month_compare import comparable_hours, comparable_windows

        feed_in = 0.0
        try:
            feed_in = float(getattr(getattr(self.cfg, "solar", None),
                                    "feed_in_tariff_eur_per_kwh", 0.0) or 0.0)
        except Exception:
            pass

        def _rc(a: int, b: int, nur_summe: bool = False):
            # [a, b): the hourly query includes its upper bound, so the hour
            # starting at b belongs to the next period.
            return report_consumption(self.storage.db, self.cfg, a, b - 1,
                                      unit_price=unit_price,
                                      feed_in_tariff=feed_in,
                                      totals_only=nur_summe)

        rc = _rc(ms_ts, me_ts)
        rc_prev = _rc(ps_ts, ms_ts, nur_summe=True)
        total_kwh = rc.total_kwh
        total_prev = rc_prev.total_kwh
        # Dieselbe Regel wie im Tagesbericht und auf der Seite.
        no_compare: List[str] = []
        if not comparable_windows(self.storage.db, self.cfg,
                                  (ms_ts, me_ts), (ps_ts, ms_ts)):
            total_prev = 0.0
            no_compare.append("prev_month")

        namen = {str(getattr(d, "key", "")): (getattr(d, "name", "")
                                              or str(getattr(d, "key", "")))
                 for d in (self.cfg.devices or [])}
        for _key in rc.keys:
            kwh = float(rc.kwh_by_key.get(_key, 0.0))
            if kwh <= 0:
                continue
            dev_data.append({
                "name": namen.get(_key, _key), "kwh": kwh,
                "prev": (float(rc_prev.kwh_by_key.get(_key, 0.0))
                         if not no_compare and comparable_hours(
                             len(rc.hours_by_key.get(_key) or {}),
                             len(rc_prev.hours_by_key.get(_key) or {}))
                         else 0.0),
                "cost": rc.cost_for(_key, kwh), "share_pct": 0.0, "delta_pct": None,
                "role": "tenant" if _key in rc.tenant_keys else "owner",
            })

        # Tages- und Stundenverteilung aus derselben Rechnung wie die Summe.
        for _h_ts, _v in (rc.hours_total or {}).items():
            try:
                dt_row = datetime.fromtimestamp(int(_h_ts), tz=tz)
                kwh_row = max(0.0, float(_v))
                daily_totals[dt_row.day] = daily_totals.get(dt_row.day, 0.0) + kwh_row
                hour_totals[dt_row.hour] += kwh_row
            except Exception:
                pass

        # Daily sums → weekday bucket
        for day_num, day_kwh in daily_totals.items():
            try:
                dt_day = last_month_start.replace(day=day_num)
                weekday_totals[dt_day.weekday()].append(day_kwh)
            except Exception:
                pass

        dev_data.sort(key=lambda x: x["kwh"], reverse=True)
        for dd in dev_data:
            dd["share_pct"] = (dd["kwh"] / total_kwh * 100) if total_kwh > 0 else 0.0
            if dd["prev"] > 0:
                dd["delta_pct"] = ((dd["kwh"] - dd["prev"]) / dd["prev"]) * 100

        total_cost = rc.total_cost
        prev_total_cost = 0.0 if no_compare else rc_prev.total_cost
        avg_daily = total_kwh / days_in_month if days_in_month else 0.0
        avg_daily_cost = avg_daily * unit_price

        best_day = worst_day = None
        best_day_kwh = worst_day_kwh = 0.0
        if daily_totals:
            nonzero = {d: v for d, v in daily_totals.items() if v > 0}
            if nonzero:
                best_day = min(nonzero, key=nonzero.get)
                worst_day = max(nonzero, key=nonzero.get)
                best_day_kwh = nonzero[best_day]
                worst_day_kwh = nonzero[worst_day]

        # Weekday averages
        wd_labels = weekday_names_local(self.lang, short=True)
        weekday_avgs: List[float] = []
        for i in range(7):
            vals = weekday_totals[i]
            weekday_avgs.append(sum(vals) / len(vals) if vals else 0.0)
        # Weekday vs weekend ratio
        wkday_vals = [v for i in range(5) for v in weekday_totals[i]]
        wkend_vals = [v for i in (5, 6) for v in weekday_totals[i]]
        wkday_avg = sum(wkday_vals) / len(wkday_vals) if wkday_vals else 0.0
        wkend_avg = sum(wkend_vals) / len(wkend_vals) if wkend_vals else 0.0

        # Peak hour of day (summed across all days of month)
        peak_hour_idx = -1
        peak_hour_kwh = 0.0
        if any(v > 0 for v in hour_totals):
            peak_hour_idx = max(range(24), key=lambda h: hour_totals[h])
            peak_hour_kwh = hour_totals[peak_hour_idx]

        # Biggest mover (abs kWh change vs previous month)
        biggest_mover: Optional[Dict[str, Any]] = None
        for dd in dev_data:
            if dd["prev"] > 0:
                diff = dd["kwh"] - dd["prev"]
                if biggest_mover is None or abs(diff) > abs(biggest_mover.get("diff", 0)):
                    biggest_mover = {"name": dd["name"], "diff": diff, "from": dd["prev"], "to": dd["kwh"]}

        # CO2 — the month's footprint over the whole generation chain, the same
        # figure the CO₂ tab shows for that month (grid-only homes reduce to
        # the flat grid mix on their own).
        co2_kg = 0.0
        co2_g_per_kwh = 0.0
        try:
            co2_g_per_kwh = float(getattr(self.cfg.pricing, "co2_intensity_g_per_kwh", 380) or 380)
            co2_kg = total_kwh * co2_g_per_kwh / 1000
            co2_cfg = getattr(self.cfg, "co2", None)
            if co2_cfg and getattr(co2_cfg, "enabled", False):
                from shelly_analyzer.services.energy_balance import compute_co2
                import pandas as _pd
                _zone = str(getattr(co2_cfg, "bidding_zone", "DE_LU") or "DE_LU")
                _dfi = self.storage.db.query_co2_intensity(_zone, ms_ts, me_ts + 3600)
                _imap, _avg = {}, co2_g_per_kwh
                if _dfi is not None and not _dfi.empty:
                    _civ = _pd.to_numeric(_dfi["intensity_g_per_kwh"], errors="coerce")
                    _imap = {int(h): float(v) for h, v in zip(_dfi["hour_ts"], _civ) if v == v and v > 0}
                    if _imap:
                        _avg = sum(_imap.values()) / len(_imap)
                _r = compute_co2(self.storage.db, self.cfg, ms_ts, me_ts - 1,
                                 intensity_by_hour=_imap, default_intensity=_avg)
                if _r.load_kwh > 0:
                    co2_kg = _r.property_kg
                    co2_g_per_kwh = _r.effective_intensity or co2_g_per_kwh
        except Exception:
            logger.debug("monthly digest co2 failed", exc_info=True)

        year_proj = avg_daily * 365
        year_cost = year_proj * unit_price

        return {
            "tz": tz,
            "month_label": month_label,
            "days_in_month": days_in_month,
            "last_month_start": last_month_start,
            "last_month_end": last_month_end,
            "ms_ts": ms_ts,
            "me_ts": me_ts,
            "unit_price": unit_price,
            "total_kwh": total_kwh,
            "total_cost": total_cost,
            "total_prev": total_prev,
            "prev_total_cost": prev_total_cost,
            "no_compare": no_compare,
            "dev_data": dev_data,
            "daily_totals": daily_totals,
            "weekday_avgs": weekday_avgs,
            "wd_labels": wd_labels,
            "wkday_avg": wkday_avg,
            "wkend_avg": wkend_avg,
            "hour_totals": hour_totals,
            "peak_hour_idx": peak_hour_idx,
            "peak_hour_kwh": peak_hour_kwh,
            "avg_daily": avg_daily,
            "avg_daily_cost": avg_daily_cost,
            "best_day": best_day,
            "best_day_kwh": best_day_kwh,
            "worst_day": worst_day,
            "worst_day_kwh": worst_day_kwh,
            "co2_kg": co2_kg,
            "co2_g_per_kwh": co2_g_per_kwh,
            "year_proj": year_proj,
            "year_cost": year_cost,
            "biggest_mover": biggest_mover,
            "basis": rc.basis,
            "balance": (rc.balance.as_dict() if rc.balance is not None else None),
            "owner_kwh": rc.owner_kwh,
            "tenant_kwh": rc.tenant_kwh,
            "tenant_billed_eur": rc.tenant_billed_eur,
            "grid_cost_eur": rc.grid_cost_eur,
            "feed_in_revenue_eur": rc.feed_in_revenue_eur,
            "owner_share": rc.owner_share,
            "excluded_meters": dict(rc.excluded),
            "circuits_kwh": sum(rc.kwh_by_key.values()),
        }

    def _build_monthly_summary(self) -> str:
        data = self._build_monthly_data()
        return self._format_monthly_text(data)

    def _format_monthly_text(self, data: Dict[str, Any]) -> str:
        T, z, vz = self._t, self._z, self._vz
        lines: List[str] = [
            "📊 %s – %s" % (T("digest.monthly_title"), data["month_label"]), ""]

        lines.append("🔋 %s: %s kWh | %s €"
                     % (T("digest.total"), z(data["total_kwh"], 1),
                        z(data["total_cost"], 2)))
        if data["total_prev"] > 0:
            pct = ((data["total_kwh"] - data["total_prev"]) / data["total_prev"]) * 100
            diff_kwh = data["total_kwh"] - data["total_prev"]
            diff_cost = diff_kwh * data["unit_price"]
            arrow = "📈" if pct > 5 else "📉" if pct < -5 else "➡️"
            lines.append("%s %s: %s%% (%s kWh | %s €)"
                         % (arrow, T("digest.vs_prev_month"), vz(pct, 1),
                            vz(diff_kwh, 1), vz(diff_cost, 2)))
        lines.append("📅 %s: %s kWh | %s €"
                     % (T("digest.daily_avg"), z(data["avg_daily"], 1),
                        z(data["avg_daily_cost"], 2)))
        lines.append("")

        lines.append("⚡ %s:" % T("digest.device_ranking"))
        for i, dd in enumerate(data["dev_data"]):
            medal = ["🥇", "🥈", "🥉"][i] if i < 3 else "  %d." % (i + 1)
            delta = ""
            if dd["delta_pct"] is not None:
                pr = dd["delta_pct"]
                arrow = "📈" if pr > 5 else "📉" if pr < -5 else "➡️"
                delta = " %s%s%%" % (arrow, vz(pr, 0))
            lines.append("%s %s: %s kWh | %s € | %s%%%s"
                         % (medal, dd["name"], z(dd["kwh"], 1), z(dd["cost"], 2),
                            z(dd["share_pct"], 0), delta))
        if not data["dev_data"]:
            lines.append("  " + T("digest.no_data"))
        lines.append("")

        mover = data["biggest_mover"]
        if mover and abs(mover["diff"]) * data["unit_price"] >= 1.0:
            arrow = "📈" if mover["diff"] > 0 else "📉"
            lines.append("%s %s: %s %s → %s kWh (%s kWh, %s €)"
                         % (arrow, T("digest.biggest_mover"), mover["name"],
                            z(mover["from"], 0), z(mover["to"], 0),
                            vz(mover["diff"], 0),
                            vz(mover["diff"] * data["unit_price"], 2)))

        if data["best_day"] is not None:
            lines.append("✅ %s: %02d. (%s kWh)"
                         % (T("digest.best_day"), data["best_day"],
                            z(data["best_day_kwh"], 1)))
        if data["worst_day"] is not None:
            lines.append("❌ %s: %02d. (%s kWh)"
                         % (T("digest.worst_day"), data["worst_day"],
                            z(data["worst_day_kwh"], 1)))

        if any(v > 0 for v in data["weekday_avgs"]):
            wd = data["weekday_avgs"]
            parts = " | ".join("%s %s" % (lbl, z(v, 1))
                               for lbl, v in zip(data["wd_labels"], wd))
            lines.append("📆 %s: %s" % (T("digest.weekday_avg"), parts))
            if data["wkday_avg"] > 0 and data["wkend_avg"] > 0:
                diff_pct = ((data["wkend_avg"] - data["wkday_avg"]) / data["wkday_avg"]) * 100
                icon = "🏡" if diff_pct > 0 else "🏢"
                lines.append("%s %s: %s vs. %s kWh (%s%%)"
                             % (icon, T("digest.weekend_vs_weekday"),
                                z(data["wkend_avg"], 1), z(data["wkday_avg"], 1),
                                vz(diff_pct, 0)))

        if data["peak_hour_idx"] >= 0:
            lines.append("⏰ %s: %02d:00 (%s)"
                         % (T("digest.busiest_hour"), data["peak_hour_idx"],
                            T("digest.over_days", v=z(data["peak_hour_kwh"], 1),
                              d=data["days_in_month"])))

        if data["co2_kg"] > 0:
            lines.append("🌍 CO₂: %s kg | %s %s"
                         % (z(data["co2_kg"], 1), z(data["co2_kg"] / 22, 0),
                            T("digest.tree_days")))

        if data["year_proj"] > 0:
            lines.append("📆 %s: ~%s kWh | ~%s €"
                         % (T("digest.year_proj"), z(data["year_proj"], 0),
                            z(data["year_cost"], 0)))

        daily_totals = data["daily_totals"]
        if daily_totals:
            lines.append("")
            lines.append("📊 %s:" % T("digest.daily_profile"))
            max_d = max(daily_totals.values()) or 1
            for d in sorted(daily_totals.keys()):
                v = daily_totals[d]
                bar_len = int(v / max_d * 16)
                bar = "█" * bar_len + "░" * (16 - bar_len)
                lines.append("  %02d. %s %s" % (d, bar, z(v, 1)))

        return "\n".join(lines)

    # ── HTML email body builders ──────────────────────────────────────

    _HTML_PALETTE = [
        "#3b82f6", "#ef4444", "#f59e0b", "#22c55e", "#8b5cf6",
        "#ec4899", "#14b8a6", "#f97316", "#a78bfa", "#facc15",
    ]

    def _html_card(self, title: str, value: str, sub: str = "", color: str = "#6aa7ff") -> str:
        return (
            '<td style="padding:6px">'
            '<div style="background:#1a2332;border-left:3px solid ' + color + ';'
            'border-radius:6px;padding:10px 12px;min-width:120px">'
            '<div style="font-size:10px;color:#9fb0c3;text-transform:uppercase;letter-spacing:0.5px">' + self._html_esc(title) + '</div>'
            '<div style="font-size:18px;color:#ffffff;font-weight:700;margin-top:2px">' + self._html_esc(value) + '</div>'
            + ('<div style="font-size:10px;color:#9fb0c3;margin-top:1px">' + self._html_esc(sub) + '</div>' if sub else '')
            + '</div></td>'
        )

    @staticmethod
    def _html_esc(s) -> str:
        import html as _html
        return _html.escape(str(s))

    def _html_header(self, title: str, subtitle: str) -> str:
        return (
            '<tr><td style="background:linear-gradient(135deg,#6aa7ff 0%,#8b5cf6 100%);'
            'padding:18px 24px;border-radius:10px 10px 0 0">'
            '<div style="font-size:22px;font-weight:700;color:#ffffff">⚡ ' + self._html_esc(title) + '</div>'
            '<div style="font-size:12px;color:rgba(255,255,255,0.88);margin-top:2px">' + self._html_esc(subtitle) + '</div>'
            '</td></tr>'
        )

    def _html_arrow(self, pct: float) -> str:
        # Auch hier die Trennzeichen der Sprache: in derselben Tabellenzeile
        # stand sonst "7,34 kWh" neben "-13.0%".
        wert = self._vz(pct, 1)
        if pct > 5:
            return '<span style="color:#ef4444">▲ %s%%</span>' % wert
        if pct < -5:
            return '<span style="color:#22c55e">▼ %s%%</span>' % wert
        return '<span style="color:#9fb0c3">➡ %s%%</span>' % wert

    def _html_thead(self, delta_spalte: str, letzte: str = "",
                    vorne_leer: bool = False) -> str:
        """Kopfzeile der Geraetetabelle — einmal fuer Tag und Monat.

        Stand bis 17.5.1 zweimal wortgleich im Quelltext; eine Uebersetzung
        haette man dann auch zweimal nachziehen muessen.
        """
        T = self._t
        spalten = [("left", T("digest.col.name")), ("right", "kWh"),
                   ("right", T("digest.col.cost")), ("right", T("digest.col.share")),
                   ("right", delta_spalte)]
        if letzte:
            spalten.append(("right", letzte))
        vor = ('<th style="padding:6px 8px;border-bottom:1px solid #2a3542">'
               '</th>' if vorne_leer else "")
        return ("<thead><tr>" + vor + "".join(
            '<th style="text-align:%s;color:#9fb0c3;padding:6px 8px;'
            'border-bottom:1px solid #2a3542;font-weight:600">%s</th>'
            % (ausr, self._html_esc(txt)) for ausr, txt in spalten)
            + "</tr></thead><tbody>")

    def _format_daily_html(self, data: Dict[str, Any], chart_cid: Optional[str] = None) -> str:
        """Der Tagesbericht als HTML-Mail — in der eingestellten Sprache."""
        esc = self._html_esc
        T, z, vz = self._t, self._z, self._vz
        unit_price = data["unit_price"]

        # Build per-device rows
        dev_rows = []
        for i, dd in enumerate(data["dev_data"]):
            color = self._HTML_PALETTE[i % len(self._HTML_PALETTE)]
            delta_cell = "—"
            if dd["delta_pct"] is not None:
                delta_cell = self._html_arrow(dd["delta_pct"])
            peak_cell = ("—" if dd["peak_hour"] < 0
                         else "%s W @ %02d:00" % (z(dd["peak_w"], 0), dd["peak_hour"]))
            dev_rows.append(
                '<tr>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937">'
                '<span style="display:inline-block;width:10px;height:10px;background:' + color + ';border-radius:2px;margin-right:6px"></span>'
                + esc(dd["name"]) + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right;color:#e8eef6">' + "%s kWh" % z(dd["kwh"], 2) + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right;color:#e8eef6">' + "%s €" % z(dd["cost"], 2) + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right;color:#9fb0c3">' + "%s%%" % z(dd["share_pct"], 0) + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right">' + delta_cell + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right;color:#9fb0c3">' + esc(peak_cell) + '</td>'
                '</tr>'
            )

        # KPI cards
        total_line = "%s kWh" % z(data["total_kwh"], 2)
        cost_line = "%s €" % z(data["total_cost"], 2)
        vs_prev_sub = ""
        if data["total_prev"] > 0:
            pct = ((data["total_kwh"] - data["total_prev"]) / data["total_prev"]) * 100
            icon = "▲" if pct > 0 else "▼"
            vs_prev_sub = "%s %s%% %s" % (icon, vz(pct, 1), T("digest.vs_yesterday"))
        peak_sub = ""
        if data["peak_h"] >= 0:
            peak_sub = T("digest.peak_at", h="%02d" % data["peak_h"],
                         v=z(data["peak_h_kwh"], 2))

        kpis = (
            '<tr><td><table cellpadding="0" cellspacing="0" style="width:100%"><tr>'
            + self._html_card(T("digest.total_energy"), total_line, vs_prev_sub, "#6aa7ff")
            + self._html_card(T("digest.total_cost"), cost_line,
                              "@ %s ct/kWh" % z(unit_price * 100, 1), "#22c55e")
            + self._html_card(T("digest.max_power"), "%s W" % z(data["max_power_w"], 0),
                              T("digest.avg_load", w=z(data["avg_w"], 0),
                                v=z(data["load_factor"] * 100, 0)), "#f59e0b")
            + self._html_card("CO₂",
                              "%s kg" % z(data["co2_kg"], 1) if data["co2_kg"] > 0 else "–",
                              T("digest.grid_mix", v=z(data["co2_g_per_kwh"], 0))
                              if data["co2_g_per_kwh"] > 0 else "", "#8b5cf6")
            + '</tr></table></td></tr>'
        )

        extras = []
        if data["standby_w"] > 0:
            extras.append(
                '<tr><td style="padding:8px 16px;color:#9fb0c3;font-size:12px">🌙 <b style="color:#e8eef6">'
                + esc(T("digest.night_base")) + ':</b> '
                + "~%s W  (%s)" % (z(data["standby_w"], 0),
                                   T("digest.night_base_sub",
                                     kwh=z(data["standby_annual_kwh"], 0),
                                     eur=z(data["standby_annual_cost"], 0)))
                + '</td></tr>'
            )
        if data["top_hours"]:
            tops = ", ".join("%02dh (%s)" % (h, z(v, 2)) for h, v in data["top_hours"])
            extras.append(
                '<tr><td style="padding:4px 16px;color:#9fb0c3;font-size:12px">🏆 <b style="color:#e8eef6">'
                + esc(T("digest.top3")) + ':</b> ' + esc(tops) + '</td></tr>'
            )
        if data["biggest_mover"]:
            m = data["biggest_mover"]
            icon = "📈" if m["diff"] > 0 else "📉"
            extras.append(
                '<tr><td style="padding:4px 16px;color:#9fb0c3;font-size:12px">'
                + icon + ' <b style="color:#e8eef6">' + esc(T("digest.biggest_mover"))
                + ':</b> ' + esc(m["name"])
                + " %s → %s kWh (%s)" % (z(m["from"], 1), z(m["to"], 1),
                                          vz(m["diff"], 1))
                + '</td></tr>'
            )
        if data["spot_cost"] is not None:
            delta = data["spot_cost"] - data["total_cost"]
            icon = "💚" if delta < 0 else "💔" if delta > 0 else "➡"
            extras.append(
                '<tr><td style="padding:4px 16px;color:#9fb0c3;font-size:12px">'
                + icon + ' <b style="color:#e8eef6">' + esc(T("digest.spot_today"))
                + ':</b> ' + "%s €  " % z(data["spot_cost"], 2)
                + T("digest.vs_fixed",
                    v='<span style="color:%s">%s €</span>'
                      % ("#22c55e" if delta < 0 else "#ef4444", vz(delta, 2)))
                + '</td></tr>'
            )
        if data["proj_kwh"] > 0:
            extras.append(
                '<tr><td style="padding:4px 16px 12px 16px;color:#9fb0c3;font-size:12px">📅 <b style="color:#e8eef6">'
                + esc(T("digest.month_proj")) + ':</b> '
                + "~%s kWh | ~%s €" % (z(data["proj_kwh"], 0), z(data["proj_cost"], 0))
                + '</td></tr>'
            )

        chart_row = ""
        if chart_cid:
            chart_row = (
                '<tr><td style="padding:10px 16px">'
                '<img src="cid:' + esc(chart_cid) + '" alt="chart" style="width:100%;max-width:780px;border-radius:8px;display:block">'
                '</td></tr>'
            )

        return (
            '<!doctype html><html><body style="margin:0;padding:0;background:#0b0f14;'
            'font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,Helvetica,Arial,sans-serif;color:#e8eef6">'
            '<table cellpadding="0" cellspacing="0" style="width:100%;max-width:820px;margin:0 auto;background:#121821;border-radius:10px;border:1px solid #1e2937">'
            + self._html_header(T("report.title.daily"), data["date_label"])
            + kpis
            + chart_row
            + '<tr><td style="padding:14px 16px 6px 16px;font-size:13px;color:#e8eef6;font-weight:700">⚡ '
            + esc(T("digest.devices")) + '</td></tr>'
            + '<tr><td style="padding:0 16px">'
            + '<table cellpadding="0" cellspacing="0" style="width:100%;font-size:12px">'
            + self._html_thead(T("digest.col.delta_day"), T("digest.col.peak"))
            + "".join(dev_rows)
            + '</tbody></table></td></tr>'
            + "".join(extras)
            + '<tr><td style="padding:14px 16px;border-top:1px solid #1e2937;background:#0f1520;font-size:10px;color:#6a7a8a;text-align:center">'
            'Shelly Energy Analyzer · ' + self._html_esc(self._t("digest.generated"))
            + ' ' + format_datetime_local(self.lang, datetime.now())
            + '</td></tr>'
            '</table></body></html>'
        )

    def _format_monthly_html(self, data: Dict[str, Any], chart_cid: Optional[str] = None) -> str:
        """Der Monatsbericht als HTML-Mail — in der eingestellten Sprache."""
        esc = self._html_esc
        T, z, vz = self._t, self._z, self._vz

        # Device ranking rows
        dev_rows = []
        medals = ["🥇", "🥈", "🥉"]
        for i, dd in enumerate(data["dev_data"]):
            color = self._HTML_PALETTE[i % len(self._HTML_PALETTE)]
            medal = medals[i] if i < 3 else f"{i + 1}."
            delta_cell = "—"
            if dd["delta_pct"] is not None:
                delta_cell = self._html_arrow(dd["delta_pct"])
            dev_rows.append(
                '<tr>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;width:30px;text-align:center">' + medal + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937">'
                '<span style="display:inline-block;width:10px;height:10px;background:' + color + ';border-radius:2px;margin-right:6px"></span>'
                + esc(dd["name"]) + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right;color:#e8eef6">' + "%s kWh" % z(dd["kwh"], 1) + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right;color:#e8eef6">' + "%s €" % z(dd["cost"], 2) + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right;color:#9fb0c3">' + "%s%%" % z(dd["share_pct"], 0) + '</td>'
                '<td style="padding:6px 8px;border-bottom:1px solid #1e2937;text-align:right">' + delta_cell + '</td>'
                '</tr>'
            )

        # KPI cards
        total_line = "%s kWh" % z(data["total_kwh"], 0)
        cost_line = "%s €" % z(data["total_cost"], 2)
        vs_prev_sub = ""
        if data["total_prev"] > 0:
            pct = ((data["total_kwh"] - data["total_prev"]) / data["total_prev"]) * 100
            icon = "▲" if pct > 0 else "▼"
            vs_prev_sub = "%s %s%% %s" % (icon, vz(pct, 1), T("digest.vs_prev_month_short"))

        kpis = (
            '<tr><td><table cellpadding="0" cellspacing="0" style="width:100%"><tr>'
            + self._html_card(T("digest.total_energy"), total_line, vs_prev_sub, "#6aa7ff")
            + self._html_card(T("digest.total_cost"), cost_line,
                              "@ %s ct/kWh" % z(data["unit_price"] * 100, 1), "#22c55e")
            + self._html_card(T("digest.daily_avg"), "%s kWh" % z(data["avg_daily"], 1),
                              T("digest.per_day_eur", v=z(data["avg_daily_cost"], 2)),
                              "#f59e0b")
            + self._html_card("CO₂",
                              "%s kg" % z(data["co2_kg"], 1) if data["co2_kg"] > 0 else "–",
                              "%s %s" % (z(data["co2_kg"] / 22, 0), T("digest.tree_days"))
                              if data["co2_kg"] > 0 else "", "#8b5cf6")
            + '</tr></table></td></tr>'
        )

        extras = []
        if data["best_day"] is not None and data["worst_day"] is not None:
            extras.append(
                '<tr><td style="padding:8px 16px;color:#9fb0c3;font-size:12px">'
                '✅ <b style="color:#22c55e">' + esc(T("digest.best_day")) + ':</b> '
                + "%02d. (%s kWh)" % (data["best_day"], z(data["best_day_kwh"], 1))
                + '   ❌ <b style="color:#ef4444">' + esc(T("digest.worst_day")) + ':</b> '
                + "%02d. (%s kWh)" % (data["worst_day"], z(data["worst_day_kwh"], 1))
                + '</td></tr>'
            )
        if data["wkday_avg"] > 0 and data["wkend_avg"] > 0:
            diff_pct = ((data["wkend_avg"] - data["wkday_avg"]) / data["wkday_avg"]) * 100
            icon = "🏡" if diff_pct > 0 else "🏢"
            extras.append(
                '<tr><td style="padding:4px 16px;color:#9fb0c3;font-size:12px">'
                + icon + ' <b style="color:#e8eef6">'
                + esc(T("digest.weekend_vs_weekday")) + ':</b> '
                + "%s vs. %s kWh (%s%%)" % (z(data["wkend_avg"], 1),
                                            z(data["wkday_avg"], 1), vz(diff_pct, 0))
                + '</td></tr>'
            )
        if data["biggest_mover"]:
            m = data["biggest_mover"]
            icon = "📈" if m["diff"] > 0 else "📉"
            extras.append(
                '<tr><td style="padding:4px 16px;color:#9fb0c3;font-size:12px">'
                + icon + ' <b style="color:#e8eef6">' + esc(T("digest.biggest_mover"))
                + ':</b> ' + esc(m["name"])
                + " %s → %s kWh (%s)" % (z(m["from"], 0), z(m["to"], 0), vz(m["diff"], 0))
                + '</td></tr>'
            )
        if data["peak_hour_idx"] >= 0:
            extras.append(
                '<tr><td style="padding:4px 16px;color:#9fb0c3;font-size:12px">⏰ <b style="color:#e8eef6">'
                + esc(T("digest.busiest_hour")) + ':</b> '
                + "%02d:00 (%s)" % (data["peak_hour_idx"],
                                    T("digest.over_days",
                                      v=z(data["peak_hour_kwh"], 1),
                                      d=data["days_in_month"]))
                + '</td></tr>'
            )
        if data["year_proj"] > 0:
            extras.append(
                '<tr><td style="padding:4px 16px 12px 16px;color:#9fb0c3;font-size:12px">📆 <b style="color:#e8eef6">'
                + esc(T("digest.year_proj")) + ':</b> '
                + "~%s kWh | ~%s €" % (z(data["year_proj"], 0), z(data["year_cost"], 0))
                + '</td></tr>'
            )

        chart_row = ""
        if chart_cid:
            chart_row = (
                '<tr><td style="padding:10px 16px">'
                '<img src="cid:' + esc(chart_cid) + '" alt="chart" style="width:100%;max-width:780px;border-radius:8px;display:block">'
                '</td></tr>'
            )

        return (
            '<!doctype html><html><body style="margin:0;padding:0;background:#0b0f14;'
            'font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,Helvetica,Arial,sans-serif;color:#e8eef6">'
            '<table cellpadding="0" cellspacing="0" style="width:100%;max-width:820px;margin:0 auto;background:#121821;border-radius:10px;border:1px solid #1e2937">'
            + self._html_header(T("report.title.monthly"), data["month_label"])
            + kpis
            + chart_row
            + '<tr><td style="padding:14px 16px 6px 16px;font-size:13px;color:#e8eef6;font-weight:700">⚡ '
            + esc(T("digest.device_ranking")) + '</td></tr>'
            + '<tr><td style="padding:0 16px">'
            + '<table cellpadding="0" cellspacing="0" style="width:100%;font-size:12px">'
            + self._html_thead(T("digest.col.delta_month"), vorne_leer=True)
            + "".join(dev_rows)
            + '</tbody></table></td></tr>'
            + "".join(extras)
            + '<tr><td style="padding:14px 16px;border-top:1px solid #1e2937;background:#0f1520;font-size:10px;color:#6a7a8a;text-align:center">'
            'Shelly Energy Analyzer · ' + self._html_esc(self._t("digest.generated"))
            + ' ' + format_datetime_local(self.lang, datetime.now())
            + '</td></tr>'
            '</table></body></html>'
        )

    # Color palette shared by every chart subplot.
    _CHART_PALETTE = [
        "#3b82f6", "#ef4444", "#f59e0b", "#22c55e", "#8b5cf6",
        "#ec4899", "#14b8a6", "#f97316", "#a78bfa", "#facc15",
    ]

    def _style_dark_ax(self, ax) -> None:
        ax.set_facecolor("#0b0f14")
        ax.tick_params(colors="#9fb0c3", labelsize=7)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        for spine in ax.spines.values():
            spine.set_color("#333")

    def _generate_summary_chart(self, chart_type: str, data: Optional[Dict[str, Any]] = None) -> Optional[Path]:
        """Generate a 4-panel summary chart as PNG. Returns path or None.

        Daily: stacked hourly per device, device totals bar, cumulative
        cost curve, 24h power profile.

        Monthly: daily stacked vs average, device pie, weekday profile,
        hour-of-day aggregate.
        """
        try:
            import matplotlib
            matplotlib.use("Agg")
            import matplotlib.pyplot as plt

            if chart_type == "daily":
                data = data if data is not None else self._build_daily_data()
                return self._render_daily_chart(data, plt)
            if chart_type == "monthly":
                data = data if data is not None else self._build_monthly_data()
                return self._render_monthly_chart(data, plt)
            return None
        except Exception as e:
            logger.warning("Chart generation failed: %s", e)
            return None

    def _render_daily_chart(self, data: Dict[str, Any], plt) -> Optional[Path]:
        fig, axes = plt.subplots(2, 2, figsize=(11, 7), facecolor="#121821")
        for row in axes:
            for ax in row:
                self._style_dark_ax(ax)

        dev_hourly = data["hourly_per_device"]
        dev_names = [dd["name"] for dd in data["dev_data"]]
        unit_price = data["unit_price"]
        hours = list(range(24))
        palette = self._CHART_PALETTE

        # ── (0,0) Stacked hourly per device ──
        ax1 = axes[0][0]
        bottom = [0.0] * 24
        for i, name in enumerate(dev_names):
            vals = dev_hourly.get(name, [0.0] * 24)
            ax1.bar(hours, vals, bottom=bottom, color=palette[i % len(palette)], label=name, width=0.88)
            bottom = [b + v for b, v in zip(bottom, vals)]
        ax1.set_title(
            f"Hourly – {data['yesterday'].strftime('%a %d.%m.%Y')}",
            color="#e8eef6", fontsize=11, fontweight="bold",
        )
        ax1.set_xlabel("Hour", color="#9fb0c3", fontsize=9)
        ax1.set_ylabel("kWh", color="#9fb0c3", fontsize=9)
        if dev_names:
            ax1.legend(fontsize=6, facecolor="#121821", edgecolor="#333", labelcolor="#e8eef6", loc="upper left")

        # ── (0,1) Device totals bar with €/kWh labels ──
        ax2 = axes[0][1]
        if dev_names:
            kwh_vals = [dd["kwh"] for dd in data["dev_data"]]
            x = range(len(dev_names))
            bars = ax2.bar(x, kwh_vals, color=[palette[i % len(palette)] for i in range(len(dev_names))], width=0.6)
            ax2.set_xticks(list(x))
            ax2.set_xticklabels([n[:12] for n in dev_names], rotation=30, ha="right", fontsize=7)
            ax2.set_ylabel("kWh", color="#9fb0c3", fontsize=9)
            ax2.set_title("Device consumption", color="#e8eef6", fontsize=11, fontweight="bold")
            for bar, kwh in zip(bars, kwh_vals):
                cost = kwh * unit_price
                ax2.text(
                    bar.get_x() + bar.get_width() / 2,
                    bar.get_height() + 0.02,
                    f"{kwh:.2f} kWh\n{cost:.2f} €",
                    ha="center", va="bottom", color="#e8eef6", fontsize=6,
                )

        # ── (1,0) Cumulative cost curve ──
        ax3 = axes[1][0]
        cum_cost = []
        running = 0.0
        for h in range(24):
            running += data["hourly_total"][h] * unit_price
            cum_cost.append(running)
        ax3.fill_between(hours, cum_cost, color="#22c55e", alpha=0.25)
        ax3.plot(hours, cum_cost, color="#22c55e", linewidth=2)
        ax3.set_title(
            f"Cumulative cost – total {data['total_cost']:.2f} €",
            color="#e8eef6", fontsize=11, fontweight="bold",
        )
        ax3.set_xlabel("Hour", color="#9fb0c3", fontsize=9)
        ax3.set_ylabel("€", color="#9fb0c3", fontsize=9)
        if data["peak_h"] >= 0:
            ax3.axvline(data["peak_h"], color="#ef4444", linestyle="--", linewidth=0.8, alpha=0.6)
            ax3.text(
                data["peak_h"], cum_cost[data["peak_h"]] * 0.95,
                f"peak {data['peak_h']:02d}h",
                color="#ef4444", fontsize=7, ha="right", va="top",
            )

        # ── (1,1) Total-kWh profile vs night base load ──
        ax4 = axes[1][1]
        vals24 = data["hourly_total"]
        bar_colors = []
        max_v = max(vals24) if any(v > 0 for v in vals24) else 1.0
        for v in vals24:
            if v >= max_v * 0.8:
                bar_colors.append("#ef4444")
            elif v >= max_v * 0.5:
                bar_colors.append("#f59e0b")
            else:
                bar_colors.append("#3b82f6")
        ax4.bar(hours, vals24, color=bar_colors, width=0.85)
        if data["standby_w"] > 0:
            standby_kwh = data["standby_w"] / 1000.0
            ax4.axhline(standby_kwh, color="#a78bfa", linestyle="--", linewidth=0.8,
                        label=f"night base {data['standby_w']:.0f} W")
            ax4.legend(fontsize=6, facecolor="#121821", edgecolor="#333", labelcolor="#e8eef6", loc="upper left")
        ax4.set_title("Total hourly profile", color="#e8eef6", fontsize=11, fontweight="bold")
        ax4.set_xlabel("Hour", color="#9fb0c3", fontsize=9)
        ax4.set_ylabel("kWh", color="#9fb0c3", fontsize=9)

        plt.suptitle(
            f"Shelly Energy Analyzer · Daily Report · {data['date_label']}",
            color="#e8eef6", fontsize=13, fontweight="bold", y=0.995,
        )
        plt.tight_layout(pad=1.2, rect=(0, 0, 1, 0.96))
        out = self.out_dir / "data" / "runtime" / "summary_daily.png"
        out.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(str(out), dpi=150, bbox_inches="tight", facecolor="#121821")
        plt.close(fig)
        return out

    def _render_monthly_chart(self, data: Dict[str, Any], plt) -> Optional[Path]:
        fig, axes = plt.subplots(2, 2, figsize=(11, 7), facecolor="#121821")
        for row in axes:
            for ax in row:
                self._style_dark_ax(ax)

        daily_totals = data["daily_totals"]
        palette = self._CHART_PALETTE

        # ── (0,0) Daily bars vs average ──
        ax1 = axes[0][0]
        if daily_totals:
            days = sorted(daily_totals.keys())
            vals = [daily_totals[d] for d in days]
            avg = sum(vals) / len(vals) if vals else 0
            bar_colors = ["#dc2626" if v > avg * 1.3 else "#f59e0b" if v > avg else "#3b82f6" for v in vals]
            ax1.bar(days, vals, color=bar_colors, width=0.75)
            ax1.axhline(y=avg, color="#22c55e", linestyle="--", linewidth=1, label=f"Avg {avg:.1f} kWh")
            ax1.legend(fontsize=7, facecolor="#121821", edgecolor="#333", labelcolor="#e8eef6", loc="upper right")
        ax1.set_title(
            f"Daily – {data['month_label']}",
            color="#e8eef6", fontsize=11, fontweight="bold",
        )
        ax1.set_xlabel("Day", color="#9fb0c3", fontsize=9)
        ax1.set_ylabel("kWh", color="#9fb0c3", fontsize=9)

        # ── (0,1) Device share (donut) ──
        ax2 = axes[0][1]
        dev_data = data["dev_data"]
        if dev_data:
            names = [dd["name"][:14] for dd in dev_data]
            kwh_vals = [dd["kwh"] for dd in dev_data]
            wedges, _, autotexts = ax2.pie(
                kwh_vals, labels=names, autopct="%1.0f%%",
                colors=[palette[i % len(palette)] for i in range(len(dev_data))],
                wedgeprops={"width": 0.4, "edgecolor": "#0b0f14"},
                textprops={"color": "#e8eef6", "fontsize": 7},
            )
            for at in autotexts:
                at.set_fontsize(7)
                at.set_color("#ffffff")
            ax2.set_title(
                f"Device share – {data['total_kwh']:.0f} kWh",
                color="#e8eef6", fontsize=11, fontweight="bold",
            )

        # ── (1,0) Weekday profile ──
        ax3 = axes[1][0]
        wd = data["weekday_avgs"]
        if any(v > 0 for v in wd):
            colors_wd = ["#3b82f6"] * 5 + ["#f97316"] * 2  # weekdays blue, weekend orange
            ax3.bar(data["wd_labels"], wd, color=colors_wd, width=0.65)
            for i, v in enumerate(wd):
                if v > 0:
                    ax3.text(i, v + max(wd) * 0.02, f"{v:.1f}", ha="center", va="bottom",
                             color="#e8eef6", fontsize=7)
        ax3.set_title("Weekday average", color="#e8eef6", fontsize=11, fontweight="bold")
        ax3.set_ylabel("kWh/day", color="#9fb0c3", fontsize=9)

        # ── (1,1) Hour-of-day aggregate across the month ──
        ax4 = axes[1][1]
        ht = data["hour_totals"]
        if any(v > 0 for v in ht):
            max_ht = max(ht)
            bar_colors = []
            for v in ht:
                if v >= max_ht * 0.8:
                    bar_colors.append("#ef4444")
                elif v >= max_ht * 0.5:
                    bar_colors.append("#f59e0b")
                else:
                    bar_colors.append("#3b82f6")
            ax4.bar(range(24), ht, color=bar_colors, width=0.85)
        ax4.set_title("Busiest hours (month-wide)", color="#e8eef6", fontsize=11, fontweight="bold")
        ax4.set_xlabel("Hour", color="#9fb0c3", fontsize=9)
        ax4.set_ylabel("kWh", color="#9fb0c3", fontsize=9)

        plt.suptitle(
            f"Shelly Energy Analyzer · Monthly Report · {data['month_label']}",
            color="#e8eef6", fontsize=13, fontweight="bold", y=0.995,
        )
        plt.tight_layout(pad=1.2, rect=(0, 0, 1, 0.96))
        out = self.out_dir / "data" / "runtime" / "summary_monthly.png"
        out.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(str(out), dpi=150, bbox_inches="tight", facecolor="#121821")
        plt.close(fig)
        return out

    @property
    def lang(self) -> str:
        """Die eingestellte Sprache, bei jedem Zugriff frisch gelesen.

        Nicht im Konstruktor einfrieren: wer die Sprache in den
        Einstellungen umstellt, bekommt sonst bis zum Neustart weiter
        Berichte in der alten.
        """
        ui = getattr(getattr(self, "cfg", None), "ui", None)
        return normalize_lang(getattr(ui, "language", "de") or "de")

    def _t(self, schluessel: str, **kw) -> str:
        """Ein Text des Berichts in der eingestellten Sprache."""
        return _t(self.lang, schluessel, **kw)

    def _z(self, v: float, stellen: int = 2) -> str:
        """Eine Zahl mit den Trennzeichen der eingestellten Sprache."""
        return format_number_local(self.lang, v, stellen)

    def _vz(self, v: float, stellen: int = 2) -> str:
        """Dieselbe Zahl mit ausdruecklichem Vorzeichen."""
        return ("+" if v >= 0 else "\u2212") + self._z(abs(v), stellen)

    def _generate_summary_pdf(self, chart_type: str,
                              data: Optional[Dict[str, Any]] = None,
                              text: str = "",
                              out: Optional[Path] = None,
                              lang: Optional[str] = None) -> Optional[Path]:
        """Typeset the report as a real document.

        Until 17.4.0 this dumped the Telegram message into a PDF canvas
        line by line. 🔴 That destroyed the one thing the page was there
        for: the "24h profile" mixes U+2588 and U+2591, base-14 Helvetica
        has neither, and reportlab drew the SAME black box for both -- so
        0.15 kWh and 1.72 kWh looked identical. The subscript in CO₂ and
        every emoji below U+FFFF went the same way (the old filter dropped
        only codepoints ABOVE U+FFFF).

        `text` is still accepted so an old caller cannot break; it is only
        used when no data dict is available.
        """
        from .report_pdf import build_pdf

        # A download builds into its own file: the scheduled digest writes the
        # fixed summary_*.pdf, and two writers on one path would hand somebody
        # half a document.
        if out is None:
            out = self.out_dir / "data" / "runtime" / f"summary_{chart_type}.pdf"
        if not data:
            logger.info("no report data for %s PDF -- skipped", chart_type)
            return None
        chart = self.out_dir / "data" / "runtime" / f"summary_{chart_type}.png"
        # 🔴 Die Sprache kommt aus der Konfiguration, nicht aus dem
        # Zufall: bis 17.5.1 war der Bericht IMMER englisch, auch wenn die
        # App auf Deutsch stand — report_pdf.py kannte keine Uebersetzung.
        if lang is None:
            lang = self.lang
        return build_pdf(out, chart_type, data,
                         chart if chart.exists() else None, lang)

    def _summary_loop(self, stop: Optional[threading.Event] = None) -> None:
        """Periodically check if daily/monthly summaries are due."""
        if stop is None:
            stop = self._stop_event
        from zoneinfo import ZoneInfo
        tz = ZoneInfo("Europe/Berlin")

        # Wait for services to be ready
        stop.wait(10.0)

        while not stop.is_set():
            try:
                now = datetime.now(tz)
                ui = self.cfg.ui

                # ── Daily summary ──
                today_str = now.strftime("%Y-%m-%d")
                tg_daily = bool(getattr(ui, "telegram_daily_summary_enabled", False))
                em_daily = bool(getattr(ui, "email_daily_summary_enabled", False))
                wh_daily = bool(getattr(ui, "webhook_daily_summary_enabled", False))
                if (tg_daily or em_daily or wh_daily) and today_str != self._summary_last_daily:
                    d_hh, d_mm = self._parse_hhmm(getattr(ui, "telegram_daily_summary_time", "00:00"))
                    if now.hour > d_hh or (now.hour == d_hh and now.minute >= d_mm):
                        # Mark as sent BEFORE any delivery so that a later
                        # channel failure (photo, PDF, SMTP) cannot trigger
                        # a full resend of the text message next minute.
                        # Delivery is at-most-once by design.
                        self._summary_last_daily = today_str
                        try:
                            self._persist_summary_dates()
                        except Exception:
                            logger.exception("persist daily guard failed")

                        try:
                            daily_data = self._build_daily_data()
                            summary = self._format_daily_text(daily_data)
                        except Exception:
                            logger.exception("build daily summary failed")
                            daily_data = None
                            summary = None
                        try:
                            chart_path = self._generate_summary_chart("daily", daily_data) if daily_data else None
                        except Exception:
                            logger.exception("daily chart failed")
                            chart_path = None

                        if tg_daily and summary:
                            try:
                                self._telegram_send(summary)
                            except Exception:
                                logger.exception("daily telegram text failed")
                            if chart_path and chart_path.exists():
                                try:
                                    self._telegram_send_photo(chart_path, "Daily report · charts")
                                except Exception:
                                    logger.exception("daily telegram photo failed")
                        if em_daily and summary:
                            try:
                                pdf_path = self._generate_summary_pdf("daily", daily_data)
                                attachments = [pdf_path] if pdf_path and pdf_path.exists() else []
                                inline = {}
                                if chart_path and chart_path.exists():
                                    inline["daily-chart.png"] = chart_path
                                    attachments.append(chart_path)
                                html_body = self._format_daily_html(
                                    daily_data,
                                    chart_cid="daily-chart.png" if inline else None,
                                )
                                self._email_send(
                                    "Shelly Energy – Daily Report",
                                    summary,
                                    attachments=attachments if attachments else None,
                                    html_body=html_body,
                                    inline_images=inline if inline else None,
                                )
                            except Exception:
                                logger.exception("daily email failed")
                        if wh_daily and summary:
                            try:
                                self._webhook_send({
                                    "type": "daily_summary",
                                    "timestamp": now.isoformat(),
                                    "text": summary,
                                    "source": "shelly-energy-analyzer",
                                })
                            except Exception:
                                logger.exception("daily webhook failed")
                        logger.info("Daily summary sent (date=%s)", today_str)

                # ── Monthly summary (on 1st of each month) ──
                month_str = now.strftime("%Y-%m")
                tg_monthly = bool(getattr(ui, "telegram_monthly_summary_enabled", False))
                em_monthly = bool(getattr(ui, "email_monthly_summary_enabled", False))
                wh_monthly = bool(getattr(ui, "webhook_monthly_summary_enabled", False))
                if (tg_monthly or em_monthly or wh_monthly) and now.day <= 2 and month_str != self._summary_last_monthly:
                    m_hh, m_mm = self._parse_hhmm(getattr(ui, "telegram_monthly_summary_time", "00:00"))
                    if now.hour > m_hh or (now.hour == m_hh and now.minute >= m_mm):
                        # Mark as sent BEFORE delivery (see daily block for rationale)
                        self._summary_last_monthly = month_str
                        try:
                            self._persist_summary_dates()
                        except Exception:
                            logger.exception("persist monthly guard failed")

                        try:
                            monthly_data = self._build_monthly_data()
                            summary = self._format_monthly_text(monthly_data)
                        except Exception:
                            logger.exception("build monthly summary failed")
                            monthly_data = None
                            summary = None
                        try:
                            chart_path = self._generate_summary_chart("monthly", monthly_data) if monthly_data else None
                        except Exception:
                            logger.exception("monthly chart failed")
                            chart_path = None

                        if tg_monthly and summary:
                            try:
                                self._telegram_send(summary)
                            except Exception:
                                logger.exception("monthly telegram text failed")
                            if chart_path and chart_path.exists():
                                try:
                                    self._telegram_send_photo(chart_path, "Monthly report · charts")
                                except Exception:
                                    logger.exception("monthly telegram photo failed")
                        if em_monthly and summary:
                            try:
                                pdf_path = self._generate_summary_pdf("monthly", monthly_data)
                                attachments = [pdf_path] if pdf_path and pdf_path.exists() else []
                                inline = {}
                                if chart_path and chart_path.exists():
                                    inline["monthly-chart.png"] = chart_path
                                    attachments.append(chart_path)
                                html_body = self._format_monthly_html(
                                    monthly_data,
                                    chart_cid="monthly-chart.png" if inline else None,
                                )
                                self._email_send(
                                    "Shelly Energy – Monthly Report",
                                    summary,
                                    attachments=attachments if attachments else None,
                                    html_body=html_body,
                                    inline_images=inline if inline else None,
                                )
                            except Exception:
                                logger.exception("monthly email failed")
                        if wh_monthly and summary:
                            try:
                                self._webhook_send({
                                    "type": "monthly_summary",
                                    "timestamp": now.isoformat(),
                                    "text": summary,
                                    "source": "shelly-energy-analyzer",
                                })
                            except Exception:
                                logger.exception("monthly webhook failed")
                        logger.info("Monthly summary sent (month=%s)", month_str)

            except Exception:
                logger.exception("Summary loop outer error")

            # Check every 60 seconds
            stop.wait(60.0)

    def _persist_summary_dates(self) -> None:
        """Write last-sent dates to config so they survive restarts."""
        try:
            from dataclasses import replace as _replace
            from shelly_analyzer.io.config import CONFIG_LOCK, save_config
            # The web app's config is the one the user edits: build on it and
            # hand the result back, or a save made at the same moment is lost.
            state = getattr(self, "_state", None)
            with CONFIG_LOCK:
                base = state.cfg if state is not None else self.cfg
                new_ui = _replace(
                    base.ui,
                    telegram_daily_summary_last_sent=self._summary_last_daily,
                    telegram_monthly_summary_last_sent=self._summary_last_monthly,
                )
                new_cfg = _replace(base, ui=new_ui)
                cfg_path = getattr(state, "_cfg_path", None) or self.out_dir / "config.json"
                save_config(new_cfg, cfg_path)
                self.cfg = new_cfg
                if state is not None:
                    state.cfg = new_cfg
        except Exception as e:
            logger.debug("Failed to persist summary dates: %s", e)
