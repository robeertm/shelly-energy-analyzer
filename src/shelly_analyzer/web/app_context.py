"""Shared application state for the Flask web app."""
from __future__ import annotations

import inspect
import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from shelly_analyzer.i18n import get_lang_map, normalize_lang
from shelly_analyzer.i18n import t as _t
from shelly_analyzer.io.config import AppConfig, load_config, save_config
from shelly_analyzer.io.storage import Storage
from shelly_analyzer.services.webdash import (
    LivePoint,
    LiveStateStore,
    _plotly_min_js_bytes,
    _SCRIPTABLE_WIDGET_JS,
)

logger = logging.getLogger(__name__)


class AppState:
    """Central application state, replacing the LiveWebDashboard + CoreMixin state.

    Holds config, storage, live data store, job queue, and device metadata.
    Accessed from Flask routes via ``flask.current_app.extensions['state']``.
    """

    def __init__(
        self,
        cfg: AppConfig,
        storage: Storage,
        *,
        out_dir: Optional[Path] = None,
    ) -> None:
        self.cfg = cfg
        self.storage = storage
        self.out_dir = Path(out_dir) if out_dir else Path.cwd()
        # Honour the saved language from disk (v16.41.3). Earlier releases
        # forced English on every boot; the user now wants the chosen
        # language to persist across restarts.
        self.lang = normalize_lang(getattr(cfg.ui, "language", "en"))

        # Live data store
        poll_s = max(0.2, float(cfg.ui.live_poll_seconds))
        retention_m = int(getattr(cfg.ui, "live_retention_minutes", 120))
        max_points = int((retention_m * 60.0) / poll_s) + 50
        self.live_store = LiveStateStore(max_points=max_points)

        # Push measurement-compensation factors into the DB read layer.
        self._apply_compensation()

        # Try to restore the rolling Live tab history from the last shutdown
        # so the user sees the 2 h chart immediately instead of an empty graph
        # that has to refill from scratch after every update / restart.
        try:
            from shelly_analyzer.web.background import (
                legacy_live_history_path, live_history_path)
            loaded = 0
            for hist_path in (live_history_path(self.out_dir),
                              legacy_live_history_path(self.out_dir)):
                loaded = self.live_store.load_from_path(
                    hist_path, max_age_seconds=retention_m * 60)
                if loaded:
                    break
            if loaded:
                import logging
                logging.getLogger(__name__).info(
                    "Restored %d live points from %s", loaded, hist_path)
        except Exception:
            pass

        # Device metadata
        self.devices_meta: List[Dict[str, Any]] = [
            {
                "key": d.key,
                "name": d.name,
                "kind": str(getattr(d, "kind", "") or ""),
                "phases": int(getattr(d, "phases", 3)),
            }
            for d in cfg.devices
        ]

        # Window settings
        self.window_minutes = int(cfg.ui.live_window_minutes)
        self.refresh_seconds = float(cfg.ui.live_web_refresh_seconds)
        self.available_windows = [5, 10, 15, 30, 60, 120]
        if self.window_minutes not in self.available_windows:
            self.available_windows.append(self.window_minutes)
            self.available_windows = sorted(set(self.available_windows))

        # Widget settings
        self.widget_domain = str(getattr(cfg.ui, "widget_domain", "") or "")
        self.widget_devices = str(getattr(cfg.ui, "widget_devices", "") or "")

        # Job store (for async export operations)
        self._jobs_lock = threading.Lock()
        self._jobs_by_id: Dict[int, Dict[str, Any]] = {}
        self._jobs_order: List[int] = []
        self._job_seq = 0

        # Action handler (set by background service manager)
        self.on_action: Optional[Callable] = None

        # Plotly JS bytes (cached)
        self._plotly_js: Optional[bytes] = None

        # Port (set after server starts)
        self.port = int(cfg.ui.live_web_port)
        self._is_https = False

    # ── Config hot-reload ──────────────────────────────────────────────

    def set_language(self, lang: str) -> None:
        """Explicitly change the session language.

        This is the only place ``self.lang`` is updated after boot. The
        settings blueprint calls this when the user actively picks a new
        language — saving other settings must NOT bounce the language back
        to the disk value (which is always whatever was there before we
        forced English on startup).
        """
        import gzip
        new_lang = normalize_lang(lang)
        if new_lang == getattr(self, "lang", None):
            return
        self.lang = new_lang
        # The dispatcher translates its own strings and holds its own copy.
        dispatcher = getattr(self, "_dispatcher", None)
        if dispatcher is not None:
            try:
                dispatcher.lang = new_lang
            except Exception:
                pass
        try:
            from shelly_analyzer.web import _render_dashboard_html, _render_plots_html, _render_control_html
            self._dashboard_html = _render_dashboard_html(self)
            self._dashboard_html_gz = gzip.compress(self._dashboard_html, compresslevel=6)
            self._plots_html = _render_plots_html(self)
            self._plots_html_gz = gzip.compress(self._plots_html, compresslevel=6)
            self._control_html = _render_control_html(self)
            self._control_html_gz = gzip.compress(self._control_html, compresslevel=6)
            logger.info("Language set: %s – HTML templates re-rendered", new_lang)
        except Exception as e:
            logger.warning("HTML re-render after language switch failed: %s", e)

    def _apply_compensation(self) -> None:
        """Push per-device measurement-compensation factors into the DB read
        layer. factor = 1 + percent/100; 0 % -> 1.0 -> no-op.

        Pushes both the scalar *fallback* (legacy ``compensation_percent``) and
        the time-stamped step function (``compensation_history``). The DB layer
        applies whichever fits the sample timestamp (history wins, fallback
        covers pre-history samples)."""
        # Heal any stale legacy scalar on a main-meter child before it is pushed
        # as the pre-history fallback. A meter child's scalar is derived purely
        # from the meter's reading log; an emptied reading log must leave it at 0.
        # Older builds could persist a stale factor (a user's −67 % 'Netz'), which
        # then silently compensated every sample. Reconcile in-memory so both the
        # calibration display (reads state.cfg) and the data (factors below) agree.
        try:
            from shelly_analyzer.io.config import reconcile_meter_child_scalars
            healed, changed = reconcile_meter_child_scalars(self.cfg)
            if changed:
                self.cfg = healed
        except Exception:
            logger.debug("meter-child scalar reconcile failed", exc_info=True)
        try:
            db = getattr(self.storage, "db", None)
            if db is None or not hasattr(db, "set_compensation"):
                return
            factors = {
                d.key: 1.0 + float(getattr(d, "compensation_percent", 0.0) or 0.0) / 100.0
                for d in self.cfg.devices
            }
            db.set_compensation(factors)
            if hasattr(db, "set_compensation_history"):
                history = {
                    d.key: [
                        (int(getattr(h, "effective_from_ts", 0) or 0),
                         1.0 + float(getattr(h, "percent", 0.0) or 0.0) / 100.0)
                        for h in (getattr(d, "compensation_history", ()) or ())
                        if int(getattr(h, "effective_from_ts", 0) or 0) > 0
                    ]
                    for d in self.cfg.devices
                }
                db.set_compensation_history(history)
        except Exception:
            logger.debug("apply compensation failed", exc_info=True)

    def reload_config(self, cfg: AppConfig) -> None:
        """Hot-reload configuration.

        Does NOT touch ``self.lang``. The session language is managed
        exclusively by :meth:`set_language`, which the settings blueprint
        calls when the user explicitly picks a new language. Everything
        else (device edits, alert rules, sync config, …) goes through
        this method without affecting language.
        """
        import gzip
        self.cfg = cfg
        # Re-push measurement-compensation factors after any config change.
        self._apply_compensation()
        self.devices_meta = [
            {
                "key": d.key,
                "name": d.name,
                "kind": str(getattr(d, "kind", "") or ""),
                "phases": int(getattr(d, "phases", 3)),
            }
            for d in cfg.devices
        ]
        # Language or device list changed: re-render cached HTML templates
        # (dashboard/plots/control pages embed translations + device chips at startup).
        # Propagate config to background service manager (alert rules, Telegram, etc.)
        bg = getattr(self, "_bg", None)
        if bg is not None:
            bg.cfg = cfg
        # Propagate to the action dispatcher so /api/costs etc. see the new device list
        dispatcher = getattr(self, "_dispatcher", None)
        if dispatcher is not None:
            try:
                dispatcher.reload(cfg, lang=getattr(self, "lang", None))
            except Exception:
                pass

        try:
            from shelly_analyzer.web import _render_dashboard_html, _render_plots_html, _render_control_html
            self._dashboard_html = _render_dashboard_html(self)
            self._dashboard_html_gz = gzip.compress(self._dashboard_html, compresslevel=6)
            self._plots_html = _render_plots_html(self)
            self._plots_html_gz = gzip.compress(self._plots_html, compresslevel=6)
            self._control_html = _render_control_html(self)
            self._control_html_gz = gzip.compress(self._control_html, compresslevel=6)
        except Exception as e:
            logger.warning("HTML re-render after config reload failed: %s", e)

    # ── Job management (same as LiveWebDashboard) ──────────────────────

    def get_jobs(self) -> Dict[str, Any]:
        return {"jobs": self.list_jobs()}

    def list_jobs(self) -> List[Dict[str, Any]]:
        with self._jobs_lock:
            return [
                self._jobs_by_id[jid]
                for jid in self._jobs_order
                if jid in self._jobs_by_id
            ]

    def get_job(self, job_id: int) -> Dict[str, Any]:
        with self._jobs_lock:
            j = self._jobs_by_id.get(int(job_id))
            return {"job": j} if j else {"job": None}

    def _upsert_job(self, job: Dict[str, Any]) -> None:
        jid = int(job.get("id") or 0)
        if jid <= 0:
            return
        with self._jobs_lock:
            if jid not in self._jobs_by_id:
                self._jobs_order.append(jid)
            self._jobs_by_id[jid] = job
            if len(self._jobs_order) > 200:
                drop = self._jobs_order[: len(self._jobs_order) - 200]
                self._jobs_order = self._jobs_order[len(self._jobs_order) - 200 :]
                for d in drop:
                    self._jobs_by_id.pop(d, None)

    def update_job(self, job_id: int, **fields: Any) -> None:
        with self._jobs_lock:
            j = self._jobs_by_id.get(int(job_id))
            if not j:
                return
            self._jobs_by_id[int(job_id)] = {**j, **fields}

    def update_progress(
        self,
        job_id: int,
        device_key: str,
        done: int,
        total: int,
        message: str = "",
    ) -> None:
        done = int(max(0, done))
        total = int(max(1, total))
        pct = int(min(100, max(0, (done * 100) // total)))
        self.update_job(
            job_id,
            progress_overall=pct,
            progress_device=device_key,
            progress_done=done,
            progress_total=total,
            progress_message=message,
        )

    def submit_action(
        self, action: str, params: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Run an action asynchronously and return job metadata."""
        if not self.on_action:
            raise RuntimeError("Remote actions not available")
        with self._jobs_lock:
            self._job_seq += 1
            job_id = self._job_seq
        job: Dict[str, Any] = {
            "id": job_id,
            "action": action,
            "params": params,
            "status": "running",
            "started_at": int(time.time()),
            "progress_overall": 0,
        }
        self._upsert_job(job)

        def progress_cb(
            device_key: str, done: int, total: int, message: str = ""
        ) -> None:
            self.update_progress(
                job_id, device_key=device_key, done=done, total=total, message=message
            )

        def runner() -> None:
            try:
                res: Dict[str, Any]
                if self.on_action is None:
                    raise RuntimeError("Remote actions not available")
                try:
                    sig = inspect.signature(self.on_action)
                    if len(sig.parameters) >= 3:
                        res = self.on_action(action, params, progress_cb)
                    else:
                        res = self.on_action(action, params)
                except TypeError:
                    res = self.on_action(action, params)
                self.update_job(
                    job_id,
                    status="done",
                    result=res,
                    finished_at=int(time.time()),
                    progress_overall=100,
                )
            except Exception as e:
                self.update_job(
                    job_id,
                    status="error",
                    error=str(e),
                    finished_at=int(time.time()),
                )

        t = threading.Thread(target=runner, daemon=True)
        t.start()
        return {"ok": True, "job_id": job_id}

    # ── Config endpoint ────────────────────────────────────────────────

    def get_config_response(self) -> Dict[str, Any]:
        """Data for /api/config endpoint."""
        cfg = self.cfg
        return {
            "window_minutes": int(self.window_minutes),
            "refresh_seconds": float(self.refresh_seconds),
            "available_windows": list(self.available_windows),
            "analyzer_running": True,  # Flask IS the analyzer
            "analyzer_heartbeat_ts": int(time.time()),
            "devices_meta": self.devices_meta,
            "lang": self.lang,
            "features": {
                "solar": bool(getattr(cfg.solar, "enabled", False)),
                "weather": bool(getattr(cfg.weather, "enabled", False)),
                "co2": bool(getattr(cfg.co2, "enabled", False)),
                "anomalies": bool(getattr(cfg.anomaly, "enabled", False)),
                "forecast": bool(getattr(cfg.forecast, "enabled", False)),
                "ev": bool(getattr(cfg.ev_charging, "enabled", False)),
                "ev_log": bool(getattr(cfg.ev_charging, "enabled", False)),
                "smart_sched": bool(getattr(cfg.smart_schedule, "enabled", False)),
                "tariff": bool(getattr(cfg.tariff_compare, "enabled", False)),
                "battery": bool(getattr(cfg.battery, "enabled", False)),
                "advisor": bool(getattr(cfg.advisor, "enabled", False)),
                "goals": bool(getattr(cfg.gamification, "enabled", False)),
                "tenants": bool(getattr(cfg.tenant, "enabled", False)),
                "device_control": bool(getattr(cfg.device_control, "enabled", False)),
            },
        }

    def set_window_minutes(self, minutes: int) -> int:
        minutes = int(minutes)
        if minutes <= 0:
            raise ValueError("minutes must be > 0")
        if minutes not in self.available_windows:
            self.available_windows.append(minutes)
            self.available_windows = sorted(set(self.available_windows))
        self.window_minutes = minutes
        approx_points = int(minutes * 60 * 2) + 100
        try:
            self.live_store.set_max_points(
                max(self.live_store.max_points, approx_points)
            )
        except Exception:
            pass
        return minutes

    # ── File serving ───────────────────────────────────────────────────

    def read_file_bytes(self, rel_path: str) -> Tuple[bytes, str]:
        """Read a file below the configured export root and return (bytes, ctype).

        The root mirrors action_dispatch: ``ui.export_directory`` overrides
        the legacy ``out_dir/exports`` default if set, with a silent fallback
        when the configured path is unreachable.
        """
        rel = str(rel_path).lstrip("/")
        configured = str(getattr(getattr(self, "cfg", None), "ui", None) and
                         getattr(self.cfg.ui, "export_directory", "") or "").strip()
        if configured:
            try:
                root = Path(configured).expanduser().resolve()
                if not root.exists():
                    root = (self.out_dir / "exports").resolve()
            except Exception:
                root = (self.out_dir / "exports").resolve()
        else:
            root = (self.out_dir / "exports").resolve()
        path = (root / rel).resolve()
        if root not in path.parents and path != root:
            raise FileNotFoundError(rel)
        if not path.exists() or not path.is_file():
            raise FileNotFoundError(rel)
        data = path.read_bytes()
        ext = path.suffix.lower()
        ctype = "application/octet-stream"
        if ext in {".png"}:
            ctype = "image/png"
        elif ext in {".jpg", ".jpeg"}:
            ctype = "image/jpeg"
        elif ext in {".pdf"}:
            ctype = "application/pdf"
        elif ext in {".zip"}:
            ctype = "application/zip"
        elif ext in {".json"}:
            ctype = "application/json; charset=utf-8"
        elif ext in {".txt", ".log"}:
            ctype = "text/plain; charset=utf-8"
        elif ext in {".csv"}:
            ctype = "text/csv; charset=utf-8"
        elif ext in {".xlsx"}:
            ctype = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        return data, ctype

    # ── Widget ─────────────────────────────────────────────────────────

    def get_widget_script(self, profile_id: str = "") -> str:
        """Return the iOS Scriptable widget script with server-specific hosts baked in.

        The script body has ``const SERVER_HOSTS = "192.168.1.50:8765"`` as
        a placeholder. We replace it with a comma-separated list of hosts
        the widget should try in order. Scriptable enforces strict TLS, so
        only hosts whose name matches the server cert will succeed — which
        means the configured ``widget_domain`` (usually a Tailscale FQDN or
        Let's Encrypt-signed DNS name) must come first. IP fallbacks are
        still baked in for the rare LAN case where a user installed a cert
        covering raw IPs themselves.
        """
        script = _SCRIPTABLE_WIDGET_JS
        hosts: list[str] = []
        if self.widget_domain:
            hosts.append(f"{self.widget_domain.strip()}:{self.port}")
        # Best-effort: surface any local/LAN addresses we can detect so
        # widgets added before widget_domain was set still have something
        # to probe. Scriptable will TLS-reject these unless the cert
        # explicitly lists them, but failing fast is fine — the FQDN above
        # will have already succeeded.
        try:
            import socket as _sock
            local_ip = _sock.gethostbyname(_sock.gethostname())
            cand = f"{local_ip}:{self.port}"
            if local_ip and not local_ip.startswith("127.") and cand not in hosts:
                hosts.append(cand)
        except Exception:
            pass
        if hosts:
            joined = ",".join(hosts)
            script = script.replace(
                'const SERVER_HOSTS = "192.168.1.50:8765";',
                f'const SERVER_HOSTS = "{joined}";',
            )
            # Keep the legacy substitution point in sync so the inline
            # example comment in the script still points at the real host
            # users should enter.
            script = script.replace("192.168.1.50:8765", hosts[0])
        if profile_id:
            script = script.replace(
                'const PROFILE = "";',
                f'const PROFILE = "{profile_id}";',
            )
        return script

    def get_plotly_js_gz(self):
        """(ETag, gzip bytes) of plotly.min.js, built once."""
        cached = getattr(self, "_plotly_gz", None)
        if cached is None:
            import gzip
            import hashlib
            raw = self.get_plotly_js()
            cached = ('"' + hashlib.sha1(raw).hexdigest()[:20] + '"',
                      gzip.compress(raw, compresslevel=9, mtime=0) if raw else b"")
            self._plotly_gz = cached
        return cached

    def get_plotly_js(self) -> bytes:
        if self._plotly_js is None:
            self._plotly_js = _plotly_min_js_bytes()
        return self._plotly_js or b""
