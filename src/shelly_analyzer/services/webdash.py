from __future__ import annotations

import gzip
import json
import logging
import html
import inspect
import time
import zipfile
import socket
import math
import pkgutil
import threading
import sys
from collections import deque
from dataclasses import dataclass, field
from operator import attrgetter
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple
from urllib.parse import urlparse, parse_qs

from shelly_analyzer.i18n import get_lang_map, normalize_lang, t as _t
from shelly_analyzer.services.appliance_detector import identify_appliance as _identify_appliance

# Best-effort project root derived from this file location (more reliable than CWD on macOS Finder launches).
try:
    _CODE_PROJECT_ROOT = Path(__file__).resolve().parents[3]
except Exception:
    _CODE_PROJECT_ROOT = Path.cwd()


def _load_devices_meta_file(p: Path) -> List[Dict[str, Any]]:
    """Load device metadata from a JSON file.

    Supported formats:
      - {"devices_meta": [...]} or {"devices": [...]}
      - a raw list: [...]
    """
    try:
        raw = p.read_text(encoding="utf-8")
        obj = json.loads(raw) if raw else {}
    except Exception:
        return []
    devs: Any = None
    if isinstance(obj, dict):
        devs = obj.get("devices_meta") or obj.get("devices")
    elif isinstance(obj, list):
        devs = obj
    if not isinstance(devs, list):
        return []
    meta: List[Dict[str, Any]] = []
    for d in devs:
        if not isinstance(d, dict):
            continue
        k = str(d.get("key") or "").strip()
        if not k:
            continue
        n = str(d.get("name") or k).strip() or k
        kind = str(d.get("kind") or "").strip()
        try:
            phases = int(d.get("phases") or 3)
        except Exception:
            phases = 3
        meta.append({"key": k, "name": n, "kind": kind, "phases": phases})
    return meta


class QuietHTTPServer(HTTPServer):
    """HTTP server that suppresses common benign disconnect tracebacks.

    Browsers and mobile devices frequently reset connections (e.g. navigation,
    refresh, captive portals). The default socketserver implementation prints
    noisy tracebacks for these cases.
    """

    def handle_error(self, request, client_address) -> None:  # type: ignore[override]
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError)):
            return
        return super().handle_error(request, client_address)


def _local_ip_guess() -> str:
    """Best-effort LAN IP discovery (no external calls)."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # Doesn't send packets; used only to pick a route.
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


@dataclass(slots=True)
class LivePoint:
    ts: int
    power_total_w: float
    va: float
    vb: float
    vc: float
    ia: float
    ib: float
    ic: float
    pa: float = 0.0
    pb: float = 0.0
    pc: float = 0.0
    q_total_var: float = 0.0
    qa: float = 0.0
    qb: float = 0.0
    qc: float = 0.0
    cosphi_total: float = 0.0
    pfa: float = 0.0
    pfb: float = 0.0
    pfc: float = 0.0
    kwh_today: float = 0.0
    cost_today: float = 0.0
    freq_hz: float = 50.0
    i_n: float = 0.0
    soc_pct: float = 0.0  # battery state-of-charge (external PV source only)
    raw: Dict[str, Any] = field(default_factory=dict)


def _safe_f(v: float) -> float:
    """Return v if finite, else 0.0. Fields are already float — no float() cast needed."""
    return v if math.isfinite(v) else 0.0


# ── Live-history file (restart cache of the Live tab) ─────────────────

LIVE_HISTORY_FORMAT = 2

# (field, default, decimals). The decimals are what a reading can resolve:
# 0.1 W / V / var, 1 mA, 0.001 for a power factor, 1 mWh for the day counter.
_PERSIST_FIELDS: Tuple[Tuple[str, float, int], ...] = (
    ("power_total_w", 0.0, 1),
    ("va", 0.0, 1), ("vb", 0.0, 1), ("vc", 0.0, 1),
    ("ia", 0.0, 3), ("ib", 0.0, 3), ("ic", 0.0, 3),
    ("pa", 0.0, 1), ("pb", 0.0, 1), ("pc", 0.0, 1),
    ("q_total_var", 0.0, 1),
    ("qa", 0.0, 1), ("qb", 0.0, 1), ("qc", 0.0, 1),
    ("cosphi_total", 0.0, 3),
    ("pfa", 0.0, 3), ("pfb", 0.0, 3), ("pfc", 0.0, 3),
    ("kwh_today", 0.0, 6),
    ("cost_today", 0.0, 4),
    ("freq_hz", 50.0, 2),
    ("i_n", 0.0, 3),
    ("soc_pct", 0.0, 1),
)


def _round_value(v: float, decimals: int) -> Any:
    """Finite, rounded, and an int when it has no fraction (``0`` instead of
    ``0.0`` — a column of an idle plug is mostly zeros)."""
    v = _safe_f(float(v))
    r = round(v, decimals)
    i = int(r)
    return i if r == i else r


def _round_column(values: List[Any], decimals: int) -> List[Any]:
    """``_round_value`` over a whole column, without a function call per value.
    A value that is not finite (or not a number) sends the column through the
    per-value path, which maps it to 0 exactly as before."""
    try:
        rounded = [round(v, decimals) for v in values]
        return [int(r) if r == int(r) else r for r in rounded]
    except (ValueError, OverflowError, TypeError):
        return [_round_value(v, decimals) for v in values]


def _encode_points(points: List["LivePoint"]) -> Dict[str, Any]:
    """One device's samples as columns (format 2). Timestamps are stored as the
    first value plus differences; a field that equals its default in every
    sample is left out.

    A plug fills 7 of the 23 fields; the other 16 sit at their default in every
    sample. They are recognised with one ``list.count`` and never rounded value
    by value — the save of a full 2 h window of eight plugs took ~1 s of CPU,
    most of it rounding zeros (a value equal to its default rounds to it)."""
    ts = [int(p.ts) for p in points]
    n = len(points)
    cols: Dict[str, List[Any]] = {}
    for name, default, decimals in _PERSIST_FIELDS:
        raw = list(map(attrgetter(name), points))
        if raw.count(default) == n:
            continue
        col = _round_column(raw, decimals)
        if col.count(default) != n:
            cols[name] = col
    dts = [b - a for a, b in zip(ts, ts[1:])]
    return {"ts0": ts[0] if ts else 0, "dts": dts, "cols": cols}


def _decode_points_v2(enc: Any) -> List["LivePoint"]:
    if not isinstance(enc, dict):
        return []
    ts = int(enc.get("ts0") or 0)
    dts = enc.get("dts") or []
    cols = enc.get("cols") or {}
    if not isinstance(dts, list) or not isinstance(cols, dict):
        return []
    times = [ts]
    for d in dts:
        ts += int(d)
        times.append(ts)
    n = len(times)
    fields: Dict[str, List[float]] = {}
    for name, default, _dec in _PERSIST_FIELDS:
        col = cols.get(name)
        if col is None:
            fields[name] = [default] * n
        elif isinstance(col, list) and len(col) == n:
            fields[name] = [float(v) for v in col]
        else:
            return []          # damaged: better an empty chart than a skewed one
    return [
        LivePoint(ts=times[i], **{name: fields[name][i] for name, _d, _x in _PERSIST_FIELDS})
        for i in range(n)
    ]


def _decode_points_v1(arr: Any) -> List["LivePoint"]:
    """Format 1 (until 17.10.4): one object with named fields per sample."""
    out: List[LivePoint] = []
    if not isinstance(arr, list):
        return out
    for entry in arr:
        if not isinstance(entry, dict):
            continue
        try:
            ts = int(entry.get("ts", 0))
            vals = {}
            for name, default, _dec in _PERSIST_FIELDS:
                vals[name] = float(entry.get(name, default) or default)
            out.append(LivePoint(ts=ts, **vals))
        except Exception:
            continue
    return out


class LiveStateStore:
    """Thread-safe in-memory store for the web dashboard."""

    def __init__(self, max_points: int = 900) -> None:
        self.max_points = int(max_points)
        self._lock = threading.Lock()
        # deque with maxlen: O(1) append + automatic truncation, no manual slice needed.
        self._by_device: Dict[str, Deque[LivePoint]] = {}
        # Bumped by every new sample; dump_to_path skips the write when the
        # revision it saved last is still current.
        self._revision = 0
        self._saved_revision = -1

    def set_max_points(self, max_points: int) -> None:
        """Adjust the in-memory retention size.

        This is used when the live window changes (e.g. from the mobile dashboard).
        """
        max_points = int(max(50, max_points))
        with self._lock:
            self.max_points = max_points
            for k, dq in self._by_device.items():
                if dq.maxlen != max_points:
                    self._by_device[k] = deque(dq, maxlen=max_points)

    def update(self, device_key: str, point: LivePoint) -> None:
        with self._lock:
            if device_key not in self._by_device:
                self._by_device[device_key] = deque(maxlen=self.max_points)
            self._by_device[device_key].append(point)
            self._revision += 1

    # ── Persistence (across restarts / in-app updates) ────────────────
    #
    # The file is a restart cache for the Live tab, nothing else: the history
    # in the database is written by its own paths. It used to be one JSON
    # object with 23 named fields per sample, rewritten every 30 s — at a 1 s
    # poll and a 2 h window that is ~58,000 samples for eight devices, 10–20 MB
    # per save, 30–60 GB a day (issue #20). Format 2 stores one array per field
    # (timestamps as differences), rounds every value to what a reading can
    # resolve, leaves out fields that never leave their default, is gzipped,
    # and is only written when a sample arrived since the last save.

    def dump_to_path(self, path: "Any", *, skip_unchanged: bool = True) -> bool:
        """Write all per-device deques to ``path`` atomically (format 2,
        gzip-compressed when the name ends in ``.gz``).

        Used by the background service to persist the rolling live window
        across restarts and in-app updates — otherwise the Live tab starts
        empty after every update and the user has to wait for the window to
        refill. Returns True when the file was written, False when nothing
        changed since the last write (``skip_unchanged``).
        """
        import os
        import tempfile
        from pathlib import Path as _P

        path = _P(path)
        with self._lock:
            revision = self._revision
            if skip_unchanged and revision == self._saved_revision and path.exists():
                return False
            snap = {k: list(dq) for k, dq in self._by_device.items()}
        path.parent.mkdir(parents=True, exist_ok=True)
        # Serialize outside the lock to keep the live path fast.
        data = {
            "version": LIVE_HISTORY_FORMAT,
            "max_points": self.max_points,
            "saved_at": int(time.time()),
            "devices": {k: _encode_points(arr) for k, arr in snap.items() if arr},
        }
        payload = json.dumps(data, separators=(",", ":"), allow_nan=False).encode("utf-8")
        if path.suffix == ".gz":
            # Columns of readings compress ~8x; mtime=0 keeps equal data byte-equal.
            payload = gzip.compress(payload, compresslevel=6, mtime=0)
        # Atomic write so a crash mid-save can never corrupt the file.
        tmp_fd, tmp_path = tempfile.mkstemp(
            prefix=".live_history.", suffix=".tmp", dir=str(path.parent)
        )
        try:
            with os.fdopen(tmp_fd, "wb") as f:
                f.write(payload)
            os.replace(tmp_path, str(path))
        except Exception:
            try:
                os.unlink(tmp_path)
            except Exception:
                pass
            raise
        with self._lock:
            self._saved_revision = revision
        return True

    def load_from_path(self, path: "Any", max_age_seconds: int = 7200) -> int:
        """Restore deques from a file written by `dump_to_path`.

        Reads format 2 and the format 1 of releases before 17.10.5, so the
        window survives the update that changes the format. Points older than
        `max_age_seconds` (default 2 h) are dropped so a long-stopped service
        doesn't surface stale graphs as if they were current. Returns the total
        number of points loaded across all devices (0 if the file is missing or
        invalid).
        """
        from pathlib import Path as _P

        path = _P(path)
        if not path.exists():
            return 0
        try:
            raw = path.read_bytes()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            return 0
        if not isinstance(data, dict):
            return 0
        version = data.get("version")
        if version == 1:
            decode = _decode_points_v1
        elif version == LIVE_HISTORY_FORMAT:
            decode = _decode_points_v2
        else:
            return 0
        devices = data.get("devices") or {}
        if not isinstance(devices, dict):
            return 0
        cutoff_ts = int(time.time()) - int(max_age_seconds)
        loaded = 0
        with self._lock:
            for k, enc in devices.items():
                dq = deque(maxlen=self.max_points)
                try:
                    points = decode(enc)
                except Exception:
                    continue
                for p in points:
                    if p.ts <= 0 or p.ts < cutoff_ts:
                        continue
                    dq.append(p)
                if dq:
                    self._by_device[k] = dq
                    loaded += len(dq)
        return loaded

    def _point_dict(self, p) -> Dict[str, Any]:
        """One live sample as the browser wants it. Twenty-two float conversions
        and a dict — cheap once, and the reason a full snapshot is not."""
        return {
            "ts": p.ts,
            # Ensure JSON-safe floats (no NaN/Inf) because browsers reject them.
            "power_total_w": _safe_f(p.power_total_w),
            "pa": _safe_f(p.pa),
            "pb": _safe_f(p.pb),
            "pc": _safe_f(p.pc),
            "va": _safe_f(p.va),
            "vb": _safe_f(p.vb),
            "vc": _safe_f(p.vc),
            "ia": _safe_f(p.ia),
            "ib": _safe_f(p.ib),
            "ic": _safe_f(p.ic),
            "q_total_var": _safe_f(p.q_total_var),
            "qa": _safe_f(p.qa),
            "qb": _safe_f(p.qb),
            "qc": _safe_f(p.qc),
            "cosphi_total": _safe_f(p.cosphi_total),
            "pfa": _safe_f(p.pfa),
            "pfb": _safe_f(p.pfb),
            "pfc": _safe_f(p.pfc),
            "kwh_today": _safe_f(p.kwh_today),
            "cost_today": _safe_f(p.cost_today),
            "freq_hz": _safe_f(p.freq_hz),
            "i_n": _safe_f(p.i_n),
            "soc_pct": _safe_f(p.soc_pct),
        }

    def _attach_meta(self, snap, out) -> None:
        """Appliance hints and switch states — both read only the tail of each
        series, so they cost the same whether the caller took the whole history
        or just the newest point."""
        # Appliance hints for the latest reading per device
        appliances: Dict[str, List[Dict[str, Any]]] = {}
        _ml_clusters = getattr(self, "_nilm_clusters", [])
        for k, arr in snap.items():
            if arr:
                try:
                    # Identify from a short trailing median rather than the single
                    # latest reading, so a jittery instantaneous power doesn't make
                    # the appliance hints flicker on/off between polls.
                    _recent = sorted(pt.power_total_w for pt in arr[-7:])
                    _p_med = _recent[len(_recent) // 2]
                    matches = list(_identify_appliance(_p_med)[:3])
                    # Boost confidence with ML-learned clusters
                    if _ml_clusters and matches:
                        for i, (sig, conf) in enumerate(matches):
                            for cl in _ml_clusters:
                                if cl.get("matched_appliance") == sig.id and cl.get("count", 0) >= 5:
                                    matches[i] = (sig, min(1.0, conf + 0.15))
                                    break
                    # Drop low-confidence guesses so uncertain detections show
                    # nothing steadily instead of appearing/disappearing.
                    appliances[k] = [
                        {"icon": sig.icon, "id": sig.id, "conf": conf}
                        for sig, conf in matches
                        if conf >= 0.35
                    ]
                except Exception:
                    appliances[k] = []
        if appliances:
            out["_appliances"] = appliances
        # Extract switch state from latest raw sample per device
        switch_states: Dict[str, Optional[bool]] = {}
        for k, arr in snap.items():
            if arr and hasattr(arr[-1], "raw") and isinstance(arr[-1].raw, dict):
                raw = arr[-1].raw
                sw = None
                for _sk in ("output", "ison", "on", "is_on"):
                    if _sk in raw:
                        sw = bool(raw[_sk])
                        break
                if sw is None and "relays" in raw:
                    rl = raw["relays"]
                    if isinstance(rl, list) and rl:
                        sw = any(bool(r.get("ison") or r.get("on")) for r in rl if isinstance(r, dict))
                switch_states[k] = sw
        if switch_states:
            out["_switch_states"] = switch_states

    def snapshot(self, tail_full_s: Optional[int] = None,
                 head_pts: int = 700) -> Dict[str, List[Dict[str, Any]]]:
        """The history per device. Only /api/history needs this.

        With ``tail_full_s`` set, the thinning /api/history wants happens HERE,
        on the stored samples, instead of afterwards on the finished dicts: the
        rule keeps roughly 700 points of the older part plus the last twenty
        minutes in full, so on a two-hour window three quarters of the dicts
        used to be built only to be dropped again on the next line.
        """
        # Hold lock only long enough to copy references — serialize outside.
        with self._lock:
            snap = {k: list(dq) for k, dq in self._by_device.items()}
        out: Dict[str, List[Dict[str, Any]]] = {}
        for k, arr in snap.items():
            sel = arr
            if tail_full_s is not None and len(arr) > head_pts * 2:
                cut = int(getattr(arr[-1], "ts", 0) or 0) - int(tail_full_s)
                head = [p for p in arr if int(getattr(p, "ts", 0) or 0) < cut]
                tail = arr[len(head):]     # chronological → head is a prefix
                if len(head) > head_pts:
                    stride = (len(head) + head_pts - 1) // head_pts
                    head = head[::stride]
                sel = head + tail
            out[k] = [self._point_dict(p) for p in sel]
        self._attach_meta(snap, out)
        return out

    def latest_snapshot(self) -> Dict[str, List[Dict[str, Any]]]:
        """Only the newest sample per device — the shape /api/state needs.

        🔴 /api/state is polled once a SECOND and reads nothing but
        ``points[-1]``, yet it used to call snapshot() and so materialised every
        point of every ring buffer into a 22-field dict each time. On a
        multi-meter installation with a couple of hours of history that is on
        the order of a million float conversions per request — for a 4 KB
        answer. Measured on a running installation: 6 s per poll, which kept
        the process permanently busy and pushed every other endpoint into the
        queue behind it.

        The tail of seven is what the appliance hints already median over; the
        switch states need only the last one.
        """
        with self._lock:
            snap = {}
            for k, dq in self._by_device.items():
                n = len(dq)
                snap[k] = [dq[i] for i in range(max(0, n - 7), n)]
        out: Dict[str, List[Dict[str, Any]]] = {
            k: ([self._point_dict(arr[-1])] if arr else []) for k, arr in snap.items()
        }
        self._attach_meta(snap, out)
        return out


def _h(s: str) -> str:
    return html.escape(str(s), quote=True)


def chrome_i18n_values(lang: str) -> Dict[str, str]:
    """Texts of the dashboard frame that used to be English literals."""
    return {
        "web_chrome_palette_btn": _h(_t(lang, "web.palette.hint")),
        "web_chrome_menu": _h(_t(lang, "web.chrome.menu")),
        "web_chrome_palette": _h(_t(lang, "web.chrome.palette")),
        "web_chrome_fullscreen": _h(_t(lang, "web.chrome.fullscreen")),
        "web_chrome_language": _h(_t(lang, "web.chrome.language")),
        "web_chrome_unit_kwh": _h(_t(lang, "web.unit.kwh")),
        "web_chrome_eur": _h(_t(lang, "web.chrome.currency_eur")),
    }


def control_i18n_values(lang: str) -> Dict[str, str]:
    """Texts of the /control page that the template used to hard-code.

    ``opt_*`` and ``t_traffic_*`` go into HTML (escaped); ``tj_*`` go into
    script as ready-made JSON literals, so an apostrophe in a translation can
    never break the page."""
    j = lambda k: json.dumps(_t(lang, k), ensure_ascii=False)
    cats = {c: _t(lang, "traffic.cat." + c) for c in ("shelly", "spot_price", "local", "other")}
    cats.update({"entsoe": "ENTSO-E API", "weather": _t(lang, "web.tab.weather"), "telegram": "Telegram", "github": "GitHub"})
    return {
        "opt_incremental": _h(_t(lang, "sync.btn.incremental")),
        "opt_day": _h(_t(lang, "period.day")),
        "opt_week": _h(_t(lang, "period.week")),
        "opt_month": _h(_t(lang, "period.month")),
        "opt_year": _h(_t(lang, "period.year")),
        "opt_custom": _h(_t(lang, "period.custom")),
        "opt_days": _h(_t(lang, "plots.mode.days")),
        "opt_weeks": _h(_t(lang, "plots.mode.weeks")),
        "opt_months": _h(_t(lang, "plots.mode.months")),
        "opt_all": _h(_t(lang, "plots.mode.all")),
        "t_traffic_title": _h(_t(lang, "traffic.title")),
        "t_traffic_category": _h(_t(lang, "traffic.category")),
        "t_traffic_requests": _h(_t(lang, "traffic.requests")),
        "t_traffic_received": _h(_t(lang, "traffic.received")),
        "t_traffic_sent": _h(_t(lang, "traffic.sent")),
        "tj_theme_dark": j("web.theme.dark"),
        "tj_theme_light": j("web.theme.light"),
        "tj_now": j("calibration.x_now"),
        "tj_unit_h": j("web.unit.h"),
        "tj_unit_min": j("web.unit.min"),
        "tj_traffic_cats": json.dumps(cats, ensure_ascii=False),
        "tj_traffic_total_line": j("web.traffic.total_line"),
        "tj_traffic_received": j("traffic.received"),
        "tj_traffic_sent": j("traffic.sent"),
        "tj_job_started_id": j("web.control.job_started_id"),
        "tj_not_json": j("web.js.not_json"),
        # units.js reads web.unit.* from I18N; this page has no other table
        "tj_unit_map": json.dumps({**get_lang_map(lang, "web.unit."), **get_lang_map(lang, "web.err.")}, ensure_ascii=False),
    }


def _with_base_path(html: str, route: str) -> str:
    """Add the base-path script (``seaUrl``) to a rendered page.

    Imported lazily: ``shelly_analyzer.web`` imports this module."""
    from shelly_analyzer.web.base_path import inject_base_path

    return inject_base_path(html, route)


def _render_template(tpl: str, values: Dict[str, str]) -> str:
    """Render our HTML templates safely.

    We intentionally avoid Python's str.format here because the embedded CSS/JS
    contains many braces which are easy to miss/escape and would break startup.

    The templates use simple placeholders like `{refresh_ms}` and keep literal
    braces escaped as `{{` and `}}`. Rendering is:
      1) replace `{key}` placeholders
      2) unescape `{{` -> `{` and `}}` -> `}`
    """
    out = tpl
    for k, v in values.items():
        out = out.replace("{" + k + "}", str(v))
    # turn escaped braces back into literal braces
    out = out.replace("{{", "{").replace("}}", "}")
    return out


def _render_template_tokens(tpl: str, values: Dict[str, str]) -> str:
    """Render templates that must keep literal braces intact.

    We use token placeholders like @@key@@ and do NOT perform any brace
    unescaping. This avoids subtle JS/CSS syntax breakage on pages that
    contain many braces (e.g. Plotly pages).
    """
    out = tpl
    for k, v in values.items():
        out = out.replace("@@" + k + "@@", str(v))
    return out


def _plotly_min_js_bytes() -> bytes:
    """Return plotly.min.js bytes from the python `plotly` package.

    This makes the plots page work offline and without any CDN, firewall rules,
    or extra Chrome/Kaleido installs.
    """
    try:
        data = pkgutil.get_data("plotly", "package_data/plotly.min.js")
        if data:
            try:
                # Some plotly distributions ship a UMD wrapper that assigns the factory
                # to `root.moduleName` instead of `root.Plotly`. Our /plots page expects
                # `window.Plotly`, so we normalize the global name.
                data = data.replace(b"root.moduleName", b"root.Plotly")
            except Exception:
                pass
        return data or b""
    except Exception:
        return b""


def _compute_i_n(measured: float, ia: float, ib: float, ic: float,
                 va: float = 0.0, vb: float = 0.0, vc: float = 0.0) -> float:
    """Return neutral-line current. Uses measured value if > 0.01 A, else
    falls back to a computed estimate from phase currents (assumes 120° phase
    offsets for 3-phase, 180° for split-phase).

    3-phase: |I_N| = sqrt(I1² + I2² + I3² − I1·I2 − I2·I3 − I1·I3)
    2-phase: |I_N| = |I1 − I2|
    1-phase: 0 (no meaningful neutral imbalance)
    """
    try:
        if measured and abs(measured) > 0.01:
            return float(measured)
        # Decide active phases by either voltage OR current being present
        # (some devices report only a single phase-voltage but all currents).
        a_on = (va > 0) or (abs(ia) > 0.01)
        b_on = (vb > 0) or (abs(ib) > 0.01)
        c_on = (vc > 0) or (abs(ic) > 0.01)
        active = sum(1 for x in (a_on, b_on, c_on) if x)
        if active >= 3:
            val = ia * ia + ib * ib + ic * ic - ia * ib - ib * ic - ia * ic
            return round(math.sqrt(val) if val > 0 else 0.0, 3)
        if active == 2:
            if a_on and b_on:
                return round(abs(ia - ib), 3)
            if a_on and c_on:
                return round(abs(ia - ic), 3)
            if b_on and c_on:
                return round(abs(ib - ic), 3)
        return 0.0
    except Exception:
        return float(measured or 0.0)


# ── Scriptable Widget JS (served via /widget.js) ───────────────────────────
_SCRIPTABLE_WIDGET_JS = r"""
// Shelly Energy Analyzer – iOS Scriptable Widget
// Load this script in the Scriptable app.
// Widget parameter: HOST[:PORT]  (or HOST[:PORT]#profile_id)
//
// IMPORTANT: iOS Scriptable enforces strict TLS validation. Certs issued by
// Tailscale / Let's Encrypt only cover DNS names, not raw IPs. If you enter
// an IP here the fetch will fail with a cert-validation error. Use the
// Tailscale FQDN ("...tail...ts.net") or a regular DNS name instead.
//
// If the widget is saved without a parameter the server's configured
// widget_domain is used automatically. If you enter an IP anyway, the
// widget will fall back to the configured FQDN on TLS failure.
//
// Setup: when adding the widget, tap "Parameter" and enter the address,
// e.g. "192.0.2.50:8765". For a specific profile: "host:8765#spotprice"

const PROFILE = "";
// Comma-separated list of host fallbacks, baked in server-side. First entry
// is the preferred FQDN (valid-cert host), later entries are IP fallbacks
// for LAN-only users whose server has no public DNS name.
const SERVER_HOSTS = "192.0.2.50:8765";
const RAW_PARAM = args.widgetParameter || SERVER_HOSTS.split(",")[0];
const parts = RAW_PARAM.split("#");
const USER_HOST = parts[0].trim();
const PROFILE_ID = PROFILE || parts[1] || "";
const DARK = Device.isUsingDarkAppearance();

const C = {
  bg:      DARK ? new Color("#1a1a1a") : new Color("#ffffff"),
  card:    DARK ? new Color("#252525") : new Color("#f5f5f5"),
  text:    DARK ? new Color("#eeeeee") : new Color("#222222"),
  muted:   DARK ? new Color("#888888") : new Color("#999999"),
  accent:  new Color("#ff9800"),
  green:   new Color("#4caf50"),
  red:     new Color("#e53935"),
  blue:    new Color("#2196F3"),
};

// Build unique host list: user-typed first (wins if cert is valid there),
// then whatever the server baked in (usually the FQDN).
const HOSTS = [];
for (const h of [USER_HOST].concat(SERVER_HOSTS.split(","))) {
  const x = (h || "").trim();
  if (x && HOSTS.indexOf(x) === -1) HOSTS.push(x);
}

let data = null;
let BASE = null;
let lastError = "";
const qp = PROFILE_ID ? "?profile=" + encodeURIComponent(PROFILE_ID) : "";
for (const host of HOSTS) {
  for (const proto of ["https", "http"]) {
    const url = proto + "://" + host + "/api/widget" + qp;
    try {
      const req = new Request(url);
      req.timeoutInterval = 6;
      const j = await req.loadJSON();
      if (j && typeof j === "object") {
        data = j;
        BASE = proto + "://" + host;
        break;
      }
    } catch(e) {
      lastError = (e && e.message) || String(e);
    }
  }
  if (data) break;
}
if (!data) {
  const w = new ListWidget();
  w.backgroundColor = C.bg;
  const t1 = w.addText("⚡ Offline");
  t1.font = Font.boldSystemFont(14);
  t1.textColor = C.red;
  w.addSpacer(4);
  const t2 = w.addText(USER_HOST);
  t2.font = Font.systemFont(11);
  t2.textColor = C.muted;
  w.addSpacer(2);
  // Show the actual TLS / network error so users can debug instead of
  // guessing. A "certificate" / "SSL" / "TLS" error usually means they
  // entered an IP — the server cert only covers DNS names.
  let hint = "Check WiFi & IP address";
  if (/certificate|ssl|tls|trust/i.test(lastError)) {
    hint = "TLS error — use the FQDN, not an IP";
  } else if (/resolve|dns|host/i.test(lastError)) {
    hint = "Hostname not resolvable from phone";
  } else if (/timeout|timed out/i.test(lastError)) {
    hint = "Timeout — server reachable on Wi-Fi / Tailscale?";
  } else if (lastError) {
    hint = lastError.slice(0, 40);
  }
  const t3 = w.addText(hint);
  t3.font = Font.systemFont(10);
  t3.textColor = C.muted;
  Script.setWidget(w);
  Script.complete();
  return;
}

const S = data.show || {};
const sh = (k) => S[k] !== false;

const family = config.widgetFamily || "medium";

let widget;
if (family === "small")       widget = buildSmall(data);
else if (family === "large")  widget = buildLarge(data);
else                          widget = buildMedium(data);

const refreshMin = data.refresh_minutes || 5;
widget.refreshAfterDate = new Date(Date.now() + refreshMin * 60 * 1000);
Script.setWidget(widget);

if (!config.runsInWidget) {
  const table = new UITable();
  table.showSeparators = true;

  function addRow(title, value, color) {
    const r = new UITableRow();
    const t = r.addText(title);
    t.widthWeight = 40;
    const v = r.addText(value);
    v.widthWeight = 60;
    if (color) v.titleColor = color;
    table.addRow(r);
  }

  if (sh("power")) addRow("⚡ Power", fmt(data.power_w, 0) + " W");
  if (sh("today")) addRow("📅 Today", fmt(data.today_kwh, 2) + " kWh  ·  " + fmt(data.today_eur, 2) + " €");
  if (sh("month")) addRow("📆 Month", fmt(data.month_kwh, 1) + " kWh  ·  " + fmt(data.month_eur, 2) + " €");
  if (sh("forecast")) addRow("📊 Forecast", fmt(data.proj_kwh, 0) + " kWh  ·  " + fmt(data.proj_eur, 2) + " €");
  if (sh("spot_price") && data.spot_enabled && data.spot_ct != null) {
    const delta = data.spot_ct - data.fixed_ct;
    const sign = delta > 0 ? "+" : "";
    const col = delta <= 0 ? Color.green() : Color.red();
    addRow("💰 Spot price", data.spot_ct.toFixed(1) + " ct/kWh (" + sign + delta.toFixed(1) + " ct)", col);
    addRow("💰 Fixed price", data.fixed_ct.toFixed(1) + " ct/kWh", C.blue);
  }
  if (sh("co2") && data.co2_enabled && data.co2_current != null) {
    const co2Col = co2Color(data.co2_current, data.co2_green_thr, data.co2_dirty_thr);
    addRow("🌿 CO₂ Intensity", data.co2_current.toFixed(0) + " g/kWh", co2Col);
  }
  if (sh("devices") && data.devices && data.devices.length > 0) {
    addRow("", "");
    for (const dev of data.devices) {
      addRow("🏠 " + dev.name, fmt(dev.power_w,0) + " W  ·  " + fmt(dev.today_kwh,2) + " kWh  ·  " + fmt(dev.today_eur,2) + " €");
    }
  }

  const btnRow = new UITableRow();
  const btn = btnRow.addButton("🌐 Open Dashboard");
  btn.onTap = () => Safari.open(BASE);
  table.addRow(btnRow);

  await table.present();
}

Script.complete();

// ─── Small Widget ───────────────────────────────────────────────
function buildSmall(d) {
  const w = new ListWidget();
  w.backgroundColor = C.bg;
  w.setPadding(12, 14, 12, 14);
  w.url = BASE;

  const title = w.addText("⚡ Energy");
  title.font = Font.boldSystemFont(11);
  title.textColor = C.accent;
  w.addSpacer(6);

  if (sh("power")) {
    const pw = w.addText(fmt(d.power_w, 0) + " W");
    pw.font = Font.boldSystemFont(22);
    pw.textColor = C.text;
  }

  if (sh("today")) {
    const tl = w.addText("Today: " + fmt(d.today_kwh, 1) + " kWh · " + fmt(d.today_eur, 2) + " €");
    tl.font = Font.systemFont(10);
    tl.textColor = C.muted;
    w.addSpacer(4);
  }

  if (sh("spot_price") && d.spot_enabled && d.spot_ct != null) {
    const delta = d.spot_ct - d.fixed_ct;
    const arrow = delta > 0 ? "▲" : "▼";
    const sign = delta > 0 ? "+" : "";
    const col = delta <= 0 ? C.green : C.red;
    const sp = w.addText(d.spot_ct.toFixed(1) + " ct " + arrow + sign + delta.toFixed(1));
    sp.font = Font.boldSystemFont(13);
    sp.textColor = col;
  }

  if (sh("co2") && d.co2_enabled && d.co2_current != null) {
    w.addSpacer(2);
    const co2 = w.addText("🌿 " + d.co2_current.toFixed(0) + " g/kWh");
    co2.font = Font.mediumSystemFont(10);
    co2.textColor = co2Color(d.co2_current, d.co2_green_thr, d.co2_dirty_thr);
  }

  w.addSpacer();
  const ts = w.addText(fmtTime(d.ts));
  ts.font = Font.systemFont(8);
  ts.textColor = C.muted;
  return w;
}

// ─── Medium Widget ──────────────────────────────────────────────
function buildMedium(d) {
  const w = new ListWidget();
  w.backgroundColor = C.bg;
  w.setPadding(12, 14, 8, 14);
  w.url = BASE;

  const hStack = w.addStack();
  hStack.layoutHorizontally();
  hStack.centerAlignContent();
  const title = hStack.addText("⚡ Shelly Analyzer");
  title.font = Font.boldSystemFont(11);
  title.textColor = C.accent;
  hStack.addSpacer();
  const ts = hStack.addText(fmtTime(d.ts));
  ts.font = Font.systemFont(9);
  ts.textColor = C.muted;
  w.addSpacer(3);

  const topRow = w.addStack();
  topRow.layoutHorizontally();

  const left = topRow.addStack();
  left.layoutVertically();

  if (sh("power")) {
    const pw = left.addText(fmt(d.power_w, 0) + " W");
    pw.font = Font.boldSystemFont(18);
    pw.textColor = C.text;
  }

  if (sh("spot_price") && d.spot_enabled && d.spot_ct != null) {
    const delta = d.spot_ct - d.fixed_ct;
    const arrow = delta > 0 ? "▲" : "▼";
    const sign = delta > 0 ? "+" : "";
    const col = delta <= 0 ? C.green : C.red;
    const sp = left.addText(d.spot_ct.toFixed(1) + " ct " + arrow + sign + delta.toFixed(1));
    sp.font = Font.boldSystemFont(11);
    sp.textColor = col;
  }

  if (sh("co2") && d.co2_enabled && d.co2_current != null) {
    const co2t = left.addText("CO₂ " + d.co2_current.toFixed(0) + " g/kWh");
    co2t.font = Font.boldSystemFont(10);
    co2t.textColor = co2Color(d.co2_current, d.co2_green_thr, d.co2_dirty_thr);
  }

  topRow.addSpacer();

  const right = topRow.addStack();
  right.layoutVertically();
  if (sh("today")) {
    const tVal = right.addText(fmt(d.today_kwh, 1) + " kWh · " + fmt(d.today_eur, 2) + " €");
    tVal.font = Font.mediumSystemFont(10);
    tVal.textColor = C.text;
    const tLbl = right.addText("Today");
    tLbl.font = Font.systemFont(8);
    tLbl.textColor = C.muted;
    right.addSpacer(2);
  }
  if (sh("month")) {
    const mVal = right.addText(fmt(d.month_kwh, 1) + " kWh · " + fmt(d.month_eur, 2) + " €");
    mVal.font = Font.mediumSystemFont(10);
    mVal.textColor = C.text;
    const mLbl = right.addText("Month");
    mLbl.font = Font.systemFont(8);
    mLbl.textColor = C.muted;
  }

  w.addSpacer(3);

  const mCW = 290;
  if (sh("spot_chart") && d.spot_enabled && d.spot_chart && d.spot_chart.length > 2) {
    const chartImg = drawMiniChart(d.spot_chart, d.fixed_ct, mCW, 40);
    const img = w.addImage(chartImg);
    img.imageSize = new Size(mCW, 40);
  }

  if (sh("co2_chart") && d.co2_enabled && d.co2_chart && d.co2_chart.length > 2) {
    w.addSpacer(1);
    const co2Img = drawCo2Chart(d.co2_chart, d.co2_green_thr, d.co2_dirty_thr, mCW, 40);
    const img2 = w.addImage(co2Img);
    img2.imageSize = new Size(mCW, 40);
  }

  if (sh("power_chart") && d.power_chart && d.power_chart.length > 2) {
    w.addSpacer(1);
    const pcImg = drawBarChart(d.power_chart, mCW, 36, "Power W", "#ff9800");
    const pcW = w.addImage(pcImg);
    pcW.imageSize = new Size(mCW, 36);
  }
  if (sh("hourly_chart") && d.hourly_chart && d.hourly_chart.length > 0) {
    w.addSpacer(1);
    const hcImg = drawBarChart(d.hourly_chart, mCW, 36, "Hourly kWh", "#2196F3");
    const hcW = w.addImage(hcImg);
    hcW.imageSize = new Size(mCW, 36);
  }

  return w;
}

// ─── Large Widget ───────────────────────────────────────────────
function buildLarge(d) {
  const w = new ListWidget();
  w.backgroundColor = C.bg;
  w.setPadding(14, 16, 10, 16);
  w.url = BASE;

  const hStack = w.addStack();
  hStack.layoutHorizontally();
  const title = hStack.addText("⚡ Shelly Energy Analyzer");
  title.font = Font.boldSystemFont(13);
  title.textColor = C.accent;
  hStack.addSpacer();
  const ts = hStack.addText(fmtTime(d.ts));
  ts.font = Font.systemFont(9);
  ts.textColor = C.muted;
  w.addSpacer(6);

  if (sh("power")) {
    const pw = w.addText(fmt(d.power_w, 0) + " W");
    pw.font = Font.boldSystemFont(26);
    pw.textColor = C.text;
    w.addSpacer(4);
  }

  if (sh("spot_price") && d.spot_enabled && d.spot_ct != null) {
    const delta = d.spot_ct - d.fixed_ct;
    const arrow = delta > 0 ? "▲" : "▼";
    const sign = delta > 0 ? "+" : "";
    const col = delta <= 0 ? C.green : C.red;
    const spRow = w.addStack();
    spRow.layoutHorizontally();
    spRow.centerAlignContent();
    const sp1 = spRow.addText("Spot price: " + d.spot_ct.toFixed(1) + " ct/kWh");
    sp1.font = Font.boldSystemFont(14);
    sp1.textColor = col;
    spRow.addSpacer(6);
    const sp2 = spRow.addText(arrow + " " + sign + delta.toFixed(1) + " ct");
    sp2.font = Font.systemFont(11);
    sp2.textColor = col;
    w.addSpacer(2);
    const fixLbl = w.addText("Fixed price: " + d.fixed_ct.toFixed(1) + " ct/kWh");
    fixLbl.font = Font.systemFont(10);
    fixLbl.textColor = C.blue;
    w.addSpacer(4);
  }

  const lCW = 330;
  if (sh("spot_chart") && d.spot_enabled && d.spot_chart && d.spot_chart.length > 2) {
    const chartImg = drawMiniChart(d.spot_chart, d.fixed_ct, lCW, 70);
    const img = w.addImage(chartImg);
    img.imageSize = new Size(lCW, 70);
    w.addSpacer(4);
  }

  if (sh("co2") && d.co2_enabled && d.co2_current != null) {
    const co2Row = w.addStack();
    co2Row.layoutHorizontally();
    co2Row.centerAlignContent();
    const co2Lbl = co2Row.addText("🌿 CO₂: " + d.co2_current.toFixed(0) + " g/kWh");
    co2Lbl.font = Font.boldSystemFont(12);
    co2Lbl.textColor = co2Color(d.co2_current, d.co2_green_thr, d.co2_dirty_thr);
    w.addSpacer(2);
  }

  if (sh("co2_chart") && d.co2_enabled && d.co2_chart && d.co2_chart.length > 2) {
    const co2Img = drawCo2Chart(d.co2_chart, d.co2_green_thr, d.co2_dirty_thr, lCW, 55);
    const co2ImgW = w.addImage(co2Img);
    co2ImgW.imageSize = new Size(lCW, 55);
    w.addSpacer(4);
  }

  const g = w.addStack();
  g.layoutHorizontally();
  if (sh("today")) { addMetric(g, "Today", fmt(d.today_kwh,1) + " kWh", fmt(d.today_eur,2) + " €"); g.addSpacer(); }
  if (sh("month")) { addMetric(g, "Month", fmt(d.month_kwh,1) + " kWh", fmt(d.month_eur,2) + " €"); g.addSpacer(); }
  if (sh("forecast")) { addMetric(g, "Forecast", fmt(d.proj_kwh,0) + " kWh", fmt(d.proj_eur,2) + " €"); }

  if (sh("spot_price") && d.spot_enabled && d.spot_today_eur != null) {
    w.addSpacer(4);
    const stRow = w.addStack();
    stRow.layoutHorizontally();
    const stLbl = stRow.addText("⚡ Spot cost today: ");
    stLbl.font = Font.systemFont(10);
    stLbl.textColor = C.muted;
    const diff = d.spot_today_eur - d.today_eur;
    const stVal = stRow.addText(fmt(d.spot_today_eur,2) + " € (" + (diff >= 0 ? "+" : "") + fmt(diff,2) + " €)");
    stVal.font = Font.mediumSystemFont(10);
    stVal.textColor = diff <= 0 ? C.green : C.red;
  }

  if (sh("devices") && d.devices && d.devices.length > 0) {
    w.addSpacer(6);
    for (const dev of d.devices) {
      const dr = w.addStack();
      dr.layoutHorizontally();
      dr.centerAlignContent();
      const dn = dr.addText(dev.name);
      dn.font = Font.mediumSystemFont(10);
      dn.textColor = C.text;
      dn.lineLimit = 1;
      dr.addSpacer();
      const dv = dr.addText(fmt(dev.power_w,0) + " W  " + fmt(dev.today_kwh,1) + " kWh  " + fmt(dev.today_eur,2) + " €");
      dv.font = Font.systemFont(10);
      dv.textColor = C.muted;
    }
  }

  if (sh("power_chart") && d.power_chart && d.power_chart.length > 2) {
    w.addSpacer(4);
    const pcImg = drawBarChart(d.power_chart, lCW, 55, "Power W", "#ff9800");
    const pcW = w.addImage(pcImg);
    pcW.imageSize = new Size(lCW, 55);
  }
  if (sh("daily_chart") && d.daily_chart && d.daily_chart.length > 0) {
    w.addSpacer(4);
    const dcImg = drawBarChart(d.daily_chart, lCW, 55, "Daily kWh", "#4caf50");
    const dcW = w.addImage(dcImg);
    dcW.imageSize = new Size(lCW, 55);
  }
  if (sh("hourly_chart") && d.hourly_chart && d.hourly_chart.length > 0) {
    w.addSpacer(4);
    const hcImg = drawBarChart(d.hourly_chart, lCW, 55, "Hourly kWh", "#2196F3");
    const hcW = w.addImage(hcImg);
    hcW.imageSize = new Size(lCW, 55);
  }

  w.addSpacer();
  return w;
}

// ─── Helpers ────────────────────────────────────────────────────
function fmt(v, dec) {
  if (v == null) return "–";
  return Number(v).toFixed(dec);
}

function fmtTime(ts) {
  if (!ts) return "";
  const d = new Date(ts * 1000);
  return ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2);
}

function addMetric(parent, label, line1, line2) {
  const s = parent.addStack();
  s.layoutVertically();
  const l = s.addText(label);
  l.font = Font.systemFont(9);
  l.textColor = C.muted;
  const v1 = s.addText(line1);
  v1.font = Font.mediumSystemFont(11);
  v1.textColor = C.text;
  if (line2) {
    const v2 = s.addText(line2);
    v2.font = Font.boldSystemFont(12);
    v2.textColor = C.text;
  }
}

function drawBarChart(data, W, H, unit, baseColor) {
  const agg = {};
  data.forEach(p => {
    const k = typeof p[0] === "number" ? p[0] : p[0];
    agg[k] = (agg[k] || 0) + p[1];
  });
  const keys = Object.keys(agg).sort();
  const vals = keys.map(k => agg[k]);
  if (vals.length === 0) return new DrawContext().getImage();

  let minV = 0;
  let maxV = Math.max(...vals);
  if (maxV <= 0) maxV = 1;
  maxV = maxV * 1.15;
  const vR = maxV - minV;

  const dc = new DrawContext();
  dc.size = new Size(W, H);
  dc.opaque = false;
  dc.respectScreenScale = true;

  const pad = {l: 2, r: 2, t: 10, b: 2};
  const pW = W - pad.l - pad.r;
  const pH = H - pad.t - pad.b;
  const barW = Math.max(2, pW / keys.length - 1);

  dc.setFont(Font.boldSystemFont(7));
  dc.setTextColor(DARK ? new Color("#888888") : new Color("#999999"));
  const lastVal = vals.length > 0 ? vals[vals.length-1] : null;
  const lbl = unit + (lastVal != null ? " · " + (lastVal < 10 ? lastVal.toFixed(2) : lastVal.toFixed(0)) : "");
  dc.drawTextInRect(lbl, new Rect(pad.l, 0, W, 10));

  for (let i = 0; i < keys.length; i++) {
    const v = vals[i];
    const x = pad.l + (i / keys.length) * pW;
    const barH = Math.max(1, (v / maxV) * pH);
    const y = pad.t + pH - barH;
    dc.setFillColor(new Color(baseColor, 0.85));
    dc.fillRect(new Rect(x, y, barW, barH));
  }

  return dc.getImage();
}

function co2Color(val, green, dirty) {
  if (val <= green) return new Color("#4caf50");
  if (val <= (green + dirty) / 2) return new Color("#8bc34a");
  if (val <= dirty) return new Color("#ff9800");
  return new Color("#e53935");
}

function drawCo2Chart(chart, greenThr, dirtyThr, W, H) {
  const dc = new DrawContext();
  dc.size = new Size(W, H);
  dc.opaque = false;
  dc.respectScreenScale = true;

  const vals = chart.map(p => p[1]);
  let minV = Math.min(...vals);
  let maxV = Math.max(...vals);
  let rng = maxV - minV;
  if (rng < 10) rng = 10;
  minV = Math.max(0, minV - rng * 0.1);
  maxV = maxV + rng * 0.15;
  const vR = maxV - minV;

  const pad = {l: 2, r: 2, t: 10, b: 2};
  const pW = W - pad.l - pad.r;
  const pH = H - pad.t - pad.b;
  const barW = Math.max(1, pW / chart.length - 1);

  const now = Date.now() / 1000;

  dc.setFont(Font.boldSystemFont(7));
  dc.setTextColor(DARK ? new Color("#888888") : new Color("#999999"));
  const _last = chart.length > 0 ? chart[chart.length-1][1] : null;
  const _lbl = "CO₂ g/kWh · 24h" + (_last != null ? " · " + _last.toFixed(0) : "");
  dc.drawTextInRect(_lbl, new Rect(pad.l, 0, W, 10));

  for (let i = 0; i < chart.length; i++) {
    const v = chart[i][1];
    const ts = chart[i][0];
    const x = pad.l + (i / chart.length) * pW;
    const barH = Math.max(1, ((v - minV) / vR) * pH);
    const y = pad.t + pH - barH;

    let hex;
    if (v <= greenThr) hex = "#4caf50";
    else if (v <= (greenThr + dirtyThr) / 2) hex = "#8bc34a";
    else if (v <= dirtyThr) hex = "#ff9800";
    else hex = "#e53935";

    const a = ts > now ? 0.45 : 0.85;
    dc.setFillColor(new Color(hex, a));
    dc.fillRect(new Rect(x, y, barW, barH));
  }

  if (greenThr >= minV && greenThr <= maxV) {
    const gY = pad.t + pH * (1 - (greenThr - minV) / vR);
    dc.setStrokeColor(new Color("#4caf50", 0.6));
    dc.setLineWidth(0.5);
    const gp = new Path();
    gp.move(new Point(pad.l, gY));
    gp.addLine(new Point(W - pad.r, gY));
    dc.addPath(gp);
    dc.strokePath();
  }

  if (dirtyThr >= minV && dirtyThr <= maxV) {
    const dY = pad.t + pH * (1 - (dirtyThr - minV) / vR);
    dc.setStrokeColor(new Color("#e53935", 0.6));
    dc.setLineWidth(0.5);
    const dp = new Path();
    dp.move(new Point(pad.l, dY));
    dp.addLine(new Point(W - pad.r, dY));
    dc.addPath(dp);
    dc.strokePath();
  }

  return dc.getImage();
}

function drawMiniChart(chart, fixedCt, W, H) {
  const dc = new DrawContext();
  dc.size = new Size(W, H);
  dc.opaque = false;
  dc.respectScreenScale = true;

  const vals = chart.map(p => p[1]);
  const allV = vals.concat([fixedCt]);
  let minV = Math.min(...allV);
  let maxV = Math.max(...allV);
  let rng = maxV - minV;
  if (rng < 1) rng = 1;
  minV = minV - rng * 0.1;
  maxV = maxV + rng * 0.15;
  // Always include zero so positive bars sit on baseline; negative bars hang below
  if (minV > 0) minV = 0;
  if (maxV < 0) maxV = 0;
  const vR = maxV - minV;

  const pad = {l: 2, r: 2, t: 2, b: 2};
  const pW = W - pad.l - pad.r;
  const pH = H - pad.t - pad.b;
  const barW = Math.max(1, pW / chart.length - 1);
  const zeroY = pad.t + pH * (1 - (0 - minV) / vR);

  const now = Date.now() / 1000;

  // Zero line if range crosses zero
  if (minV < 0 && maxV > 0) {
    dc.setStrokeColor(new Color("#888888", 0.6));
    dc.setLineWidth(0.5);
    const zPath = new Path();
    zPath.move(new Point(pad.l, zeroY));
    zPath.addLine(new Point(W - pad.r, zeroY));
    dc.addPath(zPath);
    dc.strokePath();
  }

  for (let i = 0; i < chart.length; i++) {
    const v = chart[i][1];
    const ts = chart[i][0];
    const x = pad.l + (i / chart.length) * pW;
    const vY = pad.t + pH * (1 - (v - minV) / vR);
    let barH, y;
    if (v >= 0) { barH = Math.max(1, zeroY - vY); y = vY; }
    else { barH = Math.max(1, vY - zeroY); y = zeroY; }

    let hex;
    if (v < 0) {
      hex = "#7e57c2";
    } else {
      const ratio = fixedCt > 0 ? v / fixedCt : 1;
      if (ratio <= 0.7) hex = "#4caf50";
      else if (ratio <= 0.9) hex = "#8bc34a";
      else if (ratio <= 1.0) hex = "#ffeb3b";
      else if (ratio <= 1.2) hex = "#ff9800";
      else hex = "#e53935";
    }

    const a = ts > now ? 0.45 : 0.85;
    const col = new Color(hex, a);
    dc.setFillColor(col);
    dc.fillRect(new Rect(x, y, barW, barH));
  }

  const fY = pad.t + pH * (1 - (fixedCt - minV) / vR);
  dc.setStrokeColor(new Color("#2196F3"));
  dc.setLineWidth(1);
  const path = new Path();
  path.move(new Point(pad.l, fY));
  path.addLine(new Point(W - pad.r, fY));
  dc.addPath(path);
  dc.strokePath();

  return dc.getImage();
}
"""


_HTML_TEMPLATE = """<!doctype html>
<html lang="{lang}">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
  <title>Shelly Energy Analyzer</title>
  <link rel="icon" data-sea-href="/widget-icon.svg" type="image/svg+xml">
  <style>
    /* ── Theme variables ── */
    :root {{
      --bg: #eef1f7;
      --card: #ffffff;
      --surface-2: #f6f7fb;
      --fg: #111827;
      --muted: #4b5563;
      --accent: #2563eb;
      --accent-strong: #1d4ed8;
      --accent-weak: rgba(37,99,235,0.10);
      --border: rgba(17,24,39,0.12);
      --chipbg: rgba(17,24,39,0.06);
      --pwr-low: #16a34a;
      --pwr-med: #d97706;
      --pwr-high: #dc2626;
      /* elevation + shape + motion tokens (v16.66 visual refresh) */
      --radius-sm: 10px;
      --radius: 14px;
      --radius-lg: 18px;
      --shadow-sm: 0 1px 2px rgba(17,24,39,0.06), 0 1px 3px rgba(17,24,39,0.07);
      --shadow-md: 0 4px 14px rgba(17,24,39,0.10);
      --shadow-lg: 0 14px 38px rgba(17,24,39,0.18);
      --ring: rgba(37,99,235,0.45);
      --ease: cubic-bezier(0.4, 0, 0.2, 1);
      --dur: 0.18s;
      /* "worse"/"better" text. The bright amber and green are only legible on
         a dark ground: measured 2.15:1 and 2.28:1 on white. */
      --sem-up: #b45309;
      --sem-down: #15803d;
    }}
    :root[data-theme="dark"] {{
      --sem-up: #f59e0b;
      --sem-down: #22c55e;
      --bg: #0b0f14;
      --card: #121821;
      --surface-2: #18212c;
      --fg: #e8eef6;
      --muted: #9fb0c3;
      --accent: #6aa7ff;
      --accent-strong: #8bb8ff;
      --accent-weak: rgba(106,167,255,0.14);
      --border: rgba(255,255,255,0.08);
      --chipbg: rgba(255,255,255,0.04);
      --shadow-sm: 0 1px 2px rgba(0,0,0,0.40);
      --shadow-md: 0 6px 18px rgba(0,0,0,0.45);
      --shadow-lg: 0 14px 38px rgba(0,0,0,0.58);
      --ring: rgba(106,167,255,0.55);
    }}
    /* ── Reset / base ── */
    *, *::before, *::after {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: -apple-system, system-ui, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      background: var(--bg);
      color: var(--fg);
      overflow: hidden;
      /* 100vh on iOS is the LARGE viewport — the height the page would have if
         the address bar were hidden.  With the bar showing, the shell is taller
         than what you can see, so the scroll container's bottom (and the space
         it reserves for the floating rail) ends up below the fold and cannot be
         reached: the last card stays cut off under the bar.  dvh is the visible
         height; vh stays as the fallback for browsers without it. */
      height: 100vh;
      height: 100dvh;
      -webkit-font-smoothing: antialiased;
      text-rendering: optimizeLegibility;
    }}
    /* Keyboard-only focus ring (mouse clicks stay clean) */
    :focus-visible {{ outline: 2px solid var(--ring); outline-offset: 2px; border-radius: 6px; }}
    @media (prefers-reduced-motion: reduce) {{
      *, *::before, *::after {{ animation-duration: 0.001ms !important; transition-duration: 0.001ms !important; }}
    }}
    /* ── App shell ── */
    #app {{ display: flex; flex-direction: column; height: 100vh; height: 100dvh; }}
    #hdr {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 10px 14px;
      background: var(--card);
      border-bottom: 1px solid var(--border);
      box-shadow: var(--shadow-sm);
      flex-shrink: 0;
      z-index: 10;
    }}
    #panes {{
      flex: 1 1 0%;
      overflow-y: auto;
      -webkit-overflow-scrolling: touch;
      overflow-x: hidden;
      padding: 10px;
      padding-bottom: calc(120px + env(safe-area-inset-bottom, 0px));
      min-height: 0;
    }}
    /* ── Panes ── */
    .pane {{ display: none; animation: fadeIn 0.2s ease; }}
    .pane.active {{ display: block; }}
    @keyframes fadeIn {{ from {{ opacity: 0; transform: translateY(4px); }} to {{ opacity: 1; transform: translateY(0); }} }}
    /* ── Bottom nav ── */
    #bottom-nav {{
      position: fixed;
      bottom: 0; left: 0; right: 0;
      display: flex;
      overflow-x: auto;
      -webkit-overflow-scrolling: touch;
      scrollbar-width: none;
      background: var(--card);
      border-top: 1px solid var(--border);
      padding-bottom: env(safe-area-inset-bottom, 0);
      z-index: 100;
    }}
    @media (min-width: 900px) {{
      #bottom-nav {{ justify-content: center; }}
    }}
    #bottom-nav::-webkit-scrollbar {{ display: none; }}
    /* ── Hamburger (hidden on desktop, shown on mobile) ── */
    #btn-hamburger {{ display: none; }}
    #nav-drawer-overlay {{
      position: fixed; inset: 0;
      background: rgba(0,0,0,0.45);
      z-index: 200; display: none;
    }}
    #nav-drawer {{
      position: fixed; top: 0; left: 0; bottom: 0;
      width: min(78vw, 280px);
      background: var(--card);
      border-right: 1px solid var(--border);
      z-index: 201; display: none;
      overflow-y: auto;
      padding: 12px 0;
      box-shadow: 2px 0 10px rgba(0,0,0,0.25);
    }}
    body.nav-open #nav-drawer,
    body.nav-open #nav-drawer-overlay {{ display: block; }}
    .drawer-item {{
      display: flex; align-items: center; gap: 10px;
      padding: 12px 16px; color: var(--fg);
      text-decoration: none; font-size: 14px;
      border: none; background: none; width: 100%;
      text-align: left; cursor: pointer;
      border-bottom: 1px solid var(--border);
    }}
    .drawer-item.active {{ color: var(--accent); font-weight: 600; }}
    .drawer-item .drawer-ico {{ font-size: 18px; width: 22px; text-align: center; }}
    /* Hamburger disabled on mobile — bottom-nav stays visible & scrollable */
    .nav-btn {{
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      min-height: 48px;
      min-width: 56px;
      flex: 0 0 auto;
      background: none;
      border: none;
      color: var(--muted);
      font-size: 9px;
      cursor: pointer;
      padding: 4px 6px;
      gap: 1px;
      position: relative;
      transition: color var(--dur) var(--ease);
    }}
    .nav-btn:hover {{ color: var(--fg); }}
    .nav-btn .nav-icon {{ font-size: 18px; line-height: 1; transition: transform var(--dur) var(--ease); }}
    .nav-btn .nav-label {{ white-space: nowrap; font-size: 9px; }}
    .nav-btn.active {{ color: var(--accent); }}
    .nav-btn.active .nav-icon {{ transform: translateY(-1px); }}
    /* accent tab indicator bar */
    .nav-btn.active::before {{
      content: "";
      position: absolute;
      top: 0; left: 50%;
      transform: translateX(-50%);
      width: 26px; height: 3px;
      border-radius: 0 0 3px 3px;
      background: var(--accent);
    }}
    /* ── Tab data-loading feedback (queue + prefetch) ── */
    /* A nav button whose data is currently being (re)fetched pulses its icon
       and shows a tiny spinner, so "data is updating" is visible even while
       the pane content still shows its own placeholder. */
    .nav-btn.tab-loading {{ color: var(--accent); }}
    .nav-btn.tab-loading .nav-icon {{ animation: navPulse 0.9s ease-in-out infinite; }}
    .nav-btn.tab-loading::after {{
      content: "";
      position: absolute;
      bottom: 5px; right: 8px;
      width: 6px; height: 6px;
      border-radius: 50%;
      border: 1.5px solid var(--accent);
      border-top-color: transparent;
      animation: navSpin 0.7s linear infinite;
    }}
    @keyframes navPulse {{ 0%,100% {{ opacity: 1; transform: translateY(0) scale(1); }} 50% {{ opacity: 0.45; transform: translateY(-1px) scale(1.14); }} }}
    @keyframes navSpin {{ to {{ transform: rotate(360deg); }} }}
    /* Thin progress strip + status pill that floats just above the bottom-nav.
       Determinate width during the sequential background prefetch, indeterminate
       shimmer during a single foreground load; the pill shows %/ETA text. */
    #nav-progress {{
      position: fixed;
      left: 0; right: 0;
      bottom: calc(52px + env(safe-area-inset-bottom, 0px));
      z-index: 101;
      pointer-events: none;
      display: flex;
      flex-direction: column;
      align-items: stretch;
      opacity: 0;
      transition: opacity 0.2s var(--ease, ease);
    }}
    #nav-progress.show {{ opacity: 1; }}
    #nav-progress-text {{
      align-self: center;
      max-width: 92vw;
      margin: 0 auto -1px;
      padding: 2px 10px;
      font-size: 11px;
      color: var(--muted);
      background: var(--card);
      border: 1px solid var(--border);
      border-bottom: none;
      border-radius: 8px 8px 0 0;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }}
    #nav-progress-track {{ height: 3px; width: 100%; background: var(--border); overflow: hidden; }}
    #nav-progress-bar {{ height: 100%; width: 0%; background: var(--accent); border-radius: 0 2px 2px 0; transition: width 0.3s var(--ease, ease); }}
    #nav-progress.indeterminate #nav-progress-bar {{ width: 35%; transition: none; animation: navIndet 1.1s ease-in-out infinite; }}
    @keyframes navIndet {{ 0% {{ margin-left: -35%; }} 100% {{ margin-left: 100%; }} }}
    @media (prefers-reduced-motion: reduce) {{
      .nav-btn.tab-loading .nav-icon,
      .nav-btn.tab-loading::after,
      #nav-progress.indeterminate #nav-progress-bar {{ animation: none; }}
    }}
    /* ── Icon buttons ── */
    .icon-btn {{
      background: none;
      border: 1px solid var(--border);
      border-radius: var(--radius-sm);
      color: var(--fg);
      cursor: pointer;
      font-size: 16px;
      padding: 6px 10px;
      min-height: 36px;
      transition: background var(--dur) var(--ease), border-color var(--dur) var(--ease);
    }}
    .icon-btn:hover {{ background: var(--chipbg); border-color: var(--accent); }}
    /* ── Cards ── */
    .card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 14px;
      margin-bottom: 10px;
      box-shadow: var(--shadow-sm);
    }}
    /* ── Control tab toggle switch ── */
    .ctrl-toggle {{ position:relative; display:inline-block; width:44px; height:24px; }}
    .ctrl-toggle input {{ opacity:0; width:0; height:0; }}
    .ctrl-slider {{ position:absolute; cursor:pointer; top:0; left:0; right:0; bottom:0;
      background:var(--border); border-radius:24px; transition:.2s; }}
    .ctrl-slider:before {{ content:""; position:absolute; height:18px; width:18px; left:3px; bottom:3px;
      background:var(--fg); border-radius:50%; transition:.2s; }}
    .ctrl-toggle input:checked + .ctrl-slider {{ background:var(--accent); }}
    .ctrl-toggle input:checked + .ctrl-slider:before {{ transform:translateX(20px); }}
    .ctrl-range {{ -webkit-appearance:none; width:100%; height:6px; background:var(--border);
      border-radius:3px; outline:none; }}
    .ctrl-range::-webkit-slider-thumb {{ -webkit-appearance:none; width:18px; height:18px;
      background:var(--accent); border-radius:50%; cursor:pointer; }}
    .ctrl-range::-moz-range-thumb {{ width:18px; height:18px;
      background:var(--accent); border-radius:50%; cursor:pointer; border:none; }}
    .card-title {{
      font-size: 13px;
      font-weight: 700;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.5px;
      margin-bottom: 10px;
    }}
    .card-grid {{
      display: grid;
      gap: 10px;
      grid-template-columns: 1fr;
    }}
    @media (min-width: 700px) {{
      .card-grid {{ grid-template-columns: 1fr 1fr; }}
    }}
    /* Live view always single column, even on wide monitors */
    #live-grid.card-grid {{ grid-template-columns: 1fr !important; }}
    /* Desktop: limit all tab content to ~2/3 viewport width, centered.
       Live sparklines grow with viewport height so cards fill the window vertically.
       Mobile keeps fixed heights + full width. */
    @media (min-width: 900px) {{
      .pane.active {{ max-width: 80%; margin-left: auto; margin-right: auto; }}
      canvas.sparkline {{ height: clamp(56px, 11vh, 180px); }}
      canvas.sparkline-sm {{ height: clamp(40px, 8vh, 130px); }}
    }}
    /* Plots tab: iframe owns the scrolling, outer panes container must not scroll
       (applies on both desktop and mobile so iframe has a defined height everywhere) */
    #pane-plots.active {{
      max-width: 100%;
      width: 100%;
      height: calc(100dvh - 140px);   /* header + bottom-nav safe area */
      padding: 0;
      margin: 0;
    }}
    #panes:has(#pane-plots.active) {{
      overflow: hidden;
      padding: 0 !important;
      padding-bottom: 0 !important;
    }}
    @media (min-width: 900px) {{
      #pane-plots.active {{ height: calc(100dvh - 96px); }}
    }}
    /* ── "Right now" summary panel ────────────────────────────────────
       Opened from the live hero.  One card per thing worth knowing, built
       from whatever this installation actually measures. */
    .li-toggle {{
      display: flex; align-items: center; justify-content: space-between;
      width: 100%; margin: 0 0 8px 0; padding: 8px 12px;
      background: var(--card); color: var(--fg);
      border: 1px solid var(--border); border-radius: 12px;
      font-size: 13px; font-weight: 650; cursor: pointer;
    }}
    .li-chev {{ transition: transform .2s ease; }}
    .li-chev.open {{ transform: rotate(180deg); }}
    #live-insights {{ margin: 0 0 10px 0; }}
    .li-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(168px, 1fr));
      gap: 8px;
    }}
    .li-card {{
      display: flex; align-items: flex-start; gap: 10px;
      padding: 10px 12px; text-align: left;
      background: var(--surface-2); color: var(--fg);
      border: 1px solid var(--border); border-radius: 14px;
      cursor: pointer; min-width: 0;
      transition: transform var(--dur) var(--ease), box-shadow var(--dur) var(--ease);
    }}
    .li-card:hover {{ transform: translateY(-1px); box-shadow: var(--shadow-sm); }}
    .li-card[disabled] {{ cursor: default; }}
    .li-ico {{ font-size: 18px; line-height: 1.1; flex-shrink: 0; }}
    .li-body {{ display: flex; flex-direction: column; min-width: 0; }}
    .li-label {{
      font-size: 10px; font-weight: 650; letter-spacing: .07em;
      text-transform: uppercase; color: var(--muted);
    }}
    .li-value {{
      font-size: 17px; font-weight: 750; letter-spacing: -.02em;
      font-variant-numeric: tabular-nums;
      white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
    }}
    .li-sub {{
      font-size: 11px; color: var(--muted);
      overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
    }}
    .li-good .li-value {{ color: var(--sem-down, #15803d); }}
    .li-warn .li-value {{ color: var(--sem-up, #b45309); }}
    .li-empty {{ padding: 10px 12px; color: var(--muted); font-size: 12px; }}

    /* ── Metric grid ── */
    .metric-grid {{
      display: grid;
      grid-template-columns: repeat(2,1fr);
      gap: 8px;
    }}
    @media (min-width: 600px) {{
      .metric-grid {{ grid-template-columns: repeat(4,1fr); }}
    }}
    .metric-card {{
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 12px;
      text-align: center;
      box-shadow: var(--shadow-sm);
      transition: transform var(--dur) var(--ease), box-shadow var(--dur) var(--ease);
    }}
    .metric-card:hover {{ transform: translateY(-1px); box-shadow: var(--shadow-md); }}
    .metric-label {{
      font-size: 11px;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: .5px;
      margin-bottom: 4px;
      overflow-wrap: break-word;
      hyphens: auto;
    }}
    .metric-value {{
      font-size: 22px;
      font-weight: 700;
      color: var(--accent);
      overflow-wrap: normal;  /* figure + unit stay on one line; numfmt.js shrinks a too-wide row of values */
    }}
    .metric-sub {{ font-size: 12px; color: var(--muted); margin-top: 2px; }}
    /* ── Power colour ── */
    .pwr-low {{ color: var(--pwr-low); }}
    .pwr-med {{ color: var(--pwr-med); }}
    .pwr-off {{ color: var(--muted); }}
    .pwr-high {{ color: var(--pwr-high); }}
    /* ── Controls row ── */
    .controls-row {{
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
      align-items: center;
      margin-bottom: 10px;
    }}
    select, input[type=date], input[type=text] {{
      background: var(--card);
      color: var(--fg);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 8px 10px;
      font-size: 13px;
      min-height: 44px;
      font-family: inherit;
    }}
    .btn {{
      background: var(--chipbg);
      color: var(--fg);
      border: 1px solid var(--border);
      border-radius: var(--radius-sm);
      padding: 8px 14px;
      min-height: 44px;
      font-size: 13px;
      cursor: pointer;
      font-family: inherit;
      transition: background var(--dur) var(--ease), border-color var(--dur) var(--ease), transform var(--dur) var(--ease), box-shadow var(--dur) var(--ease);
    }}
    .btn:hover {{ border-color: var(--accent); }}
    .btn:active {{ transform: translateY(1px); }}
    .btn-outline {{ border: 1px solid var(--border); background: var(--card); color: var(--fg); }}
    .btn-accent {{ background: var(--accent); color: #fff; border: none; box-shadow: var(--shadow-sm); }}
    .btn-accent:hover {{ background: var(--accent-strong); border-color: transparent; box-shadow: var(--shadow-md); }}
    .btn-sm {{ min-height: 36px; padding: 6px 10px; font-size: 12px; }}
    /* ── Device live cards ── */
    .dev-card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 14px;
      margin-bottom: 10px;
      cursor: pointer;
      box-shadow: var(--shadow-sm);
      transition: transform var(--dur) var(--ease), box-shadow var(--dur) var(--ease), border-color var(--dur) var(--ease);
    }}
    @media (hover: hover) {{
      .dev-card:hover {{ transform: translateY(-2px); box-shadow: var(--shadow-md); border-color: var(--accent-weak); }}
    }}
    .dev-header {{ display: flex; justify-content: space-between; align-items: flex-start; gap: 8px; }}
    .dev-name {{ font-size: 14px; font-weight: 700; flex: 1; min-width: 0; }}
    .dev-power {{ font-size: 26px; font-weight: 700; }}
    .dev-meta {{ font-size: 12px; color: var(--muted); margin-top: 4px; display: flex; gap: 12px; flex-wrap: wrap; }}
    .soc-badge {{ color: #4caf50; font-weight: 600; }}
    /* Issue #23: a device that stopped answering is marked, not shown as 0 W. */
    .off-badge {{ color: #b45309; background: rgba(245,158,11,.14); border: 1px solid rgba(245,158,11,.38); border-radius: 999px; padding: 0 8px; font-weight: 700; white-space: nowrap; }}
    .off-badge.wait {{ color: var(--muted); background: rgba(148,163,184,.14); border-color: rgba(148,163,184,.38); }}
    .dev-card.dev-offline .dev-power {{ opacity: .45; }}
    .dev-expand {{ display: none; margin-top: 12px; border-top: 1px solid var(--border); padding-top: 10px; }}
    .dev-expand.open {{ display: block; }}
    /* ── Live card detail ──────────────────────────────────────────────
       The old two-column <dl> parked every value in the left 270px and left
       three quarters of the card empty. Metrics are tiles now, the phase split
       is a bar, and the five sparklines share the width instead of stacking. */
    .dev-metrics {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(104px, 1fr));
      gap: 8px;
    }}
    .mtile {{
      position: relative;
      display: flex; flex-direction: column; gap: 3px;
      padding: 8px 10px 9px;
      border-radius: 10px;
      background: var(--chipbg);
      border: 1px solid var(--border);
      overflow: hidden;
      min-width: 0;
    }}
    /* the tile carries the colour its own sparkline is drawn in */
    .mtile::before {{
      content: ""; position: absolute; left: 0; top: 0; bottom: 0; width: 3px;
      background: var(--mt-accent, var(--accent)); opacity: .85;
    }}
    .mtile[data-m="v"]  {{ --mt-accent: #f59e0b; }}
    .mtile[data-m="a"]  {{ --mt-accent: #10b981; }}
    .mtile[data-m="q"]  {{ --mt-accent: #ef4444; }}
    .mtile[data-m="in"] {{ --mt-accent: #a855f7; }}
    .mtile[data-m="hz"] {{ --mt-accent: #06b6d4; }}
    .mtile[data-m="pf"] {{ --mt-accent: #94a3b8; }}
    /* cos φ and Iₙ are symbols; uppercasing them gives "COS Φ" */
    .mtile[data-m="pf"] .mt-l, .mtile[data-m="in"] .mt-l {{ text-transform: none; }}
    .mt-l {{
      font-size: 10px; color: var(--muted);
      text-transform: uppercase; letter-spacing: .5px;
      white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
    }}
    .mt-v {{ font-size: 16px; font-weight: 700; font-variant-numeric: tabular-nums; }}

    .phase-block {{ margin-top: 10px; }}
    .pb-head {{
      display: flex; align-items: baseline; justify-content: space-between;
      gap: 8px; font-size: 11px; color: var(--muted); margin-bottom: 5px;
      text-transform: uppercase; letter-spacing: .4px;
    }}
    .pb-spread {{ font-variant-numeric: tabular-nums; text-transform: none; letter-spacing: 0; }}
    .pb-bar {{
      display: flex; height: 20px; border-radius: 999px; overflow: hidden;
      background: var(--chipbg); border: 1px solid var(--border);
    }}
    .pb-bar i {{
      display: flex; align-items: center; justify-content: center;
      min-width: 0; overflow: hidden;
      transition: width .35s cubic-bezier(.2,.7,.3,1);
    }}
    .pb-bar b {{
      font-size: 10px; font-weight: 700; font-style: normal;
      white-space: nowrap; padding: 0 4px;
    }}
    .pb-rows {{
      margin-top: 6px;
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
      gap: 6px;
    }}
    .pb-row {{
      display: grid; grid-template-columns: 30px repeat(3, 1fr);
      gap: 6px; align-items: center; font-size: 12px;
      padding: 5px 8px; border-radius: 8px;
      background: var(--chipbg); border: 1px solid var(--border);
      min-width: 0;
    }}
    .pb-tag {{
      font-size: 10px; font-weight: 700; text-align: center;
      border-radius: 999px; padding: 2px 0;
    }}
    .pb-n {{ font-variant-numeric: tabular-nums; text-align: right; color: var(--muted); }}
    .pb-n.pb-w {{ color: var(--fg); font-weight: 650; }}

    .spark-grid {{ display: grid; grid-template-columns: 1fr; gap: 10px; margin-top: 12px; }}
    @media (min-width: 760px) {{
      .spark-grid {{ grid-template-columns: 1fr 1fr; }}
      /* a lone last chart takes the whole row instead of half of one */
      .spark-grid > .sparkline-wrap:last-child:nth-child(odd) {{ grid-column: 1 / -1; }}
    }}
    .spark-grid > .sparkline-wrap {{ margin-top: 0; min-width: 0; }}
    .sparkline-label {{ display: flex; align-items: center; gap: 6px; }}
    .sl-dot {{ width: 7px; height: 7px; border-radius: 50%; flex: 0 0 auto; }}
    .sl-name {{
      text-transform: uppercase; letter-spacing: .4px;
      overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
    }}
    .sl-now {{
      margin-left: auto; font-weight: 700; color: var(--fg);
      font-variant-numeric: tabular-nums; white-space: nowrap;
    }}
    /* Switch toggle row */
    .switch-row {{
      display: flex;
      align-items: center;
      gap: 8px;
      margin-top: 8px;
      padding: 6px 10px;
      background: var(--chipbg);
      border-radius: 10px;
      font-size: 13px;
    }}
    .switch-label {{ color: var(--muted); font-weight: 600; }}
    .switch-state {{
      font-weight: 700;
      padding: 2px 8px;
      border-radius: 6px;
      font-size: 12px;
    }}
    .switch-state.on {{ color: #16a34a; background: rgba(22,163,74,0.12); }}
    .switch-state.off {{ color: #dc2626; background: rgba(220,38,38,0.12); }}
    .switch-state.unknown {{ color: var(--muted); background: rgba(148,163,184,0.14); cursor: help; }}
    .switch-btn {{
      margin-left: auto;
      padding: 4px 14px;
      border: 1px solid var(--border);
      border-radius: 8px;
      background: var(--card);
      color: var(--fg);
      font-size: 12px;
      font-weight: 600;
      cursor: pointer;
      transition: background 0.15s;
    }}
    .switch-btn:hover {{ background: var(--chipbg); }}
    .switch-btn:disabled {{ opacity: 0.5; cursor: wait; }}
    /* NILM chips */
    /* min-height reserves space for one chip row so the card frame does not
       jump when the NILM appliance hint appears/disappears between polls. */
    .appl-list {{ display: flex; flex-wrap: wrap; gap: 5px; margin-top: 8px; min-height: 22px; }}
    .appl-chip {{
      font-size: 11px;
      background: rgba(106,167,255,0.10);
      border: 1px solid rgba(106,167,255,0.20);
      border-radius: 10px;
      padding: 3px 9px;
    }}
    /* Sparkline canvas */
    .sparkline-wrap {{ margin-top: 10px; }}
    .sparkline-label {{ font-size: 10px; color: var(--muted); margin-bottom: 2px; }}
    canvas.sparkline {{
      width: 100%;
      height: 56px;
      display: block;
      border-radius: 8px;
      background: var(--chipbg);
    }}
    canvas.sparkline-sm {{
      width: 100%;
      height: 40px;
      display: block;
      border-radius: 6px;
      background: var(--chipbg);
    }}
    /* ── Chart detail modal ── */
    .chart-detail-panel {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: 16px;
      width: min(96vw, 720px);
      height: min(85vh, 500px);
      min-width: 320px;
      min-height: 250px;
      max-width: 100vw;
      max-height: 100vh;
      display: flex;
      flex-direction: column;
      gap: 8px;
      resize: both;
      overflow: hidden;
      transition: width 0.2s, height 0.2s, border-radius 0.2s;
    }}
    .chart-detail-panel.fullscreen {{
      width: 100vw !important;
      height: 100vh !important;
      border-radius: 0;
      resize: none;
    }}
    /* ── Chart zoom (double-click any chart on the registered tabs) ── */
    #pane-solar canvas[id], #pane-battery canvas[id], #pane-forecast canvas[id],
    #pane-standby canvas[id], #pane-goals canvas[id] {{ cursor: zoom-in; }}
    .chart-zoom-panel {{
      background: var(--card);
      width: 100vw; height: 100vh; height: 100dvh;
      padding: 12px 16px calc(12px + env(safe-area-inset-bottom));
      display: flex; flex-direction: column; gap: 6px;
      box-sizing: border-box;
    }}
    .chart-zoom-panel .modal-header {{ margin-bottom: 4px; }}
    .chart-zoom-host {{ flex: 1; min-height: 0; display: flex; }}
    .chart-zoom-host canvas {{ width: 100% !important; height: 100% !important; margin: 0 !important; display: block; }}
    .chart-detail-legend {{
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      font-size: 12px;
      color: var(--fg);
    }}
    .chart-detail-legend-item {{ display: flex; align-items: center; gap: 5px; }}
    .chart-detail-legend-dot {{ width: 10px; height: 10px; border-radius: 50%; flex-shrink: 0; }}
    #chart-detail-canvas {{
      flex: 1;
      width: 100%;
      cursor: grab;
      touch-action: none;
      border-radius: 6px;
      min-height: 0;
    }}
    #chart-detail-canvas:active {{ cursor: grabbing; }}
    .sparkline-wrap[data-metric] {{ cursor: pointer; transition: opacity .15s; }}
    .sparkline-wrap[data-metric]:hover {{ opacity: .7; }}
    /* ── CO₂ 6h forecast strip ── */
    .co2fc-card {{ padding: 12px 14px; }}
    .co2fc-wait {{ font-size: 12px; color: var(--muted); }}
    .co2fc-head {{
      display: flex; align-items: center; justify-content: space-between;
      gap: 10px; flex-wrap: wrap; margin-bottom: 10px;
    }}
    .co2fc-title {{
      font-size: 12px; font-weight: 650; color: var(--muted);
      text-transform: uppercase; letter-spacing: .5px;
    }}
    .co2fc-headright {{ display: flex; align-items: center; gap: 8px; }}
    .co2fc-best-chip {{
      font-size: 10px; font-weight: 700; padding: 2px 8px; border-radius: 999px;
      background: rgba(34,197,94,.14); color: var(--sem-down);
      border: 1px solid rgba(34,197,94,.30); white-space: nowrap;
    }}
    .co2fc-upd {{ font-size: 10px; color: var(--muted); }}
    /* auto-fit: six hours across on a desktop, two or three rows on a phone —
       never six 55px slivers. */
    .co2fc-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(92px, 1fr));
      gap: 6px;
    }}
    .co2fc-cell {{
      position: relative;
      overflow: hidden;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--chipbg);
      min-height: 98px;
      isolation: isolate;
      transition: transform .18s cubic-bezier(.2,.7,.3,1), border-color .18s;
    }}
    .co2fc-cell:hover {{ transform: translateY(-2px); }}
    /* the fill IS the bar chart: read the six hours as a curve, not as six numbers */
    .co2fc-fill {{
      position: absolute; left: 0; right: 0; bottom: 0;
      opacity: .34; z-index: 0; pointer-events: none;
      border-radius: 0 0 9px 9px;
    }}
    .co2fc-body {{
      position: relative; z-index: 1; height: 100%;
      display: flex; flex-direction: column; align-items: center; justify-content: center;
      gap: 1px; padding: 8px 4px;
    }}
    .co2fc-hour {{ font-size: 10px; color: var(--muted); font-variant-numeric: tabular-nums; }}
    .co2fc-val {{ font-size: 20px; font-weight: 800; line-height: 1.15; font-variant-numeric: tabular-nums; }}
    .co2fc-unit {{ font-size: 9px; color: var(--muted); letter-spacing: .3px; }}
    .co2fc-delta {{
      font-size: 10px; font-weight: 700; font-variant-numeric: tabular-nums;
      margin-top: 2px; padding: 1px 6px; border-radius: 999px;
      background: var(--chipbg); color: var(--muted);
    }}
    .co2fc-delta.down {{ color: var(--sem-down); }}
    .co2fc-delta.up {{ color: var(--sem-up); }}
    .co2fc-wx {{ font-size: 11px; margin-top: 3px; }}
    .co2fc-cell[data-best="1"] {{ border-color: rgba(34,197,94,.55); }}
    .co2fc-hint {{ font-size: 10px; color: var(--muted); margin-top: 8px; text-align: center; }}
    /* ── Heatmap ── */
    .hm-calendar {{ overflow-x: auto; -webkit-overflow-scrolling: touch; padding-bottom: 6px; }}
    .hm-grid {{ display: flex; flex-wrap: nowrap; gap: 2px; }}
    .hm-week {{ display: flex; flex-direction: column; gap: 2px; flex-shrink: 0; }}
    /* Portrait (narrow screens): weeks run downwards, days across; month label in front of each first week */
    .hm-grid.portrait {{ flex-direction: column; width: max-content; margin-inline: auto; }}
    .hm-calendar.portrait .hm-day-head {{ width: max-content; margin-inline: auto; }}
    .hm-grid.portrait .hm-week {{ flex-direction: row; align-items: center; }}
    .hm-week-label {{ font-size: 9px; color: var(--muted); text-align: right; padding-right: 4px; flex-shrink: 0; white-space: nowrap; }}
    .hm-day-head {{ display: flex; gap: 2px; font-size: 9px; color: var(--muted); margin-bottom: 3px; }}
    .hm-day-head span {{ text-align: center; flex-shrink: 0; }}
    .hm-day {{
      border-radius: 2px;
      background: var(--chipbg);
      position: relative;
      flex-shrink: 0;
    }}
    .hm-month-labels {{ display: flex; flex-wrap: nowrap; gap: 2px; font-size: 9px; color: var(--muted); margin-bottom: 3px; }}
    .hm-month-labels span {{ overflow: visible; white-space: nowrap; flex-shrink: 0; }}
    /* Hourly heatmap table */
    .hm-table-wrap {{ overflow-x: auto; -webkit-overflow-scrolling: touch; width: 100%; }}
    /* Fixed layout + 100 % width: the 24 hour columns share whatever the card offers, so the
       table can never be wider than its card (the pixel arithmetic it used before ignored
       card padding and cell spacing and clipped hour 23 behind a scrollbar). */
    .hm-table {{ border-collapse: separate; border-spacing: 2px; font-size: 9px; width: 100%; table-layout: fixed; }}
    .hm-table td, .hm-table th {{ padding: 0; box-sizing: border-box; }}
    .hm-table.portrait {{ width: auto; max-width: 100%; margin-inline: auto; }}
    .hm-table.portrait td.hm-cell, .hm-table.portrait th.hm-head {{ width: 28px; }}
    .hm-cell {{
      border-radius: 2px;
      padding: 0;
      border: none;
    }}
    .hm-head {{ font-size: 9px; color: var(--muted); text-align: center; padding: 0 0 2px 0; font-weight: normal; }}
    /* Tooltip */
    #hm-tooltip {{
      position: fixed;
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 10px;
      font-size: 12px;
      pointer-events: none;
      display: none;
      z-index: 200;
      white-space: nowrap;
    }}
    /* ── Anomaly events ── */
    .event-card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 12px 14px;
      margin-bottom: 8px;
      display: flex;
      gap: 12px;
      align-items: flex-start;
    }}
    .event-dot {{
      width: 10px;
      height: 10px;
      border-radius: 50%;
      background: var(--accent);
      margin-top: 4px;
      flex-shrink: 0;
    }}
    .event-body {{ flex: 1; min-width: 0; }}
    .event-type {{ font-size: 13px; font-weight: 700; }}
    .event-meta {{ font-size: 11px; color: var(--muted); margin-top: 2px; }}
    /* ── Status badge ── */
    .badge {{
      display: inline-block;
      font-size: 11px;
      font-weight: 700;
      padding: 3px 8px;
      border-radius: 999px;
      text-transform: uppercase;
      letter-spacing: .5px;
    }}
    .badge-green {{ background: rgba(22,163,74,0.15); color: #16a34a; }}
    .badge-red {{ background: rgba(220,38,38,0.12); color: #dc2626; }}
    .badge-yellow {{ background: rgba(217,119,6,0.12); color: #d97706; }}
    /* ── NILM Tab ── */
    .metric-grid > *, .nilm-metrics > * {{ min-width: 0; }}  /* equal tracks even with a no-break "1.234,500 kWh" inside */
    .nilm-metrics {{
      display: grid;
      grid-template-columns: repeat(2,1fr);
      gap: 8px;
      margin-bottom: 12px;
    }}
    @media (min-width: 600px) {{
      .nilm-metrics {{ grid-template-columns: repeat(4,1fr); }}
    }}
    .nilm-metric-card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 14px 10px;
      text-align: center;
    }}
    .nilm-pattern-grid {{
      display: grid;
      grid-template-columns: 1fr;
      gap: 10px;
    }}
    @media (min-width: 560px) {{
      .nilm-pattern-grid {{ grid-template-columns: 1fr 1fr; }}
    }}
    @media (min-width: 960px) {{
      .nilm-pattern-grid {{ grid-template-columns: repeat(3, 1fr); }}
    }}
    .nilm-pattern-card {{
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 12px;
    }}
    .nilm-stat {{
      display: flex;
      flex-direction: column;
      align-items: center;
    }}
    .nilm-stat-val {{
      font-size: 15px;
      font-weight: 800;
      line-height: 1.2;
    }}
    .nilm-stat-lbl {{
      font-size: 10px;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: .3px;
      text-wrap: balance;
    }}
    .co2-dot {{ display:inline-block; width:9px; height:9px; border-radius:50%; margin-right:5px; vertical-align:middle; }}
    .bat-gauge {{ position:relative; height:22px; border-radius:11px; background:var(--chipbg); overflow:hidden; margin:4px 0 10px; }}
    .bat-gauge-fill {{ height:100%; border-radius:11px; }}  /* no width transition: the card is rebuilt on refresh, a transition would replay 0→SoC each time */
    .bat-gauge-text {{ position:absolute; inset:0; display:flex; align-items:center; justify-content:center; font-size:12px; font-weight:700; color:var(--fg); text-shadow:0 0 4px var(--card); }}
    .bat-legend {{ display:flex; flex-wrap:wrap; gap:4px 14px; font-size:11px; margin:6px 4px 0; }}
    .bat-chips {{ display:flex; flex-wrap:wrap; gap:6px; margin-top:8px; }}
    .bat-chip {{ font-size:11.5px; padding:4px 9px; border-radius:999px; background:var(--chipbg); }}
    .pane p {{ max-width: 60ch; }}
    .bat-cycles {{ width:100%; border-collapse:collapse; font-size:12px; font-variant-numeric: tabular-nums; }}
    .bat-cycles th {{ font-weight:600; color:var(--muted); text-align:right; padding:4px 6px; border-bottom:1px solid var(--border); white-space:nowrap; }}
    .bat-cycles td {{ text-align:right; padding:5px 6px; border-bottom:1px solid var(--border); white-space:nowrap; }}
    @media (max-width: 520px) {{
      .solar-fc-table .col-narrow {{ display:none; }}
      .bat-cycles .col-narrow {{ display:none; }}
      .bat-cycles th, .bat-cycles td {{ padding:5px 1px; font-size:10.5px; }}
      .pane select {{ min-width:0; max-width:100%; text-overflow:ellipsis; }}
      .bat-cycles td:first-child {{ white-space:normal; }}
      .bat-cycles td:first-child {{ text-wrap:balance; }}
      .pane .metric-label, .pane .metric-sub, .pane th, .pane button, .pane .nilm-stat-lbl {{ text-wrap:balance; }}
      .pane div, .pane span {{ text-wrap:pretty; }}
      /* Energy balance: five columns have to fit a phone-wide card in every
         language (long labels such as "Сегодня"), so tighten the cells instead
         of letting the right-hand columns run out of the card. */
      #pane-costs table.balance-table th, #pane-costs table.balance-table td {{ padding:4px 2px; font-size:11px; letter-spacing:0; text-transform:none; }}
      #pane-costs table.balance-table th {{ white-space:nowrap; }}
      #pane-costs table.balance-table td:not(:first-child) {{ white-space:nowrap; }}
      /* The Aurora skin turns every pane table into a self-scrolling block; this one has to be a real table that fits. */
      #pane-costs table.balance-table {{ display:table; table-layout:fixed; white-space:normal; overflow:visible; }}
      #pane-costs table.balance-table th:first-child, #pane-costs table.balance-table td:first-child {{ width:24%; white-space:normal; overflow-wrap:break-word; hyphens:auto; }}
      #pane-costs table.balance-table th:not(:first-child) {{ font-size:9px; white-space:normal; overflow-wrap:anywhere; overflow:visible; }}
      #pane-costs table.balance-table td:not(:first-child) {{ overflow:hidden; text-overflow:clip; }}
      .solar-fc-table {{ font-size:11px; }}
      .co2-origin-table .col-pct, .co2-origin-table .col-fac {{ display:none; }}
      .co2-origin-table {{ font-size:11px; }}
      /* Tables that are wider than a phone card: tighten cells so every column stays inside the card */
      table.fit-table {{ display:table !important; table-layout:auto; width:100%; max-width:100%; overflow:visible !important; white-space:normal !important; }}
      table.fit-table th, table.fit-table td {{ padding:4px 3px !important; font-size:11px !important; letter-spacing:0; overflow-wrap:normal; }}
      .cmp-spot-label {{ min-height:44px; margin-left:0 !important; }}
      .cmp-spot-label input {{ width:22px; height:22px; margin:11px; }}
      a.btn, a.btn-sm, .btn-sm {{ min-height:44px; display:inline-flex; align-items:center; justify-content:center; }}
      table.fit-table select {{ width:92px; max-width:100%; min-width:0; text-overflow:ellipsis; padding:4px 2px; }}
      /* Last card of an odd metric row spans the full width (no half row) */
      .metric-grid > :last-child:nth-child(odd) {{ grid-column: 1 / -1; }}
      .nilm-metrics > :last-child:nth-child(odd) {{ grid-column: 1 / -1; }}
      #update-banner {{ min-height:44px; box-sizing:border-box; display:flex; align-items:center; flex-wrap:wrap; }}
    }}
    /* Wide screens: pick the column count from the card count so the last row is never a single card */
    @media (min-width: 600px) {{
      .metric-grid:has(> :nth-child(5):last-child), .nilm-metrics:has(> :nth-child(5):last-child) {{ grid-template-columns: repeat(5,1fr); }}
      .metric-grid:has(> :nth-child(3):last-child), .nilm-metrics:has(> :nth-child(3):last-child),
      .metric-grid:has(> :nth-child(6):last-child), .nilm-metrics:has(> :nth-child(6):last-child),
      .metric-grid:has(> :nth-child(9):last-child), .nilm-metrics:has(> :nth-child(9):last-child) {{ grid-template-columns: repeat(3,1fr); }}
      /* 10 cards: 5 x 2; 1-2 cards share the width; 7 and 11 cards end on a double-width card, so no row is left half empty */
      .metric-grid:has(> :nth-child(10):last-child), .nilm-metrics:has(> :nth-child(10):last-child) {{ grid-template-columns: repeat(5,1fr); }}
      .metric-grid:has(> :nth-child(2):last-child), .nilm-metrics:has(> :nth-child(2):last-child) {{ grid-template-columns: repeat(2,1fr); }}
      .metric-grid:has(> :nth-child(1):last-child), .nilm-metrics:has(> :nth-child(1):last-child) {{ grid-template-columns: 1fr; }}
      .metric-grid:has(> :nth-child(7):last-child) > :last-child, .nilm-metrics:has(> :nth-child(7):last-child) > :last-child,
      .metric-grid:has(> :nth-child(11):last-child) > :last-child, .nilm-metrics:has(> :nth-child(11):last-child) > :last-child {{ grid-column: span 2; }}
    }}
    @media (min-width: 560px) and (max-width: 959px) {{
      .nilm-pattern-grid > :last-child:nth-child(odd) {{ grid-column: 1 / -1; }}
    }}
    @media (min-width: 960px) {{
      .nilm-pattern-grid > :last-child:nth-child(3n+1) {{ grid-column: 1 / -1; }}
    }}
    .nilm-two-col {{
      display: grid;
      grid-template-columns: 1fr;
      gap: 10px;
    }}
    @media (min-width: 700px) {{
      .nilm-two-col {{ grid-template-columns: 1fr 1fr; }}
    }}
    .nilm-timeline {{
      position: relative;
      padding-left: 20px;
    }}
    .nilm-tl-item {{
      display: flex;
      gap: 10px;
      align-items: flex-start;
      padding: 6px 0;
      border-bottom: 1px solid var(--border);
    }}
    .nilm-tl-item:last-child {{ border-bottom: none; }}
    .nilm-tl-dot {{
      width: 10px;
      height: 10px;
      border-radius: 50%;
      flex-shrink: 0;
      margin-top: 4px;
    }}
    .nilm-tl-body {{ flex: 1; min-width: 0; }}
    .nilm-sig-grid {{
      display: grid;
      grid-template-columns: 1fr;
      gap: 4px;
    }}
    @media (min-width: 560px) {{
      .nilm-sig-grid {{ grid-template-columns: 1fr 1fr; }}
    }}
    @media (min-width: 960px) {{
      .nilm-sig-grid {{ grid-template-columns: repeat(3, 1fr); }}
    }}
    .nilm-sig-item {{
      display: flex;
      gap: 8px;
      align-items: center;
      padding: 6px 8px;
      background: var(--bg);
      border-radius: 8px;
    }}
    /* Standby device grid: fills full width, responsive */
    .sb-dev-grid {{
      display: grid;
      grid-template-columns: 1fr;
      gap: 10px;
    }}
    @media (min-width: 560px) {{
      .sb-dev-grid[data-cols="2"] {{ grid-template-columns: 1fr 1fr; }}
      .sb-dev-grid[data-cols="3"] {{ grid-template-columns: 1fr 1fr; }}
      .sb-dev-grid[data-cols="4"] {{ grid-template-columns: 1fr 1fr; }}
    }}
    @media (min-width: 960px) {{
      .sb-dev-grid[data-cols="3"] {{ grid-template-columns: repeat(3, 1fr); }}
      .sb-dev-grid[data-cols="4"] {{ grid-template-columns: repeat(4, 1fr); }}
    }}
    /* Override pane max-width for NILM to use more space on desktop */
    /* (80% pane width now applied globally via .pane.active rule) */
    /* ── Chart canvas ── */
    canvas.bar-chart {{
      width: 100%;
      height: 220px;
      display: block;
      border-radius: 10px;
    }}
    /* ── Live settings modal ── */
    .modal-overlay {{
      display: none;
      position: fixed;
      inset: 0;
      background: rgba(0,0,0,0.5);
      z-index: 200;
      align-items: center;
      justify-content: center;
    }}
    .modal-overlay.open {{ display: flex; }}
    .modal-panel {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: 16px;
      width: min(92vw, 380px);
      max-height: 80vh;
      overflow-y: auto;
      -webkit-overflow-scrolling: touch;
    }}
    .modal-header {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 14px;
      font-weight: 700;
      font-size: 15px;
    }}
    .settings-device-row {{
      display: flex;
      align-items: center;
      gap: 8px;
      padding: 9px 0;
      border-bottom: 1px solid var(--border);
    }}
    .settings-device-row:last-child {{ border-bottom: none; }}
    .settings-device-name {{ flex: 1; font-size: 14px; }}
    .settings-btn {{
      background: none;
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 3px 9px;
      cursor: pointer;
      color: var(--fg);
      font-size: 13px;
      line-height: 1.2;
    }}
    .settings-btn:disabled {{ opacity: 0.2; cursor: default; }}
    .toggle-vis {{
      width: 18px;
      height: 18px;
      cursor: pointer;
      accent-color: var(--accent);
      flex-shrink: 0;
    }}
    /* ── Loading / error ── */
    .loading-msg {{ color: var(--muted); font-size: 13px; padding: 20px 0; text-align: center; }}
    /* ── Export pane ── */
    .exp-sections {{ display: grid; grid-template-columns: 1fr; gap: 10px; }}
    @media (min-width: 700px) {{ .exp-sections {{ grid-template-columns: 1fr 1fr; }} }}
    .exp-section {{ border: 1px solid var(--border); border-radius: 12px; padding: 10px; background: var(--chipbg); }}
    .exp-section h3 {{ margin: 0 0 8px; font-size: 12px; font-weight: 650; color: var(--muted); text-transform: uppercase; letter-spacing: 0.5px; }}
    .exp-quick {{ display: flex; flex-wrap: wrap; gap: 4px; margin-bottom: 8px; }}
    .exp-quick button {{ font-size: 11px; padding: 4px 10px; border-radius: 999px; border: 1px solid var(--border); background: var(--chipbg); color: var(--muted); cursor: pointer; min-height: auto; }}
    .exp-quick button:hover {{ color: var(--fg); border-color: rgba(106,167,255,0.35); }}
    .exp-field {{ display: flex; align-items: center; gap: 6px; margin-bottom: 6px; }}
    .exp-field label {{ min-width: 30px; font-size: 12px; color: var(--muted); }}
    .exp-field input, .exp-field select {{ flex: 1; min-width: 0; }}
    .exp-actions {{ display: grid; grid-template-columns: repeat(2, 1fr); gap: 6px; }}
    @media (min-width: 700px) {{ .exp-actions {{ grid-template-columns: repeat(3, 1fr); }} }}
    .exp-actions button {{ display: flex; flex-direction: column; align-items: center; gap: 2px; padding: 10px 6px; font-size: 12px; text-align: center; min-height: 54px; justify-content: center; }}
    .exp-actions button .eico {{ font-size: 18px; line-height: 1; }}
    .exp-actions button .elbl {{ font-size: 11px; line-height: 1.2; }}
    .exp-actions button:disabled {{ opacity: 0.5; cursor: default; }}
    .exp-actions button.busy {{ position: relative; color: transparent; }}
    .exp-actions button.busy::after {{ content: ""; position: absolute; width: 16px; height: 16px; border: 2px solid var(--border); border-top-color: var(--accent); border-radius: 50%; animation: exp-spin 0.6s linear infinite; }}
    @keyframes exp-spin {{ to {{ transform: rotate(360deg); }} }}
    .exp-placeholder {{ color: var(--muted); font-size: 12px; padding: 12px 0; text-align: center; }}
    .exp-file-card {{ display: flex; align-items: center; gap: 10px; padding: 10px; border: 1px solid var(--border); border-radius: 12px; background: var(--card); margin-bottom: 6px; overflow: hidden; }}
    .exp-file-icon {{ font-size: 24px; flex: 0 0 auto; }}
    .exp-file-info {{ flex: 1; min-width: 0; overflow: hidden; }}
    .exp-file-name {{ font-size: 12px; font-weight: 600; color: var(--fg); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }}
    .exp-file-meta {{ font-size: 11px; color: var(--muted); margin-top: 2px; }}
    .exp-file-btn {{ display: inline-flex; align-items: center; justify-content: center; gap: 4px; font-size: 12px; padding: 8px 14px; border-radius: 10px; border: 1px solid rgba(106,167,255,0.35); background: rgba(106,167,255,0.12); color: var(--accent); text-decoration: none; font-weight: 600; white-space: nowrap; cursor: pointer; min-height: 36px; flex: 0 0 auto; }}
    .exp-file-btn:hover {{ background: rgba(106,167,255,0.22); }}
    .exp-job-card {{ padding: 10px; border: 1px solid var(--border); border-radius: 12px; background: var(--card); margin-bottom: 6px; }}
    .exp-job-head {{ display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 4px; }}
    .exp-job-title {{ font-size: 13px; font-weight: 600; color: var(--fg); }}
    .exp-job-status {{ font-size: 11px; padding: 2px 8px; border-radius: 999px; flex: 0 0 auto; }}
    .exp-job-status.running {{ background: rgba(106,167,255,0.15); color: var(--accent); }}
    .exp-job-status.done {{ background: rgba(34,197,94,0.15); color: #22c55e; }}
    .exp-job-status.error {{ background: rgba(239,68,68,0.15); color: #ef4444; }}
    .exp-job-progress {{ width: 100%; height: 6px; border-radius: 3px; appearance: none; -webkit-appearance: none; }}
    .exp-job-progress::-webkit-progress-bar {{ background: var(--chipbg); border-radius: 3px; }}
    .exp-job-progress::-webkit-progress-value {{ background: var(--accent); border-radius: 3px; }}
    .exp-job-msg {{ font-size: 11px; color: var(--muted); margin-top: 3px; }}
    .exp-job-files {{ display: grid; grid-template-columns: 1fr; gap: 4px; margin-top: 6px; }}
    .exp-job-file-link {{ display: flex; align-items: center; gap: 6px; font-size: 12px; padding: 8px 10px; border-radius: 10px; border: 1px solid rgba(106,167,255,0.25); background: rgba(106,167,255,0.06); color: var(--accent); text-decoration: none; overflow: hidden; }}
    .exp-job-file-link span {{ overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }}
    .exp-job-file-link:hover {{ background: rgba(106,167,255,0.12); }}
    .exp-info-card {{ display: flex; align-items: center; gap: 10px; padding: 10px; border: 1px solid rgba(106,167,255,0.25); border-radius: 12px; background: rgba(106,167,255,0.06); margin-bottom: 6px; color: var(--accent); font-size: 12px; }}
    .error-msg {{ color: var(--pwr-high); font-size: 13px; padding: 20px 0; text-align: center; }}
    .info-msg {{ color: var(--muted); font-size: 13px; padding: 20px 0; text-align: center; }}
    /* ── Transient toast (non-destructive refresh failures) ── */
    .sea-toast {{ position: fixed; left: 50%; bottom: 78px;
      transform: translate(-50%, 12px); background: var(--card, #1e2530); color: var(--fg, #e6edf3);
      border: 1px solid var(--border, #333); border-radius: 10px; padding: 9px 14px; font-size: 12.5px;
      box-shadow: 0 6px 20px rgba(0,0,0,.35); z-index: 9999; opacity: 0; pointer-events: none;
      transition: opacity .2s ease, transform .2s ease; max-width: 86vw; text-align: center; }}
    .sea-toast.show {{ opacity: 1; transform: translate(-50%, 0); }}
    .sea-toast.toast-warn {{ border-left: 3px solid #f59e0b; }}
    /* ── Generic filter button bar (EV log et al.) ── */
    .filter-bar {{ display: flex; gap: 6px; flex-wrap: wrap; }}
    .filter-btn {{
      background: var(--chipbg);
      border: 1px solid var(--border);
      color: var(--text);
      border-radius: 8px;
      padding: 5px 12px;
      font-size: 12px;
      cursor: pointer;
      transition: background 0.12s ease, border-color 0.12s ease;
    }}
    .filter-btn:hover {{ background: var(--border); }}
    .filter-btn.active {{
      background: var(--accent);
      border-color: var(--accent);
      color: #fff;
      font-weight: 600;
    }}
    /* ── Tenants invoice period pills ── */
    .t-pill {{
      background: var(--chipbg);
      border: 1px solid var(--border);
      color: var(--text);
      border-radius: 16px;
      padding: 5px 14px;
      font-size: 12px;
      font-weight: 500;
      cursor: pointer;
      transition: all 0.15s ease;
    }}
    .t-pill:hover {{ background: var(--border); transform: translateY(-1px); }}
    .t-pill-active {{
      background: linear-gradient(135deg, #4caf50, #2e7d32);
      border-color: #2e7d32;
      color: #fff;
      box-shadow: 0 2px 6px rgba(76,175,80,0.35);
    }}
    /* ── Compare delta ── */
    .delta-grid {{ display: grid; grid-template-columns: repeat(2,1fr); gap: 8px; margin-bottom: 10px; }}
    @media (min-width: 500px) {{ .delta-grid {{ grid-template-columns: repeat(4,1fr); }} }}
    /* ── Summary row ── */
    .summary-row {{ display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }}
    .summary-chip {{
      background: var(--chipbg);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 6px 12px;
      font-size: 12px;
    }}
    .summary-chip b {{ color: var(--accent); }}
    /* ── Command palette (⌘K / Ctrl+K / "/") ── */
    .cmdk-overlay {{
      position: fixed; inset: 0;
      background: rgba(0,0,0,0.45);
      z-index: 500; display: none;
      align-items: flex-start; justify-content: center;
      padding: 12vh 14px 14px;
      -webkit-backdrop-filter: blur(3px); backdrop-filter: blur(3px);
    }}
    .cmdk-overlay.open {{ display: flex; animation: fadeIn 0.12s var(--ease); }}
    .cmdk-panel {{
      width: min(94vw, 560px);
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: var(--radius-lg);
      box-shadow: var(--shadow-lg);
      overflow: hidden;
      display: flex; flex-direction: column;
      max-height: 72vh;
    }}
    .cmdk-input {{
      border: none !important;
      border-bottom: 1px solid var(--border) !important;
      border-radius: 0 !important;
      background: transparent !important;
      color: var(--fg);
      font-size: 16px;
      padding: 15px 16px !important;
      min-height: 0 !important;
      outline: none;
      width: 100%;
    }}
    .cmdk-list {{ overflow-y: auto; padding: 6px; }}
    .cmdk-item {{
      display: flex; align-items: center; gap: 12px;
      padding: 10px 12px;
      border-radius: var(--radius-sm);
      cursor: pointer; font-size: 14px;
      color: var(--fg);
    }}
    .cmdk-item .cmdk-ico {{ font-size: 18px; width: 24px; text-align: center; flex-shrink: 0; }}
    .cmdk-item .cmdk-lbl {{ flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }}
    .cmdk-item .cmdk-kind {{ font-size: 10px; text-transform: uppercase; letter-spacing: .5px; color: var(--muted); flex-shrink: 0; }}
    .cmdk-item.sel {{ background: var(--accent-weak); color: var(--accent); }}
    .cmdk-item.sel .cmdk-kind {{ color: var(--accent); opacity: .8; }}
    .cmdk-empty {{ padding: 22px; text-align: center; color: var(--muted); font-size: 13px; }}
    .cmdk-foot {{
      display: flex; gap: 14px; flex-wrap: wrap;
      padding: 8px 14px;
      border-top: 1px solid var(--border);
      font-size: 11px; color: var(--muted);
    }}
    /* Narrow screens (phone): touch targets >= 44 px, inputs >= 16 px so iOS does not zoom (H1) */
    @media (max-width: 640px) {{
      button, .btn, .btn-sm, .icon-btn, .filter-btn, .switch-btn, .au-anim-btn, summary,
      select, input:not([type=checkbox]):not([type=radio]):not([type=range]):not([type=hidden]):not([type=color]) {{
        min-height: 44px !important;
      }}
      button, .btn, .btn-sm, .icon-btn, .filter-btn, .switch-btn, .au-anim-btn {{ min-width: 44px; }}
      select, textarea, input:not([type=checkbox]):not([type=radio]):not([type=range]):not([type=hidden]):not([type=color]) {{
        font-size: 16px !important;
      }}
      input[type=checkbox], input[type=radio] {{ width: 22px; height: 22px; }}
      label:has(> input[type=checkbox]), label:has(> input[type=radio]) {{ min-height: 44px; display: inline-flex; align-items: center; gap: 8px; }}
    }}
  </style>
</head>
<body>
<script>
(function(){{
  let th = localStorage.getItem('sea_theme');
  if(!th) th = window.matchMedia('(prefers-color-scheme:dark)').matches ? 'dark' : 'light';
  document.documentElement.dataset.theme = th;
}})();
</script>
<div id="app">
  <header id="hdr">
    <span id="hdr-title" style="font-weight:700;font-size:15px">⚡ Shelly Analyzer</span>
    <div id="hdr-actions" style="display:flex;gap:8px;align-items:center">
      <span id="live-stamp" style="font-size:11px;color:var(--muted)"></span>
      <button id="btn-cmdk" class="icon-btn" title="{web_chrome_palette_btn}" onclick="openPalette()">🔍</button>
      <button id="btn-hamburger" class="icon-btn" title="{web_chrome_menu}" onclick="toggleNavDrawer()">☰</button>
      <button id="btn-freeze" class="icon-btn" title="{web_btn_freeze_title}" style="display:none">▶</button>
      <button id="btn-raw" onclick="toggleRawView()" title="" style="display:none"></button>
      <button id="btn-live-settings" class="icon-btn" title="{web_btn_settings_title}" onclick="window.location.href=seaUrl('/settings#sec-devices')">⚙</button>
      <button id="btn-theme" class="icon-btn" title="{web_btn_theme_title}">☀</button>
    </div>
  </header>

  <div id="panes">
    <!-- Live -->
    <div id="pane-live" class="pane active">
      <div id="update-banner" style="display:none;margin:0 0 10px 0;padding:10px 14px;border-radius:10px;background:linear-gradient(90deg,#3b82f6,#22c55e);color:#fff;font-size:13px;cursor:pointer;box-shadow:0 2px 8px rgba(0,0,0,0.15)" onclick="goToUpdates()">
        <span style="font-size:16px">⬆</span>
        <strong id="update-banner-title">{web_update_banner_title}</strong>
        <span id="update-banner-tag" style="margin-left:6px;font-weight:600"></span>
        <span style="opacity:0.85;margin-left:10px">→ {web_update_banner_open}</span>
      </div>
      <div id="live-timescale" style="display:flex;gap:6px;flex-wrap:wrap;padding:0 0 8px 0"></div>
      <button type="button" id="li-toggle" class="li-toggle" onclick="toggleInsights()">
        <span>{web_insights_title}</span><span class="li-chev" aria-hidden="true">⌄</span>
      </button>
      <div id="live-insights" hidden></div>
      <div id="live-grid" class="card-grid"></div>
    </div>

    <!-- Plots (historical W/V/A/VAR/cos φ, phases + totals, time ranges, kWh) -->
    <div id="pane-plots" class="pane">
      <iframe id="plots-frame" src="about:blank" loading="lazy"
        style="width:100%;height:100%;border:0;border-radius:0;background:transparent;display:block"></iframe>
      <p id="plots-err" class="error-msg" role="alert" hidden></p>
    </div>

    <!-- Costs -->
    <div id="pane-costs" class="pane">
      <div id="costs-content"><p class="loading-msg">{web_loading}</p></div>
    </div>

    <!-- Heatmap -->
    <div id="pane-heatmap" class="pane">
      <div class="controls-row">
        <select id="hm-device" onchange="loadHeatmap()"></select>
        <select id="hm-unit" onchange="loadHeatmap()">
          <option value="kWh">{web_chrome_unit_kwh}</option>
          <option value="eur">{web_chrome_eur}</option>
          <option value="co2">g CO₂</option>
        </select>
        <select id="hm-year" onchange="loadHeatmap()"></select>
      </div>
      <div id="hm-stats-wrap"></div>
      <div id="hm-calendar-wrap"></div>
      <div id="hm-hourly-wrap" style="margin-top:14px"></div>
      <div id="hm-charts-wrap" style="margin-top:14px"></div>
    </div>

    <!-- Solar -->
    <div id="pane-solar" class="pane">
      <div class="controls-row" id="solar-periods"></div>
      <div id="solar-content"><p class="loading-msg">{web_loading}</p></div>
      <div id="surplus-card"></div><script>document.write('<script src="'+seaUrl('/static/surplus.js')+'"><\\/script>');</script>
    </div>

    <!-- Weather -->
    <div id="pane-weather" class="pane">
      <div class="controls-row" id="weather-controls">
        <select id="weather-device" onchange="loadWeather()" style="padding:8px;border-radius:10px;border:1px solid var(--border);background:var(--card);color:var(--fg);font-size:13px;min-height:36px;max-width:100%"></select>
      </div>
      <div id="weather-content"><p class="loading-msg">{web_loading}</p></div>
    </div>

    <!-- Compare -->
    <div id="pane-compare" class="pane">
      <div id="cmp-controls" style="margin-bottom:10px"></div>
      <div id="cmp-quick" style="margin-bottom:10px"></div>
      <div id="cmp-result"></div>
    </div>

    <!-- CO₂ -->
    <div id="pane-co2" class="pane">
      <div id="co2-content"><p class="loading-msg">{web_loading}</p></div>
    </div>

    <!-- Anomalies -->
    <div id="pane-anomalies" class="pane">
      <div id="anom-content"><p class="loading-msg">{web_loading}</p></div>
    </div>

    <!-- Forecast -->
    <div id="pane-forecast" class="pane">
      <div class="controls-row">
        <select id="forecast-device" onchange="loadForecast()" style="padding:8px;border-radius:10px;border:1px solid var(--border);background:var(--card);color:var(--fg);font-size:13px;min-height:36px"></select>
      </div>
      <div id="forecast-cards"></div>
    </div>

    <!-- Standby -->
    <div id="pane-standby" class="pane">
      <div id="bl-card"></div>
      <div id="standby-cards"></div>
      <div id="standby-table-wrap"></div>
    </div>

    <!-- Device sheet (opened from the base-load list) -->
    <div id="pane-device" class="pane">
      <div id="device-sheet"></div>
    </div>

    <!-- Sankey / Energy Flow -->
    <div id="pane-sankey" class="pane">
      <div class="controls-row" id="sankey-periods"></div>
      <div id="sankey-cards"></div>
    </div>

    <!-- Export -->
    <!-- v16.40.0: Export tab removed. The 5 generic export buttons (PDF
         summary, Excel, day-report, month-report, bundle, per-device
         invoices) moved into Settings → Tools / Exports. Tenant-specific
         invoice PDFs live in the redesigned Tenants tab. -->

    <!-- New feature panes (same pattern as costs/forecast/standby) -->
    <div id="pane-smart_sched" class="pane">
      <div id="ss-content"><p class="loading-msg">{web_loading}</p></div>
    </div>
    <div id="pane-ev_log" class="pane">
      <div id="ev-content"><p class="loading-msg">{web_loading}</p></div>
    </div>
    <div id="pane-tariff" class="pane">
      <div id="tariff-content"><p class="loading-msg">{web_loading}</p></div>
    </div>
    <div id="pane-battery" class="pane">
      <div id="bat-content"><p class="loading-msg">{web_loading}</p></div>
    </div>
    <div id="pane-advisor" class="pane">
      <div id="advisor-content"><p class="loading-msg">{web_loading}</p></div>
    </div>
    <div id="pane-goals" class="pane">
      <div id="goals-content"><p class="loading-msg">{web_loading}</p></div>
    </div>
    <div id="pane-tenants" class="pane">
      <div id="tenants-content"><p class="loading-msg">{web_loading}</p></div>
    </div>
    <!-- NILM Statistics -->
    <div id="pane-nilm" class="pane">
      <div id="nilm-content"><p class="loading-msg">{web_loading}</p></div>
    </div>

    <div id="pane-control" class="pane">
      <div id="control-content"><p class="loading-msg">{web_loading}</p></div>
    </div>

    <div id="pane-calibration" class="pane">
      <div id="cal-content"><p class="loading-msg">{web_loading}</p></div>
    </div>

    <div id="pane-sync" class="pane">
      <div class="card" style="margin-bottom:8px">
        <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px">
          <button class="btn" onclick="syncAll('incremental')">{sync_btn_incremental}</button>
          <button class="btn" onclick="syncAll('all')">{sync_btn_full}</button>
          <button class="btn" onclick="syncAll('day')">{sync_btn_day}</button>
          <button class="btn" onclick="syncAll('week')">{sync_btn_week}</button>
          <button class="btn" onclick="syncAll('month')">{sync_btn_month}</button>
          <span style="flex:1"></span>
          <label style="display:flex;align-items:center;gap:4px;font-size:11px"><input type="checkbox" id="log-autoscroll" checked> {sync_opt_autoscroll}</label>
          <label style="display:flex;align-items:center;gap:4px;font-size:11px"><input type="checkbox" id="log-include-http" onchange="toggleLogHttp(this.checked)"> {sync_opt_http_logs}</label>
        </div>
        <div id="sync-status-panel" style="font-size:12px;color:var(--muted);margin-bottom:6px">{sync_status_loading}</div>
      </div>
      <div class="card">
        <div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;margin-bottom:6px">{sync_log}</div>
        <div id="sync-log" style="font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:11px;background:var(--bg);border-radius:6px;padding:8px;height:60vh;overflow-y:auto;white-space:pre-wrap;overflow-wrap:anywhere;line-height:1.4"></div>
      </div>
    </div>

  <div id="nav-progress" aria-hidden="true">
    <span id="nav-progress-text"></span>
    <div id="nav-progress-track"><div id="nav-progress-bar"></div></div>
  </div>
  <nav id="bottom-nav">
    <button class="nav-btn active" onclick="switchPane('live',this)">
      <span class="nav-icon">📡</span>
      <span class="nav-label">{web_tab_live}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('plots',this)">
      <span class="nav-icon">📊</span>
      <span class="nav-label">{web_tab_plots}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('costs',this)">
      <span class="nav-icon">💰</span>
      <span class="nav-label">{web_tab_costs}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('heatmap',this)">
      <span class="nav-icon">🔥</span>
      <span class="nav-label">{web_tab_heatmap}</span>
    </button>
    <button class="nav-btn" data-feature="solar" onclick="switchPane('solar',this)">
      <span class="nav-icon">☀️</span>
      <span class="nav-label">{web_tab_solar}</span>
    </button>
    <button class="nav-btn" data-feature="weather" onclick="switchPane('weather',this)">
      <span class="nav-icon">🌡️</span>
      <span class="nav-label">{web_tab_weather}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('compare',this)">
      <span class="nav-icon">🔀</span>
      <span class="nav-label">{web_tab_compare}</span>
    </button>
    <button class="nav-btn" data-feature="co2" onclick="switchPane('co2',this)">
      <span class="nav-icon">🌍</span>
      <span class="nav-label">{web_tab_co2}</span>
    </button>
    <button class="nav-btn" data-feature="anomalies" onclick="switchPane('anomalies',this)">
      <span class="nav-icon">🔍</span>
      <span class="nav-label">{web_tab_anomalies}</span>
    </button>
    <button class="nav-btn" data-feature="forecast" onclick="switchPane('forecast',this)">
      <span class="nav-icon">📈</span>
      <span class="nav-label">{web_tab_forecast}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('standby',this)">
      <span class="nav-icon">🔌</span>
      <span class="nav-label">{web_tab_standby}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('sankey',this)">
      <span class="nav-icon">⚡</span>
      <span class="nav-label">{web_tab_sankey}</span>
    </button>
    <button class="nav-btn" data-feature="smart_sched" onclick="switchPane('smart_sched',this)">
      <span class="nav-icon">⏱</span>
      <span class="nav-label">{web_tab_schedule}</span>
    </button>
    <button class="nav-btn" data-feature="ev_log" onclick="switchPane('ev_log',this)">
      <span class="nav-icon">🚗</span>
      <span class="nav-label">{web_tab_ev_log}</span>
    </button>
    <button class="nav-btn" data-feature="tariff" onclick="switchPane('tariff',this)">
      <span class="nav-icon">💱</span>
      <span class="nav-label">{web_tab_tariff}</span>
    </button>
    <button class="nav-btn" data-feature="battery" onclick="switchPane('battery',this)">
      <span class="nav-icon">🔋</span>
      <span class="nav-label">{web_tab_battery}</span>
    </button>
    <button class="nav-btn" data-feature="advisor" onclick="switchPane('advisor',this)">
      <span class="nav-icon">🤖</span>
      <span class="nav-label">{web_tab_advisor}</span>
    </button>
    <button class="nav-btn" data-feature="goals" onclick="switchPane('goals',this)">
      <span class="nav-icon">🏆</span>
      <span class="nav-label">{web_tab_goals}</span>
    </button>
    <button class="nav-btn" data-feature="tenants" onclick="switchPane('tenants',this)">
      <span class="nav-icon">🏘</span>
      <span class="nav-label">{web_tab_tenants}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('nilm',this)">
      <span class="nav-icon">🧠</span>
      <span class="nav-label">{web_tab_nilm}</span>
    </button>
    <button class="nav-btn" data-feature="device_control" onclick="switchPane('control',this)">
      <span class="nav-icon">🎛</span>
      <span class="nav-label">{web_tab_control}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('calibration',this)">
      <span class="nav-icon">📏</span>
      <span class="nav-label">{web_tab_calibration}</span>
    </button>
    <button class="nav-btn" onclick="switchPane('sync',this)">
      <span class="nav-icon">🔄</span>
      <span class="nav-label">{web_tab_sync}</span>
    </button>
  </nav>

  <!-- Mobile hamburger drawer (mirrors bottom-nav) -->
  <div id="nav-drawer-overlay" onclick="toggleNavDrawer()"></div>
  <aside id="nav-drawer">
    <button class="drawer-item active" onclick="switchPaneFromDrawer('live',this)"><span class="drawer-ico">📡</span>{web_tab_live}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('plots',this)"><span class="drawer-ico">📊</span>{web_tab_plots}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('costs',this)"><span class="drawer-ico">💰</span>{web_tab_costs}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('heatmap',this)"><span class="drawer-ico">🔥</span>{web_tab_heatmap}</button>
    <button class="drawer-item" data-feature="solar" onclick="switchPaneFromDrawer('solar',this)"><span class="drawer-ico">☀️</span>{web_tab_solar}</button>
    <button class="drawer-item" data-feature="weather" onclick="switchPaneFromDrawer('weather',this)"><span class="drawer-ico">🌡️</span>{web_tab_weather}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('compare',this)"><span class="drawer-ico">🔀</span>{web_tab_compare}</button>
    <button class="drawer-item" data-feature="co2" onclick="switchPaneFromDrawer('co2',this)"><span class="drawer-ico">🌍</span>{web_tab_co2}</button>
    <button class="drawer-item" data-feature="anomalies" onclick="switchPaneFromDrawer('anomalies',this)"><span class="drawer-ico">🔍</span>{web_tab_anomalies}</button>
    <button class="drawer-item" data-feature="forecast" onclick="switchPaneFromDrawer('forecast',this)"><span class="drawer-ico">📈</span>{web_tab_forecast}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('standby',this)"><span class="drawer-ico">🔌</span>{web_tab_standby}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('sankey',this)"><span class="drawer-ico">⚡</span>{web_tab_sankey}</button>
    <button class="drawer-item" data-feature="smart_sched" onclick="switchPaneFromDrawer('smart_sched',this)"><span class="drawer-ico">⏱</span>{web_tab_schedule}</button>
    <button class="drawer-item" data-feature="ev_log" onclick="switchPaneFromDrawer('ev_log',this)"><span class="drawer-ico">🚗</span>{web_tab_ev_log}</button>
    <button class="drawer-item" data-feature="tariff" onclick="switchPaneFromDrawer('tariff',this)"><span class="drawer-ico">💱</span>{web_tab_tariff}</button>
    <button class="drawer-item" data-feature="battery" onclick="switchPaneFromDrawer('battery',this)"><span class="drawer-ico">🔋</span>{web_tab_battery}</button>
    <button class="drawer-item" data-feature="advisor" onclick="switchPaneFromDrawer('advisor',this)"><span class="drawer-ico">🤖</span>{web_tab_advisor}</button>
    <button class="drawer-item" data-feature="goals" onclick="switchPaneFromDrawer('goals',this)"><span class="drawer-ico">🏆</span>{web_tab_goals}</button>
    <button class="drawer-item" data-feature="tenants" onclick="switchPaneFromDrawer('tenants',this)"><span class="drawer-ico">🏘</span>{web_tab_tenants}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('nilm',this)"><span class="drawer-ico">🧠</span>{web_tab_nilm}</button>
    <button class="drawer-item" data-feature="device_control" onclick="switchPaneFromDrawer('control',this)"><span class="drawer-ico">🎛</span>{web_tab_control}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('calibration',this)"><span class="drawer-ico">📏</span>{web_tab_calibration}</button>
    <button class="drawer-item" onclick="switchPaneFromDrawer('sync',this)"><span class="drawer-ico">🔄</span>{web_tab_sync}</button>
  </aside>
</div>

<div id="hm-tooltip"></div>

<!-- Command palette (⌘K / Ctrl+K / "/") -->
<div id="cmdk" class="cmdk-overlay" onclick="if(event.target===this)closePalette()">
  <div class="cmdk-panel" role="dialog" aria-modal="true" aria-label="{web_chrome_palette}">
    <input id="cmdk-input" class="cmdk-input" type="text" autocomplete="off" autocorrect="off"
           autocapitalize="off" spellcheck="false" oninput="renderPalette()" onkeydown="paletteKey(event)"/>
    <div id="cmdk-list" class="cmdk-list"></div>
    <div id="cmdk-foot" class="cmdk-foot"></div>
  </div>
</div>

<div id="live-settings-modal" class="modal-overlay">
  <div class="modal-panel">
    <div class="modal-header">
      <span>{web_dash_device_order}</span>
      <button class="icon-btn" onclick="closeLiveSettings()">✕</button>
    </div>
    <div id="live-settings-list"></div>

    <div style="margin-bottom:12px">
      <label style="font-size:12px;font-weight:600;color:var(--muted)">🌐 {web_chrome_language}</label><br>
      <select id="lang-select" style="margin-top:4px;padding:6px 10px;border-radius:6px;border:1px solid var(--border);background:var(--card);color:var(--fg);font-size:13px" onchange="setLanguage(this.value)">
        <option value="de">Deutsch</option>
        <option value="en">English</option>
        <option value="es">Español</option>
        <option value="fr">Français</option>
        <option value="pt">Português</option>
        <option value="it">Italiano</option>
        <option value="pl">Polski</option>
        <option value="cs">Čeština</option>
        <option value="ru">Русский</option>
      </select>
    </div>

    <!-- iOS Widget Section -->
    <div style="margin-top:16px;padding-top:12px;border-top:1px solid var(--border)">
      <div style="font-size:12px;font-weight:650;color:#ff9800;margin-bottom:8px;text-transform:uppercase;letter-spacing:0.5px">📱 {web_widget_title}</div>
      <div style="font-size:11px;color:var(--muted);margin-bottom:8px">
        {web_widget_step1}<br>
        {web_widget_step2}<br>
        {web_widget_step3}<br>
        {web_widget_step4}<br>
        {web_widget_step5} <code id="widget-addr" style="background:var(--card-bg,#f0f0f0);padding:2px 6px;border-radius:3px;font-size:11px;user-select:all"></code>
      </div>
      <div style="display:flex;gap:8px">
        <button class="btn btn-accent" onclick="copyWidgetScript()" style="font-size:11px;padding:6px 12px">📋 {web_widget_btn_copy}</button>
        <button class="btn" onclick="window.open(seaUrl('/widget.js'),'_blank')" style="font-size:11px;padding:6px 12px;background:var(--card-bg);color:var(--fg);border:1px solid var(--border)">⬇ {web_widget_btn_download}</button>
      </div>
      <div id="widget-copy-msg" style="font-size:10px;color:#4caf50;margin-top:4px;display:none">{web_widget_copied}</div>
    </div>

    <div style="text-align:right;margin-top:12px">
      <button class="btn btn-accent" onclick="closeLiveSettings()">{web_dash_done}</button>
    </div>
  </div>
</div>

<div id="chart-zoom-modal" class="modal-overlay">
  <div class="chart-zoom-panel">
    <div class="modal-header">
      <span id="chart-zoom-title"></span>
      <button class="icon-btn" onclick="closeChartZoom()" title="{web_chart_zoom_close}">✕</button>
    </div>
    <div class="chart-zoom-host" id="chart-zoom-host"></div>
  </div>
</div>

<div id="chart-detail-modal" class="modal-overlay" onclick="closeDetailChartIfBg(event)">
  <div class="chart-detail-panel" id="chart-detail-panel">
    <div class="modal-header">
      <span id="chart-detail-title"></span>
      <div style="display:flex;gap:6px">
        <button class="icon-btn" id="chart-detail-fs-btn" onclick="toggleDetailFullscreen()" title="{web_chrome_fullscreen}">⛶</button>
        <button class="icon-btn" onclick="closeDetailChart()">✕</button>
      </div>
    </div>
    <div class="chart-detail-legend" id="chart-detail-legend"></div>
    <canvas id="chart-detail-canvas"></canvas>
  </div>
</div>

<script>
/* ── Injected constants ── */
const REFRESH_MS = {refresh_ms};
const WINDOW_MIN = {window_min};
const WINDOW_OPTIONS = {window_options_json};
const DEVICES = {devices_json};
const I18N = {i18n_json};
function t(k, fbOrVars, maybeVars) {{
  let fb = (typeof fbOrVars === 'string') ? fbOrVars : undefined;
  let vars = (typeof fbOrVars === 'object') ? fbOrVars : maybeVars;
  let s = (I18N && I18N[k]) ? I18N[k] : (fb || k);
  if (vars) Object.keys(vars).forEach(function(kk){{ s = s.split('{{'+kk+'}}').join(String(vars[kk])); }});
  return s;
}}
// Clock/number formatting follows the UI language from <html lang>, so a
// French user does not read a German 24h stamp. undefined = browser default.
function _locale() {{
  try {{
    var l = (document.documentElement.getAttribute('lang') || '').trim();
    return l || undefined;
  }} catch (e) {{ return undefined; }}
}}

// Month names and durations in the UI language (html lang / I18N), never a
// hard-coded German or English literal.
function _monthName(idx, style) {{
  try {{
    var s = new Intl.DateTimeFormat(_locale(), {{ month: style || 'long' }}).format(new Date(2021, idx, 1));
    return s.charAt(0).toUpperCase() + s.slice(1);
  }} catch (e) {{ return String(idx + 1); }}
}}
function _fmtMinutes(m) {{
  m = Math.round(m || 0);
  var u = t('web.unit.min', 'min');
  return m >= 60 ? Math.floor(m / 60) + ' ' + t('web.unit.h', 'h') + ' ' + (m % 60) + ' ' + u : m + ' ' + u;
}}

/* ── State ── */
let frozen = false;
let liveTimer = null;
let currentPane = 'live';
// Set to true while a periodic per-tab auto-refresh is in flight so the
// loadXxx functions skip the "Loading…" spinner and avoid the visible flash.
let _quietRefresh = false;

/* ── Non-destructive tab error handling ──────────────────────────────────
   Rule (Robert): a tab that already shows real data must NEVER blank out to
   "Error…" on a failed refresh. Keep the previous content on screen and flash
   a small toast instead. Only a first-ever load with nothing on screen shows
   the inline error. Loaders capture `_quietRefresh` synchronously at entry
   (the pump resets it right after the first await) and pass it here. */
function _tabHasContent(el) {{
  if (!el) return false;
  if (el.querySelector('.loading-msg')) return false;   // still on the spinner
  return el.textContent.trim().length > 0;
}}
function _friendlyErr(e) {{
  var m = (e && e.message) ? String(e.message) : String(e == null ? '' : e), k = 'generic', h;
  var EN = {{offline:'The server cannot be reached. Check the network connection and try again.',
    session:'Your session has expired. Reload the page and sign in again.',
    server:'The server could not answer this request. Please try again in a moment.',
    notfound:'This information is not available.',
    timeout:'This took too long. Choose a shorter time range or try again.',
    badreply:'The server sent an answer that could not be read. Please try again.',
    generic:'Something went wrong. Please try again.'}};
  if ((typeof navigator !== 'undefined' && navigator.onLine === false) || /failed to fetch|networkerror|load failed|network request failed|network connection|fetch resource/i.test(m)) k = 'offline';
  else if ((h = /^HTTP (\d{{3}})/.exec(m))) {{ var c = +h[1]; k = (c === 401 || c === 403) ? 'session' : (c === 404 ? 'notfound' : ((c === 408 || c === 504) ? 'timeout' : 'server')); }}
  else if (/^timeout/i.test(m)) k = 'timeout';
  else if (/json|unexpected (token|end|character)|not valid|<!doctype|<html/i.test(m)) k = 'badreply';
  else if (m && m.length < 140 && !/^\s*[\[{{]|traceback|[\/\\][\w.-]+[\/\\]|[\/\\][\w.-]+\.\w{{1,8}}\b|https?:|\b[45]\d\d\b/i.test(m)) return m;
  try {{ console.warn('UI error:', m); }} catch (_) {{}}
  return (typeof I18N !== 'undefined' && I18N && I18N['web.err.' + k]) || EN[k];
}}
function _tabFail(el, e, quiet) {{
  var msg = _friendlyErr(e);
  if (quiet && _tabHasContent(el)) {{
    _toast(t('web.refresh_failed', 'Update failed – showing previous data'), 'warn');
    return;
  }}
  if (el) el.innerHTML = '<p class="error-msg">' + t('web.error', 'Error') + ': ' + esc(msg) + '</p>';
}}
// Paint a "Loading…" placeholder ONLY when it is safe to do so. Robert's hard
// rule: a pane/frame/plot that already shows real content must NEVER blank out
// to a spinner — not on a background refresh, not on a periodic tick, not on a
// re-click of an already-warmed tab. The old code relied solely on the global
// `_quietRefresh` flag, which is flipped across async/await and timer
// boundaries and therefore raced: a loader reading it after an await (or during
// a periodic live-refresh) could see `false` and wipe good content to
// "Loading…", producing the blank flashes. This helper makes the invariant
// timing-independent: even if `quiet` is wrongly false, a pane that already has
// content is left untouched and refreshed in place underneath.
function _spinner(el, quiet, html) {{
  if (!el || quiet) return;
  if (_tabHasContent(el)) return;   // already showing data → keep it, never blank
  el.innerHTML = html;
}}
/* ── Persisted tab payloads ──────────────────────────────────────────────
   A tab's rendered DOM survives tab-switches within a page, but a cold page
   load (PWA restart, hard refresh) starts every pane empty and must wait for a
   backend recompute — that is the "jedesmal leer, keine plots" the Costs tab
   showed. We stash the last successful payload in sessionStorage so the pane
   can render instantly from it on the next load, then refresh in place. Kept
   small + wrapped in try/catch so a full or unavailable store never breaks a
   load. Only slow, heavy tabs need this; costs is the first. */
function _saveCachedPayload(name, data) {{
  try {{ sessionStorage.setItem('sea_tab_' + name, JSON.stringify({{ ts: Date.now(), data: data }})); }}
  catch(e) {{}}
}}
function _loadCachedPayload(name) {{
  try {{
    var raw = sessionStorage.getItem('sea_tab_' + name);
    if (!raw) return null;
    var o = JSON.parse(raw);
    return (o && o.data) ? o.data : null;
  }} catch(e) {{ return null; }}
}}
/* ── Re-render only when the data actually changed ───────────────────────
   Several tabs re-fetch on a timer (Costs every 30s) and on every activation.
   Re-running the renderer replaces the pane's whole innerHTML, which redraws
   the charts, drops the scroll position and reads as "the tab reloads over and
   over again" even when not a single number moved. Aggregated payloads are
   identical between most polls, so we compare the payload against the one
   currently on screen and skip the DOM work when nothing changed. The
   signature is always updated, and a pane showing a spinner or an error is
   never skipped — that content must be replaced. */
var _tabPayloadSig = {{}};
/* What the signature must NOT see. A payload that carries the moment it was
   computed ("range.end", "generated_ts") differs on every fetch although the
   page would look identical — and a 3rd decimal of a month total that grows
   by a watt-hour every 3 s is the same thing in disguise. Numbers are folded
   to 4 significant digits, which is at or above what any tile or axis prints,
   so a re-render happens exactly when a printed figure could have moved. */
const _SIG_VOLATILE = {{range: 1, generated_ts: 1, generated_at: 1, computed_at: 1, server_ts: 1, now_ts: 1, fetched_at: 1}};
function _sigNorm(v) {{
  if (typeof v === 'number') return isFinite(v) ? Number(v.toPrecision(4)) : v;
  if (Array.isArray(v)) {{ const a = new Array(v.length); for (let i = 0; i < v.length; i++) a[i] = _sigNorm(v[i]); return a; }}
  if (v && typeof v === 'object') {{ const o = {{}}; for (const k in v) {{ if (_SIG_VOLATILE[k]) continue; o[k] = _sigNorm(v[k]); }} return o; }}
  return v;
}}
function _tabSkipRender(name, el, data) {{
  var sig;
  /* The rendered output depends on more than the payload: theme, skin and
     language all change the markup. Folding them into the signature means a
     switch always forces a re-render, without every caller having to know. */
  try {{
    var R = document.documentElement;
    sig = JSON.stringify(_sigNorm(data)) + '|' + (R.dataset.theme || '') + '|' +
          (R.getAttribute('data-skin') || '') + '|' + (R.lang || '');
  }} catch(e) {{ return false; }}
  var vis = !!(el && el.offsetParent !== null);
  var prev = _tabPayloadSig[name];
  _tabPayloadSig[name] = {{ sig: sig, vis: vis }};
  if (!prev || prev.sig !== sig || !el) return false;
  // A render into a still-hidden pane cannot paint its canvases (they measure
  // 0x0), so the identical payload must be rendered again once the pane is
  // open — otherwise the prefetch would leave the tab without its charts.
  if (!prev.vis || !vis) return false;
  if (el.querySelector('.error-msg') || el.querySelector('.loading-msg')) return false;
  return _tabHasContent(el);
}}
var _toastTimer = null;
function _toast(msg, kind) {{
  var box = document.getElementById('sea-toast');
  if (!box) {{
    box = document.createElement('div');
    box.id = 'sea-toast';
    box.className = 'sea-toast';
    document.body.appendChild(box);
  }}
  box.textContent = msg;
  box.classList.toggle('toast-warn', kind === 'warn');
  box.classList.add('show');
  if (_toastTimer) clearTimeout(_toastTimer);
  _toastTimer = setTimeout(function() {{ box.classList.remove('show'); }}, 3200);
}}

let sparkData = {{}};   // key -> [{{"ts":..,"w":..,"v":..,"a":..,"phases":[...]}}]
let cmpChart = null;
let liveWindowSec = 7200;  // Live plots default to a 2 h window.
const MAX_HIST_PTS = Math.ceil(7200000 / REFRESH_MS);

/* ── Theme ── */
document.getElementById('btn-theme').addEventListener('click', function() {{
  const root = document.documentElement;
  const next = root.dataset.theme === 'dark' ? 'light' : 'dark';
  root.dataset.theme = next;
  localStorage.setItem('sea_theme', next);
  this.textContent = next === 'dark' ? '☀' : '🌙';
  // Redraw spot chart with new theme colours
  if (window._lastSpotChart && window._lastSpotFixedCt != null) {{
    _drawSpotChart(window._lastSpotChart, window._lastSpotFixedCt);
  }}
}});
(function() {{
  const th = document.documentElement.dataset.theme;
  document.getElementById('btn-theme').textContent = th === 'dark' ? '☀' : '🌙';
}})();

/* ── Tab switching ── */
function toggleNavDrawer() {{
  document.body.classList.toggle('nav-open');
}}
function switchPaneFromDrawer(name, el) {{
  // Mirror the selection to a bottom-nav button so switchPane highlights it
  document.body.classList.remove('nav-open');
  const btn = document.querySelector('.nav-btn[onclick*="\\'' + name + '\\'"]');
  switchPane(name, btn || null);
}}
// Bind short words (1-3 chars, e.g. "vs.") to the following word in a translated sentence; leaves markup untouched.
function _nbShort(s) {
  return String(s).replace(/(^| )([^\s<>]{1,3}) (?=[^<\s])/g, '$1$2\u00a0');
}
// Glue a 1-3 character first or last word to its neighbour so no line ends up with a lone fragment ("kWh", "vs.", "PM").
(function() {{
  var SEL = '.pane .metric-label, .pane .metric-sub, .pane th, .pane .nilm-stat-lbl, .pane button, .pane div, .pane span';
  var busy = false;
  function glue() {{
    busy = false;
    document.querySelectorAll(SEL).forEach(function(el) {{
      if (el.children.length || !el.firstChild || el.firstChild.nodeType !== 3) return;
      var t0 = el.textContent;
      if (t0.length > 90 || t0.indexOf(' ') < 0) return;
      var t1 = t0.replace(/ +(\S{1,3})$/, '\u00a0$1').replace(/^(\S{1,3}) +/, '$1\u00a0');
      if (t1 !== t0) el.textContent = t1;
    }});
  }}
  function sched() {{ if (!busy) {{ busy = true; setTimeout(glue, 150); }} }}
  document.addEventListener('DOMContentLoaded', function() {{
    sched();
    new MutationObserver(sched).observe(document.body, {{childList: true, subtree: true, characterData: true}});
  }});
}})();
function switchPane(name, btn) {{
  if (typeof closeChartZoom === "function" && _zoom) closeChartZoom();
  document.querySelectorAll('.pane').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.nav-btn').forEach(b => b.classList.remove('active'));
  document.querySelectorAll('.drawer-item').forEach(b => b.classList.remove('active'));
  const pane = document.getElementById('pane-' + name);
  if (pane) pane.classList.add('active');
  if (btn) btn.classList.add('active');
  // Highlight matching drawer item
  const drawerItem = document.querySelector('.drawer-item[onclick*="\\'' + name + '\\'"]');
  if (drawerItem) drawerItem.classList.add('active');
  currentPane = name;
  localStorage.setItem('sea_pane', name);
  // Scroll to top when switching tabs so content starts at the top
  const pc = document.getElementById('panes');
  if (pc) pc.scrollTop = 0;
  onPaneActivated(name);
}}

function onPaneActivated(name) {{
  if (name !== 'co2' && typeof _stopCo2LiveRates === 'function') _stopCo2LiveRates();
  // Always (re)arm the per-tab live refresh based on the new pane
  startTabLiveRefresh(name);
  if (name === 'live') {{
    startLive();
  }} else {{
    stopLive();
    if (name === 'plots') {{
      const fr = document.getElementById('plots-frame');
      if (fr && (!fr.src || fr.src === 'about:blank' || fr.src.endsWith('about:blank'))) {{
        // Load once already in the header pill's net/gross mode (no second reload).
        fr.src = seaUrl('/plots?raw=') + (_rawView ? '1' : '0');
        if (!fr.__errWatch) {{
          fr.__errWatch = true;
          // The Plots page is a document of its own. If the server is down or the
          // session ended, the frame holds an error page (or nothing readable):
          // say so in one plain sentence instead of showing a blank pane.
          fr.addEventListener('load', function() {{
            var pe = document.getElementById('plots-err'), ok = false;
            if (!fr.src || fr.src.endsWith('about:blank')) return;
            try {{ var d = fr.contentDocument; ok = !!(d && d.body && d.querySelector('script')); }} catch(e) {{ ok = false; }}
            if (pe) {{ pe.textContent = ok ? '' : t('web.err.plots', 'The charts could not be loaded. Reload the page or try again in a moment.'); pe.hidden = ok; }}
            fr.style.display = ok ? 'block' : 'none';
          }});
        }}
      }} else if (fr) {{
        // Returning to the tab → sync net/gross to the pill (single refetch).
        try {{
          if (fr.contentWindow && fr.contentWindow.__setPlotsRaw) fr.contentWindow.__setPlotsRaw(_rawView);
          else if (fr.contentWindow && fr.contentWindow.__scheduleApplyPlots) fr.contentWindow.__scheduleApplyPlots(50);
        }} catch(e) {{}}
      }}
    }}
    else if (name === 'sync') {{ initSync(); }}
    else {{
      // Every DB-backed tab loads through the serialized queue below so wild
      // tab-clicking (or the background prefetch) never fires parallel queries.
      requestTabData(name);
    }}
  }}
  if (name !== 'sync') stopSyncPolling();
}}

/* ──────────────────────────────────────────────
   TAB DATA COORDINATOR  — one queue, no parallel DB queries
   ------------------------------------------------
   Every DB-backed tab load runs through a single serial queue. That means:
     • wild tab-clicking can never start N overlapping backend queries;
     • coming back after a long absence, a background prefetch walks *all*
       visible tabs in order so the one you click is already warm;
     • the bottom-nav shows which tab is (re)fetching, plus a progress pill
       with %/ETA — a real status instead of a bare "Loading…".
   Foreground (user-clicked) loads jump to the front of the queue; the load
   already in flight is allowed to finish (it's exactly the query we don't
   want to duplicate) before the next one starts.
────────────────────────────────────────────── */
var _tabQ = [];            // pending: [{{name, user, prefetch}}]
var _tabRunning = null;    // background (prefetch) load in flight, or null
var _tabRunningFg = null;  // user-clicked load in flight, or null. A click must
                           // never wait behind a background prefetch, so the two
                           // have separate slots — at most one of each runs.
var _tabLoadedOnce = {{}}; // name -> ts of last successful load (freshness)
var _tabRendered = {{}};   // name -> true once its DOM has ever held real content.
                           // Unlike _tabLoadedOnce this is NEVER reset on refocus,
                           // so a background-warmed tab you click into refreshes in
                           // place instead of flashing "Loading…" over its content.
var _tabLoadDur = {{}};    // name -> last measured load duration ms (for ETA)
var _prefetchTotal = 0;    // size of the current background prefetch batch
var _prefetchDone = 0;     // completed items in the current batch
var _loadTicker = null;    // interval that ticks the elapsed/ETA text
var _loadStart = 0;
var _prefetchStarted = false;
var _lastPrefetchTs = 0;

// Map a pane id to the loader that fetches its data. Names resolve to the
// hoisted global loader functions; anything without a loader (live, plots,
// sync) returns null and is handled directly in onPaneActivated.
var _TAB_LOADER_NAMES = {{
  costs:'loadCosts', heatmap:'initHeatmap', solar:'initSolar', weather:'initWeather',
  co2:'loadCo2', compare:'initCompare', anomalies:'loadAnomalies', forecast:'loadForecast',
  standby:'loadStandby', sankey:'loadSankey', smart_sched:'loadSmartSched', ev_log:'loadEvLog',
  tariff:'loadTariff', battery:'loadBattery', advisor:'loadAdvisor', goals:'loadGoals',
  tenants:'loadTenants', nilm:'loadNilm', control:'loadControl', calibration:'loadCalibration',
  device:'loadDeviceSheet'
}};
function _tabLoaderFor(name) {{
  var fn = _TAB_LOADER_NAMES[name];
  if (fn && typeof window[fn] === 'function') return window[fn];
  return null;
}}
function _tabLabel(name) {{
  var b = document.querySelector('.nav-btn[onclick*="\\'' + name + '\\'"]');
  if (b) {{ var l = b.querySelector('.nav-label'); if (l) return l.textContent.trim(); }}
  return name;
}}
function _setNavBtnLoading(name, on) {{
  document.querySelectorAll('.nav-btn').forEach(function(b) {{
    var oc = b.getAttribute('onclick') || '';
    if (oc.indexOf("'" + name + "'") !== -1) b.classList.toggle('tab-loading', on);
  }});
}}

// User clicked a tab: it becomes the highest priority. Drop any other pending
// *foreground* requests (the user has moved on) but keep the prefetch batch.
function requestTabData(name) {{
  if (!_tabLoaderFor(name)) return;
  _tabQ = _tabQ.filter(function(it) {{ return it.prefetch || it.name === name; }});
  if (_tabRunningFg && _tabRunningFg.name === name) return;       // already loading it
  if (_tabRunning && _tabRunning.name === name) return;
  // Re-click within 1.5s of a fresh load → don't re-hit the backend.
  if (_tabLoadedOnce[name] && (Date.now() - _tabLoadedOnce[name] < 1500)) {{ _pumpTabQueue(); return; }}
  _tabQ = _tabQ.filter(function(it) {{ return it.name !== name; }});
  _tabQ.unshift({{ name: name, user: true }});
  _pumpTabQueue();
}}

function _pumpTabQueue() {{
  // Start as much as the two slots allow: the first pending foreground item
  // (the tab the user is looking at) and the first pending prefetch item.
  var started = true;
  while (started && _tabQ.length) {{
    started = false;
    var idx = -1;
    if (!_tabRunningFg) {{
      for (var i = 0; i < _tabQ.length; i++) {{ if (!_tabQ[i].prefetch) {{ idx = i; break; }} }}
    }}
    if (idx < 0 && !_tabRunning) {{
      for (var j = 0; j < _tabQ.length; j++) {{ if (_tabQ[j].prefetch) {{ idx = j; break; }} }}
    }}
    if (idx < 0) break;
    started = _startTabItem(_tabQ.splice(idx, 1)[0]) || true;   // dequeued either way
  }}
  if (!_tabRunning && !_tabRunningFg && !_tabQ.length) {{
    _prefetchTotal = 0; _prefetchDone = 0;
    _stopLoadTicker();
  }}
  _updateNavProgress();
}}

function _startTabItem(item) {{
  var fn = _tabLoaderFor(item.name);
  if (!fn) return false;
  // Skip prefetch of a tab that's already warm.
  if (item.prefetch && _tabLoadedOnce[item.name]) {{
    if (_prefetchTotal > 0) _prefetchDone++;
    return false;
  }}
  if (item.prefetch) _tabRunning = item; else _tabRunningFg = item;
  _setNavBtnLoading(item.name, true);
  _startLoadTicker();
  _updateNavProgress();
  var t0 = Date.now();
  // Already warm (or a background prefetch) → refresh silently in place: no
  // "Loading…" wipe. The content that's already on screen stays visible while
  // the fresh data is fetched and re-rendered underneath it. Only a first-ever
  // foreground load shows the spinner (there is nothing to show yet). The tab
  // bar still animates via _setNavBtnLoading so the update is visible there.
  var quiet = item.prefetch || !!_tabRendered[item.name];
  var prevQuiet = _quietRefresh;
  if (quiet) _quietRefresh = true;
  var p;
  try {{ p = Promise.resolve(fn()); }}
  catch(e) {{ p = Promise.reject(e); }}
  finally {{ _quietRefresh = prevQuiet; }}   // sync spinner-check already ran
  p.then(function() {{
    _tabLoadedOnce[item.name] = Date.now();
    _tabRendered[item.name] = true;
    _tabLoadDur[item.name] = Date.now() - t0;
  }}, function() {{ /* keep going even if one tab errors */ }}).then(function() {{
    _setNavBtnLoading(item.name, false);
    if (item.prefetch) {{
      if (_prefetchTotal > 0) _prefetchDone++;
      _tabRunning = null;
    }} else {{
      _tabRunningFg = null;
    }}
    _updateNavProgress();
    // Small gap so a slow backend isn't hammered back-to-back.
    setTimeout(_pumpTabQueue, _tabQ.length ? 50 : 0);
  }});
  return true;
}}

// Walk every visible (feature-enabled) tab in bar order and warm it in the
// background. Triggered on first load and whenever the page regains focus
// after being idle for a while ("war man lange nicht im analyzer").
function prefetchAllTabs() {{
  if (_prefetchStarted) return;
  _prefetchStarted = true;
  _lastPrefetchTs = Date.now();
  var added = 0;
  document.querySelectorAll('#bottom-nav .nav-btn').forEach(function(b) {{
    var oc = b.getAttribute('onclick') || '';
    var m = /switchPane\\('([^']+)'/.exec(oc);
    if (!m) return;
    var nm = m[1];
    if (!_tabLoaderFor(nm)) return;                       // live/plots/sync skipped
    if (getComputedStyle(b).display === 'none') return;   // feature-disabled tab
    if (_tabLoadedOnce[nm]) return;
    if (nm === (_tabRunning && _tabRunning.name)) return;
    if (nm === (_tabRunningFg && _tabRunningFg.name)) return;
    if (_tabQ.some(function(it) {{ return it.name === nm; }})) return;
    _tabQ.push({{ name: nm, prefetch: true }});
    added++;
  }});
  _prefetchTotal = added;
  _prefetchDone = 0;
  _pumpTabQueue();
}}

// Re-arm prefetch when the tab regains focus after being idle a while, so a
// user returning to a long-open page gets everything refreshed in the
// background rather than paying the full recompute on the next click.
function _onAnalyzerFocus() {{
  // Regaining focus must NOT re-walk every tab from scratch. The old version
  // wiped `_tabLoadedOnce` and re-prefetched ALL tabs on every focus (>45s),
  // which — on mobile especially, where focus/visibilitychange fire on every
  // interaction — meant the whole dashboard reloaded from the backend again and
  // again ("pausenlos neu aktualisiert"). Instead: at most once every 5 min,
  // quietly re-warm ONLY the tab the user is actually looking at. Its existing
  // content stays on screen (the loaders never blank a pane with content), and
  // other tabs keep whatever was already warmed — they refresh in place when
  // clicked. No visible churn, no from-scratch reloads.
  var now = Date.now();
  if (now - _lastPrefetchTs < 300000) return;   // at most once per 5 min
  _lastPrefetchTs = now;
  var p = currentPane;
  if (p && _tabLoaderFor(p)) {{
    delete _tabLoadedOnce[p];       // allow an immediate quiet re-fetch
    requestTabData(p);              // _tabRendered[p] keeps it non-blanking
  }}
}}

/* ── Nav progress strip + status pill ── */
function _startLoadTicker() {{
  _loadStart = Date.now();
  _stopLoadTicker();
  _loadTicker = setInterval(_updateNavProgressText, 250);
}}
function _stopLoadTicker() {{ if (_loadTicker) {{ clearInterval(_loadTicker); _loadTicker = null; }} }}
function _navStatusText() {{
  var r = _tabRunningFg || _tabRunning;
  // A prefetch batch stays "the batch" between two items as well (there is a
  // 50 ms gap where nothing runs) — otherwise the strip flipped to "Loading…"
  // and back fourteen times per batch, which read as a twitching bar.
  if (_prefetchTotal > 0 && (!r || r.prefetch)) {{
    var doneN = Math.min(_prefetchDone + 1, _prefetchTotal);
    var s = t('web.prefetch.status', 'Updating tabs … {{n}}/{{total}}', {{ n: doneN, total: _prefetchTotal }});
    var nextItem = r || _tabQ.filter(function(it) {{ return it.prefetch; }})[0];
    var lbl = nextItem ? _tabLabel(nextItem.name) : '';
    return lbl ? (s + ' · ' + lbl) : s;
  }}
  if (r) {{
    var label = _tabLabel(r.name);
    var elapsed = Date.now() - _loadStart;
    var es = Math.round(elapsed / 1000);
    var dur = _tabLoadDur[r.name];
    if (dur && dur > 800) {{
      var remain = Math.max(0, Math.round((dur - elapsed) / 1000));
      return t('web.tab.loading_eta', '{{label}}: loading … {{e}}s (~{{r}}s left)', {{ label: label, e: es, r: remain }});
    }}
    return t('web.tab.loading_elapsed', '{{label}}: loading … {{e}}s', {{ label: label, e: es }});
  }}
  return t('web.loading', 'Loading…');
}}
function _updateNavProgressText() {{
  var txt = document.getElementById('nav-progress-text');
  if (!txt) return;
  var s = _navStatusText();
  if (txt.textContent !== s) txt.textContent = s;
}}
function _updateNavProgress() {{
  var np = document.getElementById('nav-progress');
  if (!np) return;
  var bar = document.getElementById('nav-progress-bar');
  if (!_tabRunning && !_tabRunningFg && !_tabQ.length) {{
    if (bar && !np.classList.contains('indeterminate') && bar.style.width && bar.style.width !== '100%') bar.style.width = '100%';
    np.classList.remove('show', 'indeterminate');
    return;
  }}
  if (!np.classList.contains('show')) np.classList.add('show');
  // Determinate for the whole batch, including the gaps between items; only
  // write styles that actually change so the width transition is not restarted.
  var determinate = _prefetchTotal > 0;
  if (determinate) {{
    if (np.classList.contains('indeterminate')) np.classList.remove('indeterminate');
    var w = Math.round(100 * _prefetchDone / _prefetchTotal) + '%';
    if (bar) {{
      if (bar.style.marginLeft !== '0px') bar.style.marginLeft = '0';
      if (bar.style.width !== w) bar.style.width = w;
    }}
  }} else if (!np.classList.contains('indeterminate')) {{
    np.classList.add('indeterminate');
  }}
  _updateNavProgressText();
}}

/* ──────────────────────────────────────────────
   COMMAND PALETTE  (⌘K / Ctrl+K / "/")
   Fuzzy quick-switch across all tabs + a few actions.
   Tab entries are read live from the bottom-nav so the
   palette always mirrors the visible (feature-flagged) tabs
   and their translated labels — no per-tab wiring needed.
────────────────────────────────────────────── */
let _pletItems = [];
let _pletSel = 0;

function _navBtnByName(name) {{
  let found = null;
  document.querySelectorAll('#bottom-nav .nav-btn').forEach(function(b) {{
    const oc = b.getAttribute('onclick') || '';
    const s = oc.indexOf("'");
    const e = oc.indexOf("'", s + 1);
    if (s >= 0 && e > s && oc.slice(s + 1, e) === name) found = b;
  }});
  return found;
}}

function _buildPaletteItems() {{
  const items = [];
  document.querySelectorAll('#bottom-nav .nav-btn').forEach(function(b) {{
    if (getComputedStyle(b).display === 'none') return;
    const oc = b.getAttribute('onclick') || '';
    const s = oc.indexOf("'");
    const e = oc.indexOf("'", s + 1);
    if (s < 0 || e <= s) return;
    const name = oc.slice(s + 1, e);
    const lblEl = b.querySelector('.nav-label');
    const icoEl = b.querySelector('.nav-icon');
    const label = (lblEl ? lblEl.textContent : name).trim();
    const icon = (icoEl ? icoEl.textContent : '•').trim();
    items.push({{ icon: icon, label: label, kind: t('web.palette.kind.tab', 'Tab'),
                  run: function() {{ switchPane(name, _navBtnByName(name)); }} }});
  }});
  // Quick actions
  items.push({{ icon: '🌓', label: t('web.palette.act.theme', 'Toggle light/dark'),
                kind: t('web.palette.kind.action', 'Action'),
                run: function() {{ const tb = document.getElementById('btn-theme'); if (tb) tb.click(); }} }});
  items.push({{ icon: '⚙', label: t('web.palette.act.settings', 'Open settings'),
                kind: t('web.palette.kind.action', 'Action'),
                run: function() {{ window.location.href = seaUrl('/settings'); }} }});
  items.push({{ icon: '🔄', label: t('web.palette.act.sync', 'Sync now'),
                kind: t('web.palette.kind.action', 'Action'),
                run: function() {{ switchPane('sync', _navBtnByName('sync')); }} }});
  return items;
}}

function openPalette() {{
  const ov = document.getElementById('cmdk');
  if (!ov) return;
  _pletItems = _buildPaletteItems();
  _pletSel = 0;
  const inp = document.getElementById('cmdk-input');
  const foot = document.getElementById('cmdk-foot');
  if (inp) inp.value = '';
  if (inp) inp.placeholder = t('web.palette.placeholder', 'Search tabs & actions…');
  if (foot) foot.textContent = t('web.palette.foot', '↑↓ Navigate · ⏎ Open · Esc Close');
  ov.classList.add('open');
  renderPalette();
  setTimeout(function() {{ if (inp) inp.focus(); }}, 20);
}}

function closePalette() {{
  const ov = document.getElementById('cmdk');
  if (ov) ov.classList.remove('open');
}}

function _pletFiltered() {{
  const inp = document.getElementById('cmdk-input');
  const q = ((inp ? inp.value : '') || '').toLowerCase().trim();
  if (!q) return _pletItems;
  return _pletItems.filter(function(it) {{ return it.label.toLowerCase().indexOf(q) !== -1; }});
}}

function _pletEsc(s) {{
  return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}}

function renderPalette() {{
  const list = document.getElementById('cmdk-list');
  if (!list) return;
  const items = _pletFiltered();
  if (_pletSel >= items.length) _pletSel = Math.max(0, items.length - 1);
  if (!items.length) {{
    list.innerHTML = '<div class="cmdk-empty">' + _pletEsc(t('web.palette.empty', 'No matches')) + '</div>';
    return;
  }}
  list.innerHTML = items.map(function(it, i) {{
    return '<div class="cmdk-item' + (i === _pletSel ? ' sel' : '') + '" data-i="' + i + '"'
      + ' onmousemove="_pletSel=' + i + ';_pletMark()" onclick="_pletRun(' + i + ')">'
      + '<span class="cmdk-ico">' + _pletEsc(it.icon) + '</span>'
      + '<span class="cmdk-lbl">' + _pletEsc(it.label) + '</span>'
      + '<span class="cmdk-kind">' + _pletEsc(it.kind) + '</span></div>';
  }}).join('');
  _pletScroll();
}}

function _pletMark() {{
  document.querySelectorAll('#cmdk-list .cmdk-item').forEach(function(el) {{
    el.classList.toggle('sel', (+el.dataset.i) === _pletSel);
  }});
}}

function _pletScroll() {{
  const el = document.querySelector('#cmdk-list .cmdk-item.sel');
  if (el && el.scrollIntoView) el.scrollIntoView({{ block: 'nearest' }});
}}

function _pletRun(i) {{
  const items = _pletFiltered();
  const it = items[i];
  if (!it) return;
  closePalette();
  try {{ it.run(); }} catch (e) {{}}
}}

function paletteKey(e) {{
  const items = _pletFiltered();
  if (e.key === 'ArrowDown') {{ e.preventDefault(); _pletSel = Math.min(items.length - 1, _pletSel + 1); _pletMark(); _pletScroll(); }}
  else if (e.key === 'ArrowUp') {{ e.preventDefault(); _pletSel = Math.max(0, _pletSel - 1); _pletMark(); _pletScroll(); }}
  else if (e.key === 'Enter') {{ e.preventDefault(); _pletRun(_pletSel); }}
  else if (e.key === 'Escape') {{ e.preventDefault(); closePalette(); }}
}}

document.addEventListener('keydown', function(e) {{
  const tgt = e.target || {{}};
  const tag = (tgt.tagName || '').toLowerCase();
  const typing = tag === 'input' || tag === 'textarea' || tag === 'select' || tgt.isContentEditable;
  const paletteOpen = (document.getElementById('cmdk') || {{}}).classList
    && document.getElementById('cmdk').classList.contains('open');
  if ((e.key === 'k' || e.key === 'K') && (e.metaKey || e.ctrlKey)) {{ e.preventDefault(); openPalette(); return; }}
  if (e.key === '/' && !typing && !paletteOpen) {{ e.preventDefault(); openPalette(); return; }}
}});

// Localise the header search button tooltip once the page is ready.
(function() {{
  try {{
    const btn = document.getElementById('btn-cmdk');
    if (btn) btn.title = t('web.palette.hint', 'Search (⌘K or /)');
  }} catch (e) {{}}
}})();

/* ──────────────────────────────────────────────
   DEVICE CONTROL TAB
────────────────────────────────────────────── */
let _ctrlRefreshTimer = null;

function _ctrlDeviceCard(d, cfgMap) {{
  const cd = cfgMap[d.key] || {{}};
  const model = cd.model || '';
  const ml = model.toLowerCase();
  const cat = _guessCategory(ml, cd);
  const isOn = d.switch_on === true;
  // No current power for a device that is offline or has not answered since
  // the start yet (issue #23).
  const powerW = (d.offline || d.waiting) ? '\u2014' : (d.power_w || 0).nf(1) + '\u202fW';
  let h = '';
  h += '<div class="card" id="ctrl-' + d.key + '" style="padding:14px">';
  h += '<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px">';
  h += '<div><div style="font-weight:600;font-size:.95rem">' + esc(d.name) + '</div>';
  h += '<div style="font-size:.72rem;color:var(--muted)">' + (model ? esc(model) + ' · ' : '') + esc(t('control.cat.' + cat.toLowerCase(), cat)) + '</div></div>';
  h += '<div style="font-size:.85rem;font-weight:600;color:var(--accent)">' + powerW + '</div>';
  h += '</div>';
  h += '<div style="display:flex;align-items:center;gap:10px;margin-bottom:10px">';
  h += '<span style="font-size:.82rem;color:var(--muted)">' + t('control.power', 'Power') + '</span>';
  h += '<label class="ctrl-toggle" style="flex:0 0 auto">';
  h += '<input type="checkbox" ' + (isOn ? 'checked' : '') + ' onchange="ctrlToggle(\\'' + d.key + '\\',this.checked)">';
  h += '<span class="ctrl-slider"></span></label>';
  // Issue #23: unknown state (no answer yet) is shown as such, not as "Off".
  const known = (d.switch_on === true || d.switch_on === false);
  h += '<span class="ctrl-state" id="ctrl-state-' + d.key + '" style="font-size:.82rem;font-weight:600;color:' + (isOn ? 'var(--ok)' : 'var(--muted)') + '"'
    + (known ? '' : ' title="' + esc(t('live.switch.unknown_title', 'Switch state not known yet')) + '"') + '>'
    + (known ? (isOn ? t('live.switch.on', 'On') : t('live.switch.off', 'Off')) : esc(t('live.switch.unknown', '\u2014'))) + '</span>';
  h += '</div>';
  if (cat === 'Dimmer' || cat === 'RGBW') {{
    h += '<div style="margin-bottom:10px">';
    h += '<div style="display:flex;justify-content:space-between;font-size:.82rem;color:var(--muted);margin-bottom:4px">';
    h += '<span>' + t('control.brightness', 'Brightness') + '</span>';
    h += '<span id="ctrl-bri-val-' + d.key + '">—</span></div>';
    h += '<input type="range" min="0" max="100" value="50" class="ctrl-range" id="ctrl-bri-' + d.key + '" ';
    h += 'onchange="ctrlSetBrightness(\\'' + d.key + '\\',this.value)" oninput="document.getElementById(\\'ctrl-bri-val-' + d.key + '\\').textContent=this.value+\\'%\\'">';
    h += '</div>';
  }}
  if (cat === 'RGBW') {{
    h += '<div style="margin-bottom:10px">';
    h += '<div style="font-size:.82rem;color:var(--muted);margin-bottom:4px">' + t('control.color', 'Color') + '</div>';
    h += '<div style="display:flex;gap:8px;align-items:center">';
    h += '<input type="color" value="#ff8800" id="ctrl-rgb-' + d.key + '" onchange="ctrlSetRgb(\\'' + d.key + '\\',this.value)" style="width:50px;height:36px;border:1px solid var(--border);border-radius:6px;cursor:pointer;background:var(--input-bg)">';
    h += '<input type="range" min="2700" max="6500" value="4000" class="ctrl-range" id="ctrl-temp-' + d.key + '" style="flex:1" ';
    h += 'onchange="ctrlSetTemp(\\'' + d.key + '\\',this.value)" oninput="document.getElementById(\\'ctrl-temp-lbl-' + d.key + '\\').textContent=this.value+\\'K\\'">';
    h += '<span id="ctrl-temp-lbl-' + d.key + '" style="font-size:.78rem;color:var(--muted);min-width:45px">4000K</span>';
    h += '</div></div>';
  }}
  if (cat === 'Cover') {{
    h += '<div style="margin-bottom:10px">';
    h += '<div style="display:flex;justify-content:space-between;font-size:.82rem;color:var(--muted);margin-bottom:4px">';
    h += '<span>' + t('control.position', 'Position') + '</span>';
    h += '<span id="ctrl-pos-val-' + d.key + '">—</span></div>';
    h += '<input type="range" min="0" max="100" value="50" class="ctrl-range" id="ctrl-pos-' + d.key + '" ';
    h += 'onchange="ctrlSetCoverPos(\\'' + d.key + '\\',this.value)" oninput="document.getElementById(\\'ctrl-pos-val-' + d.key + '\\').textContent=this.value+\\'%\\'">';
    h += '<div style="display:flex;gap:6px;margin-top:6px">';
    h += '<button class="btn" style="flex:1" onclick="ctrlCover(\\'' + d.key + '\\',\\'open\\')">▲ ' + t('control.open', 'Open') + '</button>';
    h += '<button class="btn" style="flex:1" onclick="ctrlCover(\\'' + d.key + '\\',\\'stop\\')">⏹ ' + t('control.stop', 'Stop') + '</button>';
    h += '<button class="btn" style="flex:1" onclick="ctrlCover(\\'' + d.key + '\\',\\'close\\')">▼ ' + t('control.close', 'Close') + '</button>';
    h += '</div></div>';
  }}
  h += '<div id="ctrl-msg-' + d.key + '" style="font-size:.72rem;color:var(--muted);min-height:16px"></div>';
  h += '</div>';
  return h;
}}

async function loadControl() {{
  const el = document.getElementById('control-content');
  if (!el) return;
  el.innerHTML = '<p class="loading-msg">' + t('control.loading', 'Loading devices…') + '</p>';

  try {{
    const [stateResp, cfgResp, settingsResp] = await Promise.all([
      fetch(seaUrl('/api/state')), fetch(seaUrl('/api/config')), fetch(seaUrl('/api/settings'))
    ]);
    const data = await stateResp.json();
    const devs = data.devices || [];
    const cfgData = await cfgResp.json();
    const settings = await settingsResp.json();
    const cfgDevs = (cfgData.devices_meta || settings.devices || []);
    const cfgMap = {{}};
    cfgDevs.forEach(d => {{ cfgMap[d.key] = d; }});

    const controllable = devs.filter(d => {{
      const cd = cfgMap[d.key] || {{}};
      return d.kind === 'switch' || cd.kind === 'switch';
    }});

    if (!controllable.length) {{
      el.innerHTML = '<div class="card"><p style="color:var(--muted);text-align:center;padding:30px 0">' +
        t('control.no_devices', 'No controllable devices found. Add switches, dimmers, plugs or covers in Settings.') + '</p></div>';
      return;
    }}

    // Room grouping from settings (full config)
    const dcCfg = settings.device_control || {{}};
    const rooms = dcCfg.rooms || [];
    const assignedKeys = new Set();
    rooms.forEach(rm => {{ (rm.device_keys || []).forEach(k => assignedKeys.add(k)); }});
    const unassigned = controllable.filter(d => !assignedKeys.has(d.key));
    const devByKey = {{}};
    controllable.forEach(d => {{ devByKey[d.key] = d; }});

    let html = '';

    // Render each room
    rooms.forEach(rm => {{
      const roomDevs = (rm.device_keys || []).map(k => devByKey[k]).filter(Boolean);
      if (!roomDevs.length) return;
      const icon = rm.icon || '🏠';
      const name = rm.name || rm.room_id || t('control.room_unnamed', 'Unnamed room');
      html += '<div style="margin-bottom:20px">';
      html += '<h3 style="font-size:.95rem;margin:0 0 10px;color:var(--accent);display:flex;align-items:center;gap:6px">';
      html += '<span style="font-size:1.2rem">' + esc(icon) + '</span> ' + esc(name);
      html += '<span style="font-size:.75rem;color:var(--muted);font-weight:400">(' + roomDevs.length + ')</span></h3>';
      html += '<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:12px">';
      roomDevs.forEach(d => {{ html += _ctrlDeviceCard(d, cfgMap); }});
      html += '</div></div>';
    }});

    // Unassigned devices
    if (unassigned.length) {{
      if (rooms.length) {{
        html += '<div style="margin-bottom:20px">';
        html += '<h3 style="font-size:.95rem;margin:0 0 10px;color:var(--muted);display:flex;align-items:center;gap:6px">';
        html += '<span style="font-size:1.2rem">📦</span> ' + t('control.unassigned', 'Unassigned');
        html += '<span style="font-size:.75rem;font-weight:400">(' + unassigned.length + ')</span></h3>';
      }}
      html += '<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:12px">';
      unassigned.forEach(d => {{ html += _ctrlDeviceCard(d, cfgMap); }});
      html += '</div>';
      if (rooms.length) html += '</div>';
    }}

    el.innerHTML = html;

    // Fetch initial status for dimmers/covers
    controllable.forEach(d => {{
      const cd = cfgMap[d.key] || {{}};
      const cat = _guessCategory((cd.model||'').toLowerCase(), cd);
      if (cat === 'Dimmer' || cat === 'RGBW') _ctrlFetchLight(d.key);
      if (cat === 'Cover') _ctrlFetchCover(d.key);
    }});

  }} catch(e) {{
    el.innerHTML = '<div class="card"><p style="color:var(--danger)">' + t('control.error', 'Failed to load: ') + _friendlyErr(e) + '</p></div>';
  }}
}}

function _guessCategory(ml, cd) {{
  // Detect device category from model string
  if (ml.includes('dimm') || ml.includes('shdm') || ml.includes('sndm') || ml.includes('spdm') || ml.includes('s3dm') || ml.includes('s4dm')) return 'Dimmer';
  if (ml.includes('rgbw') || ml.includes('bulb') || ml.includes('duo') || ml.includes('color') || ml.includes('spot') || ml.includes('shbl') || ml.includes('s3bl')) return 'RGBW';
  if (ml.includes('cover') || ml.includes('shutter') || ml.includes('roller') || ml.includes('spsh') || ml.includes('s3sh')) return 'Cover';
  if (ml.includes('plug') || ml.includes('shplg') || ml.includes('snpl') || ml.includes('s3pl') || ml.includes('s4pl') || ml.includes('strip')) return 'Plug';
  return 'Switch';
}}

async function ctrlToggle(key, on) {{
  const msg = document.getElementById('ctrl-msg-' + key);
  if (msg) msg.textContent = '…';
  try {{
    const r = await fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{action:'set_switch',params:{{device_key:key,on:on}}}}) }});
    const j = await r.json();
    const st = document.getElementById('ctrl-state-' + key);
    if (st) {{ st.textContent = j.on ? t('live.switch.on', 'On') : t('live.switch.off', 'Off'); st.style.color = j.on ? 'var(--ok)' : 'var(--muted)'; }}
    if (msg) msg.textContent = j.ok ? '✓' : (j.error || '');
  }} catch(e) {{ if (msg) msg.textContent = _friendlyErr(e); }}
}}

async function ctrlSetBrightness(key, val) {{
  const msg = document.getElementById('ctrl-msg-' + key);
  if (msg) msg.textContent = '…';
  try {{
    const r = await fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{action:'set_light',params:{{device_key:key,on:true,brightness:parseInt(val)}}}}) }});
    const j = await r.json();
    if (msg) msg.textContent = j.ok ? '✓ ' + val + '%' : (j.error || '');
  }} catch(e) {{ if (msg) msg.textContent = _friendlyErr(e); }}
}}

async function ctrlSetRgb(key, hex) {{
  const r = parseInt(hex.substr(1,2),16), g = parseInt(hex.substr(3,2),16), b = parseInt(hex.substr(5,2),16);
  const msg = document.getElementById('ctrl-msg-' + key);
  if (msg) msg.textContent = '…';
  try {{
    const resp = await fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{action:'set_light',params:{{device_key:key,on:true,rgb:[r,g,b]}}}}) }});
    const j = await resp.json();
    if (msg) msg.textContent = j.ok ? '✓' : (j.error || '');
  }} catch(e) {{ if (msg) msg.textContent = _friendlyErr(e); }}
}}

async function ctrlSetTemp(key, val) {{
  const msg = document.getElementById('ctrl-msg-' + key);
  if (msg) msg.textContent = '…';
  try {{
    const r = await fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{action:'set_light',params:{{device_key:key,on:true,temp:parseInt(val)}}}}) }});
    const j = await r.json();
    if (msg) msg.textContent = j.ok ? '✓ ' + val + 'K' : (j.error || '');
  }} catch(e) {{ if (msg) msg.textContent = _friendlyErr(e); }}
}}

async function ctrlCover(key, cmd) {{
  const msg = document.getElementById('ctrl-msg-' + key);
  if (msg) msg.textContent = '…';
  try {{
    const r = await fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{action:'cover_' + cmd,params:{{device_key:key}}}}) }});
    const j = await r.json();
    if (msg) msg.textContent = j.ok ? '✓' : (j.error || '');
    if (j.ok && j.status) _ctrlApplyCover(key, j.status);
  }} catch(e) {{ if (msg) msg.textContent = _friendlyErr(e); }}
}}

async function ctrlSetCoverPos(key, val) {{
  const msg = document.getElementById('ctrl-msg-' + key);
  if (msg) msg.textContent = '…';
  try {{
    const r = await fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{action:'cover_position',params:{{device_key:key,position:parseInt(val)}}}}) }});
    const j = await r.json();
    if (msg) msg.textContent = j.ok ? '✓ ' + val + '%' : (j.error || '');
    if (j.ok && j.status) _ctrlApplyCover(key, j.status);
  }} catch(e) {{ if (msg) msg.textContent = _friendlyErr(e); }}
}}

async function _ctrlFetchLight(key) {{
  try {{
    const r = await fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{action:'get_light',params:{{device_key:key}}}}) }});
    const j = await r.json();
    if (j.ok && j.status) {{
      const st = j.status;
      const bri = st.brightness != null ? st.brightness : (st.gain != null ? st.gain : null);
      if (bri != null) {{
        const slider = document.getElementById('ctrl-bri-' + key);
        const lbl = document.getElementById('ctrl-bri-val-' + key);
        if (slider) slider.value = bri;
        if (lbl) lbl.textContent = bri + '%';
      }}
    }}
  }} catch(e) {{}}
}}

async function _ctrlFetchCover(key) {{
  try {{
    const r = await fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{action:'get_cover',params:{{device_key:key}}}}) }});
    const j = await r.json();
    if (j.ok && j.status) _ctrlApplyCover(key, j.status);
  }} catch(e) {{}}
}}

function _ctrlApplyCover(key, st) {{
  const pos = st.current_pos != null ? st.current_pos : (st.roller_pos != null ? st.roller_pos : null);
  if (pos != null) {{
    const slider = document.getElementById('ctrl-pos-' + key);
    const lbl = document.getElementById('ctrl-pos-val-' + key);
    if (slider) slider.value = pos;
    if (lbl) lbl.textContent = pos + '%';
  }}
}}

/* ──────────────────────────────────────────────
   NILM STATISTICS TAB (per-device, 3-phase EM only)
────────────────────────────────────────────── */
let _nilmData = null;
let _nilmCurrentDevice = null;   // device key currently selected in the dropdown

async function loadNilm() {{
  const el = document.getElementById('nilm-content');
  if (!el) return;
  const quiet = _quietRefresh;
  _spinner(el, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const r = await fetch(seaUrl('/api/nilm_detail'));
    if (!r.ok) throw new Error(r.status);
    _nilmData = await r.json();
    // Auto-select the first NILM-eligible device on first load, or the
    // remembered one if it still exists.
    const eligible = (_nilmData.nilm_devices || []).map(function(d){{ return d.key; }});
    if (!_nilmCurrentDevice || eligible.indexOf(_nilmCurrentDevice) < 0) {{
      _nilmCurrentDevice = eligible.length > 0 ? eligible[0] : null;
    }}
    if (!_tabSkipRender('nilm', el, _nilmData)) renderNilm(_nilmData, el);
  }} catch(e) {{
    _tabFail(el, e, quiet);
  }}
}}

function _nilmOnDeviceChange(key) {{
  _nilmCurrentDevice = key || null;
  const el = document.getElementById('nilm-content');
  if (el && _nilmData) renderNilm(_nilmData, el);
}}

function _nilmFilterData(raw) {{
  /* Build a per-device view: keep only clusters + transitions for the
     selected device, then recompute hourly_distribution, categories
     and device_stats from the filtered subset so all downstream cards
     reflect just that device. If no device is selected (no eligible
     devices configured), return the raw data so the user sees a clear
     "no 3-phase EM device" message via the existing empty branches. */
  if (!_nilmCurrentDevice) return raw;
  const sel = _nilmCurrentDevice;
  const clusters = (raw.clusters || []).filter(function(c){{ return c.device_key === sel; }});
  const transitions = (raw.transitions || []).filter(function(tr){{ return tr.device_key === sel; }});
  const hourly = new Array(24).fill(0);
  transitions.forEach(function(tr) {{
    try {{ hourly[new Date(tr.ts * 1000).getHours()] += 1; }} catch(e) {{}}
  }});
  const cat_map = {{}};
  (raw.signatures || []).forEach(function(s){{ cat_map[s.id] = s.category; }});
  const categories = {{}};
  clusters.forEach(function(c) {{
    const cat = cat_map[c.matched_appliance || ''] || 'unknown';
    categories[cat] = (categories[cat] || 0) + (c.count || 0);
  }});
  const device_stats = {{}};
  const total_events = clusters.reduce(function(s, c){{ return s + (c.count || 0); }}, 0);
  device_stats[sel] = {{
    cluster_count: clusters.length, total_events: total_events,
    top_appliances: clusters
      .filter(function(c){{ return c.matched_appliance; }})
      .map(function(c){{ return {{appliance: c.matched_appliance, icon: c.icon || '', centroid_w: c.centroid_w, count: c.count}}; }}),
  }};
  return Object.assign({{}}, raw, {{
    clusters: clusters,
    transitions: transitions,
    cluster_count: clusters.length,
    transition_count: transitions.length,
    device_count: 1,
    hourly_distribution: hourly,
    device_stats: device_stats,
    categories: categories,
  }});
}}

function _nilmDeviceSelectorHtml(raw) {{
  /* Sticky bar with the device dropdown, restricted to 3-phase EM devices
     (the only ones the NILM service tracks). */
  const list = raw.nilm_devices || [];
  const namesMap = raw.device_names || {{}};
  if (list.length === 0) {{
    return '<div class="card" style="margin-bottom:12px;padding:14px;background:rgba(234,179,8,0.08);border-left:3px solid #eab308">' +
      '<strong>' + t('web.nilm.no_eligible_title','No 3-phase EM device') + '</strong> · ' +
      t('web.nilm.no_eligible_hint','NILM only works on 3-phase EM devices (e.g. Shelly 3EM/Pro 3EM). Configure one in Settings.') +
      '</div>';
  }}
  let opts = '';
  list.forEach(function(d) {{
    const sel = (d.key === _nilmCurrentDevice) ? ' selected' : '';
    opts += '<option value="' + esc(d.key) + '"' + sel + '>' + esc(namesMap[d.key] || d.name || d.key) + '</option>';
  }});
  return '<div class="card" style="margin-bottom:12px;display:flex;align-items:center;gap:10px;flex-wrap:wrap">' +
    '<label style="font-weight:600;font-size:13px">' + t('web.nilm.device_select','Device') + ':</label>' +
    '<select onchange="_nilmOnDeviceChange(this.value)" style="padding:6px 10px;border-radius:6px;border:1px solid var(--border);background:var(--card-bg);color:var(--fg);font-size:13px">' + opts + '</select>' +
    '<span class="hint" style="font-size:11px;color:var(--muted)">' + t('web.nilm.per_device_hint','NILM-statistics per 3-phase EM device. Single-phase / plug devices are filtered out.') + '</span>' +
    '</div>';
}}

function renderNilm(raw, el) {{
  if (!raw.ok) {{
    el.innerHTML = '<p class="error-msg">' + esc(raw.error || t('web.js.unknown_error', 'Unknown error')) + '</p>';
    return;
  }}
  const data = _nilmFilterData(raw);
  let html = _nilmDeviceSelectorHtml(raw);
  if ((raw.nilm_devices || []).length === 0) {{
    el.innerHTML = html;
    return;
  }}

  /* ── Status Badge Row ── */
  const learning = data.transition_count < 10;
  html += '<div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:14px">';
  html += '<span class="badge ' + (data.cluster_count > 0 ? 'badge-green' : learning ? 'badge-yellow' : 'badge-red') + '">' +
    (data.cluster_count > 0 ? t('web.nilm.active','NILM Active') : learning ? t('web.nilm.learning_status','Learning\u2026') : t('web.nilm.waiting_status','Waiting for data')) + '</span>';
  html += '<span class="badge badge-yellow">' + data.cluster_count + ' ' + t('web.nilm.patterns_badge','Patterns') + '</span>';
  html += '<span class="badge badge-yellow">' + data.transition_count + ' ' + t('web.nilm.transitions_badge','Transitions') + '</span>';
  html += '<span class="badge badge-yellow">' + data.device_count + ' ' + t('web.nilm.devices_badge','Devices') + '</span>';
  html += '</div>';

  /* ── Overview Metric Cards ── */
  html += '<div class="nilm-metrics">';
  html += _nilmMetricCard('🧠', t('web.nilm.detected_patterns','Detected Patterns'), data.cluster_count, t('web.nilm.cluster_how','size · run length · rhythm · time of day'));
  html += _nilmMetricCard('⚡', t('web.nilm.transitions_badge','Transitions'), data.transition_count, t('web.nilm.power_jumps','Power transitions detected'));
  html += _nilmMetricCard('📡', t('web.nilm.monitored_devices','Devices Monitored'), data.device_count, t('web.nilm.three_phase_em','3-phase EM devices'));
  const cats = Object.keys(data.categories || {{}}).length;
  html += _nilmMetricCard('📊', t('web.nilm.categories_count','Categories'), cats, t('web.nilm.diff_categories','Different appliance categories'));
  html += '</div>';

  /* ── Top 10 Patterns with mini power-profile canvas ── */
  const clusters = (data.clusters || []).slice(0, 10);
  if (clusters.length > 0) {{
    html += '<div class="card" style="margin-bottom:12px">';
    html += '<div style="font-size:14px;font-weight:700;margin-bottom:10px">' + t('web.nilm.top10','Top 10 Detected Patterns') + '</div>';
    html += '<div class="nilm-pattern-grid" data-layout-ok="pattern list, last row may be short">';
    clusters.forEach(function(c, idx) {{
      const devName = (data.device_names || {{}})[c.device_key] || c.device_key || '?';
      const pct = data.transition_count > 0 ? Math.round(c.count / data.transition_count * 100) : 0;
      const colHue = _nilmPowerHue(c.centroid_w);
      html += '<div class="nilm-pattern-card" style="border-left:4px solid hsl(' + colHue + ',70%,50%)">';
      html += '<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px">';
      html += '<span style="font-size:20px">' + (c.icon || '🔌') + '</span>';
      html += '<span class="badge" style="background:hsl(' + colHue + ',70%,90%);color:hsl(' + colHue + ',70%,30%);font-size:11px">#' + (idx+1) + '</span>';
      html += '</div>';
      const isGeneric = !c.matched_appliance;
      const conf = c.confidence != null ? Math.round(c.confidence * 100) : null;
      const nameKey = c.matched_appliance || c.label || '';
      let nm = nameKey ? t('appliance.' + nameKey + '.name', nameKey) : t('web.nilm.unknown','Unknown');
      if (isGeneric) nm += ' ~' + Math.round(c.centroid_w) + '\u202fW';
      html += '<div style="font-weight:700;font-size:14px;margin-bottom:2px;display:flex;justify-content:space-between;gap:6px;align-items:baseline"><span>' + esc(nm) + '</span>' +
        (conf != null && !isGeneric ? '<span class="badge ' + (conf >= 70 ? 'badge-green' : 'badge-yellow') + '" style="font-size:10px">' + conf + ' %</span>' : '') + '</div>';
      html += '<div style="font-size:12px;color:var(--muted);margin-bottom:6px">' + esc(devName) + '</div>';
      html += '<div style="display:flex;gap:12px;flex-wrap:wrap;margin-bottom:8px">';
      html += '<div class="nilm-stat"><span class="nilm-stat-val">' + Math.round(c.centroid_w) + '</span><span class="nilm-stat-lbl">' + t('web.nilm.watt','Watt') + '</span></div>';
      if (c.median_duration_min != null) html += '<div class="nilm-stat"><span class="nilm-stat-val">' + (c.median_duration_min >= 90 ? (c.median_duration_min / 60).nf(1) + '\u202f' + t('web.unit.h','h') : Math.round(c.median_duration_min) + ' ' + t('web.unit.min','min')) + '</span><span class="nilm-stat-lbl">' + t('web.nilm.run_length','Run length') + '</span></div>';
      if (c.runs_per_day != null) html += '<div class="nilm-stat"><span class="nilm-stat-val">' + (c.runs_per_day >= 10 ? Math.round(c.runs_per_day) : c.runs_per_day.nf(1)) + '</span><span class="nilm-stat-lbl">' + t('web.nilm.per_day','per day') + '</span></div>';
      html += '<div class="nilm-stat"><span class="nilm-stat-val">' + c.count + '</span><span class="nilm-stat-lbl">' + t('web.nilm.events','Events') + '</span></div>';
      if (c.typical_hour !== undefined) html += '<div class="nilm-stat"><span class="nilm-stat-val">' + seaFmt.hourLabel(c.typical_hour) + '</span><span class="nilm-stat-lbl">' + t('web.nilm.peak','Peak') + '</span></div>';
      if (c.night_share != null && c.night_share > 0.15) html += '<div class="nilm-stat"><span class="nilm-stat-val">' + Math.round(c.night_share * 100) + '%</span><span class="nilm-stat-lbl">' + t('web.nilm.at_night','at night') + '</span></div>';
      html += '</div>';
      const cands = (c.candidates || []).filter(function(x) {{ return x.score >= 0.1 && x.id !== c.matched_appliance; }}).slice(0, 3);
      if (cands.length) {{
        html += '<div style="font-size:11px;color:var(--muted);margin-bottom:6px">' + (isGeneric ? t('web.nilm.could_be','Could be') : t('web.nilm.also_possible','Also possible')) + ': ' +
          cands.map(function(x) {{ return (x.icon || '') + ' ' + esc(t('appliance.' + x.id + '.name', x.id)) + ' ' + Math.round(x.score * 100) + '\u202f%'; }}).join(' · ') + '</div>';
      }} else if (isGeneric) {{
        html += '<div style="font-size:11px;color:var(--muted);margin-bottom:6px">' + t('web.nilm.no_match','No known appliance fits this size, run length and rhythm.') + '</div>';
      }}
      // Mini power bar (visual representation of centroid_w relative to max)
      const maxW = Math.max.apply(null, clusters.map(function(x){{ return x.centroid_w; }})) || 1;
      const barPct = Math.round(c.centroid_w / maxW * 100);
      html += '<div style="background:var(--bg);border-radius:4px;height:8px;overflow:hidden">';
      html += '<div style="width:' + barPct + '%;height:100%;background:hsl(' + colHue + ',70%,55%);border-radius:4px"></div>';
      html += '</div>';
      // Mini canvas for power profile (will be drawn after DOM insertion)
      html += '<canvas class="nilm-spark" data-idx="' + idx + '" style="width:100%;height:50px;margin-top:8px"></canvas>';
      html += '</div>';
    }});
    html += '</div></div>';
  }} else {{
    html += '<div class="card" style="margin-bottom:12px;text-align:center;padding:30px">';
    html += '<div style="font-size:40px;margin-bottom:10px">🧠</div>';
    html += '<div style="font-size:16px;font-weight:600;margin-bottom:6px">' + t('web.nilm.still_learning','NILM still learning\u2026') + '</div>';
    html += '<div style="color:var(--muted);font-size:13px">' + t('web.nilm.min_transitions','At least 10 power transitions needed. Current: {{count}}', {{count: data.transition_count}}) + '</div>';
    html += '<div style="margin-top:12px;background:var(--bg);border-radius:6px;height:8px;overflow:hidden;max-width:300px;margin-left:auto;margin-right:auto">';
    const prog = Math.min(100, Math.round(data.transition_count / 10 * 100));
    html += '<div style="width:' + prog + '%;height:100%;background:var(--accent);border-radius:6px"></div>';
    html += '</div></div>';
  }}

  /* ── Hourly Activity Heatmap ── */
  const hourly = data.hourly_distribution || [];
  if (hourly.some(function(v){{ return v > 0; }})) {{
    html += '<div class="card" style="margin-bottom:12px">';
    html += '<div style="font-size:14px;font-weight:700;margin-bottom:10px">' + t('web.nilm.hourly_activity','Activity by Time of Day') + '</div>';
    html += '<canvas id="nilm-hourly-canvas" style="width:100%;height:120px"></canvas>';
    html += '</div>';
  }}

  /* ── Category Breakdown Donut ── */
  const catEntries = Object.entries(data.categories || {{}}).sort(function(a,b){{ return b[1]-a[1]; }});
  if (catEntries.length > 0) {{
    html += '<div class="nilm-two-col">';
    html += '<div class="card">';
    html += '<div style="font-size:14px;font-weight:700;margin-bottom:10px">' + t('web.nilm.categories','Categories') + '</div>';
    html += '<canvas id="nilm-cat-canvas" style="width:100%;height:200px"></canvas>';
    html += '<div id="nilm-cat-legend" style="margin-top:8px"></div>';
    html += '</div>';

    /* ── Per-Device Breakdown ── */
    html += '<div class="card">';
    html += '<div style="font-size:14px;font-weight:700;margin-bottom:10px">' + t('web.nilm.device_overview','Device Overview') + '</div>';
    const devEntries = Object.entries(data.device_stats || {{}});
    if (devEntries.length === 0) {{
      html += '<p style="color:var(--muted);font-size:13px">' + t('web.nilm.no_device_data','No device data available.') + '</p>';
    }} else {{
      devEntries.sort(function(a,b){{ return b[1].total_events - a[1].total_events; }});
      devEntries.forEach(function(de) {{
        const dk = de[0], ds = de[1];
        const dn = (data.device_names || {{}})[dk] || dk;
        html += '<div style="margin-bottom:10px;padding:8px;background:var(--bg);border-radius:8px">';
        html += '<div style="font-weight:600;font-size:13px;margin-bottom:4px">' + esc(dn) + '</div>';
        html += '<div style="display:flex;gap:12px;font-size:12px;color:var(--muted);flex-wrap:wrap">';
        html += '<span>' + ds.cluster_count + ' ' + t('web.nilm.pattern_count','Patterns') + '</span>';
        html += '<span>' + ds.total_events + ' ' + t('web.nilm.events','Events') + '</span>';
        html += '</div>';
        if (ds.top_appliances && ds.top_appliances.length > 0) {{
          html += '<div style="display:flex;gap:4px;flex-wrap:wrap;margin-top:4px">';
          ds.top_appliances.forEach(function(a) {{
            html += '<span class="appl-chip">' + (a.icon||'') + ' ' + esc(t('appliance.' + a.appliance + '.name', a.appliance)) + ' ' + Math.round(a.centroid_w) + 'W</span>';
          }});
          html += '</div>';
        }}
        html += '</div>';
      }});
    }}
    html += '</div></div>';
  }}

  /* ── Recent Transitions Timeline ── */
  const trans = (data.transitions || []).slice(0, 30);
  if (trans.length > 0) {{
    html += '<div class="card" style="margin-bottom:12px">';
    html += '<div style="font-size:14px;font-weight:700;margin-bottom:10px">' + t('web.nilm.recent_transitions','Recent Transitions') + '</div>';
    html += '<div class="nilm-timeline">';
    trans.forEach(function(tr) {{
      const dt = new Date(tr.ts * 1000);
      const timeStr = seaFmt.date(dt) + ' ' + seaFmt.timeSec(dt);
      const devName = (data.device_names || {{}})[tr.device_key] || tr.device_key || '?';
      const isOn = tr.delta_w > 0;
      const col = isOn ? '#22c55e' : '#ef4444';
      const arrow = isOn ? '▲' : '▼';
      html += '<div class="nilm-tl-item">';
      html += '<div class="nilm-tl-dot" style="background:' + col + '"></div>';
      html += '<div class="nilm-tl-body">';
      html += '<div style="display:flex;justify-content:space-between;align-items:center">';
      html += '<span style="font-weight:600;font-size:13px">' + arrow + ' ' + (isOn ? '+' : '') + Math.round(tr.delta_w) + '\u202fW</span>';
      html += '<span style="font-size:11px;color:var(--muted)">' + timeStr + '</span>';
      html += '</div>';
      html += '<div style="font-size:12px;color:var(--muted)">' + esc(devName) + ' · ' + Math.round(tr.power_before) + '\u202fW → ' + Math.round(tr.power_after) + '\u202fW</div>';
      html += '</div></div>';
    }});
    html += '</div></div>';
  }}

  /* ── Appliance Signature Reference ── */
  const sigs = data.signatures || [];
  if (sigs.length > 0) {{
    html += '<div class="card" style="margin-bottom:12px">';
    html += '<details><summary style="font-size:14px;font-weight:700;cursor:pointer;margin-bottom:8px">' + t('web.nilm.signature_db','Appliance Database ({{count}} signatures)', {{count: sigs.length}}) + '</summary>';
    html += '<div class="nilm-sig-grid">';
    sigs.forEach(function(s) {{
      html += '<div class="nilm-sig-item">';
      html += '<span style="font-size:18px">' + s.icon + '</span>';
      html += '<div style="flex:1;min-width:0">';
      html += '<div style="font-weight:600;font-size:12px">' + esc(t('appliance.' + s.id + '.name', s.id)) + '</div>';
      html += '<div style="font-size:11px;color:var(--muted)">' + s.power_min + '–' + s.power_max + ' W · ' + esc(s.pattern_type) + ' · ' + s.typical_duration_min + ' ' + t('web.unit.min','min') + '</div>';
      html += '</div></div>';
    }});
    html += '</div></details></div>';
  }}

  el.innerHTML = html;

  /* ── Draw canvases after DOM insertion ── */
  requestAnimationFrame(function() {{
    _drawNilmSparklines(clusters, data.transitions || []);
    _drawNilmHourlyChart(hourly);
    _drawNilmCategoryDonut(catEntries);
  }});
}}

function _nilmMetricCard(icon, title, value, sub, rawSub) {{
  return '<div class="nilm-metric-card">' +
    '<div style="font-size:22px;margin-bottom:4px">' + icon + '</div>' +
    '<div style="font-size:24px;font-weight:800;line-height:1.1">' + value + '</div>' +
    '<div style="font-size:12px;font-weight:600;color:var(--fg)">' + esc(title) + '</div>' +
    '<div style="font-size:11px;color:var(--muted)">' + (rawSub ? sub : esc(sub)) + '</div>' +
    '</div>';
}}

function _nilmPowerHue(watts) {{
  // Green (120) for low power → yellow (60) → red (0) for high
  const norm = Math.min(1, watts / 5000);
  return Math.round(120 * (1 - norm));
}}

function _drawNilmSparklines(clusters, transitions) {{
  clusters.forEach(function(c, idx) {{
    const canvas = document.querySelector('.nilm-spark[data-idx="' + idx + '"]');
    if (!canvas) return;
    const ctx = canvas.getContext('2d');
    const dpr = window.devicePixelRatio || 1;
    const rect = canvas.getBoundingClientRect();
    canvas.width = rect.width * dpr;
    canvas.height = rect.height * dpr;
    ctx.scale(dpr, dpr);
    const W = rect.width, H = rect.height;

    // Filter transitions matching this cluster's device + approximate power
    const cw = c.centroid_w;
    const stdW = c.std_w || cw * 0.3;
    const matching = transitions.filter(function(tr) {{
      return tr.device_key === c.device_key && Math.abs(Math.abs(tr.delta_w) - cw) <= stdW * 2;
    }}).slice(0, 50);

    if (matching.length < 2) {{
      // Draw a representative power step profile
      _drawNilmStepProfile(ctx, W, H, c);
      return;
    }}

    // Draw timeline of matching transitions
    const times = matching.map(function(tr) {{ return tr.ts; }});
    const minT = Math.min.apply(null, times);
    const maxT = Math.max.apply(null, times);
    const range = maxT - minT || 1;

    const fg = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
    const hue = _nilmPowerHue(cw);
    ctx.strokeStyle = 'hsl(' + hue + ',70%,55%)';
    ctx.lineWidth = 1.5;
    ctx.fillStyle = 'hsl(' + hue + ',70%,55%,0.15)';

    // Draw area
    ctx.beginPath();
    ctx.moveTo(0, H);
    matching.forEach(function(tr) {{
      const x = ((tr.ts - minT) / range) * W;
      const y = H - (Math.abs(tr.delta_w) / (cw * 2 || 1)) * H * 0.85;
      ctx.lineTo(x, Math.max(2, y));
    }});
    ctx.lineTo(W, H);
    ctx.closePath();
    ctx.fill();

    // Draw line
    ctx.beginPath();
    matching.forEach(function(tr, i) {{
      const x = ((tr.ts - minT) / range) * W;
      const y = H - (Math.abs(tr.delta_w) / (cw * 2 || 1)) * H * 0.85;
      if (i === 0) ctx.moveTo(x, Math.max(2, y));
      else ctx.lineTo(x, Math.max(2, y));
    }});
    ctx.stroke();

    // Draw dots
    ctx.fillStyle = 'hsl(' + hue + ',70%,50%)';
    matching.forEach(function(tr) {{
      const x = ((tr.ts - minT) / range) * W;
      const y = H - (Math.abs(tr.delta_w) / (cw * 2 || 1)) * H * 0.85;
      ctx.beginPath();
      ctx.arc(x, Math.max(2, y), 2.5, 0, Math.PI * 2);
      ctx.fill();
    }});
  }});
}}

function _drawNilmStepProfile(ctx, W, H, cluster) {{
  // Draw a stylized power step to represent this pattern
  const hue = _nilmPowerHue(cluster.centroid_w);
  const pad = 4;
  const midY = H * 0.8;
  const topY = H * 0.15;

  ctx.fillStyle = 'hsl(' + hue + ',70%,55%,0.1)';
  ctx.strokeStyle = 'hsl(' + hue + ',70%,55%)';
  ctx.lineWidth = 2;
  ctx.setLineDash([]);

  // Step up → hold → step down
  ctx.beginPath();
  ctx.moveTo(pad, midY);
  ctx.lineTo(W * 0.2, midY);
  ctx.lineTo(W * 0.2, topY);
  ctx.lineTo(W * 0.8, topY);
  ctx.lineTo(W * 0.8, midY);
  ctx.lineTo(W - pad, midY);
  ctx.stroke();

  // Fill area under step
  ctx.beginPath();
  ctx.moveTo(pad, midY);
  ctx.lineTo(W * 0.2, midY);
  ctx.lineTo(W * 0.2, topY);
  ctx.lineTo(W * 0.8, topY);
  ctx.lineTo(W * 0.8, midY);
  ctx.lineTo(W - pad, midY);
  ctx.lineTo(W - pad, H);
  ctx.lineTo(pad, H);
  ctx.closePath();
  ctx.fill();

  // Power label
  ctx.fillStyle = 'hsl(' + hue + ',70%,40%)';
  ctx.font = 'bold 10px sans-serif';
  ctx.textAlign = 'center';
  ctx.fillText(Math.round(cluster.centroid_w) + '\u202fW', W / 2, topY - 3);
}}

function _drawNilmHourlyChart(hourly) {{
  const canvas = document.getElementById('nilm-hourly-canvas');
  if (!canvas || !hourly || hourly.length !== 24) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * dpr;
  canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const W = rect.width, H = rect.height;
  const pad = {{top: 10, right: 8, bottom: 22, left: 32}};
  const cW = W - pad.left - pad.right;
  const cH = H - pad.top - pad.bottom;
  const maxV = Math.max.apply(null, hourly.concat([1])) * 1.15;
  const barW = Math.max(2, (cW / 24) - 2);
  const fg = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
  const border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';

  // Grid lines
  ctx.strokeStyle = border;
  ctx.lineWidth = 0.5;
  for (let i = 0; i <= 4; i++) {{
    const y = pad.top + cH - (cH * i / 4);
    ctx.beginPath(); ctx.moveTo(pad.left, y); ctx.lineTo(pad.left + cW, y); ctx.stroke();
    ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText(Math.round(maxV * i / 4), pad.left - 4, y + 3);
  }}

  // Bars with gradient colors based on activity
  hourly.forEach(function(v, i) {{
    const x = pad.left + (i / 24) * cW + 1;
    const h = (v / maxV) * cH;
    const y = pad.top + cH - h;
    const hue = 200 - Math.round((v / maxV) * 160); // Blue → Red
    ctx.fillStyle = 'hsl(' + hue + ',70%,55%)';
    ctx.beginPath();
    ctx.roundRect(x, y, barW, h, [2, 2, 0, 0]);
    ctx.fill();

    // Hour labels (every 3 hours)
    if (i % 3 === 0) {{
      ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
      ctx.fillText(String(i).padStart(2, '0'), x + barW / 2, pad.top + cH + 14);
    }}
  }});
}}

function _drawNilmCategoryDonut(catEntries) {{
  const canvas = document.getElementById('nilm-cat-canvas');
  const legend = document.getElementById('nilm-cat-legend');
  if (!canvas || !catEntries || catEntries.length === 0) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * dpr;
  canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const W = rect.width, H = rect.height;
  const cx = W / 2, cy = H / 2;
  const R = Math.min(cx, cy) - 10;
  const r = R * 0.55; // inner radius for donut
  // A pane that is still hidden (the background prefetch renders into it)
  // measures 0x0, which makes the radius negative and throws — aborting the
  // rest of the render. Nothing can be painted at this size anyway; the pane
  // draws for real when it is opened.
  if (!(R > 0)) return;

  const total = catEntries.reduce(function(s, e) {{ return s + e[1]; }}, 0);
  const catColors = ['#3b82f6','#22c55e','#f59e0b','#ef4444','#8b5cf6','#ec4899','#14b8a6','#f97316','#6366f1','#06b6d4'];
  let startAngle = -Math.PI / 2;
  let legendHtml = '<div style="display:flex;flex-wrap:wrap;gap:6px">';

  catEntries.forEach(function(e, i) {{
    const name = e[0], count = e[1];
    const slice = (count / total) * Math.PI * 2;
    const col = catColors[i % catColors.length];

    ctx.fillStyle = col;
    ctx.beginPath();
    ctx.arc(cx, cy, R, startAngle, startAngle + slice);
    ctx.arc(cx, cy, r, startAngle + slice, startAngle, true);
    ctx.closePath();
    ctx.fill();

    startAngle += slice;
    const pct = Math.round(count / total * 100);
    legendHtml += '<span style="font-size:11px;display:flex;align-items:center;gap:3px">' +
      '<span style="width:10px;height:10px;border-radius:50%;background:' + col + ';display:inline-block"></span>' +
      esc(t('web.nilm.category.' + name, name)) + ' (' + pct + '%)' +
      '</span>';
  }});

  // Center text
  ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--fg') || '#111';
  ctx.font = 'bold 18px sans-serif';
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  ctx.fillText(total, cx, cy - 8);
  ctx.font = '11px sans-serif';
  ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--muted') || '#666';
  ctx.fillText('Events', cx, cy + 10);

  legendHtml += '</div>';
  if (legend) legend.innerHTML = legendHtml;
}}

/* ──────────────────────────────────────────────
   SYNC PANE (trigger + live log)
────────────────────────────────────────────── */
let _syncTimer = null;
let _syncStatusTimer = null;
let _syncLogSince = 0;
function initSync() {{
  refreshSyncStatus();
  _syncLogSince = 0;
  const el = document.getElementById('sync-log');
  if (el) el.textContent = '';
  pollSyncLogs();
  if (!_syncTimer) _syncTimer = setInterval(pollSyncLogs, 2000);
  // Auto-refresh the device/last-sync panel (replaces the removed manual
  // refresh button) so it stays current without user interaction.
  if (!_syncStatusTimer) _syncStatusTimer = setInterval(refreshSyncStatus, 5000);
}}
function stopSyncPolling() {{
  if (_syncTimer) {{ clearInterval(_syncTimer); _syncTimer = null; }}
  if (_syncStatusTimer) {{ clearInterval(_syncStatusTimer); _syncStatusTimer = null; }}
}}
function toggleLogHttp(v) {{
  fetch(seaUrl('/api/logs/config'), {{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{include_http: !!v}})}}).catch(function() {{}});
}}
function pollSyncLogs() {{
  fetch(seaUrl('/api/logs?since=') + _syncLogSince + '&limit=200').then(function(r) {{ return r.json(); }}).then(function(d) {{
    // Sync checkbox with server state on first poll
    var httpCb = document.getElementById('log-include-http');
    if (httpCb && typeof d.include_http === 'boolean' && httpCb.checked !== d.include_http) httpCb.checked = d.include_http;
    const el = document.getElementById('sync-log');
    if (!el || !d.entries || !d.entries.length) return;
    const frag = d.entries.map(function(e) {{
      const ts = seaFmt.timeSec(new Date(e.ts*1000));
      return ts + '  ' + e.level.padEnd(7) + ' ' + e.msg;
    }}).join('\\n') + '\\n';
    el.textContent += frag;
    _syncLogSince = d.entries[d.entries.length-1].ts;
    const cb = document.getElementById('log-autoscroll');
    if (!cb || cb.checked) el.scrollTop = el.scrollHeight;
    // Truncate buffer if very long
    if (el.textContent.length > 200000) el.textContent = el.textContent.slice(-150000);
  }}).catch(function() {{}});
}}
function syncAll(mode) {{
  const el = document.getElementById('sync-status-panel');
  if (el) el.textContent = t('web.sync.status.starting', {{mode: mode}});
  fetch(seaUrl('/api/sync'), {{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{mode:mode}})}})
    .then(function(r) {{ return r.json(); }})
    .then(function(d) {{
      if (el) el.textContent = d.ok
        ? t('web.sync.status.running', {{mode: mode, job: (d.job_id||'?')}})
        : t('web.sync.status.error', {{err: (d.error||'?')}});
      // Refresh device status after 3s so the sync thread has time to write last_end_ts
      setTimeout(refreshSyncStatus, 3000);
    }}).catch(function(e) {{ if (el) el.textContent = t('web.sync.status.net_error', {{err: e}}); }});
}}
/* ──────────────────────────────────────────────
   TENANTS (Utility billing)
────────────────────────────────────────────── */
let _tenantsCache = null;
let _tenantsDevices = [];
function loadTenants() {{
  const el = document.getElementById('tenants-content');
  if (!el) return;
  _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  Promise.all([
    fetch(seaUrl('/api/tenants')).then(function(r) {{ return r.json(); }}),
    fetch(seaUrl('/api/config')).then(function(r) {{ return r.json(); }})
  ]).then(function(results) {{
    const td = results[0] || {{}};
    const cfg = results[1] || {{}};
    _tenantsCache = td;
    _tenantsDevices = (cfg.devices_meta || cfg.devices || []).map(function(d) {{ return {{key:d.key, name:d.name||d.key}}; }});
    renderTenants();
  }}).catch(function(e) {{
    el.innerHTML = '<p style="color:var(--red)">' + t('web.error_label', 'Error') + ': ' + _friendlyErr(e) + '</p>';
  }});
}}
function renderTenants() {{
  const el = document.getElementById('tenants-content');
  if (!el || !_tenantsCache) return;
  const td = _tenantsCache;
  let h = '';
  // Slim status strip + link to Settings (tenant configuration lives there).
  const tCount = (td.tenants || []).length;
  const commonCount = (td.common_device_keys || []).length;
  h += '<div class="card" style="margin-bottom:8px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">';
  h += '<div style="font-size:12px;color:var(--muted)">';
  h += '🏘 <b style="color:var(--text)">' + tCount + '</b> ' + t('web.tenants.tenant_count', tCount === 1 ? 'tenant' : 'tenants') +
       (td.enabled ? '' : ' · <span style="color:var(--warn,#eab308)">' + t('web.tenants.billing_inactive','billing inactive') + '</span>') +
       (commonCount ? ' · ' + commonCount + ' ' + t('web.tenants.common_area', commonCount === 1 ? 'common-area device' : 'common-area devices') : '');
  h += '</div>';
  h += '<a class="btn small" href="' + seaUrl('/settings#sec-tenant') + '">⚙ ' + t('web.tenants.configure_in_settings','Configure in Settings') + '</a>';
  h += '</div>';
  // Invoice export — period pills + per-tenant preview/PDF cards
  const preset = _tenantsPresetForBoot();
  h += '<div class="card" style="margin-top:10px;background:linear-gradient(135deg,rgba(76,175,80,0.08),rgba(33,150,243,0.05));border:1px solid rgba(76,175,80,0.25)">';
  h += '<div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;margin-bottom:10px">';
  h += '<div><div style="font-size:18px;font-weight:700;letter-spacing:0.2px">🧾 ' + t('web.tenants.invoice_export','Invoice export') + '</div>';
  h += '<div style="font-size:11px;color:var(--muted);margin-top:2px">' + t('web.tenants.export_hint','Generate a PDF invoice per tenant for a chosen period.') + '</div></div>';
  h += '<div id="t-period-label" style="font-size:13px;font-weight:600;text-align:right"></div>';
  h += '</div>';
  h += '<div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px" id="t-period-pills">';
  const presetLabels = {{
    last_month: t('web.tenants.preset_last_month','Last month'),
    last_quarter: t('web.tenants.preset_last_quarter','Last quarter'),
    last_half: t('web.tenants.preset_last_half','Last half-year'),
    last_year: t('web.tenants.preset_last_year','Last year'),
  }};
  ['last_month','last_quarter','last_half','last_year'].forEach(function(p) {{
    const lbl = presetLabels[p];
    const active = (p === preset) ? ' t-pill-active' : '';
    h += '<button class="t-pill' + active + '" data-tpreset="' + p + '" onclick="tenantsApplyPreset(\\u0027' + p + '\\u0027)">' + lbl + '</button>';
  }});
  h += '</div>';
  h += '<div style="display:flex;gap:10px;flex-wrap:wrap;align-items:center;font-size:12px;color:var(--muted)">';
  h += '<span>' + t('web.tenants.custom','Custom:') + '</span>';
  h += '<label>' + t('web.tenants.from','From') + ' <input type="date" id="t-start" onchange="tenantsClearPreset();tenantsUpdatePeriodLabel()"></label>';
  h += '<label>' + t('web.tenants.to','To') + ' <input type="date" id="t-end" onchange="tenantsClearPreset();tenantsUpdatePeriodLabel()"></label>';
  h += '<label>' + t('web.tenants.tariff','Tariff') + ' <select id="t-tariff" style="font-size:12px"><option value="">' + t('web.tenants.tariff_auto','Auto (Settings)') + '</option><option value="fixed">' + t('web.tenants.tariff_fixed','Fixed') + '</option><option value="dynamic">' + t('web.tenants.tariff_dynamic','Dynamic') + '</option></select></label>';
  h += '<span style="flex:1"></span>';
  h += '<button class="btn" onclick="tenantsPreviewAll()">📊 ' + t('web.tenants.preview','Preview') + '</button>';
  h += '<button class="btn btn-accent" onclick="tenantsExportAllPdf()">📦 ' + t('web.tenants.pdfs_all','PDFs (all)') + '</button>';
  h += '</div>';
  h += '</div>';

  // Per-tenant export cards
  h += '<div id="t-export-cards" style="margin-top:8px"></div>';

  // Inline preview/results
  h += '<div id="t-bills" style="margin-top:8px"></div>';

  el.innerHTML = h;
  // Apply the default preset right after DOM is in place.
  tenantsApplyPreset(preset);
  // Render the per-tenant cards (empty hint included if no tenants).
  _tenantsRenderExportCards();
}}

/* ── Tenant invoice export: presets + per-tenant cards ───────────────── */
function _tenantsPresetForBoot() {{ return 'last_month'; }}
function _tenantsPad(n) {{ return (n < 10 ? '0' : '') + n; }}
function _tenantsIso(d) {{ return d.getFullYear() + '-' + _tenantsPad(d.getMonth()+1) + '-' + _tenantsPad(d.getDate()); }}
function _tenantsLastFullPeriod(name) {{
  // Always returns the most recently completed period in local time. Result:
  // {{start: ISO, end: ISO, label: human-readable}}.
  const now = new Date();
  const y = now.getFullYear();
  const m = now.getMonth(); // 0..11
  if (name === 'last_month') {{
    const start = new Date(y, m - 1, 1);
    const end   = new Date(y, m, 0);
    return {{start: _tenantsIso(start), end: _tenantsIso(end), label: _monthName(start.getMonth()) + ' ' + start.getFullYear()}};
  }}
  if (name === 'last_quarter') {{
    // Current quarter index 0..3; "last" = previous quarter.
    const qNow = Math.floor(m / 3);
    let qLast = qNow - 1; let qy = y;
    if (qLast < 0) {{ qLast = 3; qy = y - 1; }}
    const start = new Date(qy, qLast * 3, 1);
    const end   = new Date(qy, qLast * 3 + 3, 0);
    return {{start: _tenantsIso(start), end: _tenantsIso(end), label: 'Q' + (qLast + 1) + ' ' + qy}};
  }}
  if (name === 'last_half') {{
    // H1 = Jan-Jun, H2 = Jul-Dec; last = previous half.
    const hNow = (m < 6) ? 0 : 1;
    let hLast = hNow - 1; let hy = y;
    if (hLast < 0) {{ hLast = 1; hy = y - 1; }}
    const start = new Date(hy, hLast * 6, 1);
    const end   = new Date(hy, hLast * 6 + 6, 0);
    return {{start: _tenantsIso(start), end: _tenantsIso(end), label: 'H' + (hLast + 1) + ' ' + hy}};
  }}
  if (name === 'last_year') {{
    const start = new Date(y - 1, 0, 1);
    const end   = new Date(y - 1, 11, 31);
    return {{start: _tenantsIso(start), end: _tenantsIso(end), label: String(y - 1)}};
  }}
  return null;
}}
function tenantsUpdatePeriodLabel() {{
  const sEl = document.getElementById('t-start');
  const eEl = document.getElementById('t-end');
  const lbl = document.getElementById('t-period-label');
  if (!lbl) return;
  const s = sEl && sEl.value, e = eEl && eEl.value;
  if (s && e) lbl.textContent = s + ' → ' + e;
  else        lbl.textContent = '';
}}
function tenantsApplyPreset(name) {{
  const p = _tenantsLastFullPeriod(name);
  if (!p) return;
  const s = document.getElementById('t-start');
  const e = document.getElementById('t-end');
  if (s) s.value = p.start;
  if (e) e.value = p.end;
  // Toggle pill states
  document.querySelectorAll('#t-period-pills [data-tpreset]').forEach(function(b) {{
    b.classList.toggle('t-pill-active', b.getAttribute('data-tpreset') === name);
  }});
  const lbl = document.getElementById('t-period-label');
  if (lbl) lbl.textContent = p.label + ' · ' + p.start + ' → ' + p.end;
}}
function tenantsClearPreset() {{
  document.querySelectorAll('#t-period-pills [data-tpreset]').forEach(function(b) {{
    b.classList.remove('t-pill-active');
  }});
}}
function _tenantsRenderExportCards() {{
  const root = document.getElementById('t-export-cards');
  if (!root) return;
  const ts = (_tenantsCache && _tenantsCache.tenants) || [];
  if (!ts.length) {{
    root.innerHTML = '<div class="card" style="color:var(--muted);font-size:12px;text-align:center;padding:18px">' +
      t('web.tenants.none_configured','No tenants configured. Add one in Settings → Tenants.') +
      '</div>';
    return;
  }}
  const personsLbl = t('web.tenants.persons','pers.');
  const devicesLbl = t('web.tenants.devices','device(s)');
  const previewLbl = t('web.tenants.preview','Preview');
  const pdfLbl = t('web.tenants.pdf','PDF');
  let h = '<div style="display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:8px">';
  ts.forEach(function(te) {{
    const tid = esc(te.tenant_id || '');
    const tname = esc(te.name || te.tenant_id || '–');
    const unit = te.unit ? ' · ' + esc(te.unit) : '';
    h += '<div class="card" style="padding:12px;border-left:3px solid #4caf50">';
    h += '<div style="font-weight:650;font-size:13px;margin-bottom:6px">🏠 ' + tname + unit + '</div>';
    h += '<div style="font-size:11px;color:var(--muted);margin-bottom:8px">' + (te.persons||1) + ' ' + personsLbl + ' · ' + ((te.device_keys||[]).length) + ' ' + devicesLbl + '</div>';
    h += '<div style="display:flex;gap:4px;flex-wrap:wrap">';
    h += '<button class="btn small" onclick="tenantsPreviewOne(\\u0027' + tid + '\\u0027)">📊 ' + previewLbl + '</button>';
    h += '<button class="btn small btn-accent" onclick="tenantsExportPdf(\\u0027' + tid + '\\u0027)">🧾 ' + pdfLbl + '</button>';
    h += '</div></div>';
  }});
  h += '</div>';
  root.innerHTML = h;
}}
function _tenantsCurrentQuery() {{
  const s = (document.getElementById('t-start')||{{}}).value || '';
  const e = (document.getElementById('t-end')||{{}}).value || '';
  const tm = (document.getElementById('t-tariff')||{{}}).value || '';
  const q = new URLSearchParams();
  if (s) q.set('period_start', s);
  if (e) q.set('period_end', e);
  if (tm) q.set('tariff_mode', tm);
  return {{qs: q.toString(), s: s, e: e, tariff_mode: tm}};
}}
function tenantsPreviewAll() {{ computeBills(); }}
function tenantsPreviewOne(tid) {{
  const q = _tenantsCurrentQuery();
  const el = document.getElementById('t-bills');
  _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.js.computing', 'Computing…') + '</p>');
  fetch(seaUrl('/api/tenants/bill?') + q.qs).then(function(r) {{ return r.json(); }}).then(function(d) {{
    if (!d.ok || !d.report) {{ el.innerHTML = '<p style="color:var(--red)">' + esc(d.error||t('web.lit.no_data','No data')) + '</p>'; return; }}
    const rep = d.report;
    const bills = (rep.bills || []).filter(function(b) {{ return (b.tenant.tenant_id || '') === tid; }});
    if (!bills.length) {{ el.innerHTML = '<p style="color:var(--muted)">' + t('web.lit.no_tenant_data','No data for this tenant in the selected period.') + '</p>'; return; }}
    let h = '<div style="font-size:12px;color:var(--muted);margin-bottom:6px">' + t('web.tenants.period', 'Period') + ': ' + esc(rep.period_start) + ' – ' + esc(rep.period_end) + '</div>';
    bills.forEach(function(b) {{
      h += _tenantsBillCardHtml(b);
    }});
    el.innerHTML = h;
  }}).catch(function(e) {{ el.innerHTML = '<p style="color:var(--red)">' + t('web.error_label', 'Error') + ': ' + e + '</p>'; }});
}}
function _tenantsBillCardHtml(b) {{
  let h = '<div class="card" style="margin-bottom:6px">';
  h += '<div style="font-weight:650;margin-bottom:4px">' + esc(b.tenant.name) + (b.tenant.unit ? ' (' + esc(b.tenant.unit) + ')' : '') + ' · ' + b.tenant.persons + ' ' + t('web.tenants.persons','pers.') + '</div>';
  h += '<table style="width:100%;font-size:11px;border-collapse:collapse">';
  h += '<tr style="border-bottom:1px solid var(--border);color:var(--muted)"><th style="text-align:left;padding:3px">' + t('web.tenants.item','Item') + '</th><th style="text-align:right">kWh</th><th style="text-align:right">€/kWh</th><th style="text-align:right">€</th></tr>';
  (b.line_items || []).forEach(function(li) {{
    var kwhCell = (li.kwh && li.kwh > 0) ? li.kwh.nf(1) : '–';
    var priceCell = (li.unit_price && li.unit_price > 0) ? li.unit_price.nf(4) : '–';
    h += '<tr style="border-bottom:1px solid var(--border)"><td style="padding:3px">' + esc(li.description) + '</td><td style="text-align:right">' + kwhCell + '</td><td style="text-align:right">' + priceCell + '</td><td style="text-align:right">' + li.amount.nf(2) + '</td></tr>';
  }});
  h += '<tr><td colspan="3" style="padding:3px;text-align:right;color:var(--muted)">' + t('web.tenants.net','Net') + '</td><td style="text-align:right">' + b.subtotal_net.nf(2) + '</td></tr>';
  h += '<tr><td colspan="3" style="padding:3px;text-align:right;color:var(--muted)">' + t('web.tenants.vat','VAT') + '</td><td style="text-align:right">' + b.vat_amount.nf(2) + '</td></tr>';
  h += '<tr style="font-weight:700"><td colspan="3" style="padding:3px;text-align:right">' + t('web.tenants.total_gross','Total gross') + '</td><td style="text-align:right">' + b.total_gross.nf(2) + '\u202f€</td></tr>';
  h += '</table></div>';
  return h;
}}
function _tenantsPdfBody(tid) {{
  const q = _tenantsCurrentQuery();
  return {{
    tenant_id: tid || 'all',
    period_start: q.s,
    period_end: q.e,
    tariff_mode: q.tariff_mode,
  }};
}}
function tenantsExportPdf(tid) {{
  if (!tid) return;
  _tenantsPostInvoice(_tenantsPdfBody(tid));
}}
function tenantsExportAllPdf() {{
  _tenantsPostInvoice(_tenantsPdfBody('all'));
}}
function _tenantsPostInvoice(body) {{
  const el = document.getElementById('t-bills');
  _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.js.generating_pdf', 'Generating PDF…') + '</p>');
  fetch(seaUrl('/api/tenants/invoice'), {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify(body)}})
    .then(function(r) {{ return r.json(); }})
    .then(function(d) {{
      if (!d.ok) {{ el.innerHTML = '<p style="color:var(--red)">' + esc(d.error||'?') + '</p>'; return; }}
      const files = d.files || [];
      if (!files.length) {{ el.innerHTML = '<p style="color:var(--muted)">' + t('web.tenants.no_invoice','No invoice produced (no consumption?).') + '</p>'; return; }}
      let h = '<div class="card" style="background:rgba(76,175,80,0.08);border-left:3px solid #4caf50">';
      h += '<div style="font-weight:650;margin-bottom:6px">✅ ' + t('web.tenants.invoices_generated', files.length === 1 ? '{{n}} invoice generated' : '{{n}} invoices generated', {{n: files.length}}) + '</div>';
      h += '<div style="font-size:11px;color:var(--muted);margin-bottom:8px">' + t('web.tenants.period','Period') + ': ' + esc(d.period_start || '?') + ' → ' + esc(d.period_end || '?') + '</div>';
      const grossLbl = t('web.tenants.gross_suffix','€ gross');
      const dlLbl = t('web.tenants.download','Download');
      files.forEach(function(f) {{
        const head = esc(f.tenant_name || f.name);
        const meta = (f.total_gross != null) ? (' · ' + Number(f.total_gross).nf(2) + '\u202f' + grossLbl) : '';
        h += '<div style="display:flex;justify-content:space-between;align-items:center;padding:6px 0;border-top:1px solid var(--border)">';
        h += '<div><div style="font-weight:600;font-size:12px">' + head + meta + '</div>';
        h += '<div style="font-size:10px;color:var(--muted)">' + esc(f.name) + '</div></div>';
        h += '<a class="btn small btn-accent" href="' + esc(seaUrl(f.url)) + '" download>⬇ ' + dlLbl + '</a>';
        h += '</div>';
      }});
      h += '</div>';
      el.innerHTML = h;
    }}).catch(function(e) {{ el.innerHTML = '<p style="color:var(--red)">' + t('web.error_label', 'Error') + ': ' + e + '</p>'; }});
}}
// Tenant editor functions removed in v16.41.0 — config now lives exclusively in
// Settings → Tenants (settings.html). Tenants tab is read-only invoice export.
function computeBills() {{
  const s = (document.getElementById('t-start')||{{}}).value || '';
  const e = (document.getElementById('t-end')||{{}}).value || '';
  const tm = (document.getElementById('t-tariff')||{{}}).value || '';
  const q = new URLSearchParams();
  if (s) q.set('period_start', s);
  if (e) q.set('period_end', e);
  if (tm) q.set('tariff_mode', tm);
  const el = document.getElementById('t-bills');
  _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.js.computing', 'Computing…') + '</p>');
  fetch(seaUrl('/api/tenants/bill?') + q.toString()).then(function(r) {{ return r.json(); }}).then(function(d) {{
    if (!d.ok || !d.report) {{ el.innerHTML = '<p style="color:var(--red)">' + esc(d.error||t('web.lit.no_data','No data')) + '</p>'; return; }}
    const rep = d.report;
    const tariffLabel = rep.tariff_mode === 'dynamic' ? '⚡ ' + t('web.tenants.tariff_dynamic','Dynamic') : '💲 ' + t('web.tenants.tariff_fixed','Fixed');
    const personsLbl = t('web.tenants.persons','pers.');
    const itemLbl = t('web.tenants.item','Item');
    const netLbl = t('web.tenants.net','Net');
    const vatLbl = t('web.tenants.vat','VAT');
    const totalLbl = t('web.tenants.total_gross','Total gross');
    let h = '<div style="font-size:12px;color:var(--muted);margin-bottom:6px">' + t('web.tenants.period','Period') + ': ' + esc(rep.period_start) + ' → ' + esc(rep.period_end)
      + ' · ' + tariffLabel + ' · ' + (rep.price_eur_per_kwh_net*100).nf(2) + '\u202fct/kWh'
      + ' · ' + t('web.tenants.base_fee_year','Base fee') + ': ' + (rep.base_fee_eur_per_year_net||0).nf(2) + '\u202f' + t('web.unit.eur_per_year','€/year')
      + ' · VAT ' + (rep.vat_rate_percent||19).nf(0) + '%'
      + ' · ' + t('web.tenants.total','Total') + ': ' + rep.total_kwh.nf(1) + '\u202fkWh · ' + rep.total_cost.nf(2) + '\u202f€</div>';
    (rep.bills || []).forEach(function(b) {{
      h += '<div class="card" style="margin-bottom:6px">';
      h += '<div style="font-weight:650;margin-bottom:4px">' + esc(b.tenant.name) + (b.tenant.unit ? ' (' + esc(b.tenant.unit) + ')' : '') + ' · ' + b.tenant.persons + ' ' + personsLbl + '</div>';
      h += '<table style="width:100%;font-size:11px;border-collapse:collapse">';
      h += '<tr style="border-bottom:1px solid var(--border);color:var(--muted)"><th style="text-align:left;padding:3px">' + itemLbl + '</th><th style="text-align:right">kWh</th><th style="text-align:right">€/kWh</th><th style="text-align:right">€</th></tr>';
      (b.line_items || []).forEach(function(li) {{
        var kwhCell = (li.kwh && li.kwh > 0) ? li.kwh.nf(1) : '–';
        var priceCell = (li.unit_price && li.unit_price > 0) ? li.unit_price.nf(4) : '–';
        h += '<tr style="border-bottom:1px solid var(--border)"><td style="padding:3px">' + esc(li.description) + '</td><td style="text-align:right">' + kwhCell + '</td><td style="text-align:right">' + priceCell + '</td><td style="text-align:right">' + li.amount.nf(2) + '</td></tr>';
      }});
      h += '<tr><td colspan="3" style="padding:3px;text-align:right;color:var(--muted)">' + netLbl + '</td><td style="text-align:right">' + b.subtotal_net.nf(2) + '</td></tr>';
      h += '<tr><td colspan="3" style="padding:3px;text-align:right;color:var(--muted)">' + vatLbl + '</td><td style="text-align:right">' + b.vat_amount.nf(2) + '</td></tr>';
      h += '<tr style="font-weight:700"><td colspan="3" style="padding:3px;text-align:right">' + totalLbl + '</td><td style="text-align:right">' + b.total_gross.nf(2) + '\u202f€</td></tr>';
      h += '</table>';
      h += '</div>';
    }});
    el.innerHTML = h;
  }}).catch(function(e) {{ el.innerHTML = '<p style="color:var(--red)">' + t('web.error_label', 'Error') + ': ' + e + '</p>'; }});
}}

function refreshSyncStatus() {{
  const el = document.getElementById('sync-status-panel');
  if (!el) return;
  fetch(seaUrl('/api/sync/status')).then(function(r) {{ return r.json(); }}).then(function(d) {{
    if (!d.ok) {{ el.textContent = t('web.js.status_unavailable', 'Status unavailable') + ': ' + (d.error || '?'); return; }}
    const devs = d.devices || [];
    if (!devs.length) {{ el.textContent = t('web.lit.no_devices','No devices configured'); return; }}
    const parts = devs.map(function(x) {{
      const ts = x.last_sync_ts ? seaFmt.dateTime(new Date(x.last_sync_ts*1000)) : t('web.js.never','never');
      return x.name + ': ' + ts;
    }});
    el.textContent = t('web.js.last_sync', 'Last sync') + ': ' + parts.join('  ·  ');
  }}).catch(function(e) {{ el.textContent = t('web.js.status_failed', 'Status fetch failed'); }});
}}

/* ──────────────────────────────────────────────
   DEVICE SETTINGS (order & visibility)
────────────────────────────────────────────── */
let _lsOrder = null;
let _lsHidden = null;

function _loadLsSettings() {{
  try {{ _lsOrder = JSON.parse(localStorage.getItem('device_order') || 'null'); }} catch(e) {{ _lsOrder = null; }}
  try {{ _lsHidden = JSON.parse(localStorage.getItem('hidden_devices') || '[]'); }} catch(e) {{ _lsHidden = []; }}
  if (!Array.isArray(_lsHidden)) _lsHidden = [];
}}

function _saveLsSettings() {{
  try {{ localStorage.setItem('device_order', JSON.stringify(_lsOrder)); }} catch(e) {{}}
  try {{ localStorage.setItem('hidden_devices', JSON.stringify(_lsHidden)); }} catch(e) {{}}
}}

function openLiveSettings() {{
  _loadLsSettings();
  const allKeys = DEVICES.map(function(d) {{ return d.key; }});
  const order = (_lsOrder && _lsOrder.length) ? _lsOrder.slice() : allKeys.slice();
  allKeys.forEach(function(k) {{ if (order.indexOf(k) === -1) order.push(k); }});
  _lsOrder = order;

  const list = document.getElementById('live-settings-list');
  list.innerHTML = '';
  order.forEach(function(key, idx) {{
    const dev = DEVICES.find(function(d) {{ return d.key === key; }});
    if (!dev) return;
    const visible = _lsHidden.indexOf(key) === -1;
    const row = document.createElement('div');
    row.className = 'settings-device-row';
    row.dataset.key = key;

    const cb = document.createElement('input');
    cb.type = 'checkbox';
    cb.className = 'toggle-vis';
    cb.checked = visible;
    (function(k) {{
      cb.addEventListener('change', function() {{ toggleDeviceVis(k); }});
    }})(key);

    const nameSpan = document.createElement('span');
    nameSpan.className = 'settings-device-name';
    nameSpan.textContent = dev.name || key;

    const upBtn = document.createElement('button');
    upBtn.className = 'settings-btn';
    upBtn.textContent = '\u25b2';
    if (idx > 0) {{
      (function(k) {{ upBtn.addEventListener('click', function() {{ moveDeviceUp(k); }}); }})(key);
    }} else {{
      upBtn.disabled = true;
    }}

    const dnBtn = document.createElement('button');
    dnBtn.className = 'settings-btn';
    dnBtn.textContent = '\u25bc';
    if (idx < order.length - 1) {{
      (function(k) {{ dnBtn.addEventListener('click', function() {{ moveDeviceDown(k); }}); }})(key);
    }} else {{
      dnBtn.disabled = true;
    }}

    row.appendChild(cb);
    row.appendChild(nameSpan);
    row.appendChild(upBtn);
    row.appendChild(dnBtn);
    list.appendChild(row);
  }});

  document.getElementById('live-settings-modal').classList.add('open');
}}

function closeLiveSettings() {{
  document.getElementById('live-settings-modal').classList.remove('open');
  _loadLsSettings();
}}

// Widget helper: show server address + copy script
(function() {{
  var addrEl = document.getElementById('widget-addr');
  if (addrEl) addrEl.textContent = location.host;
}})();
async function copyWidgetScript() {{
  try {{
    const r = await fetch(seaUrl('/widget.js'));
    const txt = await r.text();
    await navigator.clipboard.writeText(txt);
    var msg = document.getElementById('widget-copy-msg');
    if (msg) {{ msg.style.display = 'block'; setTimeout(function(){{ msg.style.display='none'; }}, 2000); }}
  }} catch(e) {{
    // Fallback: open in new tab
    window.open(seaUrl('/widget.js'), '_blank');
  }}
}}

function toggleDeviceVis(key) {{
  const idx = _lsHidden.indexOf(key);
  if (idx === -1) _lsHidden.push(key);
  else _lsHidden.splice(idx, 1);
  _saveLsSettings();
}}

function moveDeviceUp(key) {{
  const idx = _lsOrder.indexOf(key);
  if (idx <= 0) return;
  _lsOrder.splice(idx - 1, 0, _lsOrder.splice(idx, 1)[0]);
  _saveLsSettings();
  openLiveSettings();
}}

function moveDeviceDown(key) {{
  const idx = _lsOrder.indexOf(key);
  if (idx === -1 || idx >= _lsOrder.length - 1) return;
  _lsOrder.splice(idx + 1, 0, _lsOrder.splice(idx, 1)[0]);
  _saveLsSettings();
  openLiveSettings();
}}

/* ──────────────────────────────────────────────
   LIVE TAB
────────────────────────────────────────────── */
function pwrClass(w) {{
  if (w < 100) return 'pwr-low';
  if (w < 500) return 'pwr-med';
  return 'pwr-high';
}}
function fmt(v, dec, unit) {{
  if (v === null || v === undefined || isNaN(v)) return '—';
  // Card values: a THIN space (U+2009) between number and unit. Unlike the
  // no-break variant it may wrap in a narrow card, so a long figure drops its
  // unit to the next line instead of running over the neighbour.
  return v.nf(dec) + (unit ? '\u202f' + unit : '');
}}
// Direction colour for the PV/battery tiles: green = producing / charging,
// red = discharging. PV is always green; other devices keep the default colour.
// Colour by flow role: PV always green (produces); battery green charging /
// red discharging; grid ("Netz") green when exporting (power < 0 = einspeisen) /
// red when importing (>= 0 = beziehen).
function _flowCol(role, val) {{
  if (role === 'pv') return '#22c55e';
  if (role === 'battery') return (val >= 0 ? '#22c55e' : '#ef4444');
  if (role === 'grid') return (val < 0 ? '#22c55e' : '#ef4444');
  return '';
}}

// key -> flow_role, kept in sync from every /api/state poll so loadHistory (which
// only has /api/history keys) can colour the main power sparkline correctly.
const flowRole = {{}};

// Arguments for the main power sparkline given the device's flow role. Grid
// keeps its raw sign — export (negative W) draws BELOW the zero line and is
// coloured GREEN, import (positive W) draws above and is RED ('invert' sign
// mode). Battery uses the normal ≥0-green / <0-red colouring.
function _sparkArgs(key, buf) {{
  const role = flowRole[key] || '';
  const vals = wndVals(buf, 'w');
  if (role === 'pv') return {{vals: vals, color: '#22c55e', sign: false}};
  if (role === 'battery') return {{vals: vals, color: null, sign: true}};
  if (role === 'grid') return {{vals: vals, color: null, sign: 'invert'}};
  // Tenant: colour the curve by solar share over time (green = PV-covered,
  // red = drawn from the grid), when the source share is available per point.
  const hasShare = buf && buf.some(function(p) {{ return p && p.ss != null; }});
  if (hasShare) return {{vals: vals, color: null, sign: false, share: wndVals(buf, 'ss')}};
  return {{vals: vals, color: null, sign: false}};
}}

// Display value for a device's power tile. Grid and battery show the SIGNED
// value; PV shows magnitude (always ≥0 anyway, direction is obvious). Battery
// sign is charge + / discharge − (battery: discharge is negative, charge positive).
function _pwrVal(d) {{
  if (d.flow_role === 'grid') return d.power_w;
  if (d.flow_role === 'battery') return d.power_w;
  const c = _flowCol(d.flow_role, d.power_w);
  return c ? Math.abs(d.power_w) : d.power_w;
}}
// Formatted power string incl. unit. Battery gets an explicit leading + on
// charge so charge (+) / discharge (−) reads unmistakably on the tile.
function _pwrText(d) {{
  // A device that stopped answering has no current power — its last reading
  // is old, and a made-up 0 W would look like a device that is simply off.
  // Same while it has not answered since the start (reading from the cache).
  if (d && (d.offline || d.waiting)) return '\u2014';
  // Battery: discharge shows a leading '−' (negative value); charge shows the
  // plain number (no '+') — direction is already conveyed by the tile colour.
  const v = _pwrVal(d);
  return fmt(v, 0) + '\u202fW';
}}

// Inner HTML of the kWh meta line. Battery shows today's energy IN (charged,
// green ↓) and OUT (discharged, red ↑) separately; everything else the single
// direction-coloured today figure.
function _kwhInner(d) {{
  if (d.flow_role === 'battery') {{
    return '<span style="color:#22c55e;font-weight:600">↓ ' + fmt(d.today_in_kwh || 0, 2) + '</span> \xb7 ' +
           '<span style="color:#ef4444;font-weight:600">↑ ' + fmt(d.today_out_kwh || 0, 2) + '</span> ' +
           '<span style="color:var(--muted)">kWh</span>';
  }}
  if (d.flow_role === 'grid') {{
    // Signed net today: negative = net feed-in (green), positive = net draw (red).
    const gc = _flowCol('grid', d.today_kwh);
    return '<span style="color:' + gc + ';font-weight:600">' + fmt(d.today_kwh, 3) + '\u202fkWh</span>';
  }}
  const c = _flowCol(d.flow_role, d.power_w);
  return '<span' + (c ? ' style="color:' + c + ';font-weight:600"' : '') + '>' + fmt(Math.abs(d.today_kwh), 3) + '\u202fkWh</span>';
}}

function initTimescaleBtns() {{
  const wrap = document.getElementById('live-timescale');
  if (!wrap || wrap.children.length) return;
  const _um = t('web.unit.min','min'), _uh = t('web.unit.h','h');
  const scales = [{{l:'1'+_um,s:60}},{{l:'5'+_um,s:300}},{{l:'15'+_um,s:900}},{{l:'30'+_um,s:1800}},{{l:'1'+_uh,s:3600}},{{l:'2'+_uh,s:7200}}];
  scales.forEach(function(sc) {{
    const btn = document.createElement('button');
    btn.className = 'btn btn-sm' + (liveWindowSec === sc.s ? ' btn-accent' : '');
    btn.textContent = sc.l;
    btn.dataset.sec = sc.s;
    btn.addEventListener('click', function() {{
      liveWindowSec = sc.s;
      wrap.querySelectorAll('.btn').forEach(function(b) {{
        b.className = 'btn btn-sm' + (parseInt(b.dataset.sec) === liveWindowSec ? ' btn-accent' : '');
      }});
      if (!frozen) tick(false);
    }});
    wrap.appendChild(btn);
  }});
}}
let _historyLoaded = false;
let _historyLoading = false;
async function loadHistory() {{
  // Latch as loaded only once the server actually returned history. After the
  // browser was closed / the client was offline, the first fetch on reconnect
  // can come back empty/failed (analyzer still spinning up); latching eagerly
  // used to strand the 2 h sparkline history until a manual raw/net toggle. Now
  // we retry (tick() re-invokes) until real data arrives. _historyLoading guards
  // against concurrent fetches.
  if (_historyLoaded || _historyLoading) return;
  _historyLoading = true;
  try {{
    const r = await fetch(seaUrl('/api/history') + (_rawView ? '?raw=1' : ''));
    if (!r.ok) return;
    const data = await r.json();
    const hist = data.history || {{}};
    let _hasHist = false;
    for (const _hk in hist) {{ if ((hist[_hk] || []).length) {{ _hasHist = true; break; }} }}
    if (_hasHist) _historyLoaded = true;  // only latch on real data
    for (const key in hist) {{
      if (!sparkData[key]) sparkData[key] = [];
      // Merge server history with client buffer, dedupe by timestamp,
      // keep within MAX_HIST_PTS.
      const byTs = {{}};
      hist[key].forEach(function(p) {{ if (p && p.ts) byTs[p.ts] = p; }});
      sparkData[key].forEach(function(p) {{ if (p && p.ts) byTs[p.ts] = p; }});
      const merged = Object.values(byTs).sort(function(a,b) {{ return a.ts - b.ts; }});
      sparkData[key] = merged.slice(-MAX_HIST_PTS);
    }}
    // Redraw sparklines if cards are already in the DOM
    const grid = document.getElementById('live-grid');
    if (grid && grid.children.length > 0) {{
      for (const key in sparkData) {{
        const buf = sparkData[key];
        if (!buf || !buf.length) continue;
        const bt = wndTimes(buf);
        const sp = document.getElementById('sp-' + key);
        if (sp) {{ const sa = _sparkArgs(key, buf); drawSparkline(sp, sa.vals, sa.color, false, sa.sign, bt, sa.share); }}
        const spv = document.getElementById('sp-v-' + key);
        if (spv) drawSparkline(spv, wndVals(buf, 'v'), '#f59e0b', true, false, bt);
        const spa = document.getElementById('sp-a-' + key);
        if (spa) drawSparkline(spa, wndVals(buf, 'a'), '#10b981', true, false, bt);
        const spq = document.getElementById('sp-q-' + key);
        if (spq) drawSparkline(spq, wndVals(buf, 'q'), '#ef4444', true, false, bt);
        const spin = document.getElementById('sp-in-' + key);
        if (spin) drawSparkline(spin, wndVals(buf, 'i_n'), '#a855f7', true, false, bt);
        const sphz = document.getElementById('sp-hz-' + key);
        if (sphz) drawSparkline(sphz, wndVals(buf, 'hz'), '#06b6d4', true, false, bt);
      }}
    }}
  }} catch(e) {{ /* silent */ }} finally {{ _historyLoading = false; }}
}}
/* ── Persistent live polling ──────────────────────────────────────────
   /api/state is polled in the background regardless of which pane is
   active. The Live grid is only re-rendered when currentPane === 'live',
   but every successful poll dispatches a `sea-live` CustomEvent so any
   pane can keep its own live elements in sync without doing its own
   /api/state fetches. Combined with TAB_LIVE_REFRESH below this means
   anything that updates in the Live tab also updates everywhere else. */
let _liveLatest = null;
function startLive() {{
  // Live-tab specific one-shot init: timescale buttons, history fetch.
  initTimescaleBtns();
  if (!_historyLoaded) loadHistory();
  // Re-render immediately from cached data so the grid isn't blank.
  if (_liveLatest) renderLive(_liveLatest, true);
  else tick(true);
  var _fb = document.getElementById('btn-freeze');
  if (_fb) {{
    _fb.removeEventListener('click', toggleFreeze);
    _fb.addEventListener('click', toggleFreeze);
  }}
}}
function stopLive() {{
  // No-op: the persistent timer keeps running. We invalidate the history
  // cache so the next time the Live tab is opened the server window is
  // refetched (otherwise sparklines look "reset" after liveWindowSec).
  _historyLoaded = false;
}}
function startLivePolling() {{
  if (liveTimer) return;
  liveTimer = setInterval(function() {{ if (!frozen) tick(false); }}, REFRESH_MS);
}}
function toggleFreeze() {{
  frozen = !frozen;
  var _fb = document.getElementById('btn-freeze');
  if (_fb) _fb.textContent = frozen ? '▶' : '⏸';
}}

// Net "meter behind meter" display: default shows parents net of children
// wired behind them; the Σ toggle switches to raw/gross (?raw=1 → server sends
// everything). Persisted per browser; the button only appears once a device is
// configured with net-display (or while raw is active).
var _rawView = (function(){{ try {{ return localStorage.getItem('sea_raw_view') === '1'; }} catch(e){{ return false; }} }})();
function _updateRawBtn(data) {{
  var b = document.getElementById('btn-raw');
  if (!b) return;
  var hasNet = _rawView;
  try {{
    var ds = (data && data.devices) || [];
    for (var i = 0; i < ds.length; i++) {{
      if (ds[i] && ds[i].net_of_children && ds[i].net_of_children.length) {{ hasNet = true; break; }}
    }}
  }} catch(e){{}}
  b.style.display = hasNet ? 'inline-flex' : 'none';
  b.style.alignItems = 'center';
  b.style.padding = '2px 9px';
  b.style.fontSize = '11px';
  b.style.fontWeight = '700';
  b.style.borderRadius = '999px';
  b.style.cursor = 'pointer';
  b.style.whiteSpace = 'nowrap';
  if (_rawView) {{
    b.textContent = t('web.raw_badge_gross', 'Brutto');
    b.style.background = 'transparent';
    b.style.color = 'var(--muted)';
    b.style.border = '1px solid var(--border)';
    b.title = t('web.raw_on', 'Rohdaten (brutto) werden gezeigt — klicken für Netto-Ansicht');
  }} else {{
    b.textContent = t('web.raw_badge_net', 'Netto ✓');
    b.style.background = 'var(--accent)';
    b.style.color = '#fff';
    b.style.border = '1px solid var(--accent)';
    b.title = t('web.raw_off', 'Netto-Ansicht aktiv (Zähler-hinter-Zähler abgezogen) — klicken für Rohdaten');
  }}
}}
function toggleRawView() {{
  _rawView = !_rawView;
  try {{ localStorage.setItem('sea_raw_view', _rawView ? '1' : '0'); }} catch(e){{}}
  // Sparklines/history come from /api/history — clear the buffer and reload so
  // the curves switch net<->gross together with the tiles (no mixed points).
  try {{ for (var k in sparkData) delete sparkData[k]; }} catch(e){{}}
  _historyLoaded = false;
  loadHistory();
  tick(true);
  // Single control: also drive the embedded Plots iframe (its own checkbox is
  // hidden when embedded, so this pill is the one switch for Live + Plots).
  try {{
    var _pf = document.getElementById('plots-frame');
    if (_pf && _pf.contentWindow && _pf.contentWindow.__setPlotsRaw) _pf.contentWindow.__setPlotsRaw(_rawView);
  }} catch(e){{}}
  // The heatmap and the energy-flow (sankey) also net meter-behind-meter —
  // reload whichever is the open pane so it switches net<->gross with the pill.
  try {{
    if (currentPane === 'heatmap' && typeof loadHeatmap === 'function') loadHeatmap();
    else if (currentPane === 'sankey' && typeof loadSankey === 'function') loadSankey();
  }} catch(e){{}}
}}
async function tick(first) {{
  try {{
    const r = await fetch(seaUrl('/api/state') + (_rawView ? '?raw=1' : ''));
    if (!r.ok) return;
    const data = await r.json();
    _liveLatest = data;
    _updateRawBtn(data);
    if (!_historyLoaded) loadHistory();  // self-heal: retry until 2 h history arrives
    if (currentPane === 'live') renderLive(data, first);
    // Always update the live timestamp in the header (visible on the Live
    // pane only, but harmless to set when hidden).
    const stamp = document.getElementById('live-stamp');
    if (stamp) stamp.textContent = seaFmt.timeSec(new Date());
    // Notify all panes that fresh live data is available so they can
    // patch their own DOM elements without doing extra fetches.
    try {{
      window.dispatchEvent(new CustomEvent('sea-live', {{detail: data}}));
    }} catch(e) {{}}
  }} catch(e) {{
    // silent retry
  }}
}}

/* ── Update check banner ──────────────────────────────────────────────
   Polls /api/updates/cached (background-thread result, no network call)
   on startup and every 30 minutes. When a newer GitHub release is
   detected, shows a banner at the top of the Live pane. Clicking it
   jumps directly to the Updates section on the settings page. */
function goToUpdates() {{
  window.location.href = seaUrl('/settings#sec-updates');
}}
async function checkForUpdateBanner() {{
  try {{
    const r = await fetch(seaUrl('/api/updates/cached'), {{ cache: 'no-store' }});
    if (!r.ok) return;
    const j = await r.json();
    const banner = document.getElementById('update-banner');
    if (!banner) return;
    if (j && j.has_update && j.latest_tag) {{
      const tag = document.getElementById('update-banner-tag');
      if (tag) tag.textContent = 'v' + String(j.latest_tag).replace(/^v/i, '');
      banner.style.display = 'block';
    }} else {{
      banner.style.display = 'none';
    }}
  }} catch(e) {{ /* silent */ }}
}}
let _updateBannerTimer = null;
function startUpdateBannerPolling() {{
  if (_updateBannerTimer) return;
  // First check after 8s (background thread checks GitHub after 5s).
  setTimeout(checkForUpdateBanner, 8000);
  // Re-poll every 60s so the banner appears promptly.
  _updateBannerTimer = setInterval(checkForUpdateBanner, 60 * 1000);
}}

/* ── Per-tab periodic refresh ─────────────────────────────────────────
   Each entry maps a pane id to a refresh interval in ms. While that
   pane is active and not frozen, the corresponding load function is
   re-invoked at the configured cadence so aggregated views (which can't
   be patched cheaply via sea-live) stay current.

   Only tabs that actually display values which change live (current
   power, today kWh / €, etc.) are listed. Purely historical tabs like
   heatmap, compare, anomalies, forecast, tariff, ev_log, weather and
   smart_sched are NOT refreshed because there is nothing to update.
   The CO₂ tab has its own _co2LiveTimer (1s) and is excluded too. */
const TAB_LIVE_REFRESH = {{
  costs: 30000,
  solar: 5000,
  standby: 5000,
  sankey: 10000,
  battery: 5000,
  goals: 10000,
  nilm: 15000,
  heatmap: 30000,
}};
let _tabRefreshTimer = null;
function _runTabRefresh(pane) {{
  if (currentPane !== pane || frozen) return;
  // Suppress the "Loading…" spinner during periodic refreshes so users
  // don't see a flash every few seconds.
  _quietRefresh = true;
  try {{
    if (pane === 'costs')        loadCosts();
    else if (pane === 'solar')   {{ try {{ loadSolar(typeof solarPeriod !== 'undefined' ? solarPeriod : 'month'); }} catch(e) {{}} }}
    else if (pane === 'standby') loadStandby();
    else if (pane === 'device')  loadDeviceSheet();
    else if (pane === 'sankey')  {{ if (_sankeyPeriod !== 'now') loadSankey(); }}  // "now" runs its own 5-s chain
    else if (pane === 'battery') {{ if (typeof loadBattery === 'function') loadBattery(); }}
    else if (pane === 'goals')   {{ if (typeof loadGoals === 'function') loadGoals(); }}
    else if (pane === 'nilm')    loadNilm();
    else if (pane === 'heatmap') {{ if (typeof loadHeatmap === 'function') loadHeatmap(); }}
  }} finally {{
    // Reset on next tick so the load function (which is async) has finished
    // its synchronous spinner-skip path before we re-enable it for manual loads.
    setTimeout(function() {{ _quietRefresh = false; }}, 0);
  }}
}}
/* ── The "Right now" panel ────────────────────────────────────────────────
   Clicking the live hero opens a summary that pulls the one line worth
   knowing out of every other tab.  It is built from PROVIDERS: each one is
   handed whatever payloads this installation actually serves and returns a
   card, or null when it has nothing to say.  A house with PV and a battery
   therefore shows more cards than one without — with no per-installation
   branch anywhere in the code. */
var _insightsOpen = false;
var _insightsData = {{}};
var _insightsFeat = null;
var _insightsFeatBusy = false;
var _insightInFlight = {{}}; // per source, never one lock for the batch
var _insightSettled = false;
var _insightCache = {{}};   // last good payload per source
var _insightAge = {{}};     // when it arrived
var _insightCost = {{}};    // how long it took last time
var _insightsTimer = null;

try {{ _insightsOpen = localStorage.getItem('sea_insights') === '1'; }} catch(e) {{}}

/* endpoint → the feature key that must be on for it to exist at all.
   null = always available. */
var _INSIGHT_SOURCES = {{
  costs: null, standby: null, sankey: null,
  solar: 'solar', battery: 'battery', co2: 'co2',
  anomalies: 'anomalies', forecast: 'forecast', goals: 'goals', advisor: 'advisor'
}};

function _iCard(o) {{
  /* data-tab instead of an inline handler: no quoting to get wrong, and the
     listener is bound once per render. */
  return '<button type="button" class="li-card' + (o.tone ? ' li-' + o.tone : '') + '"' +
    (o.tab ? ' data-tab="' + esc(o.tab) + '"' : ' disabled') + '>' +
    '<span class="li-ico" aria-hidden="true">' + o.icon + '</span>' +
    '<span class="li-body"><span class="li-label">' + esc(o.label) + '</span>' +
    '<span class="li-value">' + o.value + '</span>' +
    (o.sub ? '<span class="li-sub">' + esc(o.sub) + '</span>' : '') +
    '</span></button>';
}}
function _iNum(v, d) {{ var n = Number(v); return isFinite(n) ? n.nf(d === undefined ? 1 : d) : null; }}

var _INSIGHT_PROVIDERS = [
  /* Where the power is coming from right now. Always available. */
  {{ id: 'grid', build: function(c) {{
      var st = c.state; if (!st || !st.devices) return null;
      var w = 0, i;
      for (i = 0; i < st.devices.length; i++) {{
        var d = st.devices[i];
        if (d.parent && String(d.parent)) continue;      // sub-meters are inside their parent
        w += Number(d.power_w || 0);
      }}
      /* The HOUSEHOLD's share, not the tenant's (that one has its own card
         below). And it arrives as a fraction 0..1 — printing it straight gave
         "1 % from the roof" for a house running three quarters on solar. */
      var share = Number(st.solar_share_home);
      var sub = isFinite(share) && share > 0
        ? t('insight.grid.share', '{{p}}% from the roof')
            .replace('{{p}}', Math.round(share * 100))
        : t('insight.grid.all', 'all from the grid');
      return {{ icon: '⚡', label: t('insight.grid.label', 'Drawing now'),
               value: Math.round(w) + '\u202fW', sub: sub, tab: 'sankey',
               tone: w > 3000 ? 'warn' : '' }};
    }}}},
  /* Photovoltaics — only where a PV meter is actually configured. */
  {{ id: 'pv', build: function(c) {{
      var s = c.solar; if (!s || s.configured === false) return null;
      /* 🔴 The instantaneous value comes from the LIVE meter, the same source
         the PV strip below draws. It used to be summed out of /api/solar's
         device list — which carries the house, the grid and the tenant, but
         NOT the PV meter, and no power field on any of them. The sum was
         therefore always 0, and the card sat next to a strip showing 1.2 kW. */
      var pv = 0, i;
      var lv = (c.state && c.state.devices) || [];
      for (i = 0; i < lv.length; i++) {{
        if (String(lv[i].flow_role || '') === 'pv') pv += Number(lv[i].power_w || 0);
      }}
      if (!pv) {{
        var dv = s.devices || [];
        for (i = 0; i < dv.length; i++) pv += Number(dv[i].pv_w || dv[i].power_w || 0);
      }}
      var sk = c.sankey || {{}};
      var prod = Number(sk.pv_production_kwh || 0);
      if (!pv && !prod) return null;
      var self = Number(sk.self_consumption_kwh || 0);
      var sub = prod > 0
        ? t('insight.pv.self', '{{p}}% self-used').replace('{{p}}', (100 * self / prod).nf(0))
        : '';
      return {{ icon: '☀️', label: t('insight.pv.label', 'PV now'),
               value: pv >= 1000 ? (pv / 1000).nf(2) + '\u202fkW' : Math.round(pv) + '\u202fW',
               sub: sub, tab: 'solar', tone: 'good' }};
    }}}},
  /* Tenant circuit — its own card, because its green share is a DIFFERENT
     quantity from the household's: a tenant is served last and never touches
     the battery, so it is only green while the property actually exports.
     Shown only where a tenant is configured. */
  {{ id: 'tenant', build: function(c) {{
      var st = c.state; if (!st || !st.devices) return null;
      var share = Number(st.solar_share_now);
      var w = 0, seen = false, i;
      for (i = 0; i < st.devices.length; i++) {{
        if (st.devices[i].is_tenant) {{ seen = true; w += Number(st.devices[i].power_w || 0); }}
      }}
      if (!seen || !isFinite(share)) return null;
      var pct = Math.round(share * 100);
      return {{ icon: '🏠', label: t('insight.tenant.label', 'Tenant, solar'),
               value: pct + ' %',
               sub: pct > 0 ? t('insight.tenant.surplus', 'from export surplus')
                            : t('insight.tenant.grid', 'grid — nothing left over'),
               tab: 'tenants', tone: pct >= 50 ? 'good' : '' }};
    }}}},
  /* Home battery — only where one is configured and has a capacity. */
  {{ id: 'battery', build: function(c) {{
      var b = c.battery && c.battery.data; if (!b || !Number(b.capacity_kwh)) return null;
      var soc = Number(b.soc_pct || 0), pw = Number(b.power_w || 0);
      var mode = b.mode === 'charging' ? t('battery.mode.charging', 'Charging')
               : b.mode === 'discharging' ? t('battery.mode.discharging', 'Discharging')
               : t('battery.mode.idle', 'Idle');
      var sub = mode, h;
      if (b.mode === 'charging' && pw > 50) {{
        h = (Number(b.capacity_kwh) * (100 - soc) / 100) / (pw / 1000);
        sub = mode + ' · ' + t('insight.bat.full', 'full in {{h}}').replace('{{h}}', _iDur(h));
      }} else if (b.mode === 'discharging' && pw < -50) {{
        h = (Number(b.capacity_kwh) * soc / 100) / (Math.abs(pw) / 1000);
        sub = mode + ' · ' + t('insight.bat.empty', 'lasts {{h}}').replace('{{h}}', _iDur(h));
      }}
      return {{ icon: '🔋', label: t('insight.bat.label', 'Battery'),
               value: soc.nf(0) + '\u202f%', sub: sub, tab: 'battery',
               tone: soc < 15 ? 'warn' : 'good' }};
    }}}},
  /* Today in money — the number people actually check. */
  {{ id: 'today', build: function(c) {{
      var s = c.costs && c.costs.summary; if (!s) return null;
      if (!Number(s.today_kwh) && !Number(s.today_eur)) return null;
      return {{ icon: '💶', label: t('insight.today.label', 'Today'),
               value: fmt(s.today_eur, 2, '€'),
               sub: fmt(s.today_kwh, 2, 'kWh'), tab: 'costs' }};
    }}}},
  /* Where the month is heading. */
  {{ id: 'month', build: function(c) {{
      var s = c.costs && c.costs.summary; if (!s || !Number(s.proj_eur)) return null;
      var last = Number(s.last_month_eur || 0), proj = Number(s.proj_eur);
      var sub = last > 0
        ? t('insight.month.vs', 'vs last month {{v}}').replace('{{v}}', (proj >= last ? '+' : '') +
            (100 * (proj - last) / last).nf(0) + '\u202f%')
        : t('insight.month.sub', 'projection');
      return {{ icon: '📈', label: t('insight.month.label', 'This month'),
               value: fmt(proj, 2, '€'), sub: sub, tab: 'costs',
               tone: last > 0 && proj > last * 1.1 ? 'warn' : '' }};
    }}}},
  /* Grid carbon intensity right now. */
  {{ id: 'co2', build: function(c) {{
      var g = c.co2; if (!g || !Number(g.current_intensity)) return null;
      var v = Number(g.current_intensity), dirty = Number(g.dirty_threshold || 400);
      return {{ icon: '🌍', label: t('insight.co2.label', 'Grid mix'),
               value: v.nf(0) + '\u202fg/kWh',
               sub: v <= dirty * 0.6 ? t('insight.co2.clean', 'clean — good time')
                  : v >= dirty ? t('insight.co2.dirty', 'dirty — better later')
                  : t('insight.co2.mid', 'average'),
               tab: 'co2', tone: v >= dirty ? 'warn' : (v <= dirty * 0.6 ? 'good' : '') }};
    }}}},
  /* Anything the anomaly detector has open. */
  {{ id: 'anomalies', build: function(c) {{
      var a = c.anomalies; if (!a || a.enabled === false) return null;
      var n = Number(a.total_count || 0);
      if (!n) return null;
      var ev = (a.events || [])[0] || {{}};
      return {{ icon: '🔍', label: t('insight.anom.label', 'Anomalies'),
               value: String(n),
               sub: ev.device_name || ev.device || '', tab: 'anomalies', tone: 'warn' }};
    }}}},
  /* What standing-by costs per year — the classic hidden bill. */
  {{ id: 'standby', build: function(c) {{
      var s = c.standby; if (!s) return null;
      var eur = Number(s.total_annual_standby_cost || 0);
      if (eur < 1) return null;
      return {{ icon: '🔌', label: t('insight.standby.label', 'Standby'),
               value: fmt(eur, 0, '€') + '/a',
               sub: fmt(s.total_annual_standby_kwh, 0, 'kWh') + '/a', tab: 'standby',
               tone: eur > 60 ? 'warn' : '' }};
    }}}},
  /* Progress against the daily goal, where goals are used. */
  {{ id: 'goals', build: function(c) {{
      var g = c.goals && c.goals.data; if (!g) return null;
      var tgt = Number(g.daily_target_kwh || 0); if (!tgt) return null;
      var streak = (g.streak || {{}}).current_days;
      var mg = g.monthly_goal || {{}};
      if (!mg.target_kwh) return null;   // no goal: no percentage of one
      var pct = Number(mg.progress_pct || 0);
      return {{ icon: '🏆', label: t('insight.goals.label', 'Monthly goal'),
               value: pct.nf(0) + '\u202f%',
               sub: streak ? t('insight.goals.streak', '{{n}} days in a row').replace('{{n}}', streak) : '',
               tab: 'goals', tone: pct > 100 ? 'warn' : 'good' }};
    }}}},
  /* The advisor's best single tip, when it found one worth money. */
  {{ id: 'advisor', build: function(c) {{
      var a = c.advisor && c.advisor.data; if (!a) return null;
      var tips = a.tips || []; if (!tips.length) return null;
      var top = tips[0], save = Number(a.total_savings_potential_eur || top.savings_eur || 0);
      if (!(save > 0)) return null;
      return {{ icon: '🤖', label: t('insight.advisor.label', 'Savings potential'),
               value: fmt(save, 0, '€') + '/a',
               sub: top.title || top.text || '', tab: 'advisor' }};
    }}}},
  /* Where the next month is heading, from the trend. */
  {{ id: 'forecast', build: function(c) {{
      var f = c.forecast; if (!f || !Number(f.forecast_next_month_kwh)) return null;
      return {{ icon: '📉', label: t('insight.fc.label', 'Next month'),
               value: fmt(f.forecast_next_month_kwh, 0, 'kWh'),
               sub: Number(f.forecast_next_month_cost) ? fmt(f.forecast_next_month_cost, 2, '€') : '',
               tab: 'forecast' }};
    }}}},
  /* Phase balance — three-phase houses only, and only when it is off. */
  {{ id: 'phases', build: function(c) {{
      var st = c.state; if (!st || !st.devices) return null;
      var worst = null, i, j;
      for (i = 0; i < st.devices.length; i++) {{
        var ph = st.devices[i].phases;
        if (!ph || ph.length < 3) continue;
        var vals = [], sum = 0;
        for (j = 0; j < ph.length; j++) {{ var p = Number(ph[j].power_w || 0); vals.push(p); sum += p; }}
        if (sum < 300) continue;
        var mx = Math.max.apply(null, vals), mn = Math.min.apply(null, vals);
        var spread = sum > 0 ? (mx - mn) / (sum / vals.length) : 0;
        if (!worst || spread > worst.spread) worst = {{ spread: spread, name: st.devices[i].name, d: mx - mn }};
      }}
      if (!worst || worst.spread < 0.6) return null;
      return {{ icon: '⚖️', label: t('insight.phase.label', 'Phases'),
               value: 'Δ ' + Math.round(worst.d) + '\u202fW',
               sub: worst.name || '', tab: 'live', tone: 'warn' }};
    }}}}
];

function _iDur(h) {{
  if (!isFinite(h) || h <= 0) return '–';
  if (h < 1) return Math.round(h * 60) + ' ' + t('web.unit.min','min');
  var hh = Math.floor(h), mm = Math.round((h - hh) * 60);
  return hh + ':' + (mm < 10 ? '0' : '') + mm + ' ' + t('web.unit.h','h');
}}

function toggleInsights(force) {{
  var el = document.getElementById('live-insights');
  if (!el) return;
  _insightsOpen = (force === undefined) ? !_insightsOpen : !!force;
  try {{ localStorage.setItem('sea_insights', _insightsOpen ? '1' : '0'); }} catch(e) {{}}
  el.hidden = !_insightsOpen;
  var hero = document.getElementById('au-hero');
  if (hero) hero.setAttribute('aria-expanded', _insightsOpen ? 'true' : 'false');
  document.querySelectorAll('.li-chev').forEach(function(c) {{
    c.classList.toggle('open', _insightsOpen);
  }});
  if (_insightsOpen) {{ loadInsights(); startInsightsRefresh(); }}
  else stopInsightsRefresh();
}}
function startInsightsRefresh() {{
  stopInsightsRefresh();
  _insightsTimer = setInterval(function() {{
    if (_insightsOpen && currentPane === 'live' && !frozen) loadInsights();
  }}, 15000);
}}
function stopInsightsRefresh() {{
  if (_insightsTimer) {{ clearInterval(_insightsTimer); _insightsTimer = null; }}
}}

async function loadInsights() {{
  var el = document.getElementById('live-insights');
  if (!el) return;
  if (!_insightsFeat) {{
    if (_insightsFeatBusy) return;
    _insightsFeatBusy = true;
    try {{
      var rc = await fetch(seaUrl('/api/config'));
      _insightsFeat = (await rc.json()).features || {{}};
    }} catch(e) {{ _insightsFeat = {{}}; }}
    finally {{ _insightsFeatBusy = false; }}
  }}
  /* Paint from what we already have, then let each source fill in as it
     arrives.  Waiting for all of them means waiting for the slowest: on a real
     installation /api/battery answers in ~10s with a 180 KB payload (it
     carries a full SoC history for four numbers) while the demo needs 0.1s.
     Gathering them first left the panel empty for that whole time. */
  var ctx = {{ state: _liveLatest }};
  var k;
  for (k in _insightCache) ctx[k] = _insightCache[k];   // keep what we know
  _insightsData = ctx;
  renderInsights(ctx, el, _insightSettled);

  /* 🔴 In flight is tracked PER SOURCE.  A single lock around the whole batch
     means one source that never answers stops the panel refreshing at all —
     the opposite of what the guard is for. */
  var now = Date.now();
  var queue = [];
  Object.keys(_INSIGHT_SOURCES).forEach(function(name) {{
    var need = _INSIGHT_SOURCES[name];
    if (need && !_insightsFeat[need]) return;      // feature off → not asked
    if (_insightInFlight[name]) return;            // still waiting for the last one
    /* Self-tuning cadence: a source that answered slowly last time is
       expensive, so it is not asked again every quarter minute.  Measured,
       not configured — nothing here knows which house it is looking at. */
    var slow = (_insightCost[name] || 0) > 2000;
    var minAge = slow ? 60000 : 15000;
    if (_insightAge[name] && (now - _insightAge[name]) < minAge) return;
    queue.push(name);
  }});
  /* Cheapest first, and only a couple at a time.  Firing all ten at once put
     them in a queue on the server: /api/battery answers in 0.8s on its own and
     took 10.7s in the browser, because nine other requests and the once-a-
     second live poll were ahead of it.  Order comes from each source's own
     last measured time, so the panel fills fastest-first by itself. */
  queue.sort(function(a, b) {{ return (_insightCost[a] || 0) - (_insightCost[b] || 0); }});
  var started = queue.length, done = 0;
  if (!started) {{ _insightSettled = true; return; }}
  var next = 0;
  function pump() {{
    if (next >= queue.length) return;
    var name = queue[next++];
    _insightInFlight[name] = true;
    var t0 = Date.now();
    _insightFetch(seaUrl('/api/') + name).then(function(data) {{
      _insightInFlight[name] = false;
      _insightCost[name] = Date.now() - t0;
      done++;
      if (data) {{
        _insightAge[name] = Date.now();
        _insightCache[name] = data;
        /* 🔴 Into the CURRENT context, not the one this request set out with.
           A source that answers slowly outlives its own round — writing into
           the captured ctx meant its card only appeared a refresh later,
           measured at 50 s instead of 16. */
        ctx[name] = data;
        if (_insightsData && _insightsData !== ctx) _insightsData[name] = data;
      }}
      if (done >= started) _insightSettled = true;
      renderInsights(_insightsData || ctx, el, _insightSettled);
      pump();
    }});
  }}
  pump(); pump();     // two in flight; the live poll needs the server too
}}

/* One slow or dead source must not hold the panel.  The ceiling is generous
   because "slow" is a property of the installation, not a fault — 10s answers
   are real; it exists so a source that never answers cannot leak. */
function _insightFetch(url) {{
  var ctl = (typeof AbortController !== 'undefined') ? new AbortController() : null;
  var timer = setTimeout(function() {{ if (ctl) ctl.abort(); }}, 25000);
  return fetch(url, ctl ? {{ signal: ctl.signal }} : undefined)
    .then(function(r) {{ return r.ok ? r.json() : null; }})
    .catch(function() {{ return null; }})
    .then(function(v) {{ clearTimeout(timer); return v; }});
}}

function renderInsights(ctx, el, done) {{
  var cards = [], i;
  for (i = 0; i < _INSIGHT_PROVIDERS.length; i++) {{
    var card = null;
    try {{ card = _INSIGHT_PROVIDERS[i].build(ctx); }} catch(e) {{ card = null; }}
    if (card) cards.push(card);
  }}
  /* The panel repaints on a timer, so it goes through the same
     changed-data gate as every other periodic pane. */
  var sig = cards.map(function(c) {{ return c.label + '|' + c.value + '|' + c.sub + '|' + c.tone; }});
  if (_tabSkipRender('insights', el, sig)) return;
  if (!cards.length) {{
    // While the slower endpoints are still in flight, an empty panel is not a
    // verdict — say nothing rather than flash "nothing to summarise".
    if (!done) return;
    el.innerHTML = '<div class="li-empty">' +
      t('insight.empty', 'Nothing to summarise yet — not enough measurements.') + '</div>';
    return;
  }}
  el.innerHTML = '<div class="li-grid">' + cards.map(_iCard).join('') + '</div>';
  el.querySelectorAll('.li-card[data-tab]').forEach(function(b) {{
    b.addEventListener('click', function() {{
      var pane = b.getAttribute('data-tab');
      var btn = document.querySelector('.nav-btn[onclick*="\\'' + pane + '\\'"]');
      switchPane(pane, btn);
    }});
  }});
}}

function startTabLiveRefresh(pane) {{
  stopTabLiveRefresh();
  var ms = TAB_LIVE_REFRESH[pane];
  if (!ms) return;
  _tabRefreshTimer = setInterval(function() {{ _runTabRefresh(pane); }}, ms);
}}
function stopTabLiveRefresh() {{
  if (_tabRefreshTimer) {{ clearInterval(_tabRefreshTimer); _tabRefreshTimer = null; }}
}}

function renderLive(data, first) {{
  const grid = document.getElementById('live-grid');
  const hidden = _lsHidden || [];
  const order = _lsOrder;

  let devices = (data.devices || []).filter(function(d) {{
    return hidden.indexOf(d.key) === -1;
  }});
  if (order && order.length) {{
    devices.sort(function(a, b) {{
      const ia = order.indexOf(a.key);
      const ib = order.indexOf(b.key);
      if (ia === -1 && ib === -1) return 0;
      if (ia === -1) return 1;
      if (ib === -1) return -1;
      return ia - ib;
    }});
  }}

  // Init sparkline buffers
  devices.forEach(function(d) {{
    if (!sparkData[d.key]) sparkData[d.key] = [];
    const buf = sparkData[d.key];
    buf.push({{ ts: Date.now(), w: d.power_w || 0, v: d.voltage_v || 0, a: d.current_a || 0, phases: d.phases ? d.phases.slice() : [], i_n: d.i_n || 0, q: d.q_total_var || 0, q_phases: d.q_phases ? d.q_phases.slice() : [], hz: d.freq_hz || 0, ss: (typeof d.solar_share === 'number' ? d.solar_share : undefined) }});
    if (buf.length > MAX_HIST_PTS) buf.shift();
  }});

  const firstKey = devices.length > 0 ? devices[0].key : null;
  const firstCardId = grid.children.length > 0 ? grid.children[0].id : null;
  const needsRebuild = first || grid.children.length !== devices.length ||
    (firstKey && firstCardId !== 'dc-' + firstKey);
  if (needsRebuild) {{
    grid.innerHTML = '';
    devices.forEach(function(d) {{
      const card = buildDeviceCard(d);
      grid.appendChild(card);
    }});
  }} else {{
    devices.forEach(function(d, i) {{
      updateDeviceCard(grid.children[i], d);
    }});
  }}
  if (_cdState) requestAnimationFrame(_drawDetailChart);
}}

// Subtle per-device card tints — same palette/idea as the Plots page groups,
// so a device reads as a distinct unit. The tint is layered OVER var(--card)
// (kept opaque) with a matching accent left border; assigned once per key in
// render order so it stays stable across refreshes.
const _CARD_TINTS = [
  ['rgba(106,167,255,0.10)', 'rgba(106,167,255,0.55)'],
  ['rgba(76,175,80,0.10)',   'rgba(76,175,80,0.55)'],
  ['rgba(255,152,0,0.10)',   'rgba(255,152,0,0.55)'],
  ['rgba(171,71,188,0.11)',  'rgba(171,71,188,0.55)'],
  ['rgba(0,188,212,0.10)',   'rgba(0,188,212,0.55)'],
  ['rgba(233,30,99,0.10)',   'rgba(233,30,99,0.5)'],
];
// Tint index is a pure function of the device key (stable string hash), so a
// device gets the SAME colour here and on the Plots page — independent of render
// order or which devices are present. Palette matches _PLOT_GROUP_TINTS 1:1.
function _tintIdxForKey(key) {{
  const s = String(key == null ? '' : key);
  let h = 2166136261;  // FNV-1a: spreads short similar keys across the palette
  for (let i = 0; i < s.length; i++) {{ h ^= s.charCodeAt(i); h = Math.imul(h, 16777619); }}
  return (h >>> 0) % _CARD_TINTS.length;
}}
function _applyCardTint(div, key) {{
  const pair = _CARD_TINTS[_tintIdxForKey(key)];
  div.style.background = 'linear-gradient(' + pair[0] + ',' + pair[0] + '), var(--card)';
  div.style.borderLeft = '3px solid ' + pair[1];
}}

function buildDeviceCard(d) {{
  const div = document.createElement('div');
  div.className = 'dev-card' + (d.offline ? ' dev-offline' : '');
  div.id = 'dc-' + d.key;
  _applyCardTint(div, d.key);
  div.innerHTML = devCardHTML(d);
  div.querySelector('.dev-header').addEventListener('click', function() {{
    const exp = div.querySelector('.dev-expand');
    if (exp) {{
      exp.classList.toggle('open');  // PV/battery have no expand
      // The detail canvases are skipped while the panel is hidden (width 0);
      // draw them now at their real width so they never show up stretched.
      if (exp.classList.contains('open')) _drawCardSparks(d);
    }}
  }});
  var swBtn = div.querySelector('.switch-btn');
  if (swBtn) {{
    swBtn.addEventListener('click', function(e) {{
      e.stopPropagation();
      var dk = swBtn.dataset.devkey;
      swBtn.disabled = true;
      fetch(seaUrl('/api/run'), {{method:'POST', headers:{{'Content-Type':'application/json'}}, body:JSON.stringify({{action:'toggle_switch',params:{{device_key:dk}}}}) }})
        .then(function(r) {{ return r.json(); }})
        .then(function(d) {{
          if (d.ok) {{
            var row = document.getElementById('sw-' + dk);
            if (row) {{
              var st = row.querySelector('.switch-state');
              if (st) {{
                st.className = 'switch-state ' + (d.on ? 'on' : 'off');
                st.textContent = d.on ? t('live.switch.on', 'On') : t('live.switch.off', 'Off');
              }}
            }}
          }}
        }})
        .catch(function() {{}})
        .finally(function() {{ swBtn.disabled = false; }});
    }});
  }}
  div.querySelectorAll('.sparkline-wrap[data-metric]').forEach(function(wrap) {{
    wrap.addEventListener('click', function(e) {{
      e.stopPropagation();
      const metric = wrap.dataset.metric;
      const devKey = wrap.dataset.devkey;
      let title;
      if (metric === 'w') title = t('web.chart.power', 'Power (W)');
      else if (metric === 'v') title = t('web.chart.voltage', 'Voltage (V)');
      else if (metric === 'a') title = t('web.chart.current', 'Current (A)');
      else if (metric === 'q') title = t('web.chart.reactive', 'Reactive Power (VAR)');
      else if (metric === 'hz') title = t('web.kv.freq', 'Frequency') + ' (Hz)';
      else title = t('web.chart.neutral_current', 'I\u2099 Neutral (A)');
      openDetailChart(devKey, metric, title);
    }});
  }});
  return div;
}}

function _devName(k) {{
  try {{
    var ds = (_liveLatest && _liveLatest.devices) || [];
    for (var i = 0; i < ds.length; i++) {{ if (ds[i] && ds[i].key === k) return ds[i].name || k; }}
  }} catch(e){{}}
  return k;
}}
// A metric tile: label over value, carrying the same accent colour its
// sparkline is drawn in, so the number and the curve read as one thing.
function _mTile(m, label, value) {{
  return '<div class="mtile" data-m="' + m + '">' +
    '<span class="mt-l">' + esc(label) + '</span>' +
    '<span class="mt-v" data-mv="' + m + '">' + value + '</span></div>';
}}
function _mSpark(key, m, label, colour, value) {{
  return '<div class="sparkline-wrap" data-metric="' + m + '" data-devkey="' + key + '">' +
    '<div class="sparkline-label">' +
      '<span class="sl-dot" style="background:' + colour + '"></span>' +
      '<span class="sl-name">' + esc(label) + '</span>' +
      '<span class="sl-now" data-slnow="' + m + '">' + (value || '') + '</span>' +
    '</div>' +
    '<canvas class="sparkline-sm" id="sp-' + m + '-' + key + '"></canvas></div>';
}}
// White on the L3 green measured 1.79:1 — the phase colours are not equally
// dark, so the label ink has to follow the segment it sits on.
function _inkOn(hex) {{
  var h = String(hex).replace('#', '');
  if (h.length === 3) h = h[0]+h[0]+h[1]+h[1]+h[2]+h[2];
  var r = parseInt(h.slice(0,2),16)/255, g = parseInt(h.slice(2,4),16)/255, b = parseInt(h.slice(4,6),16)/255;
  var f = function(v) {{ return v <= 0.03928 ? v/12.92 : Math.pow((v+0.055)/1.055, 2.4); }};
  var L = 0.2126*f(r) + 0.7152*f(g) + 0.0722*f(b);
  return L > 0.18 ? '#10151f' : '#ffffff';
}}
function _phaseBarInner(phases) {{
  const total = phases.reduce(function(s, ph) {{ return s + Math.abs(ph.power_w || 0); }}, 0) || 1;
  return phases.map(function(ph, i) {{
    const pct = Math.round(Math.abs(ph.power_w || 0) / total * 100);
    var col = _PHASE_COLORS[i] || '#888';
    return '<i style="width:' + pct + '%;background:' + col + '">' +
           '<b style="color:' + _inkOn(col) + '">L' + (i+1) + ' ' + pct + '%</b></i>';
  }}).join('');
}}
function _phaseRowsInner(phases) {{
  return phases.map(function(ph, i) {{
    return '<div class="pb-row">' +
      '<span class="pb-tag" style="background:' + (_PHASE_COLORS[i] || '#888') +
        ';color:' + _inkOn(_PHASE_COLORS[i] || '#888') + '">L' + (i+1) + '</span>' +
      '<span class="pb-n">' + fmt(ph.voltage_v, 1, 'V') + '</span>' +
      '<span class="pb-n">' + fmt(ph.current_a, 2, 'A') + '</span>' +
      '<span class="pb-n pb-w">' + fmt(ph.power_w, 0, 'W') + '</span></div>';
  }}).join('');
}}
function _phaseSpread(phases) {{
  const total = phases.reduce(function(s, ph) {{ return s + Math.abs(ph.power_w || 0); }}, 0) || 1;
  const pcts = phases.map(function(ph) {{ return Math.abs(ph.power_w || 0) / total * 100; }});
  return Math.round(Math.max.apply(null, pcts) - Math.min.apply(null, pcts));
}}

// "Offline" badge of a live card (issue #23). The tooltip says how old the
// last reading is.
function _offBadgeTitle(d) {{
  const age = Number(d && d.sample_age_s);
  const min = (isFinite(age) && age > 0) ? Math.max(1, Math.round(age / 60)) : 0;
  return t('live.cards.offline_title', 'No answer from the device. Last reading {{min}} min ago.', {{min: min}});
}}
// "Waiting" badge: no answer since the start (or a host change) yet, and the
// device still has time to answer -- neither live nor offline.
function _waitBadgeTitle() {{
  return t('live.cards.waiting_title', 'No answer since the start yet. Waiting for the first reading.');
}}
function _offBadgeHTML(d) {{
  if (d && !d.offline && d.waiting)
    return '<span class="off-badge wait" title="' + esc(_waitBadgeTitle()) + '">\u25cc ' + esc(t('live.cards.waiting', 'Waiting')) + '</span>';
  if (!d || !d.offline) return '';
  return '<span class="off-badge" title="' + esc(_offBadgeTitle(d)) + '">\u26a0 ' + esc(t('live.cards.offline', 'Offline')) + '</span>';
}}
// Issue #23: a switch state that is not known yet (right after a restart the
// cached live view holds no switch state) is not "Off".
function _switchStateHTML(d) {{
  if (d && d.switch_on === true)
    return '<span class="switch-state on">' + esc(t('live.switch.on', 'On')) + '</span>';
  if (d && d.switch_on === false)
    return '<span class="switch-state off">' + esc(t('live.switch.off', 'Off')) + '</span>';
  return '<span class="switch-state unknown" title="'
    + esc(t('live.switch.unknown_title', 'Switch state not known yet'))
    + '">' + esc(t('live.switch.unknown', '\u2014')) + '</span>';
}}
function devCardHTML(d) {{
  const pc = (d.offline || d.waiting) ? 'pwr-off' : pwrClass(d.power_w || 0);
  const phases = (d.phases && d.phases.length > 0) ? d.phases : null;
  // Three phases used to be three run-on strings ("229.3 V · 0.52 A · 112 W").
  // They are a table: one aligned row each, over a bar that shows the split.
  let phaseHtml = '';
  if (phases) {{
    phaseHtml = '<div class="phase-block" id="kv-phases-' + d.key + '">' +
      '<div class="pb-head"><span>' + t('web.kv.balance', 'Phase balance') + '</span>' +
      '<span class="pb-spread">\u0394 ' + _phaseSpread(phases) + '%</span></div>' +
      '<div class="pb-bar">' + _phaseBarInner(phases) + '</div>' +
      '<div class="pb-rows">' + _phaseRowsInner(phases) + '</div>' +
    '</div>';
  }}
  // Flow devices from the external source (PV/battery) carry no voltage/current/
  // phase data \u2014 only show what's really there, and drop the NILM appliance hint
  // (meaningless for PV/battery).
  const hasElec = !!(d.voltage_v > 0.01 || d.current_a > 0.01 || (phases && phases.length));
  const showNilm = !(d.flow_role === 'pv' || d.flow_role === 'battery');
  flowRole[d.key] = d.flow_role || '';
  const nilm = showNilm
    ? '<div class="appl-list">' + ((d.appliances && d.appliances.length) ? d.appliances.map(function(a) {{ return '<span class="appl-chip">' + esc(a.icon + ' ' + t('appliance.' + a.id + '.name', a.id)) + '</span>'; }}).join('') : '') + '</div>'
    : '';
  const inHtml = (hasElec && d.i_n && d.i_n > 0.01) ? _mTile('in', 'I\u2099 (N)', fmt(d.i_n, 2, 'A')) : '';
  const qHtml = hasElec ? _mTile('q', t('web.kv.var', 'Reactive power'), fmt(d.q_total_var || 0, 1, 'VAR')) : '';
  // (the old "L1 42% · L2 33% · L3 25%" text now lives inside the bar above)
  return (
    '<div class="dev-header">' +
      '<div>' +
        '<div class="dev-name">' + esc(d.name || d.key) +
          ((d.net_of_children && d.net_of_children.length)
            ? ('<span class="net-badge" title="' + esc(t('web.net_badge_title', 'Verbrauch dieser Geräte ist herausgerechnet — nur Anzeige')) + '" style="display:inline-block;margin-left:6px;padding:1px 7px;border-radius:999px;font-size:10px;font-weight:700;background:var(--accent);color:#fff;vertical-align:middle">' + esc(t('web.net_badge', 'netto')) + ' − ' + esc(d.net_of_children.map(function(k){{ return _devName(k); }}).join(', ')) + '</span>')
            : '') +
          (d.is_tenant && typeof d.solar_share === 'number'
            ? (function(){{
                var ss = d.solar_share;
                var col = ss >= 0.66 ? '#22c55e' : (ss < 0.33 ? '#ef4444' : '#f59e0b');
                var ico = ss >= 0.66 ? '☀️' : (ss < 0.33 ? '⚡' : '◐');
                var lbl = ss >= 0.66 ? t('web.tenant_src_pv', 'PV') : (ss < 0.33 ? t('web.tenant_src_grid', 'Netz') : t('web.tenant_src_mix', 'Mix'));
                // The percentage always describes the *named* source, so it can't
                // read as its own opposite: "Netz 100%" (all grid), not "Netz 0%"
                // (which looked like 0% grid). PV/Mix keep the solar share.
                var pct = ss < 0.33 ? Math.round((1 - ss) * 100) : Math.round(ss * 100);
                return '<span title="' + esc(t('web.tenant_src_title', 'Woher der Mieter-Strom gerade kommt: PV-Überschuss (grün) oder Netz (rot)')) + '" style="display:inline-block;margin-left:6px;padding:1px 7px;border-radius:999px;font-size:10px;font-weight:700;background:' + col + ';color:#fff;vertical-align:middle">' + ico + ' ' + esc(lbl) + ' ' + pct + '%</span>';
              }})()
            : '') + '</div>' +
        '<div class="dev-meta">' +
          '<span class="m-kwh">' + _kwhInner(d) + '</span>' +
          (d.cost_today !== undefined ? '<span class="m-cost">' + fmt(d.cost_today, 2) + '\u202f€</span>' : '') +
          (d.soc_pct && d.soc_pct > 0 ? '<span class="soc-badge">🔋 ' + fmt(d.soc_pct, 0) + '%</span>' : '') +
          _offBadgeHTML(d) +
        '</div>' +
      '</div>' +
      (function(){{ var c=(d.offline || d.waiting) ? '' : _flowCol(d.flow_role,d.power_w); return '<div class="dev-power ' + pc + '"' + (c?' style="color:'+c+'"':'') + '>' + _pwrText(d) + '</div>'; }})() +
    '</div>' +
    (d.kind === 'switch' ? '<div class="switch-row" id="sw-' + d.key + '"><span class="switch-label">' + t('live.cards.switch', 'Switch') + ':</span> ' + _switchStateHTML(d) + ' <button class="switch-btn" data-devkey="' + d.key + '">' + t('live.switch.toggle', 'Toggle') + '</button></div>' : '') +
    '<div class="sparkline-wrap" data-metric="w" data-devkey="' + d.key + '"><canvas class="sparkline" id="sp-' + d.key + '"></canvas></div>' +
    (hasElec ? ('<div class="dev-expand">' +
      '<div class="dev-metrics">' +
        _mTile('v',  t('web.kv.u', 'Voltage'),          fmt(d.voltage_v, 1, 'V')) +
        _mTile('a',  t('web.kv.i', 'Current'),          fmt(d.current_a, 2, 'A')) +
        _mTile('pf', 'cos \u03c6',                       (d.pf !== undefined ? fmt(d.pf, 2) : '\u2014')) +
        _mTile('hz', t('web.kv.freq', 'Freq'),         (d.freq_hz !== undefined ? fmt(d.freq_hz, 1, 'Hz') : '\u2014')) +
        qHtml + inHtml +
      '</div>' +
      phaseHtml +
      '<div class="spark-grid">' +
        _mSpark(d.key, 'v',  t('web.kv.u', 'Voltage'),                              '#f59e0b', fmt(d.voltage_v, 1, 'V')) +
        _mSpark(d.key, 'a',  t('web.kv.i', 'Current'),                              '#10b981', fmt(d.current_a, 2, 'A')) +
        _mSpark(d.key, 'q',  t('web.kv.var', 'Reactive power') + ' (VAR)',          '#ef4444', fmt(d.q_total_var || 0, 1, 'VAR')) +
        (phases ? _mSpark(d.key, 'in', t('web.chart.neutral_current', 'I\u2099 Neutral (A)'), '#a855f7', fmt(d.i_n || 0, 2, 'A')) : '') +
        _mSpark(d.key, 'hz', t('web.kv.freq', 'Frequency') + ' (Hz)',               '#06b6d4', (d.freq_hz !== undefined ? fmt(d.freq_hz, 1, 'Hz') : '\u2014')) +
      '</div>' +
    '</div>') : '') +
    nilm
  );
}}

function wndVals(buf, field) {{
  if (!buf || !buf.length) return [];
  const cutoff = Date.now() - liveWindowSec * 1000;
  const pts = buf.filter(function(p) {{ return p.ts >= cutoff; }});
  return pts.map(function(p) {{ return p[field] || 0; }});
}}
// Timestamps parallel to wndVals(buf,...) — lets drawSparkline place points on a
// real-time x-axis so sparse (external PV/battery) and dense (Shelly) series
// scroll at the same speed.
function wndTimes(buf) {{
  if (!buf || !buf.length) return [];
  const cutoff = Date.now() - liveWindowSec * 1000;
  return buf.filter(function(p) {{ return p.ts >= cutoff; }}).map(function(p) {{ return p.ts; }});
}}
function wndPhaseSeries(buf, field) {{
  if (!buf || !buf.length) return [];
  const cutoff = Date.now() - liveWindowSec * 1000;
  const pts = buf.filter(function(p) {{ return p.ts >= cutoff; }});
  if (!pts.length) return [];
  let maxPh = 0;
  pts.forEach(function(p) {{ if (p.phases && p.phases.length > maxPh) maxPh = p.phases.length; }});
  if (!maxPh) return [];
  const series = [];
  for (let i = 0; i < maxPh; i++) {{
    series.push(pts.map(function(p) {{ return (p.phases && p.phases[i]) ? (p.phases[i][field] || 0) : 0; }}));
  }}
  return series;
}}
// Draws every sparkline of one device card (main + the detail-panel ones).
function _drawCardSparks(d) {{
  const buf = sparkData[d.key];
  const bt = buf ? wndTimes(buf) : null;
  // Main power sparkline (flow-role coloured: PV green, battery/grid signed)
  const sp = document.getElementById('sp-' + d.key);
  if (sp && buf) {{ const sa = _sparkArgs(d.key, buf); drawSparkline(sp, sa.vals, sa.color, false, sa.sign, bt, sa.share); }}
  // Voltage sparkline (relative scale so variation is visible)
  const spv = document.getElementById('sp-v-' + d.key);
  if (spv && buf) drawSparkline(spv, wndVals(buf, 'v'), '#f59e0b', true, false, bt);
  // Current sparkline
  const spa = document.getElementById('sp-a-' + d.key);
  if (spa && buf) drawSparkline(spa, wndVals(buf, 'a'), '#10b981', true, false, bt);
  // Reactive power sparkline
  const spq = document.getElementById('sp-q-' + d.key);
  if (spq && buf) drawSparkline(spq, wndVals(buf, 'q'), '#ef4444', true, false, bt);
  // Neutral current sparkline
  const spin = document.getElementById('sp-in-' + d.key);
  if (spin && buf) drawSparkline(spin, wndVals(buf, 'i_n'), '#a855f7', true, false, bt);
  // Frequency (Hz) sparkline – relative scale (grid freq varies narrowly)
  const sphz = document.getElementById('sp-hz-' + d.key);
  if (sphz && buf) drawSparkline(sphz, wndVals(buf, 'hz'), '#06b6d4', true, false, bt);
}}

function updateDeviceCard(card, d) {{
  const pc = (d.offline || d.waiting) ? 'pwr-off' : pwrClass(d.power_w || 0);
  flowRole[d.key] = d.flow_role || '';
  const pwCol = (d.offline || d.waiting) ? '' : _flowCol(d.flow_role, d.power_w);
  const pw = card.querySelector('.dev-power');
  if (pw) {{ pw.textContent = _pwrText(d); pw.className = 'dev-power ' + pc; pw.style.color = pwCol || ''; }}
  const meta = card.querySelector('.dev-meta');
  if (meta) {{
    // Class-based (not index-based): the battery kWh cell contains nested spans
    // for IN/OUT, so a querySelectorAll('span')[0] would grab the wrong node.
    const kwhEl = meta.querySelector('.m-kwh');
    if (kwhEl) kwhEl.innerHTML = _kwhInner(d);
    const costEl = meta.querySelector('.m-cost');
    if (costEl && d.cost_today !== undefined) costEl.textContent = fmt(d.cost_today, 2) + '\u202f€';
    // Battery state-of-charge badge (external battery source).
    let socEl = meta.querySelector('.soc-badge');
    if (d.soc_pct && d.soc_pct > 0) {{
      if (!socEl) {{ socEl = document.createElement('span'); socEl.className = 'soc-badge'; meta.appendChild(socEl); }}
      socEl.textContent = '🔋 ' + fmt(d.soc_pct, 0) + '%';
    }} else if (socEl) {{ socEl.remove(); }}
    // Offline badge (issue #23): added while the last reading is stale,
    // removed again with the first real answer.
    // "Waiting" (no answer since the start yet) uses the same slot, grey.
    let offEl = meta.querySelector('.off-badge');
    if (d.offline || d.waiting) {{
      if (!offEl) {{ offEl = document.createElement('span'); meta.appendChild(offEl); }}
      if (d.offline) {{
        offEl.className = 'off-badge';
        offEl.textContent = '\u26a0 ' + t('live.cards.offline', 'Offline');
        offEl.title = _offBadgeTitle(d);
      }} else {{
        offEl.className = 'off-badge wait';
        offEl.textContent = '\u25cc ' + t('live.cards.waiting', 'Waiting');
        offEl.title = _waitBadgeTitle();
      }}
    }} else if (offEl) {{ offEl.remove(); }}
  }}
  card.classList.toggle('dev-offline', !!d.offline);
  _drawCardSparks(d);
  // Update the detail panel. Every value is addressed by its own data-* hook
  // inside THIS card, so a changed layout can never shift values onto the wrong
  // label the way positional dd[0..3] lookups could.
  const exp = card.querySelector('.dev-expand');
  if (exp) {{
    const setM = function(m, txt) {{
      const el = exp.querySelector('.mt-v[data-mv="' + m + '"]');
      if (el && el.textContent !== txt) el.textContent = txt;
      const now = exp.querySelector('.sl-now[data-slnow="' + m + '"]');
      if (now && now.textContent !== txt) now.textContent = txt;
    }};
    setM('v',  fmt(d.voltage_v, 1, 'V'));
    setM('a',  fmt(d.current_a, 2, 'A'));
    setM('pf', d.pf !== undefined ? fmt(d.pf, 2) : '\u2014');
    setM('hz', d.freq_hz !== undefined ? fmt(d.freq_hz, 1, 'Hz') : '\u2014');
    setM('q',  fmt(d.q_total_var || 0, 1, 'VAR'));
    if (d.i_n !== undefined) setM('in', fmt(d.i_n, 2, 'A'));

    const phases = d.phases && d.phases.length > 0 ? d.phases : null;
    const pb = exp.querySelector('.phase-block');
    if (pb && phases) {{
      const bar = pb.querySelector('.pb-bar');
      const rows = pb.querySelector('.pb-rows');
      // Rebuild only when the phase COUNT changes; otherwise move the existing
      // widths and numbers, so the bar animates instead of jumping.
      if (bar && bar.children.length !== phases.length) bar.innerHTML = _phaseBarInner(phases);
      else if (bar) {{
        const total = phases.reduce(function(s, ph) {{ return s + Math.abs(ph.power_w || 0); }}, 0) || 1;
        phases.forEach(function(ph, i) {{
          const seg = bar.children[i];
          if (!seg) return;
          const pct = Math.round(Math.abs(ph.power_w || 0) / total * 100);
          seg.style.width = pct + '%';
          const lbl = seg.querySelector('b');
          const txt = 'L' + (i+1) + ' ' + pct + '%';
          if (lbl && lbl.textContent !== txt) lbl.textContent = txt;
        }});
      }}
      if (rows && rows.children.length !== phases.length) rows.innerHTML = _phaseRowsInner(phases);
      else if (rows) {{
        phases.forEach(function(ph, i) {{
          const cells = rows.children[i] ? rows.children[i].querySelectorAll('.pb-n') : null;
          if (!cells) return;
          if (cells[0]) cells[0].textContent = fmt(ph.voltage_v, 1, 'V');
          if (cells[1]) cells[1].textContent = fmt(ph.current_a, 2, 'A');
          if (cells[2]) cells[2].textContent = fmt(ph.power_w, 0, 'W');
        }});
      }}
      const spread = pb.querySelector('.pb-spread');
      if (spread) {{
        const s = '\u0394 ' + _phaseSpread(phases) + '%';
        if (spread.textContent !== s) spread.textContent = s;
      }}
    }}
  }}
  // Update switch state
  if (d.kind === 'switch' && d.switch_on !== undefined && d.switch_on !== null) {{
    var swRow = document.getElementById('sw-' + d.key);
    if (swRow) {{
      var st = swRow.querySelector('.switch-state');
      if (st) {{
        st.className = 'switch-state ' + (d.switch_on ? 'on' : 'off');
        st.textContent = d.switch_on ? t('live.switch.on', 'On') : t('live.switch.off', 'Off');
      }}
    }}
  }}
  // Update appliance chips in place — never add/remove the container, so the
  // reserved min-height keeps the card height stable when the hint flickers.
  // Flow devices (PV/battery) must NEVER carry a NILM appliance hint — it is
  // meaningless for them. Mirror the showNilm gate in devCardHTML here: drop any
  // existing container and never re-create one on live poll.
  var applEl = card.querySelector('.appl-list');
  var showNilm = !(d.flow_role === 'pv' || d.flow_role === 'battery');
  if (!showNilm) {{ if (applEl) applEl.remove(); }}
  else {{
    var newHtml = (d.appliances && d.appliances.length) ? d.appliances.map(function(a) {{ return '<span class="appl-chip">' + esc(a.icon + ' ' + t('appliance.' + a.id + '.name', a.id)) + '</span>'; }}).join('') : '';
    if (applEl) {{ if (applEl.innerHTML !== newHtml) applEl.innerHTML = newHtml; }}
    else {{ card.insertAdjacentHTML('beforeend', '<div class="appl-list">' + newHtml + '</div>'); }}
  }}
}}

/* ──────────────────────────────────────────────
   SPARKLINE
────────────────────────────────────────────── */
function drawSparkline(canvas, values, color, relMin, signColor, times, shareArr) {{
  const dpr = window.devicePixelRatio || 1;
  const W = canvas.offsetWidth;
  if (!W) return;  // hidden (display:none): drawn when it becomes visible
  const H = canvas.offsetHeight || 56;
  canvas.width = W * dpr;
  canvas.height = H * dpr;
  const ctx = canvas.getContext('2d');
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, W, H);
  if (!values || values.length < 2) return;
  const dMax = Math.max(...values);
  const dMin = Math.min(...values);
  // Always keep 0 in view for absolute metrics (power etc.) so negative values
  // — grid feed-in, battery discharge — are drawn below the baseline instead of
  // being clipped at zero. relMin (voltage/frequency) keeps a tight window.
  const max = relMin ? dMax * 1.02 : Math.max(dMax, 0);
  const min = relMin ? dMin * 0.98 : Math.min(dMin, 0);
  const range = max - min || 1;
  const pad = 4;
  const sx = (W - pad*2) / (values.length - 1);
  const zeroY = H - pad - ((0 - min) / range) * (H - pad*2);
  const cs = getComputedStyle(document.documentElement);
  const accent = color || cs.getPropertyValue('--accent').trim() || '#2563eb';
  const _y = function(v) {{ return H - pad - ((v - min) / range) * (H - pad*2); }};
  // Time-based x-axis when timestamps are supplied: every series maps onto the
  // SAME fixed window [now − liveWindowSec, now], so plots with different sample
  // densities (sparse external PV/battery vs. dense Shelly history) scroll at
  // the same real-time speed instead of by point index.
  const useTime = !!(times && times.length === values.length && liveWindowSec > 0);
  const _t0 = Date.now() - liveWindowSec * 1000;
  const _tspan = (liveWindowSec * 1000) || 1;
  const _x = function(i) {{
    if (!useTime) return pad + i * sx;
    return pad + Math.max(0, Math.min(1, (times[i] - _t0) / _tspan)) * (W - pad*2);
  }};
  const x0 = _x(0), xN = _x(values.length - 1);

  // signColor: colour by sign. true  → ≥0 green / <0 red (battery: charge up
  // green, discharge down red). 'invert' → ≥0 red / <0 green (grid: import
  // drawn above zero RED, feed-in/export drawn below zero GREEN). Either way
  // negative values are drawn below the baseline (values are raw & signed).
  if (signColor) {{
    const GREEN = '#22c55e', RED = '#ef4444';
    const POS = (signColor === 'invert') ? RED : GREEN;   // colour for v ≥ 0
    const NEG = (signColor === 'invert') ? GREEN : RED;   // colour for v < 0
    // area path
    ctx.beginPath();
    values.forEach(function(v, i) {{ i===0 ? ctx.moveTo(_x(i),_y(v)) : ctx.lineTo(_x(i),_y(v)); }});
    ctx.lineTo(xN, zeroY);
    ctx.lineTo(x0, zeroY);
    ctx.closePath();
    ctx.save(); ctx.clip();
    ctx.fillStyle = POS + '28'; ctx.fillRect(0, 0, W, zeroY);      // above zero
    ctx.fillStyle = NEG + '28'; ctx.fillRect(0, zeroY, W, H-zeroY); // below zero
    ctx.restore();
    // zero baseline
    ctx.beginPath(); ctx.moveTo(pad, zeroY); ctx.lineTo(W - pad, zeroY);
    ctx.strokeStyle = '#88888855'; ctx.lineWidth = 0.5; ctx.stroke();
    // line, per-segment coloured by the segment's mean sign
    ctx.lineWidth = 1.5;
    for (let i = 0; i < values.length - 1; i++) {{
      ctx.beginPath();
      ctx.moveTo(_x(i), _y(values[i]));
      ctx.lineTo(_x(i+1), _y(values[i+1]));
      ctx.strokeStyle = ((values[i] + values[i+1]) / 2 >= 0) ? POS : NEG;
      ctx.stroke();
    }}
    return;
  }}

  // Solar-share colouring (tenant): each segment green where PV-covered,
  // red where drawn from the grid — so the source is visible over time.
  if (shareArr && shareArr.length === values.length) {{
    const GRN = '#22c55e', RED = '#ef4444';
    const _scol = function(i) {{
      let s = shareArr[i];
      if (s == null && i + 1 < shareArr.length) s = shareArr[i + 1];
      if (s == null) return accent;
      return s >= 0.5 ? GRN : RED;
    }};
    for (let i = 0; i < values.length - 1; i++) {{
      ctx.beginPath();
      ctx.moveTo(_x(i), _y(values[i]));
      ctx.lineTo(_x(i + 1), _y(values[i + 1]));
      ctx.lineTo(_x(i + 1), zeroY);
      ctx.lineTo(_x(i), zeroY);
      ctx.closePath();
      ctx.fillStyle = _scol(i) + '22';
      ctx.fill();
    }}
    ctx.lineWidth = 1.6;
    for (let i = 0; i < values.length - 1; i++) {{
      ctx.beginPath();
      ctx.moveTo(_x(i), _y(values[i]));
      ctx.lineTo(_x(i + 1), _y(values[i + 1]));
      ctx.strokeStyle = _scol(i);
      ctx.stroke();
    }}
    return;
  }}

  // Fill
  ctx.beginPath();
  values.forEach(function(v, i) {{
    i === 0 ? ctx.moveTo(_x(i), _y(v)) : ctx.lineTo(_x(i), _y(v));
  }});
  ctx.lineTo(xN, zeroY);
  ctx.lineTo(x0, zeroY);
  ctx.closePath();
  ctx.fillStyle = accent + '28';
  ctx.fill();
  // Zero baseline when the series crosses zero (feed-in / discharge).
  if (min < 0 && max > 0) {{
    ctx.beginPath();
    ctx.moveTo(pad, zeroY); ctx.lineTo(W - pad, zeroY);
    ctx.strokeStyle = accent + '55'; ctx.lineWidth = 0.5; ctx.stroke();
  }}
  // Line
  ctx.beginPath();
  values.forEach(function(v, i) {{
    i === 0 ? ctx.moveTo(_x(i), _y(v)) : ctx.lineTo(_x(i), _y(v));
  }});
  ctx.strokeStyle = accent;
  ctx.lineWidth = 1.5;
  ctx.stroke();
}}
function drawMultiSparkline(canvas, seriesArr, colors) {{
  const dpr = window.devicePixelRatio || 1;
  const W = canvas.offsetWidth || 200;
  const H = canvas.offsetHeight || 40;
  canvas.width = W * dpr;
  canvas.height = H * dpr;
  const ctx = canvas.getContext('2d');
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, W, H);
  if (!seriesArr || !seriesArr.length) return;
  const n = seriesArr[0].length;
  if (n < 2) return;
  let allMin = Infinity, allMax = -Infinity;
  seriesArr.forEach(function(s) {{
    s.forEach(function(v) {{ if (v < allMin) allMin = v; if (v > allMax) allMax = v; }});
  }});
  if (!isFinite(allMin)) allMin = 0;
  if (!isFinite(allMax) || allMax <= allMin) allMax = allMin + 1;
  const range = allMax - allMin;
  const pad = 4;
  const sx = (W - pad*2) / (n - 1);
  seriesArr.forEach(function(s, si) {{
    const col = (colors && colors[si]) ? colors[si] : '#888';
    ctx.beginPath();
    for (let i = 0; i < s.length; i++) {{
      const x = pad + i * sx;
      const y = H - pad - ((s[i] - allMin) / range) * (H - pad*2);
      i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
    }}
    ctx.strokeStyle = col;
    ctx.lineWidth = 1.5;
    ctx.stroke();
  }});
}}

/* ──────────────────────────────────────────────
   CHART ZOOM  (double-click / double-tap a chart → full screen)
   Every tab keeps its own drawing code; it registers a redraw closure
   here (_zoomReg) each time it renders. On zoom the canvas element itself
   is moved into a full-screen overlay (it keeps its id, so the tab's
   drawing code finds it via getElementById and paints it at the new size)
   and the tab's redraw is run. The overlay sits first in <body>, so a tab
   refresh while zoomed keeps painting the zoomed canvas, not the fresh
   hidden one. Closing puts the canvas back and redraws the tab.
────────────────────────────────────────────── */
var _zoomPane = {{}};
var _zoom = null;
function _zoomReg(pane, fn) {{
  _zoomPane[pane] = fn;
  requestAnimationFrame(fn);
}}
function _zoomTitleFor(cv) {{
  var card = cv.closest('.card') || cv.parentElement;
  var head = card ? card.querySelector('div[style*="uppercase"]') : null;
  var txt = head ? head.textContent.trim() : '';
  if (!txt && card && card.firstElementChild) txt = card.firstElementChild.textContent.trim();
  return txt.length > 90 ? txt.slice(0, 90) + '…' : txt;
}}
function openChartZoom(cv, pane) {{
  if (_zoom) closeChartZoom();
  var modal = document.getElementById('chart-zoom-modal');
  var host = document.getElementById('chart-zoom-host');
  if (!modal || !host || !cv) return;
  if (document.body.firstElementChild !== modal) document.body.insertBefore(modal, document.body.firstChild);
  var ph = document.createElement('span');
  ph.style.display = 'none';
  cv.parentNode.insertBefore(ph, cv);
  _zoom = {{ cv: cv, pane: pane, placeholder: ph, style: cv.getAttribute('style') }};
  document.getElementById('chart-zoom-title').textContent = _zoomTitleFor(cv);
  host.appendChild(cv);
  modal.classList.add('open');
  requestAnimationFrame(function() {{ if (_zoomPane[pane]) _zoomPane[pane](); }});
}}
function closeChartZoom() {{
  if (!_zoom) return;
  var z = _zoom; _zoom = null;
  var modal = document.getElementById('chart-zoom-modal');
  modal.classList.remove('open');
  if (z.style != null) z.cv.setAttribute('style', z.style); else z.cv.removeAttribute('style');
  if (z.placeholder.isConnected) {{
    z.placeholder.parentNode.replaceChild(z.cv, z.placeholder);
  }} else {{
    z.cv.remove();   // the tab re-rendered meanwhile and owns a fresh canvas with this id
  }}
  requestAnimationFrame(function() {{ if (_zoomPane[z.pane]) _zoomPane[z.pane](); }});
}}
document.addEventListener('dblclick', function(e) {{
  var cv = e.target && e.target.closest ? e.target.closest('canvas[id]') : null;
  if (!cv || _zoom) return;
  var pane = cv.closest('.pane');
  var key = pane ? pane.id.replace(/^pane-/, '') : '';
  if (!key || !_zoomPane[key]) return;
  e.preventDefault();
  openChartZoom(cv, key);
}});
// Double-tap on touch screens (iOS does not always deliver dblclick on a canvas).
var _zoomTap = {{ t: 0, el: null }};
document.addEventListener('touchend', function(e) {{
  var cv = e.target && e.target.closest ? e.target.closest('canvas[id]') : null;
  if (!cv || _zoom) return;
  var now = Date.now();
  if (_zoomTap.el === cv && now - _zoomTap.t < 350) {{
    _zoomTap = {{ t: 0, el: null }};
    var pane = cv.closest('.pane');
    var key = pane ? pane.id.replace(/^pane-/, '') : '';
    if (key && _zoomPane[key]) {{ e.preventDefault(); openChartZoom(cv, key); }}
  }} else {{
    _zoomTap = {{ t: now, el: cv }};
  }}
}}, {{ passive: false }});
document.addEventListener('keydown', function(e) {{ if (e.key === 'Escape' && _zoom) closeChartZoom(); }});
window.addEventListener('resize', function() {{ if (_zoom && _zoomPane[_zoom.pane]) requestAnimationFrame(_zoomPane[_zoom.pane]); }});
// The host settles its final size a frame after opening (scrollbar, safe areas); repaint once it does.
try {{
  new ResizeObserver(function() {{ if (_zoom && _zoomPane[_zoom.pane]) requestAnimationFrame(_zoomPane[_zoom.pane]); }})
    .observe(document.getElementById('chart-zoom-host'));
}} catch (e) {{}}

/* ──────────────────────────────────────────────
   CHART DETAIL MODAL  (click mini-plot → zoom)
────────────────────────────────────────────── */
const _PHASE_COLORS = ['#e05c5c','#5ca0e0','#5ce077'];
let _cdState = null;

function openDetailChart(devKey, metric, title) {{
  const buf = sparkData[devKey];
  if (!buf || buf.length < 2) return;
  _cdState = {{ devKey: devKey, metric: metric, xScale: 1.0, xOffset: 0,
    dragging: false, dragX: 0, dragOff: 0, pinchDist: null, pinchScale: 1 }};
  document.getElementById('chart-detail-title').textContent = title;
  _buildDetailLegend(devKey, metric);
  document.getElementById('chart-detail-modal').classList.add('open');
  requestAnimationFrame(_drawDetailChart);
}}

function closeDetailChart() {{
  const panel = document.getElementById('chart-detail-panel');
  if (panel) panel.classList.remove('fullscreen');
  document.getElementById('chart-detail-modal').classList.remove('open');
  const btn = document.getElementById('chart-detail-fs-btn');
  if (btn) btn.textContent = '⛶';
  _cdState = null;
}}

function closeDetailChartIfBg(e) {{
  if (e.target.id === 'chart-detail-modal') closeDetailChart();
}}

function toggleDetailFullscreen() {{
  const panel = document.getElementById('chart-detail-panel');
  if (!panel) return;
  const btn = document.getElementById('chart-detail-fs-btn');
  panel.classList.toggle('fullscreen');
  if (btn) btn.textContent = panel.classList.contains('fullscreen') ? '⊡' : '⛶';
  requestAnimationFrame(_drawDetailChart);
}}

// Redraw chart when panel is resized (drag handle or fullscreen toggle)
try {{
  new ResizeObserver(function() {{
    if (_cdState) requestAnimationFrame(_drawDetailChart);
  }}).observe(document.getElementById('chart-detail-panel') || document.body);
}} catch(e) {{}}

function _buildDetailLegend(devKey, metric) {{
  const buf = sparkData[devKey];
  const legend = document.getElementById('chart-detail-legend');
  legend.innerHTML = '';
  let maxPh = 0;
  if (buf) buf.forEach(function(p) {{ if (p.phases && p.phases.length > maxPh) maxPh = p.phases.length; }});
  const cs = getComputedStyle(document.documentElement);
  const accent = cs.getPropertyValue('--accent').trim() || '#2563eb';
  const totalColor = metric === 'v' ? '#f59e0b' : metric === 'a' ? '#10b981' : metric === 'q' ? '#ef4444' : accent;
  const items = [];
  if (metric === 'ph' || metric === 'v') {{
    for (let i = 0; i < maxPh; i++) items.push({{ label: 'L'+(i+1), color: _PHASE_COLORS[i]||'#888' }});
  }} else if (metric === 'in') {{
    items.push({{ label: t('web.chart.neutral_current', 'I\u2099 Neutral (A)'), color: '#a855f7' }});
  }} else if (metric === 'hz') {{
    items.push({{ label: t('web.kv.freq', 'Frequency') + ' (Hz)', color: '#06b6d4' }});
  }} else if (metric === 'q') {{
    items.push({{ label: t('web.plots.series.total','Total'), color: '#ef4444' }});
    for (let i = 0; i < maxPh; i++) items.push({{ label: 'L'+(i+1), color: _PHASE_COLORS[i]||'#888' }});
  }} else if (maxPh > 0) {{
    items.push({{ label: t('web.plots.series.total','Total'), color: totalColor }});
    for (let i = 0; i < maxPh; i++) items.push({{ label: 'L'+(i+1), color: _PHASE_COLORS[i]||'#888' }});
  }}
  items.forEach(function(item) {{
    const el = document.createElement('div');
    el.className = 'chart-detail-legend-item';
    el.innerHTML = '<div class="chart-detail-legend-dot" style="background:'+item.color+'"></div><span>'+esc(item.label)+'</span>';
    legend.appendChild(el);
  }});
}}

function _drawDetailChart() {{
  if (!_cdState) return;
  const canvas = document.getElementById('chart-detail-canvas');
  if (!canvas || !canvas.offsetWidth) return;
  const buf = sparkData[_cdState.devKey];
  if (!buf || buf.length < 2) return;
  const dpr = window.devicePixelRatio || 1;
  const W = canvas.offsetWidth;
  const H = canvas.offsetHeight || 300;
  canvas.width = W * dpr;
  canvas.height = H * dpr;
  const ctx = canvas.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, W, H);
  const cs = getComputedStyle(document.documentElement);
  const mutedColor = cs.getPropertyValue('--muted').trim() || '#64748b';
  const borderColor = cs.getPropertyValue('--border').trim() || '#334155';
  const accent = cs.getPropertyValue('--accent').trim() || '#2563eb';
  const metric = _cdState.metric;
  const n = buf.length;
  const xScale = Math.max(1.0, Math.min(n/2, _cdState.xScale));
  const visCount = Math.max(2, Math.round(n / xScale));
  let startIdx = Math.round(_cdState.xOffset || 0);
  startIdx = Math.max(0, Math.min(n - visCount, startIdx));
  const endIdx = Math.min(n, startIdx + visCount);
  const visPts = buf.slice(startIdx, endIdx);
  if (visPts.length < 2) return;
  let maxPh = 0;
  buf.forEach(function(p) {{ if (p.phases && p.phases.length > maxPh) maxPh = p.phases.length; }});
  const totalColorMap = {{ w: accent, v: '#f59e0b', a: '#10b981', q: '#ef4444' }};
  const series = [], colors = [];
  if (metric === 'ph') {{
    for (let i = 0; i < maxPh; i++) {{
      series.push(visPts.map(function(p) {{ return (p.phases&&p.phases[i]) ? (p.phases[i].power_w||0) : 0; }}));
      colors.push(_PHASE_COLORS[i]||'#888');
    }}
  }} else if (metric === 'in') {{
    series.push(visPts.map(function(p) {{ return p.i_n||0; }}));
    colors.push('#a855f7');
  }} else if (metric === 'hz') {{
    series.push(visPts.map(function(p) {{ return p.hz||0; }}));
    colors.push('#06b6d4');
  }} else if (metric === 'q') {{
    series.push(visPts.map(function(p) {{ return p.q||0; }}));
    colors.push('#ef4444');
    for (let i = 0; i < maxPh; i++) {{
      series.push(visPts.map(function(p) {{ return (p.q_phases&&p.q_phases[i]) ? (p.q_phases[i].var||0) : 0; }}));
      colors.push(_PHASE_COLORS[i]||'#888');
    }}
  }} else if (metric === 'v' && maxPh > 0) {{
    for (let i = 0; i < maxPh; i++) {{
      series.push(visPts.map(function(p) {{ return (p.phases&&p.phases[i]) ? (p.phases[i].voltage_v||0) : 0; }}));
      colors.push(_PHASE_COLORS[i]||'#888');
    }}
  }} else {{
    const phField = metric==='w' ? 'power_w' : metric==='v' ? 'voltage_v' : 'current_a';
    series.push(visPts.map(function(p) {{ return p[metric]||0; }}));
    colors.push(totalColorMap[metric]||accent);
    for (let i = 0; i < maxPh; i++) {{
      series.push(visPts.map(function(p) {{ return (p.phases&&p.phases[i]) ? (p.phases[i][phField]||0) : 0; }}));
      colors.push(_PHASE_COLORS[i]||'#888');
    }}
  }}
  if (!series.length) return;
  let allMin = Infinity, allMax = -Infinity;
  series.forEach(function(s) {{ s.forEach(function(v) {{ if (v<allMin) allMin=v; if (v>allMax) allMax=v; }}); }});
  if (!isFinite(allMin)) allMin = 0;
  if (!isFinite(allMax)||allMax<=allMin) allMax = allMin+1;
  if (metric !== 'v') allMin = Math.min(0, allMin);
  const yPad = (allMax-allMin)*0.06;
  const yMin = allMin-yPad, yMax = allMax+yPad, yRange = yMax-yMin||1;
  const padL=52, padR=12, padT=12, padB=34;
  const cW=W-padL-padR, cH=H-padT-padB;
  function toX(i) {{ return padL+(i/(visPts.length-1))*cW; }}
  function toY(v) {{ return padT+cH-((v-yMin)/yRange)*cH; }}
  // Grid + Y-axis labels
  for (let g=0; g<=4; g++) {{
    const v = yMin+(yMax-yMin)*(g/4);
    const y = toY(v);
    ctx.strokeStyle=borderColor; ctx.lineWidth=0.5;
    ctx.beginPath(); ctx.moveTo(padL,y); ctx.lineTo(W-padR,y); ctx.stroke();
    ctx.fillStyle=mutedColor; ctx.font='10px system-ui,sans-serif'; ctx.textAlign='right';
    ctx.fillText(_fmtAxisVal(v,metric), padL-4, y+4);
  }}
  // X-axis time labels
  const xIdxs = [0, Math.floor(visPts.length/4), Math.floor(visPts.length/2), Math.floor(visPts.length*3/4), visPts.length-1];
  ctx.fillStyle=mutedColor; ctx.font='10px system-ui,sans-serif'; ctx.textAlign='center';
  xIdxs.forEach(function(i) {{
    if (i>=0&&i<visPts.length) {{
      const d2=new Date(visPts[i].ts);
      const lbl=seaFmt.timeSec(d2);
      ctx.fillText(lbl, toX(i), H-padB+14);
    }}
  }});
  // Series lines — only dash si===0 when it is the aggregate total (w/a), not a phase line (v/ph/in)
  const _hasTotalSeries = (metric==='w'||metric==='a'||metric==='q') && maxPh>0;
  series.forEach(function(s, si) {{
    ctx.setLineDash((si===0&&_hasTotalSeries) ? [5,3] : []);
    ctx.strokeStyle=colors[si];
    ctx.lineWidth=(si===0&&_hasTotalSeries) ? 1.5 : 2;
    ctx.beginPath();
    s.forEach(function(v,i) {{ i===0 ? ctx.moveTo(toX(i),toY(v)) : ctx.lineTo(toX(i),toY(v)); }});
    ctx.stroke();
  }});
  ctx.setLineDash([]);
  // Zoom % indicator when zoomed
  if (xScale > 1.05) {{
    const pct = Math.round((endIdx-startIdx)/n*100);
    ctx.fillStyle=mutedColor; ctx.font='10px system-ui,sans-serif'; ctx.textAlign='right';
    ctx.fillText(pct+'%', W-padR, padT+10);
  }}
}}

function _fmtAxisVal(v, metric) {{
  if (metric==='w'||metric==='ph') {{ if (Math.abs(v)>=1000) return (v/1000).nf(1)+'k'; return Math.round(v)+''; }}
  if (metric==='v') return v.nf(0);
  if (metric==='a'||metric==='in') return v.nf(2);
  if (metric==='q') {{ if (Math.abs(v)>=1000) return (v/1000).nf(1)+'k'; return Math.round(v)+''; }}
  return Math.round(v)+'';
}}

(function() {{
  function _cdSetup() {{
    const canvas = document.getElementById('chart-detail-canvas');
    if (!canvas) return;
    canvas.addEventListener('wheel', function(e) {{
      e.preventDefault();
      if (!_cdState) return;
      const rect = canvas.getBoundingClientRect();
      const cx = (e.clientX-rect.left)/rect.width;
      const buf = sparkData[_cdState.devKey]; if (!buf) return;
      const n = buf.length;
      const factor = e.deltaY > 0 ? 0.75 : 1.33;
      const oldScale = Math.max(1.0, _cdState.xScale);
      const newScale = Math.min(n/2, Math.max(1.0, oldScale*factor));
      const oldVis = n/oldScale, newVis = n/newScale;
      _cdState.xOffset = (_cdState.xOffset||0) + cx*(oldVis-newVis);
      _cdState.xScale = newScale;
      requestAnimationFrame(_drawDetailChart);
    }}, {{passive: false}});
    canvas.addEventListener('mousedown', function(e) {{
      if (!_cdState) return;
      _cdState.dragging = true; _cdState.dragX = e.clientX; _cdState.dragOff = _cdState.xOffset||0;
    }});
    window.addEventListener('mousemove', function(e) {{
      if (!_cdState||!_cdState.dragging) return;
      const buf = sparkData[_cdState.devKey]; if (!buf) return;
      const n = buf.length;
      const visCount = n/Math.max(1.0, _cdState.xScale||1);
      const pxPerPt = (canvas.offsetWidth-64)/visCount;
      _cdState.xOffset = (_cdState.dragOff||0) - (e.clientX-_cdState.dragX)/pxPerPt;
      requestAnimationFrame(_drawDetailChart);
    }});
    window.addEventListener('mouseup', function() {{ if (_cdState) _cdState.dragging = false; }});
    canvas.addEventListener('touchstart', function(e) {{
      if (!_cdState) return;
      if (e.touches.length === 1) {{
        _cdState.dragging = true; _cdState.dragX = e.touches[0].clientX;
        _cdState.dragOff = _cdState.xOffset||0; _cdState.pinchDist = null;
      }} else if (e.touches.length === 2) {{
        _cdState.dragging = false;
        _cdState.pinchDist = Math.hypot(e.touches[0].clientX-e.touches[1].clientX, e.touches[0].clientY-e.touches[1].clientY);
        _cdState.pinchScale = _cdState.xScale||1;
      }}
    }}, {{passive: true}});
    canvas.addEventListener('touchmove', function(e) {{
      if (!_cdState) return;
      if (e.touches.length === 1 && _cdState.dragging) {{
        const buf = sparkData[_cdState.devKey]; if (!buf) return;
        const n = buf.length;
        const visCount = n/Math.max(1.0, _cdState.xScale||1);
        const pxPerPt = (canvas.offsetWidth-64)/visCount;
        _cdState.xOffset = (_cdState.dragOff||0) - (e.touches[0].clientX-_cdState.dragX)/pxPerPt;
        requestAnimationFrame(_drawDetailChart);
      }} else if (e.touches.length === 2 && _cdState.pinchDist) {{
        const dist = Math.hypot(e.touches[0].clientX-e.touches[1].clientX, e.touches[0].clientY-e.touches[1].clientY);
        const buf = sparkData[_cdState.devKey]; if (!buf) return;
        const n = buf.length;
        _cdState.xScale = Math.min(n/2, Math.max(1.0, (_cdState.pinchScale||1)*(dist/_cdState.pinchDist)));
        requestAnimationFrame(_drawDetailChart);
      }}
    }}, {{passive: true}});
    canvas.addEventListener('touchend', function() {{ if (_cdState) {{ _cdState.dragging = false; _cdState.pinchDist = null; }} }}, {{passive: true}});
  }}
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', _cdSetup);
  else _cdSetup();
}})();

/* ──────────────────────────────────────────────
   COSTS TAB
────────────────────────────────────────────── */
async function loadCosts() {{
  const el = document.getElementById('costs-content');
  const quiet = _quietRefresh;
  // Never show an empty Costs pane: if nothing is on screen yet (cold page /
  // PWA cold-start), paint the last payload we persisted so plots + numbers
  // appear instantly, then refresh underneath. Only when there is truly nothing
  // cached do we fall back to the spinner.
  if (!_tabHasContent(el)) {{
    var cached = _loadCachedPayload('costs');
    if (cached) {{ renderCosts(cached, el); _tabSkipRender('costs', el, cached); }}
    else _spinner(el, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  }}
  try {{
    const r = await fetch(seaUrl('/api/costs'));
    if (!r.ok) throw new Error(r.status);
    const data = await r.json();
    if (!_tabSkipRender('costs', el, data)) renderCosts(data, el);
    _saveCachedPayload('costs', data);
    loadMonthCompare();
    loadYearReview();
  }} catch(e) {{
    _tabFail(el, e, quiet);
  }}
}}

/* ── This month so far against the previous month and the same month last year ── */
async function loadMonthCompare() {{
  const box = document.getElementById('mcmp-card');
  if (!box) return;
  try {{
    const r = await fetch(seaUrl('/api/month_compare'));
    if (!r.ok) throw new Error(r.status);
    renderMonthCompare(await r.json(), box);
  }} catch(e) {{
    box.innerHTML = '';
  }}
}}

function renderMonthCompare(d, box) {{
  if (!d || !d.ok || !d.rows || !d.rows.length) {{ box.innerHTML = ''; return; }}
  const lang = document.documentElement.lang || 'de';
  const W = {{}};
  (d.windows || []).forEach(function(w) {{ W[w.key] = w; }});
  function monthName(w, withYear) {{
    if (!w) return '';
    return new Intl.DateTimeFormat(lang, withYear ? {{month: 'short', year: 'numeric'}} : {{month: 'short'}})
      .format(new Date(Date.UTC(w.year, w.month - 1, 15)));
  }}
  const labels = {{
    consumption_kwh: [t('web.mcmp.consumption', 'Consumption'), 'kWh', 1],
    production_kwh:  [t('web.mcmp.production', 'Generation'), 'kWh', 1],
    cost_eur:        [t('web.mcmp.cost', 'Cost'), '\u20ac', 2],
    autarky_pct:     [t('web.mcmp.autarky', 'Self-sufficiency'), '%', 1],
    co2_kg:          [t('web.mcmp.co2', 'CO\u2082'), 'kg', 1],
  }};
  function val(v, m) {{
    const L = labels[m];
    if (v == null) return '\u2013';
    return Number(v).toLocaleString(lang, {{minimumFractionDigits: L[2], maximumFractionDigits: L[2]}}) + '\u202f' + L[1];
  }}
  function delta(v, row) {{
    const arrow = v > 0 ? '\u25b2' : v < 0 ? '\u25bc' : '\u25b6';
    const good = v === 0 ? null : ((v < 0) === !!row.lower_is_better);
    const col = good === null ? 'var(--muted)' : good ? '#16a34a' : '#dc2626';
    const txt = (v > 0 ? '+' : '') + Number(v).toLocaleString(lang, {{minimumFractionDigits: 1, maximumFractionDigits: 1}}) +
      (row.delta_unit === 'pp' ? '\u202f' + t('web.mcmp.pp', 'pp') : '\u202f%');
    return '<span style="color:' + col + ';font-weight:700;white-space:nowrap">' + arrow + ' ' + txt + '</span>';
  }}
  let h = '<div class="card" style="margin-bottom:10px"><div class="card-title">' + t('web.mcmp.title', 'This month vs. previous month and same month last year') + '</div>' +
    '<div style="font-size:11px;color:var(--muted);margin-bottom:6px">' +
    t('web.mcmp.sub', 'Each month up to day {{d}}, {{h}}:00', {{d: d.day, h: d.hour}}) + '</div>' +
    '<table class="data-table mcmp-table" style="width:100%;table-layout:fixed;font-size:12px"><thead><tr><th style="width:25%;padding:6px 4px"></th>' +
    '<th style="text-align:right;padding:6px 4px">' + esc(monthName(W.current, false)) + '</th>' +
    '<th style="text-align:right;padding:6px 4px">' + esc(monthName(W.previous_month, false)) + '</th>' +
    '<th style="text-align:right;padding:6px 4px">' + esc(monthName(W.previous_year, true)) + '</th></tr></thead><tbody>';
  // No earlier figure: one dash, not a second one for the missing change below it.
  function cell(v, dv, row) {{
    return '<div>' + val(v, row.metric) + '</div>' +
      (dv == null ? '' : '<div style="font-size:11px">' + delta(dv, row) + '</div>');
  }}
  d.rows.forEach(function(row) {{
    const L = labels[row.metric];
    const pc = 'padding:6px 4px;word-break:break-word;';
    h += '<tr><td style="' + pc + '">' + esc(L[0]) + '</td>' +
      '<td style="text-align:right;font-weight:700;' + pc + '">' + val(row.current, row.metric) + '</td>' +
      '<td style="text-align:right;' + pc + '">' + cell(row.previous_month, row.delta_prev_month, row) + '</td>' +
      '<td style="text-align:right;' + pc + '">' + cell(row.previous_year, row.delta_prev_year, row) + '</td></tr>';
  }});
  h += '</tbody></table></div>';
  box.innerHTML = h;
}}

/* ── Year in review: totals, months, peaks, biggest consumers, previous year ── */
var _yrYear = null;
function _yrToMonth() {{ const e = document.getElementById('mcmp-card'); if (e) e.scrollIntoView({{behavior: 'smooth'}}); return false; }}
async function loadYearReview(year) {{
  const box = document.getElementById('yr-card');
  if (!box) return;
  if (year) _yrYear = year;
  try {{
    const r = await fetch(seaUrl('/api/year_review' + (_yrYear ? '?year=' + _yrYear : '')));
    if (!r.ok) throw new Error(r.status);
    renderYearReview(await r.json(), box);
  }} catch(e) {{
    box.innerHTML = '';
  }}
}}

function renderYearReview(d, box) {{
  if (!d || !d.ok) {{ box.innerHTML = ''; return; }}
  const lang = document.documentElement.lang || 'de';
  const nowY = new Date().getFullYear();
  const T = d.totals || {{}};
  function num(v, dig) {{
    return Number(v).toLocaleString(lang, {{minimumFractionDigits: dig, maximumFractionDigits: dig}});
  }}
  function mname(m, style) {{
    return new Intl.DateTimeFormat(lang, {{month: style}}).format(new Date(Date.UTC(2001, m - 1, 15)));
  }}
  const sel = '<select aria-label="' + esc(t('web.yr.year', 'Year')) + '" onchange="loadYearReview(parseInt(this.value,10))" style="font-size:13px;min-height:32px;flex:none">' +
    [0, 1, 2, 3].map(function(i) {{ const y = nowY - i; return '<option value="' + y + '"' + (y === d.year ? ' selected' : '') + '>' + y + '</option>'; }}).join('') + '</select>';
  let h = '<div class="card" style="margin-bottom:10px"><div style="display:flex;align-items:center;justify-content:space-between;gap:8px">' +
    '<div class="card-title" style="margin:0">' + t('web.yr.title', 'Year in review {{y}}', {{y: d.year}}) + '</div>' + sel + '</div>';
  if (!d.has_data) {{
    box.innerHTML = h + '<p class="info-msg">' + t('web.yr.nodata', 'No measurements for this year.') + '</p></div>';
    return;
  }}
  if (d.partial && d.through) {{
    h += '<div style="font-size:11px;color:var(--muted);margin-bottom:6px">' +
      t('web.yr.partial', 'Year so far, up to {{d}} {{m}}', {{d: d.through.day, m: mname(d.through.month, 'long')}}) + '</div>';
  }}
  h += '<div class="metric-grid" style="margin-top:8px">';
  h += metricCardHtml(t('web.mcmp.consumption', 'Consumption'), num(T.consumption_kwh, 0) + '\u202fkWh', '');
  h += metricCardHtml(t('web.mcmp.cost', 'Cost'), num(T.cost_eur, 2) + '\u202f\u20ac', '');
  if (T.production_kwh != null) h += metricCardHtml(t('web.mcmp.production', 'Generation'), num(T.production_kwh, 0) + '\u202fkWh', '');
  if (T.autarky_pct != null) h += metricCardHtml(t('web.mcmp.autarky', 'Self-sufficiency'), num(T.autarky_pct, 1) + '\u202f%', '');
  if (T.co2_kg != null) h += metricCardHtml(t('web.mcmp.co2', 'CO\u2082'), num(T.co2_kg, 0) + '\u202fkg', '');
  h += '</div>';
  if (d.peak_day || d.peak_hour) h += '<div class="metric-grid" style="margin-top:8px">';
  if (d.peak_day) {{
    const pd = new Date(d.peak_day.date + 'T12:00:00');
    h += metricCardHtml(t('web.yr.peak_day', 'Highest day'), num(d.peak_day.kwh, 1) + '\u202fkWh',
      new Intl.DateTimeFormat(lang, {{day: 'numeric', month: 'short'}}).format(pd));
  }}
  if (d.peak_hour) {{
    const ph = new Date(d.peak_hour.date + 'T12:00:00');
    h += metricCardHtml(t('web.yr.peak_hour', 'Highest hour'), num(d.peak_hour.kwh, 2) + '\u202fkWh',
      new Intl.DateTimeFormat(lang, {{day: 'numeric', month: 'short'}}).format(ph) + ', ' + d.peak_hour.hour + ':00');
  }}
  if (d.peak_day || d.peak_hour) h += '</div>';
  // Months with a bar for the consumption.
  const mx = Math.max.apply(null, (d.months || []).map(function(m) {{ return m.consumption_kwh || 0; }}).concat([0.0001]));
  h += '<div class="card-title" style="margin-top:12px;font-size:13px">' + t('web.yr.months', 'Month by month') + '</div>' +
    '<table class="data-table fit-table" style="width:100%;table-layout:fixed;font-size:12px"><tbody>';
  (d.months || []).forEach(function(m) {{
    const v = m.consumption_kwh;
    const w = v == null ? 0 : Math.max(2, Math.round(v / mx * 100));
    h += '<tr><td style="width:16%;padding:5px 4px">' + esc(mname(m.month, 'short')) + '</td>' +
      '<td style="padding:5px 4px"><div style="height:8px;border-radius:4px;background:var(--accent,#3b82f6);width:' + w + '%"></div></td>' +
      '<td style="width:26%;text-align:right;padding:5px 4px;white-space:nowrap">' + (v == null ? '\u2013' : num(v, 0) + '\u202fkWh') + '</td>' +
      '<td style="width:22%;text-align:right;padding:5px 4px;white-space:nowrap">' + (m.cost_eur == null ? '\u2013' : num(m.cost_eur, 2) + '\u202f\u20ac') + '</td></tr>';
  }});
  h += '</tbody></table>';
  if (d.top && d.top.length) {{
    h += '<div class="card-title" style="margin-top:12px;font-size:13px">' + t('web.yr.top', 'Biggest consumers') + '</div>' +
      '<table class="data-table fit-table" style="width:100%;table-layout:fixed;font-size:12px"><tbody>';
    d.top.forEach(function(x) {{
      h += '<tr><td style="padding:5px 4px;word-break:break-word">' + esc(x.name) + '</td>' +
        '<td style="width:30%;text-align:right;padding:5px 4px;white-space:nowrap">' + num(x.kwh, 0) + '\u202fkWh</td>' +
        '<td style="width:20%;text-align:right;padding:5px 4px;white-space:nowrap">' + (x.share_pct == null ? '\u2013' : num(x.share_pct, 1) + '\u202f%') + '</td></tr>';
    }});
    h += '</tbody></table>';
  }}
  h += '<div class="card-title" style="margin-top:12px;font-size:13px">' + t('web.yr.vs_prev', 'Against {{y}}', {{y: d.year - 1}}) + '</div>';
  if (d.compare && d.compare.rows.length) {{
    const lab = {{consumption_kwh: t('web.mcmp.consumption', 'Consumption'), production_kwh: t('web.mcmp.production', 'Generation'),
      cost_eur: t('web.mcmp.cost', 'Cost'), autarky_pct: t('web.mcmp.autarky', 'Self-sufficiency'), co2_kg: t('web.mcmp.co2', 'CO\u2082')}};
    const unit = {{consumption_kwh: ['kWh', 0], production_kwh: ['kWh', 0], cost_eur: ['\u20ac', 2], autarky_pct: ['%', 1], co2_kg: ['kg', 0]}};
    function val(v, m) {{ return v == null ? '\u2013' : num(v, unit[m][1]) + '\u202f' + unit[m][0]; }}
    h += '<table class="data-table fit-table" style="width:100%;table-layout:fixed;font-size:12px"><tbody>';
    d.compare.rows.forEach(function(r) {{
      let dl = '<span style="color:var(--muted)">\u2013</span>';
      if (r.delta != null) {{
        const good = r.delta === 0 ? null : ((r.delta < 0) === !!r.lower_is_better);
        const col = good === null ? 'var(--muted)' : good ? '#16a34a' : '#dc2626';
        dl = '<span style="color:' + col + ';font-weight:700;white-space:nowrap">' + (r.delta > 0 ? '\u25b2 +' : r.delta < 0 ? '\u25bc ' : '\u25b6 ') +
          num(r.delta, 1) + '\u202f' + (r.delta_unit === 'pp' ? t('web.mcmp.pp', 'pp') : '%') + '</span>';
      }}
      h += '<tr><td style="padding:5px 4px;word-break:break-word">' + esc(lab[r.metric]) + '</td>' +
        '<td style="text-align:right;font-weight:700;padding:5px 4px;white-space:nowrap">' + val(r.current, r.metric) + '</td>' +
        '<td style="text-align:right;padding:5px 4px;white-space:nowrap">' + val(r.previous, r.metric) + '</td>' +
        '<td style="text-align:right;padding:5px 4px">' + dl + '</td></tr>';
    }});
    h += '</tbody></table>';
  }} else {{
    h += '<p class="info-msg">' + t('web.yr.no_prev', 'Not enough data from {{y}} to compare with.', {{y: d.year - 1}}) + '</p>';
  }}
  h += '<div class="card-title" style="margin-top:12px;font-size:13px">' + t('web.yx.title', 'Take the year with you') + '</div>' +
    '<p style="font-size:12px;margin:0 0 6px;color:var(--muted)">' + t('web.yx.hint', 'Consumption and cost per month and meter, for utility bills or tax.') + '</p>' +
    '<div style="display:flex;gap:8px;flex-wrap:wrap">' +
    ['csv', 'xlsx'].map(function(f) {{ return '<a class="btn" style="min-height:44px;display:inline-flex;align-items:center" href="' + seaUrl('/api/year_export?fmt=' + f + '&year=' + d.year) + '" download>' + (f === 'csv' ? t('web.yx.csv', 'Download CSV') : t('web.yx.xlsx', 'Download Excel')) + '</a>'; }}).join('') + '</div>' +
    '<p style="font-size:12px;margin:10px 0 0"><a href="#" onclick="return _yrToMonth()">' +
    t('web.yr.month_link', 'Compare this month with earlier months') + '</a></p></div>';
  box.innerHTML = h;
}}

function renderCosts(data, el) {{
  if (!data || !data.devices || data.devices.length === 0) {{
    el.innerHTML = '<p class="info-msg">' + t('web.dash.no_cost_data', 'No cost data available.') + '</p>';
    return;
  }}
  const spotActive = !!data.spot_enabled;
  let html = '';
  if (data.summary) {{
    const s = data.summary;
    html += '<div class="card" style="margin-bottom:10px"><div class="card-title">' + t('web.dash.summary', 'Summary') + '</div>' +
      '<div class="metric-grid">' +
      metricCardHtml(t('web.costs.today', 'Today'), fmt(s.today_eur,2,'\u20ac'), fmt(s.today_kwh,3,'kWh')) +
      metricCardHtml(t('web.costs.week', 'Week'), fmt(s.week_eur,2,'\u20ac'), fmt(s.week_kwh,3,'kWh')) +
      metricCardHtml(t('web.costs.month', 'Month'), fmt(s.month_eur,2,'\u20ac'), fmt(s.month_kwh,3,'kWh')) +
      metricCardHtml(t('web.costs.year', 'Year'), fmt(s.year_eur,2,'\u20ac'), fmt(s.year_kwh,3,'kWh')) +
      '</div></div>';
  }}
  html += '<div id="mcmp-card"></div><div id="yr-card"></div>';
  // \u2500\u2500 Energy balance (grid import / feed-in / self-consumption / tenant) \u2500\u2500
  if (data.balance_present && data.balance) {{
    var bcols = ['today','week','month','year'];
    var bhead = [t('web.costs.today','Today'), t('web.costs.week','Week'), t('web.costs.month','Month'), t('web.costs.year','Year')];
    var B = data.balance;
    var anyTenant = bcols.some(function(k){{ return B[k] && B[k].tenant_load_kwh > 0; }});
    function bcell(k, field, dec, unit) {{ var r = B[k]; return r && r[field] != null ? fmt(r[field], dec, unit) : '\u2013'; }}
    function brow(label, field, dec, unit, cls) {{
      var tds = bcols.map(function(k){{ return '<td style="text-align:right">' + bcell(k, field, dec, unit) + '</td>'; }}).join('');
      return '<tr class="' + (cls||'') + '"><td>' + label + '</td>' + tds + '</tr>';
    }}
    var bh = '<div class="card" style="margin-bottom:10px"><div class="card-title">\u26a1 ' + t('web.costs.balance_title','Energy balance') + '</div>';
    bh += '<div style="overflow-x:auto"><table class="data-table balance-table" style="width:100%"><thead><tr><th></th>';
    bh += bhead.map(function(h){{ return '<th style="text-align:right">' + h + '</th>'; }}).join('') + '</tr></thead><tbody>';
    bh += brow(t('web.costs.pv_production','PV production') + ' (kWh)', 'pv_production_kwh', 2, '');
    bh += brow(t('web.costs.self_consumption','Self-consumption') + ' (kWh)', 'self_consumption_kwh', 2, '');
    bh += brow(t('web.costs.grid_import','Grid import') + ' (kWh)', 'grid_import_kwh', 2, '');
    bh += brow(t('web.costs.feed_in','Feed-in') + ' (kWh)', 'grid_export_kwh', 2, '');
    var anyBatt = bcols.some(function(k){{ return B[k] && (B[k].battery_discharge_kwh > 0 || B[k].battery_charge_kwh > 0); }});
    if (anyBatt) {{
      // Battery from the storage's own view: charging is positive (energy in),
      // discharging is negative (energy out).
      bh += brow(t('web.costs.battery_in','Battery charge') + ' (kWh)', 'battery_charge_kwh', 2, '');
      var tdsBd = bcols.map(function(k){{ var r=B[k]; var v=(r && r.battery_discharge_kwh!=null) ? -Math.abs(r.battery_discharge_kwh) : null; return '<td style="text-align:right">' + (v==null ? '–' : fmt(v,2,'')) + '</td>'; }}).join('');
      bh += '<tr><td>' + t('web.costs.battery_out','Battery discharge') + ' (kWh)</td>' + tdsBd + '</tr>';
    }}
    bh += brow(t('web.costs.autarky','Self-sufficiency') + ' (%)', 'autarky_pct', 0, '');
    bh += '<tr><td colspan="5" style="border-top:2px solid var(--border,#333);padding:2px"></td></tr>';
    bh += brow('\u2192 ' + t('web.costs.grid_import','Grid import') + ' (\u20ac)', 'grid_import_eur', 2, '\u20ac');
    bh += brow('\u2190 ' + t('web.costs.feed_in','Feed-in') + ' (\u20ac ' + t('web.costs.earned','earned') + ')', 'feed_in_revenue_eur', 2, '\u20ac', 'balance-earn');
    bh += brow('\u2713 ' + t('web.dash.savings','Savings') + ' (\u20ac)', 'savings_eur', 2, '\u20ac', 'balance-earn');
    bh += '<tr class="balance-net" style="font-weight:bold"><td>' + t('web.costs.net_cost','Net electricity cost') + ' (\u20ac)</td>' +
          bcols.map(function(k){{ return '<td style="text-align:right">' + bcell(k,'net_cost_eur',2,'\u20ac') + '</td>'; }}).join('') + '</tr>';
    if (anyTenant) {{
      bh += brow(t('web.costs.tenant_billed','Tenant (billed)') + ' (\u20ac)', 'tenant_billed_eur', 2, '\u20ac');
    }}
    bh += '</tbody></table></div>';
    bh += '<div class="dev-meta" style="margin-top:6px">' + t('web.costs.feed_in','Feed-in') + ': ' + fmt((data.feed_in_tariff||0)*100, 2) + '\u202fct/kWh</div>';
    bh += '<div class="dev-meta" style="margin-top:2px">' + esc(t('web.solar.savings_rule','Savings = PV used directly + battery discharge, × tariff (battery charging counts when it is discharged)')) + '</div>';
    bh += '</div>';
    html += bh;
  }}
  // ── Plugs only (no meter): what the plugs drew, cost and CO₂, nothing about grid or feed-in ──
  if (data.plugs_only && data.plugs_balance) {{
    var pcols = ['today','week','month','year'];
    var phead = [t('web.costs.today','Today'), t('web.costs.week','Week'), t('web.costs.month','Month'), t('web.costs.year','Year')];
    var PB = data.plugs_balance;
    function prow(label, field, dec, unit, cls) {{
      var tds = pcols.map(function(k){{ var r = PB[k]; return '<td style="text-align:right">' + (r && r[field] != null ? fmt(r[field], dec, unit) : '–') + '</td>'; }}).join('');
      return '<tr class="' + (cls||'') + '"><td>' + label + '</td>' + tds + '</tr>';
    }}
    var ph = '<div class="card" style="margin-bottom:10px"><div class="card-title">⚡ ' + t('web.costs.balance_title','Energy balance') + '</div>';
    ph += '<div style="overflow-x:auto"><table class="data-table balance-table" style="width:100%"><thead><tr><th></th>';
    ph += phead.map(function(h){{ return '<th style="text-align:right">' + h + '</th>'; }}).join('') + '</tr></thead><tbody>';
    ph += prow(t('web.plugs_only.consumption','Consumption (plugs)') + ' (kWh)', 'total_load_kwh', 2, '');
    ph += prow(t('web.costs.net_cost','Net electricity cost') + ' (€)', 'net_cost_eur', 2, '€', 'balance-net');
    ph += prow('CO₂ (kg)', 'co2_kg', 2, '');
    ph += '</tbody></table></div>' + _plugsNoteHtml() + '</div>';
    html += ph;
  }}
  function spotSub(key, d) {{
    var v = d[key + '_spot_eur'];
    var f = d[key + '_eur'];
    if (!spotActive || v == null || v <= 0) return '';
    var diff = v - f;
    var arrow = diff > 0 ? '\u2191' : '\u2193';
    var color = diff <= 0 ? '#4caf50' : '#e53935';
    return '<span style="color:' + color + ';font-weight:bold">' + arrow + ' ' + Math.abs(diff).nf(2) + '\u202f\u20ac</span>';
  }}
  // 24h Spot Price Chart (at top, before device cards)
  if (data.spot_enabled && data.spot_chart && data.spot_chart.length > 0) {{
    var fixedCt = data.fixed_ct_per_kwh || 0;
    var curSpotHtml = '';
    if (data.current_spot_ct != null && fixedCt > 0) {{
      var delta = data.current_spot_ct - fixedCt;
      var arrow = delta > 0 ? '\u25b2' : '\u25bc';
      var sign = delta > 0 ? '+' : '';
      var priceColor = delta <= 0 ? '#4caf50' : '#e53935';
      curSpotHtml = '<div style="font-size:16px;font-weight:bold;color:' + priceColor + ';margin:2px 0 8px 0;white-space:nowrap">' +
        data.current_spot_ct.nf(1) + '\u202fct/kWh ' +
        '<span style="font-size:11px;font-weight:normal">(' + arrow + sign + delta.nf(1) + '\u202fct)</span></div>';
    }}
    html += '<div class="card" style="margin-bottom:10px">' +
      '<div style="font-size:12px;font-weight:650;color:#ff9800;margin-bottom:6px;text-transform:uppercase;letter-spacing:0.5px">' +
      '\u26a1 ' + t('spot.chart.title', 'Spot Price 24h').replace(/^[\u26a1\s]+/, '') + '</div>' +
      curSpotHtml +
      '<canvas id="spot-24h-chart" style="width:100%;height:160px"></canvas>' +
      '<div id="spot-chart-labels" style="display:flex;justify-content:space-between;font-size:10px;color:var(--muted);margin-top:2px;padding:0 4px"></div>' +
      '</div>';
  }}

  html += '<div class="card-grid">';
  data.devices.forEach(function(d) {{
    // Effective (solar-aware) cost when a PV/grid balance is available, else
    // the classic full-tariff cost.
    var hasEff = !!data.balance_present && !!d.cost_role;
    var eur = function(rng) {{ return hasEff ? d[rng + '_eff_eur'] : d[rng + '_eur']; }};
    var roleLbl, roleColor;
    if (hasEff && d.cost_role === 'grid') {{ roleLbl = t('web.costs.role_grid','Grid balance'); roleColor = '#e53935'; }}
    else if (hasEff && d.cost_role === 'tenant') {{ roleLbl = t('web.costs.role_tenant','Tenant \u00b7 full tariff'); roleColor = '#9c27b0'; }}
    else if (hasEff) {{ roleLbl = t('web.costs.role_owner','After solar'); roleColor = '#4caf50'; }}
    else {{ roleLbl = t('plots.dynprice.fixed','Fixed price'); roleColor = '#2196F3'; }}
    var fixedLabel = '<div style="font-size:11px;color:' + roleColor + ';margin-bottom:4px">\U0001f4b2 ' + roleLbl + '</div>';
    var fixedGrid = '<div class="metric-grid">' +
      metricCardHtml(t('web.costs.today', 'Today'), fmt(eur('today'),2,'\u20ac'), fmt(d.today_kwh,3,'kWh')) +
      metricCardHtml(t('web.costs.week', 'Week'), fmt(eur('week'),2,'\u20ac'), fmt(d.week_kwh,3,'kWh')) +
      metricCardHtml(t('web.costs.month', 'Month'), fmt(eur('month'),2,'\u20ac'), fmt(d.month_kwh,3,'kWh')) +
      metricCardHtml(t('web.costs.projected', 'Forecast'), fmt(hasEff ? d.proj_eff_eur : d.proj_eur,2,'\u20ac'), fmt(d.proj_kwh,1,'kWh')) +
      '</div>';
    // "without solar" comparison for owner/grid devices.
    if (hasEff && d.cost_role !== 'tenant') {{
      fixedGrid += '<div class="dev-meta" style="margin-top:4px;font-size:10px">' + t('web.costs.without_solar','without solar') + ': ' + t('web.costs.month','Month') + ' ' + fmt(d.month_eur,2,'\u20ac') + '</div>';
    }}
    // Dynamic tariff section
    var dynSection = spotActive
      ? '<div style="margin-top:8px;padding-top:8px;border-top:1px solid var(--border)">' +
          '<div style="font-size:11px;color:#ff9800;margin-bottom:4px">\u26a1 ' + t('spot.cost_label', 'Dyn. tariff') + '</div>' +
          '<div class="metric-grid">' +
          metricCardHtml(t('web.costs.today', 'Today'), fmt(d.today_spot_eur,2,'\u20ac'), spotSub('today',d), true) +
          metricCardHtml(t('web.costs.week', 'Week'), fmt(d.week_spot_eur,2,'\u20ac'), spotSub('week',d), true) +
          metricCardHtml(t('web.costs.month', 'Month'), fmt(d.month_spot_eur,2,'\u20ac'), spotSub('month',d), true) +
          metricCardHtml(t('web.costs.projected', 'Forecast'), fmt(d.proj_spot_eur||0,2,'\u20ac'), spotSub('proj',d), true) +
          '</div></div>'
      : '';
    // Card: fixed costs → dynamic costs
    html += '<div class="card">' +
      '<div class="card-title">' + esc(d.name || d.key) + '</div>' +
      fixedLabel + fixedGrid +
      dynSection +
      '</div>';
  }});
  html += '</div>';

  // ── Device cost ranking + donut (side by side) ──
  const devs = data.devices || [];
  if (devs.length > 1) {{
    html += '<div class="nilm-two-col" style="margin-top:10px">';
    // Cost donut
    html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.costs.breakdown','Cost breakdown') + ' (' + t('web.costs.month','Month') + ')</div>';
    html += '<canvas id="costs-donut" style="width:100%;height:200px"></canvas>';
    html += '<div id="costs-donut-legend" style="margin-top:6px"></div></div>';
    // Ranking bar
    html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.costs.ranking','Cost ranking') + '</div>';
    html += '<canvas id="costs-ranking-bar" style="width:100%;height:200px"></canvas></div>';
    html += '</div>';
  }}

  // ── Period comparison chart (today / week / month / year) ──
  if (data.summary) {{
    html += '<div class="card" style="margin-top:10px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.costs.period_compare','Period comparison') + '</div>';
    html += '<canvas id="costs-period-chart" style="width:100%;height:150px"></canvas></div>';
  }}

  // ── Per-device comparison bars (month kWh) ──
  if (devs.length > 1) {{
    html += '<div class="card" style="margin-top:10px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.costs.device_compare','Device comparison (month kWh)') + '</div>';
    devs.slice().sort(function(a,b){{ return (b.month_kwh||0) - (a.month_kwh||0); }}).forEach(function(d) {{
      const maxKwh = Math.max.apply(null, devs.map(function(x){{ return x.month_kwh||0; }})) || 1;
      const pct = Math.round((d.month_kwh||0) / maxKwh * 100);
      const share = data.summary && data.summary.month_kwh > 0 ? Math.round((d.month_kwh||0) / data.summary.month_kwh * 100) : 0;
      html += '<div style="margin-bottom:6px">';
      html += '<div style="display:flex;justify-content:space-between;font-size:12px;margin-bottom:2px"><span style="font-weight:600">' + esc(d.name||d.key) + '</span><span style="color:var(--muted)">' + fmt(d.month_kwh,1) + '\u202fkWh | ' + fmt(d.month_eur,2) + '\u202f\u20ac | ' + share + '%</span></div>';
      html += '<div style="background:var(--bg);border-radius:4px;height:8px;overflow:hidden"><div style="width:' + pct + '%;height:100%;background:var(--accent);border-radius:4px"></div></div>';
      html += '</div>';
    }});
    html += '</div>';
  }}

  // ── Projection card ──
  if (data.summary && data.summary.proj_kwh) {{
    const s = data.summary;
    html += '<div class="card" style="margin-top:10px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.costs.projection','Month projection') + '</div>';
    html += '<div class="nilm-metrics">';
    html += _nilmMetricCard('📅', t('web.costs.projected','Forecast'), fmt(s.proj_kwh,0) + '\u202fkWh', fmt(s.proj_eur,0) + '\u202f\u20ac');
    html += _nilmMetricCard('📆', t('web.costs.year_proj','Year projection'), fmt((s.proj_kwh||0)*12,0) + '\u202fkWh', fmt((s.proj_eur||0)*12,0) + '\u202f\u20ac');
    const lastM = s.last_month_kwh || 0;
    const projDelta = lastM > 0 ? Math.round(((s.proj_kwh||0) - lastM) / lastM * 100) : 0;
    const dIcon = projDelta > 5 ? '📈' : projDelta < -5 ? '📉' : '➡️';
    const dCol = projDelta > 5 ? '#dc2626' : projDelta < -5 ? '#16a34a' : 'var(--muted)';
    // No previous month measured (a new installation): a dash, not "0 %".
    if (lastM > 0) {{
      html += _nilmMetricCard(dIcon, t('web.costs.vs_last','vs. previous month'), '<span style="color:'+dCol+'">' + (projDelta>0?'+':'') + projDelta + '%</span>', t('web.costs.kwh_last_month','{{v}} kWh last month', {{v: fmt(lastM,0)}}));
    }} else {{
      html += _nilmMetricCard('➡️', t('web.costs.vs_last','vs. previous month'), '—', t('web.costs.kwh_last_month','{{v}} kWh last month', {{v: '—'}}));
    }}
    // Divide by the days that hold measurements (server: data_days), not by the
    // calendar day — a fresh installation would otherwise look far too cheap.
    const dataDays = (s.data_days && s.data_days > 0) ? s.data_days : Math.max(1, new Date().getDate());
    const dailyCost = (s.month_eur||0) / Math.max(1, dataDays);
    const dailySub = s.short_history
      ? t('web.costs.short_history','Based on {{n}} days of data', {{n: fmt(dataDays, Math.abs(dataDays - Math.round(dataDays)) < 0.05 ? 0 : 1)}})
      : fmt(dailyCost * 365,0) + ' ' + t('web.unit.eur_per_year','€/year');
    html += _nilmMetricCard('💰', t('web.costs.daily_avg','Daily average'), fmt(dailyCost,2) + '\u202f\u20ac', dailySub);
    html += '</div></div>';
  }}

  // Show upcoming tariff changes if any
  if (data.tariff_schedule && data.tariff_schedule.length > 0) {{
    html += '<div class="card" style="margin-top:10px"><div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:6px;text-transform:uppercase;letter-spacing:0.5px">' + t('settings.pricing.tariff_schedule', 'Tariff Schedule') + '</div>';
    html += '<table style="width:100%;font-size:12px;border-collapse:collapse">';
    html += '<tr style="border-bottom:1px solid var(--border)"><th style="text-align:left;padding:4px">' + t('settings.pricing.tariff_start_date', 'Start Date') + '</th><th style="text-align:right;padding:4px">' + t('settings.pricing.tariff_price', 'Price') + '</th><th style="text-align:right;padding:4px">' + t('settings.pricing.tariff_base_fee', 'Base Fee') + '</th></tr>';
    data.tariff_schedule.sort(function(a,b) {{ return a.start_date < b.start_date ? -1 : 1; }}).forEach(function(tp) {{
      var today = new Date().toISOString().slice(0,10);
      var active = tp.start_date <= today;
      var style = active ? 'font-weight:bold' : 'color:var(--muted)';
      html += '<tr style="border-bottom:1px solid var(--border);' + style + '"><td style="padding:4px">' + esc(seaFmt.iso(tp.start_date)) + (active ? ' \u2713' : '') + '</td><td style="text-align:right;padding:4px">' + tp.price.nf(4) + '\u202f\u20ac/kWh</td><td style="text-align:right;padding:4px">' + tp.base_fee.nf(2) + '\u202f\u20ac/' + t('web.costs.year', 'Year') + '</td></tr>';
    }});
    html += '</table></div>';
  }}

  el.innerHTML = html;

  // Draw charts
  requestAnimationFrame(function() {{
    if (data.spot_enabled && data.spot_chart && data.spot_chart.length > 0) {{
      _drawSpotChart(data.spot_chart, data.fixed_ct_per_kwh || 0);
    }}
    if (devs.length > 1) {{
      _drawCostsDonut(devs);
      _drawCostsRanking(devs);
    }}
    if (data.summary) _drawCostsPeriodChart(data.summary);
  }});
}}

function _drawCostsDonut(devs) {{
  const canvas = document.getElementById('costs-donut');
  const legend = document.getElementById('costs-donut-legend');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio||1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width*dpr; canvas.height = rect.height*dpr;
  ctx.scale(dpr,dpr);
  const W = rect.width, H = rect.height, cx = W/2, cy = H/2, R = Math.min(cx,cy)-8, r = R*0.55;
  // A pane that is still hidden (the background prefetch renders into it)
  // measures 0x0, which makes the radius negative and throws — aborting the
  // rest of the render. Nothing can be painted at this size anyway; the pane
  // draws for real when it is opened.
  if (!(R > 0)) return;
  const colors = ['#3b82f6','#ef4444','#f59e0b','#22c55e','#8b5cf6','#ec4899','#14b8a6','#f97316','#6366f1','#06b6d4'];
  const total = devs.reduce(function(s,d){{ return s + (d.month_eur||0); }},0) || 1;
  let angle = -Math.PI/2;
  let legHtml = '<div style="display:flex;flex-wrap:wrap;gap:4px">';
  devs.forEach(function(d,i) {{
    const v = d.month_eur || 0;
    if (v <= 0) return;
    const slice = (v/total)*Math.PI*2;
    const col = colors[i%colors.length];
    ctx.fillStyle = col;
    ctx.beginPath(); ctx.arc(cx,cy,R,angle,angle+slice); ctx.arc(cx,cy,r,angle+slice,angle,true); ctx.closePath(); ctx.fill();
    angle += slice;
    legHtml += '<span style="font-size:10px;display:flex;align-items:center;gap:2px"><span style="width:8px;height:8px;border-radius:50%;background:'+col+';display:inline-block"></span>'+esc(d.name||d.key)+' ('+fmt(v,2)+'\u20ac)</span>';
  }});
  ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--fg')||'#111';
  ctx.font = 'bold 16px sans-serif'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
  ctx.fillText(fmt(total,2) + '\u202f\u20ac', cx, cy-6);
  ctx.font = '10px sans-serif'; ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--muted')||'#666';
  ctx.fillText(t('web.costs.month','Month'), cx, cy+10);
  legHtml += '</div>';
  if (legend) legend.innerHTML = legHtml;
}}

function _drawCostsRanking(devs) {{
  const sorted = devs.slice().sort(function(a,b){{ return (b.month_eur||0)-(a.month_eur||0); }});
  const names = sorted.map(function(d){{ return (d.name||d.key).substring(0,14); }});
  const vals = sorted.map(function(d){{ return d.month_eur||0; }});
  const colors = ['#3b82f6','#ef4444','#f59e0b','#22c55e','#8b5cf6','#ec4899','#14b8a6','#f97316'];
  _drawBarChart('costs-ranking-bar', names, vals, {{colors: colors.slice(0, vals.length), decimals: 2}});
}}

function _drawCostsPeriodChart(s) {{
  const labels = [t('web.costs.today','Today'), t('web.costs.week','Week'), t('web.costs.month','Month'), t('web.costs.year','Year')];
  const kwh = [s.today_kwh||0, s.week_kwh||0, s.month_kwh||0, s.year_kwh||0];
  const eur = [s.today_eur||0, s.week_eur||0, s.month_eur||0, s.year_eur||0];
  // Draw as grouped bars: kWh + EUR
  const canvas = document.getElementById('costs-period-chart');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio||1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width*dpr; canvas.height = rect.height*dpr;
  ctx.scale(dpr,dpr);
  const W = rect.width, H = rect.height;
  const pad = {{top:10,right:10,bottom:24,left:44}};
  const cW = W-pad.left-pad.right, cH = H-pad.top-pad.bottom;
  const n = labels.length;
  const maxV = Math.max.apply(null, kwh.concat([0.1])) * 1.2;
  const groupW = cW / n;
  const barW = groupW * 0.35;
  const fg = getComputedStyle(document.body).getPropertyValue('--muted')||'#999';
  const border = getComputedStyle(document.body).getPropertyValue('--border')||'#e0e0e0';
  // Grid
  ctx.strokeStyle = border; ctx.lineWidth = 0.5;
  for (let i=0;i<=4;i++) {{
    const y = pad.top+cH-(cH*i/4);
    ctx.beginPath(); ctx.moveTo(pad.left,y); ctx.lineTo(pad.left+cW,y); ctx.stroke();
    ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText((maxV*i/4).nf(1), pad.left-4, y+3);
  }}
  // Bars
  labels.forEach(function(lbl, i) {{
    const x = pad.left + i * groupW;
    // kWh bar
    const h1 = (kwh[i]/maxV)*cH;
    ctx.fillStyle = '#3b82f6';
    ctx.beginPath();
    if (ctx.roundRect) ctx.roundRect(x+groupW*0.1, pad.top+cH-h1, barW, h1, [3,3,0,0]);
    else ctx.rect(x+groupW*0.1, pad.top+cH-h1, barW, h1);
    ctx.fill();
    // EUR label on bar
    ctx.fillStyle = '#f59e0b'; ctx.font = 'bold 9px sans-serif'; ctx.textAlign = 'center';
    ctx.fillText(fmt(eur[i],2)+'\u20ac', x+groupW*0.1+barW/2, pad.top+cH-h1-3);
    // Label
    ctx.fillStyle = fg; ctx.font = '10px sans-serif'; ctx.textAlign = 'center';
    ctx.fillText(lbl, x+groupW/2, pad.top+cH+14);
  }});
}}

function _drawSpotChart(hourly, fixedCt) {{
  window._lastSpotChart = hourly;
  window._lastSpotFixedCt = fixedCt;
  var canvas = document.getElementById('spot-24h-chart');
  if (!canvas) return;
  var rect = canvas.getBoundingClientRect();
  var dpr = window.devicePixelRatio || 1;
  canvas.width = rect.width * dpr;
  canvas.height = rect.height * dpr;
  var ctx = canvas.getContext('2d');
  ctx.scale(dpr, dpr);
  var W = rect.width, H = rect.height;
  var pad = {{top: 10, right: 10, bottom: 24, left: 44}};
  var plotW = W - pad.left - pad.right;
  var plotH = H - pad.top - pad.bottom;

  // Determine value range (ct/kWh) – allow negative spot prices
  var vals = hourly.map(function(h) {{ return h.total_ct; }});
  var minV = Math.min.apply(null, vals.concat([fixedCt]));
  var maxV = Math.max.apply(null, vals.concat([fixedCt]));
  var range = maxV - minV;
  if (range < 1) range = 1;
  minV = minV - range * 0.1;
  maxV = maxV + range * 0.15;
  // Always include zero in the visible range so positive bars sit on a baseline
  if (minV > 0) minV = 0;
  if (maxV < 0) maxV = 0;
  var vRange = maxV - minV;
  var zeroY = pad.top + plotH * (1 - (0 - minV) / vRange);

  // Background
  var isDark = document.documentElement.dataset.theme === 'dark';
  ctx.fillStyle = isDark ? '#111' : '#fff';
  ctx.fillRect(0, 0, W, H);

  // Grid
  ctx.strokeStyle = isDark ? 'rgba(255,255,255,0.1)' : 'rgba(0,0,0,0.08)';
  ctx.lineWidth = 0.5;
  for (var gi = 0; gi <= 4; gi++) {{
    var gy = pad.top + plotH * (1 - gi / 4);
    ctx.beginPath(); ctx.moveTo(pad.left, gy); ctx.lineTo(W - pad.right, gy); ctx.stroke();
    var gv = minV + vRange * gi / 4;
    ctx.fillStyle = isDark ? '#aaa' : '#666';
    ctx.font = '10px sans-serif';
    ctx.textAlign = 'right';
    ctx.fillText(gv.nf(1), pad.left - 4, gy + 3);
  }}

  // Y-axis label
  ctx.save();
  ctx.translate(10, pad.top + plotH / 2);
  ctx.rotate(-Math.PI / 2);
  ctx.fillStyle = isDark ? '#aaa' : '#666';
  ctx.font = '10px sans-serif';
  ctx.textAlign = 'center';
  ctx.fillText('ct/kWh', 0, 0);
  ctx.restore();

  // Fixed price line (dashed)
  var fixedY = pad.top + plotH * (1 - (fixedCt - minV) / vRange);
  ctx.setLineDash([6, 3]);
  ctx.strokeStyle = '#2196F3';
  ctx.lineWidth = 1.5;
  ctx.beginPath(); ctx.moveTo(pad.left, fixedY); ctx.lineTo(W - pad.right, fixedY); ctx.stroke();
  ctx.setLineDash([]);

  // Zero baseline (only visible if range crosses zero)
  if (minV < 0 && maxV > 0) {{
    ctx.strokeStyle = isDark ? 'rgba(255,255,255,0.35)' : 'rgba(0,0,0,0.4)';
    ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(pad.left, zeroY); ctx.lineTo(W - pad.right, zeroY); ctx.stroke();
  }}

  // Time axis. The spot series can MIX resolutions (hourly day-ahead future +
  // 15-min recent past), so bars must be placed by their real timestamp — not by
  // array index — otherwise the bars slide out of sync with the "jetzt" marker and
  // the x-axis labels (which are wall-clock based). Each slot spans [ts, next ts).
  var _n = hourly.length;
  var now = Date.now() / 1000;
  function _slotEnd(i) {{
    if (i + 1 < _n) return hourly[i + 1].ts;
    // Last slot: reuse the previous gap (fallback 1h) to give it a width.
    return hourly[i].ts + (i > 0 ? (hourly[i].ts - hourly[i - 1].ts) : 3600);
  }}
  var tStart = hourly[0].ts;
  var tEnd = _slotEnd(_n - 1);
  var tSpan = Math.max(1, tEnd - tStart);
  function _xAt(t) {{ return pad.left + (t - tStart) / tSpan * plotW; }}

  // Bars (bidirectional: positive bars grow up from zero, negative grow down)
  for (var i = 0; i < _n; i++) {{
    var h = hourly[i];
    var x = _xAt(h.ts);
    var xEnd = _xAt(_slotEnd(i));
    var barW = Math.max(1, xEnd - x - 1);
    var v = h.total_ct;
    var vY = pad.top + plotH * (1 - (v - minV) / vRange);
    var barH, y;
    if (v >= 0) {{ barH = Math.max(1, zeroY - vY); y = vY; }}
    else {{ barH = Math.max(1, vY - zeroY); y = zeroY; }}

    // Color: negative = special (purple, "you earn"), else by ratio vs fixed
    if (v < 0) ctx.fillStyle = '#7e57c2';
    else {{
      var ratio = fixedCt > 0 ? v / fixedCt : 1;
      if (ratio <= 0.7) ctx.fillStyle = '#4caf50';
      else if (ratio <= 0.9) ctx.fillStyle = '#8bc34a';
      else if (ratio <= 1.0) ctx.fillStyle = '#ffeb3b';
      else if (ratio <= 1.2) ctx.fillStyle = '#ff9800';
      else ctx.fillStyle = '#e53935';
    }}

    // Future hours: slightly transparent
    if (h.ts > now) ctx.globalAlpha = 0.5;
    else ctx.globalAlpha = 0.85;
    ctx.fillRect(x, y, barW, barH);
    ctx.globalAlpha = 1.0;
  }}

  // "Now" vertical marker line + label (same time axis as the bars)
  if (_n > 1 && now >= tStart && now <= tEnd) {{
    var nowX = _xAt(now);
    ctx.strokeStyle = '#ff1744';
    ctx.lineWidth = 2;
    ctx.setLineDash([4, 3]);
    ctx.beginPath(); ctx.moveTo(nowX, pad.top); ctx.lineTo(nowX, pad.top + plotH); ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle = '#ff1744';
    ctx.font = '10px sans-serif';
    ctx.textAlign = 'center';
    ctx.fillText(t('web.flow.now','Now').toLowerCase(), nowX, pad.top - 2);
  }}

  // Fixed-price label last (on top of the bars), on a solid pill so it stays readable
  ctx.font = '10px sans-serif';
  ctx.textAlign = 'left';
  var _fxTxt = t('plots.dynprice.fixed', 'Fixed') + '\u2009' + fixedCt.nf(1);
  var _fxW = ctx.measureText(_fxTxt).width + 8;
  var _fxY = Math.max(1, Math.min(H - pad.bottom - 15, fixedY - 16));
  ctx.fillStyle = isDark ? 'rgba(15,20,30,0.88)' : 'rgba(255,255,255,0.92)';
  ctx.fillRect(pad.left + 2, _fxY, _fxW, 14);
  ctx.strokeStyle = '#2196F3'; ctx.lineWidth = 1; ctx.setLineDash([]);
  ctx.strokeRect(pad.left + 2.5, _fxY + 0.5, _fxW - 1, 13);
  ctx.fillStyle = isDark ? '#6ab7ff' : '#0d5bb5';
  ctx.fillText(_fxTxt, pad.left + 6, _fxY + 10.5);

  // X-axis labels: left edge = tStart, right edge = tEnd, centre = time midpoint
  // (the label row is flex space-between, so the centre span sits at the pixel
  // centre, which now corresponds to the time midpoint of the axis).
  var lblEl = document.getElementById('spot-chart-labels');
  if (lblEl && _n > 0) {{
    var first = new Date(tStart * 1000);
    var last = new Date(tEnd * 1000);
    var mid = new Date(((tStart + tEnd) / 2) * 1000);
    function _fmtH(d) {{ return seaFmt.time(d) + ' ' + seaFmt.dayMonth(d); }}
    lblEl.innerHTML = '<span>' + _fmtH(first) + '</span><span>' + _fmtH(mid) + '</span><span>' + _fmtH(last) + '</span>';
  }}

  // Touch/hover tooltip (remove old one on redraw)
  var _oldTip = canvas.parentElement.querySelector('.spot-tip');
  if (_oldTip) _oldTip.remove();
  var _spotTip = document.createElement('div');
  _spotTip.className = 'spot-tip';
  var _tipBg = isDark ? '#2a1a00' : '#fff3e0';
  var _tipFg = isDark ? '#eee' : '#333';
  _spotTip.style.cssText = 'position:absolute;display:none;background:' + _tipBg + ';border:1px solid #ff9800;border-radius:6px;padding:4px 8px;font-size:11px;pointer-events:none;z-index:99;white-space:nowrap;color:' + _tipFg;
  canvas.parentElement.style.position = 'relative';
  canvas.parentElement.appendChild(_spotTip);

  function _spotHover(e) {{
    var r = canvas.getBoundingClientRect();
    var x = (e.touches ? e.touches[0].clientX : e.clientX) - r.left;
    // Invert the time axis to find the slot under the cursor (bars are placed by
    // timestamp, so index math would pick the wrong bar on mixed-resolution data).
    var tHov = tStart + (x - pad.left) / plotW * tSpan;
    var idx = -1;
    for (var _k = 0; _k < _n; _k++) {{
      if (tHov >= hourly[_k].ts && tHov < _slotEnd(_k)) {{ idx = _k; break; }}
    }}
    if (idx < 0) {{ _spotTip.style.display = 'none'; return; }}
    var h = hourly[idx];
    var d = new Date(h.ts * 1000);
    var hStr = seaFmt.time(d) + ' ' + seaFmt.dayMonth(d);
    _spotTip.innerHTML = '<b>' + hStr + '</b><br>' + t('web.js.spot', 'Spot') + ': ' + h.raw_ct.nf(1) + '\u202fct/kWh<br>' + t('web.tenants.total', 'Total') + ': ' + h.total_ct.nf(1) + '\u202fct/kWh';
    _spotTip.style.display = 'block';
    var tipX = Math.min(x, r.width - 120);
    _spotTip.style.left = tipX + 'px';
    _spotTip.style.top = '4px';
  }}
  if (canvas._spotHover) {{
    canvas.removeEventListener('mousemove', canvas._spotHover);
    canvas.removeEventListener('touchmove', canvas._spotHover);
  }}
  canvas._spotHover = _spotHover;
  canvas.addEventListener('mousemove', _spotHover);
  canvas.addEventListener('touchmove', _spotHover);
  canvas.addEventListener('mouseleave', function() {{ _spotTip.style.display = 'none'; }});
  canvas.addEventListener('touchend', function() {{ _spotTip.style.display = 'none'; }});
}}

function metricCardHtml(label, value, sub, rawSub) {{
  // Always render .metric-sub (with non-breaking space placeholder if empty)
  // so every card has the same height and values across cards align horizontally.
  var subHtml = sub ? (rawSub ? sub : esc(sub)) : '&nbsp;';
  return '<div class="metric-card">' +
    '<div class="metric-label">' + esc(label) + '</div>' +
    '<div class="metric-value">' + esc(value) + '</div>' +
    '<div class="metric-sub">' + subHtml + '</div>' +
    '</div>';
}}

/* ──────────────────────────────────────────────
   HEATMAP TAB
────────────────────────────────────────────── */
let _hmResizeInit = false;
function initHeatmap() {{
  const sel = document.getElementById('hm-device');
  if (sel.children.length === 0) {{
    DEVICES.forEach(function(d) {{
      const opt = document.createElement('option');
      opt.value = d.key; opt.textContent = d.name || d.key;
      sel.appendChild(opt);
    }});
  }}
  const ySel = document.getElementById('hm-year');
  if (ySel.children.length === 0) {{
    const now = new Date().getFullYear();
    for (let y = now; y >= now - 4; y--) {{
      const opt = document.createElement('option');
      opt.value = y; opt.textContent = y;
      ySel.appendChild(opt);
    }}
  }}
  if (!_hmResizeInit) {{
    _hmResizeInit = true;
    let _hmResizeTimer = null;
    window.addEventListener('resize', function() {{
      clearTimeout(_hmResizeTimer);
      _hmResizeTimer = setTimeout(function() {{
        if (currentPane === 'heatmap') loadHeatmap();
      }}, 200);
    }});
  }}
  loadHeatmap();
}}

/* ── Heatmap client cache + prefetch ───────────────────────────────────
   a user's HAOS instance serves /api/heatmap slowly, and the old periodic
   refresh blanked the panes *before* the (slow) fetch resolved, so the
   whole tab flickered — visible content, then blank, then content — every
   refresh cycle. We now cache every (device, year, unit, raw) response and
   render from cache instantly, only swapping in fresh data once it arrives:
   the view never goes blank again once it has been shown. A background
   prefetch warms the cache for every device (real + synthetic PV / battery
   / tenant) so switching the dropdown — or opening the tab at all — is
   instant. */
var _hmCache = {{}};      // key -> {{data, ts}}
var _hmInflight = {{}};   // key -> Promise (dedupe concurrent fetches)
var _hmPrefetching = false;
var _HM_STALE_MS = 30000; // silently re-fetch cached entries older than this
function _hmKey(device, year, unit, raw) {{
  return device + '|' + year + '|' + unit + '|' + (raw ? '1' : '0');
}}
function _hmCurrentKey() {{
  var d = document.getElementById('hm-device');
  var y = document.getElementById('hm-year');
  var u = document.getElementById('hm-unit');
  if (!d || !y || !u) return '';
  return _hmKey(d.value, y.value, u.value, _rawView);
}}
function _hmFetch(device, year, unit, raw) {{
  var key = _hmKey(device, year, unit, raw);
  if (_hmInflight[key]) return _hmInflight[key];
  var url = seaUrl('/api/heatmap?device=') + encodeURIComponent(device) + '&year=' + year + '&unit=' + unit + (raw ? '&raw=1' : '');
  var p = fetch(url).then(function(r) {{
    if (!r.ok) throw new Error(r.status);
    return r.json();
  }}).then(function(data) {{
    _hmCache[key] = {{ data: data, ts: Date.now() }};
    return data;
  }});
  // Drop the in-flight marker whether the fetch resolves or rejects.
  p.then(function() {{ delete _hmInflight[key]; }}, function() {{ delete _hmInflight[key]; }});
  _hmInflight[key] = p;
  return p;
}}
function _hmRender(data, unit) {{
  var calWrap = document.getElementById('hm-calendar-wrap');
  var hrWrap = document.getElementById('hm-hourly-wrap');
  var stWrap = document.getElementById('hm-stats-wrap');
  var chWrap = document.getElementById('hm-charts-wrap');
  /* Called from the cache on every activation and every 30s refresh — four
     containers rebuilt for a year of history that changes once an hour. */
  if (_tabSkipRender('heatmap', calWrap, [data, unit])) return;
  syncHmDevices(data.devices);
  if (data.summary && stWrap) renderHmStats(data, stWrap, unit);
  else if (stWrap) stWrap.innerHTML = '';
  renderHeatmapCalendar(data, calWrap, unit);
  renderHeatmapHourly(data, hrWrap, unit);
  if (data.summary && chWrap) renderHmCharts(data, chWrap, unit);
  else if (chWrap) chWrap.innerHTML = '';
}}

async function loadHeatmap() {{
  const device = document.getElementById('hm-device').value;
  const year = document.getElementById('hm-year').value;
  const unit = document.getElementById('hm-unit').value;
  const calWrap = document.getElementById('hm-calendar-wrap');
  const hrWrap = document.getElementById('hm-hourly-wrap');
  const stWrap = document.getElementById('hm-stats-wrap');
  const chWrap = document.getElementById('hm-charts-wrap');
  if (!device) {{
    calWrap.innerHTML = '<p class="info-msg">' + t('web.dash.select_device', 'Select a device.') + '</p>';
    hrWrap.innerHTML = ''; if (stWrap) stWrap.innerHTML = ''; if (chWrap) chWrap.innerHTML = '';
    return;
  }}
  const raw = _rawView;
  const key = _hmKey(device, year, unit, raw);
  const cached = _hmCache[key];
  if (cached) {{
    // Instant render from cache — no blanking, no flicker.
    _hmRender(cached.data, unit);
    // Silently refresh in the background if the entry has gone stale.
    if (Date.now() - cached.ts > _HM_STALE_MS) {{
      _hmFetch(device, year, unit, raw).then(function(data) {{
        if (_hmCurrentKey() === key) _hmRender(data, unit);
      }}).catch(function() {{}});
    }}
    _hmPrefetchSoon();
    return;
  }}
  // Nothing cached yet: show the spinner (unless this is a quiet periodic
  // refresh) and fetch. Leave the other panes untouched — they're empty.
  _spinner(calWrap, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const data = await _hmFetch(device, year, unit, raw);
    // The user may have changed device/year/unit while we were fetching.
    if (_hmCurrentKey() !== key) return;
    _hmRender(data, unit);
    _hmPrefetchSoon();
  }} catch(e) {{
    if (!_hmCache[key]) calWrap.innerHTML = '<p class="error-msg">' + t('web.error_label', 'Error') + ': ' + _friendlyErr(e) + '</p>';
  }}
}}

// Kick off a background prefetch shortly after an interactive load, so the
// bulk fetch never delays the render the user is waiting on.
function _hmPrefetchSoon() {{
  setTimeout(function() {{ try {{ prefetchAllHeatmaps(); }} catch(e) {{}} }}, 300);
}}

// Warm the cache with the heatmap for every device (real + synthetic
// PV / battery / tenant) for the currently-selected year/unit, so switching
// the dropdown is instant and the whole tab is ready before it's ever
// opened. Runs sequentially with a small gap so slow instances (a user's
// HAOS) aren't overwhelmed.
function prefetchAllHeatmaps() {{
  if (_hmPrefetching) return;
  var ySel = document.getElementById('hm-year');
  var uSel = document.getElementById('hm-unit');
  var year = (ySel && ySel.value) ? ySel.value : new Date().getFullYear();
  var unit = (uSel && uSel.value) ? uSel.value : 'kWh';
  var raw = _rawView;
  var seen = {{}};
  var keys = [];
  function addDev(k) {{ if (k && !seen[k]) {{ seen[k] = 1; keys.push(k); }} }}
  (typeof DEVICES !== 'undefined' ? DEVICES : []).forEach(function(d) {{ if (d) addDev(d.key); }});
  var sel = document.getElementById('hm-device');
  if (sel) for (var i = 0; i < sel.options.length; i++) addDev(sel.options[i].value);
  if (!keys.length) return;
  _hmPrefetching = true;
  var idx = 0;
  function step() {{
    if (idx >= keys.length) {{
      // A fetched device may have surfaced synthetic keys (PV, battery,
      // tenants) in its `devices` list — pull those in too, then stop.
      var added = false;
      Object.keys(_hmCache).forEach(function(ck) {{
        var d = _hmCache[ck].data;
        if (d && Array.isArray(d.devices)) d.devices.forEach(function(dev) {{
          if (dev && dev.key && !seen[dev.key]) {{ seen[dev.key] = 1; keys.push(dev.key); added = true; }}
        }});
      }});
      if (added) {{ step(); return; }}
      _hmPrefetching = false;
      return;
    }}
    var dev = keys[idx++];
    var k = _hmKey(dev, year, unit, raw);
    if (_hmCache[k]) {{ step(); return; }}
    _hmFetch(dev, year, unit, raw).then(function() {{ setTimeout(step, 120); }},
                                        function() {{ setTimeout(step, 120); }});
  }}
  step();
}}

/* ── Color functions ── */
function ratioColor(ratio) {{
  if (ratio <= 0.5) {{
    const t = ratio * 2;
    return 'rgb(' + Math.round(34 + 200 * t) + ',' + Math.round(197 - 18 * t) + ',' + Math.round(94 - 86 * t) + ')';
  }} else {{
    const t = (ratio - 0.5) * 2;
    return 'rgb(' + Math.round(234 + 5 * t) + ',' + Math.round(179 - 111 * t) + ',' + Math.round(8 + 60 * t) + ')';
  }}
}}
function ratioCo2Color(ratio) {{
  if (ratio <= 0.5) {{
    const t = ratio * 2;
    return 'rgb(255,' + Math.round(235 - 68 * t) + ',' + Math.round(132 - 94 * t) + ')';
  }} else {{
    const t = (ratio - 0.5) * 2;
    return 'rgb(' + Math.round(255 - 40 * t) + ',' + Math.round(167 - 142 * t) + ',' + Math.round(38 - 10 * t) + ')';
  }}
}}
function ratioEurColor(ratio) {{
  if (ratio <= 0.5) {{
    const t = ratio * 2;
    return 'rgb(' + Math.round(46 + 160 * t) + ',' + Math.round(204 - 64 * t) + ',' + Math.round(113 - 75 * t) + ')';
  }} else {{
    const t = (ratio - 0.5) * 2;
    return 'rgb(' + Math.round(206 + 25 * t) + ',' + Math.round(140 - 80 * t) + ',' + Math.round(38 + 15 * t) + ')';
  }}
}}
// Logical source colours: PV = gold (sun), battery charge = green (storing),
// battery discharge = amber (drawing down), grid feed-in / export = blue→purple.
// Owner/tenant consumption keeps the unit-based scale (ratioColor/…).
function ratioPvColor(r) {{ r = Math.max(0, Math.min(1, r));
  return 'rgb(' + Math.round(255 - 10*r) + ',' + Math.round(236 - 112*r) + ',' + Math.round(140 - 140*r) + ')'; }}   // #ffec8c → #f57c00
function ratioBattChargeColor(r) {{ r = Math.max(0, Math.min(1, r));
  return 'rgb(' + Math.round(200 - 173*r) + ',' + Math.round(230 - 90*r) + ',' + Math.round(201 - 131*r) + ')'; }}    // pale green → #1b8c46
function ratioBattDischargeColor(r) {{ r = Math.max(0, Math.min(1, r));
  return 'rgb(' + Math.round(255 - 25*r) + ',' + Math.round(213 - 105*r) + ',' + Math.round(150 - 130*r) + ')'; }}    // pale amber → #e66c14
function ratioFeedInColor(r) {{ r = Math.max(0, Math.min(1, r));
  return 'rgb(' + Math.round(96 + 28*r) + ',' + Math.round(165 - 107*r) + ',' + Math.round(250 - 13*r) + ')'; }}      // #60a5fa → #7c3aed
function hmColorFn(unit) {{ return unit === 'co2' ? ratioCo2Color : unit === 'eur' ? ratioEurColor : ratioColor; }}
// Pick a cell colour by the device's flow_role and the value's sign.
// posR = value / maxPositive, negR = value / minNegative (both land in 0..1).
function hmCellColor(v, posR, negR, role, unit) {{
  if (!v) return 'var(--chipbg)';
  if (v > 0) {{
    if (role === 'pv') return ratioPvColor(posR);
    if (role === 'battery') return ratioBattChargeColor(posR);
    if (role === 'grid') return ratioColor(posR);
    return hmColorFn(unit)(posR);
  }}
  if (role === 'battery') return ratioBattDischargeColor(negR);
  return ratioFeedInColor(negR);   // grid export / any other negative
}}
// Role-aware legend row.
function hmLegendHtml(role, unit, maxVal, minNeg) {{
  var h = '<div style="display:flex;align-items:center;gap:4px;margin-top:6px;font-size:10px;color:var(--muted);flex-wrap:wrap">';
  function ramp(fn, lbl) {{
    var s = '<span>' + lbl + '</span>';
    for (var i = 0; i <= 4; i++) s += '<div style="width:12px;height:12px;border-radius:2px;background:' + fn(i/4) + '"></div>';
    return s;
  }}
  if (role === 'battery') {{
    if (minNeg < 0) h += ramp(function(x){{return ratioBattDischargeColor(1-x);}}, t('web.hm.discharge','Discharge')) + '<span style="width:6px"></span>';
    h += ramp(ratioBattChargeColor, t('web.hm.charge','Charge'));
    h += '<span style="margin-left:auto">Max: ' + hmFmtVal(maxVal, unit) + (minNeg<0 ? ' / ' + hmFmtVal(minNeg, unit) : '') + '</span>';
  }} else if (role === 'pv') {{
    h += ramp(ratioPvColor, t('web.hm.generation','Generation'));
    h += '<span style="margin-left:auto">Max: ' + hmFmtVal(maxVal, unit) + '</span>';
  }} else if (role === 'grid') {{
    h += ramp(ratioColor, t('web.hm.import','Import'));
    if (minNeg < 0) h += '<span style="width:6px"></span>' + ramp(ratioFeedInColor, t('web.hm.feed_in','Feed-in'));
    h += '<span style="margin-left:auto">Max: ' + hmFmtVal(maxVal, unit) + '</span>';
  }} else {{
    h += '<span>' + t('web.hm.less','Less') + '</span>';
    for (var j = 0; j <= 4; j++) h += '<div style="width:12px;height:12px;border-radius:2px;background:' + hmColorFn(unit)(j/4) + '"></div>';
    h += '<span>' + t('web.hm.more','More') + '</span><span style="margin-left:auto">Max: ' + hmFmtVal(maxVal, unit) + '</span>';
  }}
  h += '</div>';
  return h;
}}
// Add any devices returned by /api/heatmap (incl. synthetic PV/battery) that
// aren't in the dropdown yet, preserving the current selection.
function syncHmDevices(list) {{
  if (!Array.isArray(list)) return;
  var sel = document.getElementById('hm-device');
  if (!sel) return;
  var have = {{}};
  for (var i = 0; i < sel.options.length; i++) have[sel.options[i].value] = 1;
  list.forEach(function(d) {{
    if (d && d.key && !have[d.key]) {{
      var opt = document.createElement('option');
      opt.value = d.key; opt.textContent = d.name || d.key;
      sel.appendChild(opt);
    }}
  }});
}}
function hmFmtVal(v, unit) {{
  if (unit === 'co2') return fmt(v, 1, 'g CO\u2082');
  if (unit === 'eur') return fmt(v, 2, '\u20ac');
  return fmt(v, 3, 'kWh');
}}
function _hmAxisPad(ctx, maxV, unit, minPad) {{
  var w = 0;
  for (var i = 0; i <= 4; i++) {{
    try {{ w = Math.max(w, ctx.measureText(hmFmtVal(maxV * i / 4, unit)).width || 0); }} catch (e) {{}}
  }}
  return Math.max(minPad, Math.ceil(w) + 8);
}}
function hmUnitLabel(unit) {{
  if (unit === 'co2') return 'g CO\u2082';
  if (unit === 'eur') return '\u20ac';
  return 'kWh';
}}

/* ── Summary statistics cards ── */
function renderHmStats(data, el, unit) {{
  var s = data.summary;
  if (!s) return;
  var u = hmUnitLabel(unit);
  var html = '<div class="nilm-metrics" style="margin-bottom:10px">';
  html += '<div class="card"><div class="metric-label">\u2211 ' + t('web.hm.total', 'Total') + '</div><div class="metric-value">' + hmFmtVal(s.total, unit) + '</div></div>';
  html += '<div class="card"><div class="metric-label">\u00f8 ' + t('web.hm.avg_daily', 'Daily avg') + '</div><div class="metric-value">' + hmFmtVal(s.avg_daily, unit) + '</div></div>';
  html += '<div class="card"><div class="metric-label">\U0001f4c5 ' + t('web.hm.days', 'Days') + '</div><div class="metric-value">' + (s.days_with_data || 0) + '</div></div>';
  html += '<div class="card"><div class="metric-label">\u23f0 ' + t('web.hm.peak_hour', 'Peak hour') + '</div><div class="metric-value">' + (s.peak_hour != null ? seaFmt.hourLabel(s.peak_hour) : '\u2013') + '</div><div style="font-size:10px;color:var(--muted)">\u00f8 ' + hmFmtVal(s.peak_hour_avg || 0, unit) + '</div></div>';
  html += '</div>';

  // Weekday vs Weekend + Peak/Min day
  html += '<div class="nilm-metrics">';
  html += '<div class="card"><div class="metric-label">\U0001f4bc ' + t('web.hm.weekday', 'Weekday avg') + '</div><div class="metric-value">' + hmFmtVal(s.weekday_avg, unit) + '</div></div>';
  html += '<div class="card"><div class="metric-label">\U0001f3d6\ufe0f ' + t('web.hm.weekend', 'Weekend avg') + '</div><div class="metric-value">' + hmFmtVal(s.weekend_avg, unit) + '</div></div>';
  if (s.peak_day) {{
    html += '<div class="card"><div class="metric-label">\U0001f4a5 ' + t('web.hm.peak_day', 'Peak day') + '</div><div class="metric-value">' + hmFmtVal(s.peak_day.value, unit) + '</div><div style="font-size:10px;color:var(--muted)">' + seaFmt.iso(s.peak_day.date) + '</div></div>';
  }}
  if (s.min_day) {{
    html += '<div class="card"><div class="metric-label">\U0001f33f ' + t('web.hm.min_day', 'Best day') + '</div><div class="metric-value">' + hmFmtVal(s.min_day.value, unit) + '</div><div style="font-size:10px;color:var(--muted)">' + seaFmt.iso(s.min_day.date) + '</div></div>';
  }}
  html += '</div>';
  el.innerHTML = html;
}}

/* Width a card's content gets inside this container (container minus the card's own padding). */
function _hmInnerWidth(el) {{
  const pane = el.closest('.pane') || document.body;
  const probe = pane.querySelector('.card') || el;
  const cs = getComputedStyle(probe);
  const pad = (parseFloat(cs.paddingLeft) || 0) + (parseFloat(cs.paddingRight) || 0) + (parseFloat(cs.borderLeftWidth) || 0) + (parseFloat(cs.borderRightWidth) || 0);
  return Math.max(120, (el.clientWidth || pane.clientWidth) - pad - 2);
}}

/* ── Calendar heatmap ── */
function renderHeatmapCalendar(data, el, unit) {{
  const calArr = data.calendar || [];
  const daily = {{}};
  calArr.forEach(function(item) {{ daily[item.date] = item.value; }});
  let year = parseInt(document.getElementById('hm-year').value);
  if (!Number.isFinite(year)) year = new Date().getFullYear();  // guard: NaN → infinite loop below
  const start = new Date(year, 0, 1);
  while (start.getDay() !== 1) start.setDate(start.getDate() - 1);
  const vals = Object.values(daily).filter(function(v) {{ return v > 0; }});
  const maxVal = vals.length ? Math.max(...vals) : 1;
  // Signed sources (grid, battery) also carry negatives (feed-in / discharge);
  // normalise those against the most-negative day for the blue/amber scales.
  const hmRole = data.flow_role || '';
  const _negVals = Object.values(daily).filter(function(v) {{ return v < 0; }});
  const minNeg = _negVals.length ? Math.min(...(_negVals)) : 0;

  const weeks = [];
  let cur = new Date(start);
  let coveredDec31 = false;
  while (!coveredDec31) {{
    const week = [];
    for (let d = 0; d < 7; d++) {{
      week.push(new Date(cur));
      if (cur.getFullYear() === year && cur.getMonth() === 11 && cur.getDate() === 31) coveredDec31 = true;
      cur.setDate(cur.getDate() + 1);
    }}
    weeks.push(week);
  }}

  const availW = _hmInnerWidth(el);
  const numWeeks = weeks.length;
  const calCellFromW = Math.floor((availW - (numWeeks - 1) * 2) / numWeeks);
  // Landscape needs ≥ 10 px per week; below that (phones) the year runs downwards instead.
  const portrait = calCellFromW < 10;
  const labelW = 34;
  const calCellSize = portrait
    ? Math.max(12, Math.min(Math.floor((availW - labelW - 6 * 2) / 7), 22))
    : Math.max(10, Math.min(calCellFromW, 18));

  const _dtfMonth = new Intl.DateTimeFormat(document.documentElement.lang || 'de', {{month: 'short'}});
  const monthNames = Array.from({{length: 12}}, function(_, i) {{ return _dtfMonth.format(new Date(2000, i, 1)); }});
  const _dtfDay = new Intl.DateTimeFormat(document.documentElement.lang || 'de', {{weekday: 'short'}});
  let monthLabelHtml = '<div class="hm-month-labels">';
  let lastMonth = -1;
  weeks.forEach(function(week) {{
    const m = week[0].getMonth();
    if (m !== lastMonth && week[0].getFullYear() === year) {{
      monthLabelHtml += '<span style="width:' + calCellSize + 'px">' + monthNames[m] + '</span>';
      lastMonth = m;
    }} else {{
      monthLabelHtml += '<span style="width:' + calCellSize + 'px"></span>';
    }}
  }});
  monthLabelHtml += '</div>';

  if (portrait) {{
    // Weekday header instead of month labels; months are named in front of their first week.
    monthLabelHtml = '<div class="hm-day-head"><span style="width:' + labelW + 'px"></span>';
    for (let i = 0; i < 7; i++) monthLabelHtml += '<span style="width:' + calCellSize + 'px">' + _dtfDay.format(new Date(2001, 0, 1 + i)).slice(0, 2) + '</span>';
    monthLabelHtml += '</div>';
  }}
  let gridHtml = '<div class="hm-grid' + (portrait ? ' portrait' : '') + '">';
  let lastLabeled = -1;
  weeks.forEach(function(week) {{
    gridHtml += '<div class="hm-week">';
    if (portrait) {{
      const firstIn = week.find(function(d) {{ return d.getFullYear() === year && d.getDate() <= 7; }});
      const m = firstIn ? firstIn.getMonth() : -1;
      const lbl = (m >= 0 && m !== lastLabeled) ? monthNames[m] : '';
      if (lbl) lastLabeled = m;
      gridHtml += '<span class="hm-week-label" style="width:' + labelW + 'px">' + lbl + '</span>';
    }}
    week.forEach(function(day) {{
      const key = day.toISOString().slice(0,10);
      const v = daily[key] || 0;
      const label = hmFmtVal(v, unit);
      const inYear = day.getFullYear() === year;
      const posR = maxVal > 0 ? v / maxVal : 0;
      const negR = minNeg < 0 ? v / minNeg : 0;
      const bg = inYear && v !== 0 ? hmCellColor(v, posR, negR, hmRole, unit) : 'var(--chipbg)';
      gridHtml += '<div class="hm-day" style="width:' + calCellSize + 'px;height:' + calCellSize + 'px;background:' + bg + '" data-date="' + key + '" data-val="' + label + '"></div>';
    }});
    gridHtml += '</div>';
  }});
  gridHtml += '</div>';

  // Color legend (role-aware: charge/discharge, generation, import/feed-in).
  var legendHtml = hmLegendHtml(hmRole, unit, maxVal, minNeg);

  el.innerHTML = '<div class="card"><div class="card-title">' + t('web.hm.year_overview', 'Year overview') + ' ' + year + '</div><div class="hm-calendar' + (portrait ? ' portrait' : '') + '">' + monthLabelHtml + gridHtml + '</div>' + legendHtml + '</div>';

  el.querySelectorAll('.hm-day').forEach(function(cell) {{
    cell.addEventListener('mousemove', function(e) {{ showHmTooltip(e, seaFmt.iso(cell.dataset.date) + ': ' + cell.dataset.val); }});
    cell.addEventListener('touchstart', function(e) {{ e.preventDefault(); showHmTooltip(e.touches[0], seaFmt.iso(cell.dataset.date) + ': ' + cell.dataset.val); }}, {{passive:false}});
    cell.addEventListener('mouseleave', hideHmTooltip);
    cell.addEventListener('touchend', hideHmTooltip);
  }});
}}

/* ── Hourly pattern table ── */
function renderHeatmapHourly(data, el, unit) {{
  const hourly = data.hourly;
  if (!hourly) return;
  const _dtfDay = new Intl.DateTimeFormat(document.documentElement.lang || 'de', {{weekday: 'short'}});
  const days = Array.from({{length: 7}}, function(_, i) {{ return _dtfDay.format(new Date(2001, 0, 1 + i)); }});
  const vals = [];
  const negVals = [];
  for (let d = 0; d < 7; d++) for (let h = 0; h < 24; h++) {{
    const v = (hourly[d] && hourly[d][h]) ? hourly[d][h] : 0;
    if (v > 0) vals.push(v);
    else if (v < 0) negVals.push(v);
  }}
  const maxVal = vals.length ? Math.max(...vals) : 1;
  const minNeg = negVals.length ? Math.min(...negVals) : 0;
  const hmRole = data.flow_role || '';

  const labelW = 26;
  // Landscape: 24 hour columns × 7 weekday rows. On narrow screens (a phone in the hand) the
  // hours would shrink to ~9 px, so the table turns: hours run downwards, weekdays across.
  const portrait = (_hmInnerWidth(el) - labelW) / 24 < 14;
  const availHHr = window.innerHeight - 290;
  const cellMaxH = portrait ? 28 : Math.max(10, Math.floor((availHHr - 20) / 7 - 2));
  const cellAt = function(d, h) {{
    const v = (hourly[d] && hourly[d][h]) ? hourly[d][h] : 0;
    const posR = maxVal > 0 ? v / maxVal : 0;
    const negR = minNeg < 0 ? v / minNeg : 0;
    const bg = v !== 0 ? hmCellColor(v, posR, negR, hmRole, unit) : 'var(--chipbg)';
    const title = days[d] + ' ' + h + 'h: ' + hmFmtVal(v, unit);
    return '<td class="hm-cell" style="background:' + bg + '" data-tip="' + title + '"></td>';
  }};
  const rowLabel = function(txt) {{
    return '<td style="width:' + labelW + 'px;font-size:9px;color:var(--muted);text-align:right;padding-right:3px;white-space:nowrap">' + txt + '</td>';
  }};

  let html = '<div class="card"><div class="card-title">' + t('web.dash.hourly_pattern', 'Hourly Pattern') + '</div>';
  html += '<div class="hm-table-wrap"><table class="hm-table' + (portrait ? ' portrait' : '') + '"><thead><tr>';
  html += '<th style="width:' + labelW + 'px"></th>';
  if (portrait) {{
    for (let d = 0; d < 7; d++) html += '<th class="hm-head">' + days[d] + '</th>';
    html += '</tr></thead><tbody>';
    for (let h = 0; h < 24; h++) {{
      html += '<tr>' + rowLabel(String(h));
      for (let d = 0; d < 7; d++) html += cellAt(d, h);
      html += '</tr>';
    }}
  }} else {{
    for (let h = 0; h < 24; h++) html += '<th class="hm-head">' + ((h % 3 === 0) ? String(h) : '') + '</th>';
    html += '</tr></thead><tbody>';
    for (let d = 0; d < 7; d++) {{
      html += '<tr>' + rowLabel(days[d]);
      for (let h = 0; h < 24; h++) html += cellAt(d, h);
      html += '</tr>';
    }}
  }}
  html += '</tbody></table></div></div>';
  el.innerHTML = html;
  // Square cells: the column width is whatever the fixed layout handed out; copy it into the row height.
  const probe = el.querySelector('.hm-cell');
  if (probe) {{
    const side = Math.max(8, Math.min(Math.round(probe.getBoundingClientRect().width), cellMaxH));
    el.querySelectorAll('.hm-cell').forEach(function(c) {{ c.style.height = side + 'px'; }});
  }}

  el.querySelectorAll('.hm-cell[data-tip]').forEach(function(cell) {{
    cell.addEventListener('mousemove', function(e) {{ showHmTooltip(e, cell.dataset.tip); }});
    cell.addEventListener('mouseleave', hideHmTooltip);
    cell.addEventListener('touchstart', function(e) {{ e.preventDefault(); showHmTooltip(e.touches[0], cell.dataset.tip); }}, {{passive:false}});
    cell.addEventListener('touchend', hideHmTooltip);
  }});
}}

/* ── Monthly + Weekday charts ── */
function renderHmCharts(data, el, unit) {{
  var s = data.summary;
  if (!s) return;
  var html = '<div class="nilm-two-col">';
  // Monthly bar chart
  if (s.monthly && Object.keys(s.monthly).length > 0) {{
    html += '<div class="card"><div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:6px;text-transform:uppercase;letter-spacing:.5px">' + t('web.hm.monthly', 'Monthly Breakdown') + '</div>';
    html += '<canvas id="hm-monthly-chart" style="width:100%;height:200px"></canvas></div>';
  }}
  // Weekday bar chart
  if (s.weekday_avgs) {{
    html += '<div class="card"><div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:6px;text-transform:uppercase;letter-spacing:.5px">' + t('web.hm.weekday_chart', 'Weekday Pattern') + '</div>';
    html += '<canvas id="hm-weekday-chart" style="width:100%;height:200px"></canvas></div>';
  }}
  html += '</div>';
  el.innerHTML = html;

  if (s.monthly && Object.keys(s.monthly).length > 0) {{
    setTimeout(function() {{ _drawHmMonthlyChart(s.monthly, unit); }}, 50);
  }}
  if (s.weekday_avgs) {{
    setTimeout(function() {{ _drawHmWeekdayChart(s.weekday_avgs, unit); }}, 60);
  }}
}}

function _hmInitCanvas(id) {{
  var el = document.getElementById(id);
  if (!el) return null;
  var dpr = window.devicePixelRatio || 1;
  var rect = el.getBoundingClientRect();
  el.width = rect.width * dpr; el.height = rect.height * dpr;
  var ctx = el.getContext('2d'); ctx.scale(dpr, dpr);
  return {{ctx: ctx, W: rect.width, H: rect.height}};
}}

function _drawHmMonthlyChart(monthly, unit) {{
  var c = _hmInitCanvas('hm-monthly-chart');
  if (!c) return;
  var ctx = c.ctx, W = c.W, H = c.H;
  var muted = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
  var border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';
  var pad = {{top: 10, right: 12, bottom: 28, left: 48}};
  var cW = W - pad.left - pad.right, cH = H - pad.top - pad.bottom;

  var months = [];
  for (var m = 1; m <= 12; m++) {{
    months.push({{ m: m, val: monthly[String(m)] || 0 }});
  }}
  var maxV = Math.max.apply(null, months.map(function(x){{ return x.val; }})) * 1.15 || 1;
  var barW = Math.max(6, (cW / 12) * 0.7);
  var _colorFn = hmColorFn(unit);
  var _dtfMonth = new Intl.DateTimeFormat(document.documentElement.lang || 'de', {{month: 'short'}});

  // Grid — the left margin grows with the widest axis label, so "0.172 kWh"
  // is never cut to ".172 kWh" at the canvas edge.
  ctx.strokeStyle = border; ctx.lineWidth = 0.5;
  ctx.fillStyle = muted; ctx.font = '10px sans-serif'; ctx.textAlign = 'right';
  pad.left = _hmAxisPad(ctx, maxV, unit, pad.left); cW = W - pad.left - pad.right;
  for (var i = 0; i <= 4; i++) {{
    var gy = pad.top + cH - (cH * i / 4);
    ctx.beginPath(); ctx.moveTo(pad.left, gy); ctx.lineTo(pad.left + cW, gy); ctx.stroke();
    ctx.fillText(hmFmtVal(maxV * i / 4, unit), pad.left - 4, gy + 3);
  }}

  barW = Math.max(6, (cW / 12) * 0.7);
  // Bars
  months.forEach(function(mo, idx) {{
    var x = pad.left + (cW * (idx + 0.5) / 12) - barW / 2;
    var bh = cH * (mo.val / maxV);
    var ratio = maxV > 0 ? mo.val / maxV : 0;
    ctx.fillStyle = _colorFn(ratio); ctx.globalAlpha = 0.85;
    ctx.fillRect(x, pad.top + cH - bh, barW, bh);
    ctx.globalAlpha = 1;
    // Value on top (short label)
    if (mo.val > 0) {{
      ctx.fillStyle = muted; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
      var lbl = unit === 'co2' ? Math.round(mo.val) + '' : (mo.val >= 10 ? mo.val.nf(0) : mo.val >= 1 ? mo.val.nf(1) : String(+mo.val.toPrecision(2)));
      ctx.fillText(lbl, x + barW / 2, pad.top + cH - bh - 4);
    }}
  }});

  // X-axis
  ctx.fillStyle = muted; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
  months.forEach(function(mo, idx) {{
    var lbl = _dtfMonth.format(new Date(2000, mo.m - 1, 1));
    ctx.fillText(lbl, pad.left + (cW * (idx + 0.5) / 12), pad.top + cH + 16);
  }});
}}

function _drawHmWeekdayChart(weekdayAvgs, unit) {{
  var c = _hmInitCanvas('hm-weekday-chart');
  if (!c) return;
  var ctx = c.ctx, W = c.W, H = c.H;
  var muted = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
  var border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';
  var pad = {{top: 10, right: 12, bottom: 28, left: 48}};
  var cW = W - pad.left - pad.right, cH = H - pad.top - pad.bottom;

  var _dtfDay = new Intl.DateTimeFormat(document.documentElement.lang || 'de', {{weekday: 'short'}});
  var days = [];
  for (var d = 0; d < 7; d++) {{
    days.push({{ d: d, val: weekdayAvgs[String(d)] || 0, label: _dtfDay.format(new Date(2001, 0, 1 + d)) }});
  }}
  var maxV = Math.max.apply(null, days.map(function(x){{ return x.val; }})) * 1.15 || 1;
  var barW = Math.max(10, (cW / 7) * 0.6);

  // Grid — the left margin grows with the widest axis label, so "0.172 kWh"
  // is never cut to ".172 kWh" at the canvas edge.
  ctx.strokeStyle = border; ctx.lineWidth = 0.5;
  ctx.fillStyle = muted; ctx.font = '10px sans-serif'; ctx.textAlign = 'right';
  pad.left = _hmAxisPad(ctx, maxV, unit, pad.left); cW = W - pad.left - pad.right;
  for (var i = 0; i <= 4; i++) {{
    var gy = pad.top + cH - (cH * i / 4);
    ctx.beginPath(); ctx.moveTo(pad.left, gy); ctx.lineTo(pad.left + cW, gy); ctx.stroke();
    ctx.fillText(hmFmtVal(maxV * i / 4, unit), pad.left - 4, gy + 3);
  }}

  barW = Math.max(10, (cW / 7) * 0.6);
  // Bars (weekday=blue, weekend=orange)
  days.forEach(function(dy, idx) {{
    var x = pad.left + (cW * (idx + 0.5) / 7) - barW / 2;
    var bh = cH * (dy.val / maxV);
    var isWeekend = idx >= 5;
    ctx.fillStyle = isWeekend ? 'rgba(230,126,34,0.8)' : 'rgba(52,152,219,0.8)';
    ctx.fillRect(x, pad.top + cH - bh, barW, bh);
    // Value
    if (dy.val > 0) {{
      ctx.fillStyle = muted; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
      ctx.fillText(hmFmtVal(dy.val, unit), x + barW / 2, pad.top + cH - bh - 4);
    }}
  }});

  // X-axis + legend
  ctx.fillStyle = muted; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
  days.forEach(function(dy, idx) {{
    ctx.fillText(dy.label, pad.left + (cW * (idx + 0.5) / 7), pad.top + cH + 16);
  }});
  // Legend
  ctx.fillStyle = 'rgba(52,152,219,0.8)'; ctx.fillRect(W - 100, 4, 10, 10);
  ctx.fillStyle = muted; ctx.textAlign = 'left'; ctx.font = '9px sans-serif';
  ctx.fillText(t('web.hm.weekday', 'Weekday'), W - 86, 13);
  ctx.fillStyle = 'rgba(230,126,34,0.8)'; ctx.fillRect(W - 100, 18, 10, 10);
  ctx.fillStyle = muted; ctx.fillText(t('web.hm.weekend', 'Weekend'), W - 86, 27);
}}

function showHmTooltip(e, text) {{
  const tt = document.getElementById('hm-tooltip');
  tt.textContent = text;
  tt.style.display = 'block';
  tt.style.left = (e.clientX + 10) + 'px';
  tt.style.top = (e.clientY - 30) + 'px';
}}
function hideHmTooltip() {{
  document.getElementById('hm-tooltip').style.display = 'none';
}}

/* ──────────────────────────────────────────────
   CO₂ TAB
────────────────────────────────────────────── */
let _co2LiveTimer = null;
// The 6h forecast changes once an HOUR. Re-rendering its DOM once a SECOND
// threw away every tile (and, under a skin, re-ran the colour pass over the
// fresh nodes) — that was the visible flicker. These signatures gate the
// rebuild on the payload actually differing.
let _co2FcSig = '';
let _co2HeroSig = '';
let _co2RatesSig = '';

let _co2Range = '24h';
async function loadCo2(range) {{
  if (range) _co2Range = range;
  const el = document.getElementById('co2-content');
  const quiet = _quietRefresh;
  _spinner(el, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const r = await fetch(seaUrl('/api/co2?range=') + _co2Range);
    if (!r.ok) throw new Error(r.status);
    const data = await r.json();
    data._range = _co2Range;
    renderCo2(data, el);
    _startCo2LiveRates();
  }} catch(e) {{
    _tabFail(el, e, quiet);
  }}
}}

function _startCo2LiveRates() {{
  _stopCo2LiveRates();
  _co2LiveTimer = setInterval(_refreshCo2LiveRates, 1000);
}}
function _stopCo2LiveRates() {{
  if (_co2LiveTimer) {{ clearInterval(_co2LiveTimer); _co2LiveTimer = null; }}
}}

async function _refreshCo2LiveRates() {{
  if (currentPane !== 'co2') {{ _stopCo2LiveRates(); return; }}
  try {{
    const r = await fetch(seaUrl('/api/co2_live'));
    if (!r.ok) return;
    const data = await r.json();
    if (!data || !data.ok) return;
    // Update hero intensity
    const hero = document.getElementById('co2-hero-value');
    if (hero && data.current_intensity !== undefined) {{
      const hsig = data.current_intensity.nf(0) + '|' + (data.green_threshold||150) + '|' + (data.dirty_threshold||400);
      if (hsig !== _co2HeroSig) {{
        _co2HeroSig = hsig;
        hero.innerHTML = data.current_intensity.nf(0) + ' <span style="font-size:16px">g/kWh</span>';
        hero.style.color = _co2Color(data.current_intensity, data.green_threshold || 150, data.dirty_threshold || 400);
      }}
    }}
    // Update timestamp
    const heroTs = document.getElementById('co2-hero-ts');
    if (heroTs && data.intensity_hour_ts) {{
      const _d = new Date(data.intensity_hour_ts * 1000);
      const _tsStr = seaFmt.dateTime(_d);
      heroTs.textContent = heroTs.textContent.replace(/\xb7[^\xb7]*$/, '\xb7 ' + _tsStr);
    }}
    // Refresh the 6h forecast strip — but only when it actually changed.
    const fcWrap = document.getElementById('co2-forecast-wrap');
    if (fcWrap && data.forecast !== undefined) {{
      const fsig = _co2FcSignature(data);
      if (fsig !== _co2FcSig) {{
        _co2FcSig = fsig;
        fcWrap.innerHTML = _renderCo2Forecast(data, data.green_threshold || 150, data.dirty_threshold || 400);
      }}
    }}
    // Update device rates table
    const tbody = document.getElementById('co2-rates-tbody');
    try {{
      var _lmEl = document.getElementById('co2-live-mix');
      if (_lmEl && data.live_mix) _lmEl.textContent = _co2LiveMixText(data.live_mix);
      var _lmBar = document.getElementById('co2-live-mix-bar');
      if (_lmBar && data.live_mix && data.live_mix.load_w > 0) {{
        // Three segments are already there: set their share, never rebuild the
        // nodes — a rebuilt bar every second is a bar that visibly twitches.
        if (_lmBar.children.length === 3) {{
          var _lmv = [data.live_mix.grid || 0, data.live_mix.pv || 0, data.live_mix.battery || 0];
          for (var _li = 0; _li < 3; _li++) {{ var _fx = String(_lmv[_li]); if (_lmBar.children[_li].style.flex !== _fx) _lmBar.children[_li].style.flex = _fx; }}
        }} else _lmBar.innerHTML = _co2LiveMixBar(data.live_mix);
      }}
    }} catch (e) {{}}
    if (tbody && data.device_rates) {{
      // Same devices in the same order? Then only the two numbers move — rewriting
      // the rows would drop the row under the cursor on every tick.
      const rsig = data.device_rates.map(function(r) {{ return r.name; }}).join('\u0001');
      if (rsig === _co2RatesSig && tbody.rows.length === data.device_rates.length) {{
        data.device_rates.forEach(function(r, i) {{
          const cells = tbody.rows[i].cells;
          if (cells[1]) cells[1].textContent = r.watts.nf(0);
          if (cells[2]) cells[2].textContent = r.co2_g_h.nf(1);
        }});
      }} else {{
        _co2RatesSig = rsig;
        let rows = '';
        data.device_rates.forEach(function(r) {{
          rows += '<tr style="border-bottom:1px solid var(--border)"><td style="padding:4px">' + esc(r.name) + '</td><td style="text-align:right;padding:4px">' + r.watts.nf(0) + '</td><td style="text-align:right;padding:4px;font-weight:600">' + r.co2_g_h.nf(1) + '</td></tr>';
        }});
        tbody.innerHTML = rows;
      }}
    }}
  }} catch(e) {{}}
}}

function _co2FcSignature(data) {{
  const fc = (data && data.forecast) || [];
  let s = String(data && data.forecast_updated_ts || 0) + '|' +
          String(data && data.green_threshold || 0) + '|' +
          String(data && data.dirty_threshold || 0) + '|' + fc.length;
  for (let i = 0; i < fc.length; i++) {{
    const p = fc[i];
    s += '|' + p.hour_ts + ',' + p.intensity_g_per_kwh + ',' + p.baseline_g_per_kwh +
         ',' + p.cloud_cover_pct + ',' + p.wind_ms + ',' + p.temp_c;
  }}
  return s;
}}

function _renderCo2Forecast(data, green, dirty) {{
  const fc = (data && data.forecast) || [];
  if (!fc.length && data && data.current_source === 'configured') {{
    // No provider key: there is no live mix to forecast from — say what the
    // figures use instead of "being computed" forever.
    return '<div class="card co2fc-card"><div class="co2fc-wait">' +
      t('web.co2.no_live_source', 'No live CO₂ data: all figures use the CO₂ intensity from Settings → Prices. For live values and the 6 h forecast, enter an ENTSO-E or Electricity Maps API key in Settings.') +
      '</div></div>';
  }}
  if (!fc.length) {{
    return '<div class="card co2fc-card"><div class="co2fc-wait">' +
      t('web.co2.forecast_waiting', '6h forecast being computed (trend + Open-Meteo weather) \u2026') +
      '</div></div>';
  }}
  // Heights are relative to THIS window, so six similar hours still read as a
  // curve instead of six identical full bars.
  const vals = fc.map(function(p) {{ return p.intensity_g_per_kwh; }});
  const lo = Math.min.apply(null, vals);
  const hi = Math.max.apply(null, vals);
  const span = (hi - lo) || 1;
  let bestI = 0;
  for (let k = 1; k < vals.length; k++) {{ if (vals[k] < vals[bestI]) bestI = k; }}
  const bestD = new Date(fc[bestI].hour_ts * 1000);
  const bestHH = bestD.toLocaleTimeString(_locale(), {{hour:'2-digit',minute:'2-digit'}});

  let html = '<div class="card co2fc-card">';
  html += '<div class="co2fc-head">';
  html += '<div class="co2fc-title">' + t('web.co2.forecast_6h', '6h forecast (trend + weather)') + '</div>';
  html += '<div class="co2fc-headright">';
  html += '<span class="co2fc-best-chip">\u2605 ' + t('web.co2.best_hour', 'best hour') + ' ' + bestHH + '</span>';
  const upd = data.forecast_updated_ts ? new Date(data.forecast_updated_ts * 1000) : null;
  if (upd) html += '<span class="co2fc-upd">\u21bb ' + upd.toLocaleTimeString(_locale(), {{hour:'2-digit',minute:'2-digit'}}) + '</span>';
  html += '</div></div>';

  html += '<div class="co2fc-grid">';
  fc.forEach(function(p, idx) {{
    const d = new Date(p.hour_ts * 1000);
    const hh = d.toLocaleTimeString(_locale(), {{hour:'2-digit',minute:'2-digit'}});
    const col = _co2Color(p.intensity_g_per_kwh, green, dirty);
    const pct = Math.round(22 + 78 * ((p.intensity_g_per_kwh - lo) / span));
    const delta = Math.round(p.intensity_g_per_kwh - p.baseline_g_per_kwh);
    const arrow = delta < -3 ? '\u2193' : (delta > 3 ? '\u2191' : '\u2192');
    const dCls = delta < -3 ? 'down' : (delta > 3 ? 'up' : 'flat');
    const wicon = p.cloud_cover_pct < 30 ? '\u2600\ufe0f' : (p.cloud_cover_pct > 70 ? '\u2601\ufe0f' : '\u26c5');
    const windHint = p.wind_ms >= 8 ? ' \U0001F4A8' : '';
    const tip = t('web.co2.tip_clouds','Clouds') + ': ' + p.cloud_cover_pct.nf(0) + '% \u00b7 ' +
                t('web.co2.tip_wind','Wind') + ': ' + p.wind_ms.nf(1) + '\u202fm/s \u00b7 ' + p.temp_c.nf(0) + '\u00b0C';
    html += '<div class="co2fc-cell"' + (idx === bestI ? ' data-best="1"' : '') + ' title="' + esc(tip) + '">';
    html += '<span class="co2fc-fill" style="height:' + pct + '%;background:linear-gradient(to top, ' + col + ', transparent)"></span>';
    html += '<span class="co2fc-body">';
    html += '<span class="co2fc-hour">' + hh + '</span>';
    html += '<span class="co2fc-val" style="color:' + col + '">' + p.intensity_g_per_kwh.nf(0) + '</span>';
    html += '<span class="co2fc-unit">g/kWh</span>';
    html += '<span class="co2fc-delta ' + dCls + '">' + arrow + ' ' + (delta === 0 ? '0' : (delta > 0 ? '+' : '') + delta) + '</span>';
    html += '<span class="co2fc-wx">' + wicon + ' ' + p.temp_c.nf(0) + '\u00b0' + windHint + '</span>';
    html += '</span></div>';
  }});
  html += '</div>';
  html += '<div class="co2fc-hint">' +
    t('web.co2.forecast_hint', 'Based on 14-day trend for this hour \u00d7 weather forecast (wind, sun, temperature)') + '</div>';
  html += '</div>';
  return html;
}}

function _co2Color(val, green, dirty) {{
  let rgb;
  if (val <= green) rgb = [76, 175, 80];
  else if (val >= dirty) rgb = [229, 57, 53];
  else {{
    const ratio = (val - green) / (dirty - green);
    rgb = ratio < 0.5 ? [Math.round(255 * ratio * 2), 175, 80]
                      : [229, Math.round(175 * (1 - (ratio - 0.5) * 2)), 53];
  }}
  // On the light card these text colours reach only 2.9:1; darken them to hold 4.5:1.
  if (document.documentElement.getAttribute('data-theme') === 'light') rgb = rgb.map(function(c) {{ return Math.round(c * 0.62); }});
  return 'rgb(' + rgb.join(',') + ')';
}}

const SRC_COL = {{solar:'#fdd835', battery:'#22c55e', grid:'#ef4444'}};

function setCo2Period(p) {{
  window._co2FpPeriod = p;
  const card = document.getElementById('co2-origin-card');
  if (card && window._co2FpData) card.innerHTML = _co2OriginHtml(window._co2FpData, p, window._co2LastData || {{}});
}}

function _co2OriginHtml(FP, period, data) {{
  const F = FP[period] || FP.month || {{}};
  const labels = {{today: t('web.costs.today','Today'), week: t('web.costs.week','Week'), month: t('web.costs.month','Month'), year: t('web.costs.year','Year')}};
  let h = '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:6px">';
  h += '<div class="card-title" style="margin:0">☀️ ' + t('web.co2.origin_title', 'Origin & manufacturing') + '</div>';
  h += '<div style="display:flex;gap:4px">';
  ['today','week','month','year'].forEach(function(p) {{
    if (!FP[p]) return;
    const act = p === period ? 'background:var(--accent);color:#fff;' : 'background:var(--chipbg);color:var(--fg);';
    h += '<button onclick="setCo2Period(\\u0027' + p + '\\u0027)" style="border:none;border-radius:8px;padding:4px 10px;font-size:11px;cursor:pointer;' + act + '">' + labels[p] + '</button>';
  }});
  h += '</div></div>';
  const net = F.net_kg || 0, gK = F.grid_kg || 0, pK = F.pv_embodied_kg || 0, bK = F.battery_kg != null ? F.battery_kg : ((F.battery_embodied_kg||0));
  const tot = gK + pK + bK;
  const pct = function(v) {{ return tot > 0 ? (v / tot * 100) : 0; }};
  // Stacked origin bar
  h += '<div style="display:flex;height:22px;border-radius:8px;overflow:hidden;margin-top:10px;background:var(--chipbg)">';
  if (gK > 0) h += '<div style="flex:' + gK + ';background:' + SRC_COL.grid + '" title="' + t('web.co2.src_grid','Grid') + ' ' + gK.nf(2) + '\u202fkg"></div>';
  if (pK > 0) h += '<div style="flex:' + pK + ';background:' + SRC_COL.solar + '" title="' + t('web.co2.src_pv','PV (manufacturing)') + ' ' + pK.nf(2) + '\u202fkg"></div>';
  if (bK > 0) h += '<div style="flex:' + bK + ';background:' + SRC_COL.battery + '" title="' + t('web.co2.src_battery','Battery') + ' ' + bK.nf(2) + '\u202fkg"></div>';
  h += '</div>';
  // Rows: what, kWh, factor, kg, share
  const row = function(col, name, kwh, factor, kg, note) {{
    return '<tr><td style="padding:5px 4px;white-space:nowrap"><span class="co2-dot" style="background:' + col + '"></span>' + name + (note ? '<div style="font-size:10px;color:var(--muted);white-space:normal">' + note + '</div>' : '') + '</td>'
      + '<td style="text-align:right;padding:5px 4px">' + (kwh == null ? '' : kwh.nf(1) + '\u202fkWh') + '</td>'
      + '<td class="col-fac" style="text-align:right;padding:5px 4px;color:var(--muted)">' + (factor == null ? '' : factor) + '</td>'
      + '<td style="text-align:right;padding:5px 4px;font-weight:650">' + kg.nf(2) + '\u202fkg</td>'
      + '<td class="col-pct" style="text-align:right;padding:5px 4px;color:var(--muted)">' + pct(kg).nf(0) + '%</td></tr>';
  }};
  h += '<div style="overflow-x:auto"><table class="co2-origin-table fit-table" style="width:100%;font-size:12px;border-collapse:collapse;margin-top:8px">';
  h += '<tr style="color:var(--muted);font-size:10px;text-transform:uppercase;letter-spacing:.4px"><th style="text-align:left;padding:2px 4px">' + t('web.co2.origin_col', 'Origin') + '</th><th style="text-align:right;padding:2px 4px">kWh</th><th class="col-fac" style="text-align:right;padding:2px 4px">g/kWh</th><th style="text-align:right;padding:2px 4px">CO₂</th><th class="col-pct" style="text-align:right;padding:2px 4px">%</th></tr>';
  h += row(SRC_COL.grid, t('web.co2.src_grid_import', 'Grid import'), F.grid_import_kwh, (F.grid_intensity||0).nf(0), gK, t('web.co2.src_grid_note', 'hourly grid mix (ENTSO-E)'));
  h += row(SRC_COL.solar, t('web.co2.src_pv_direct', 'PV used directly'), F.self_consumption_kwh, (F.pv_mfg_g_per_kwh||data.pv_embodied_g_per_kwh||0).nf(0), pK, t('web.co2.src_pv_note', 'manufacturing of the panels, per kWh produced'));
  if ((F.battery_discharge_kwh||0) > 0 || bK > 0) {{
    const bnote = t('web.co2.src_battery_note', 'origin of the stored energy {{origin}} kg + storage manufacturing {{mfg}} kg ({{factor}} g/kWh)')
      .replace('{{origin}}', (F.battery_origin_kg||0).nf(2)).replace('{{mfg}}', (F.battery_embodied_kg||0).nf(2)).replace('{{factor}}', (F.battery_mfg_g_per_kwh||data.battery_mfg_g_per_kwh||0).nf(0));
    h += row(SRC_COL.battery, t('web.co2.src_battery_dis', 'Battery discharge'), F.battery_discharge_kwh, (F.battery_intensity||0).nf(0), bK, bnote);
  }}
  h += '<tr style="border-top:1px solid var(--border)"><td style="padding:6px 4px;font-weight:700">' + t('web.co2.net_footprint','Net footprint') + '</td><td style="text-align:right;padding:6px 4px">' + (F.load_kwh||0).nf(1) + '\u202fkWh</td><td class="col-fac" style="text-align:right;padding:6px 4px;color:var(--muted)">' + (F.effective_intensity==null ? '–' : F.effective_intensity.nf(0)) + '</td><td style="text-align:right;padding:6px 4px;font-weight:700">' + net.nf(2) + '\u202fkg</td><td class="col-pct" style="text-align:right;padding:6px 4px;color:var(--muted)">100%</td></tr>';
  if ((F.export_kwh||0) > 0) {{
    h += '<tr style="color:var(--muted)"><td style="padding:5px 4px">↗ ' + t('web.co2.src_export_row', 'Fed into the grid') + '<div style="font-size:10px">' + t('web.co2.src_export_note', 'leaves the house — charged nothing here') + '</div></td><td style="text-align:right;padding:5px 4px">' + F.export_kwh.nf(1) + '\u202fkWh</td><td class="col-fac"></td><td style="text-align:right;padding:5px 4px">0 kg</td><td class="col-pct"></td></tr>';
  }}
  h += '</table></div>';
  // Avoided + owner/tenant
  h += '<div class="metric-grid" style="margin-top:10px">';
  h += metricCardHtml('🌱 ' + t('web.co2.solar_saved','Avoided by solar'), fmt(F.solar_saved_kg,2,'kg'), t('web.co2.saved_self_note', 'own use vs. buying it from the grid'));
  if ((F.export_saved_kg||0) > 0) h += metricCardHtml('↗ ' + t('web.co2.export_saved','Avoided in the grid'), fmt(F.export_saved_kg,2,'kg'), t('web.co2.export_saved_note', 'your surplus displaced grid power elsewhere'));
  h += metricCardHtml(t('web.costs.autarky','Self-sufficiency'), (F.autarky_pct==null ? '–' : F.autarky_pct.nf(0) + '\u202f%'), (F.solar_share_pct==null ? t('web.flow.co2_pending', 'No data yet') : t('web.co2.solar_share_note', '{{pct}}% of the non-battery load was PV').replace('{{pct}}', F.solar_share_pct.nf(0))));
  h += '</div>';
  if ((F.tenant_kg||0) > 0 || (F.tenant_load_kwh||0) > 0) {{
    const tl = F.tenant_load_kwh || 0, ti = tl > 0 ? (F.tenant_kg * 1000 / tl) : 0;
    const ol = Math.max(0, (F.load_kwh||0) - tl), oi = ol > 0 ? (F.owner_kg * 1000 / ol) : 0;
    h += '<div class="metric-grid" style="margin-top:8px">';
    h += metricCardHtml('🏠 ' + t('web.co2.owner','Owner'), fmt(F.owner_kg,2,'kg'), ol.nf(1) + '\u202fkWh · ' + oi.nf(0) + '\u202fg/kWh');
    h += metricCardHtml('👤 ' + t('web.co2.tenant','Tenant'), fmt(F.tenant_kg,2,'kg'), tl.nf(1) + '\u202fkWh · ' + ti.nf(0) + '\u202fg/kWh');
    h += '</div>';
  }}
  h += '<details style="margin-top:8px;font-size:11px;color:var(--muted)"><summary style="cursor:pointer">' + t('web.co2.how_title', 'How this is calculated') + '</summary><div style="margin-top:6px;line-height:1.5">' + t('web.co2.how_text', 'Every hour the house is one bus: whatever was consumed in that hour — owner and tenant alike — was served by the same mixture of grid import, direct PV and battery discharge. Grid import carries the hourly grid mix, PV the manufacturing footprint of the panels, and a battery kWh carries what was put in (PV, or the grid mix of the charging hour, net of the round-trip losses) plus the manufacturing footprint of the storage. Fed-in energy leaves the house and is charged nothing. Owner + tenant = house, always.') + '</div></details>';
  return h;
}}

function _drawCo2OriginChart(src) {{
  const canvas = document.getElementById('co2-origin-canvas');
  if (!canvas || !src || !src.length) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  if (!(rect.width > 0)) return;
  canvas.width = rect.width * dpr; canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const W = rect.width, H = rect.height, padL = 34, padB = 18, padT = 6;
  const n = src.length, bw = (W - padL - 4) / n;
  let maxG = 0;
  src.forEach(function(h) {{ maxG = Math.max(maxG, h.g_grid + h.g_pv + h.g_bat); }});
  if (maxG <= 0) maxG = 1;
  const fg = getComputedStyle(document.body).getPropertyValue('--muted') || '#888';
  ctx.strokeStyle = 'rgba(128,128,128,0.25)'; ctx.lineWidth = 1;
  ctx.fillStyle = fg; ctx.font = '10px sans-serif'; ctx.textAlign = 'right'; ctx.textBaseline = 'middle';
  [0, 0.5, 1].forEach(function(f) {{
    const y = padT + (H - padT - padB) * (1 - f);
    ctx.beginPath(); ctx.moveTo(padL, y); ctx.lineTo(W - 2, y); ctx.stroke();
    ctx.fillText(Math.round(maxG * f) + '\u202fg', padL - 4, y);
  }});
  src.forEach(function(h, i) {{
    const x = padL + i * bw + 1, w = Math.max(1, bw - 2);
    let y = H - padB;
    [['g_grid', SRC_COL.grid], ['g_pv', SRC_COL.solar], ['g_bat', SRC_COL.battery]].forEach(function(s) {{
      const v = h[s[0]] || 0;
      if (v <= 0) return;
      const hh = (H - padT - padB) * v / maxG;
      ctx.fillStyle = s[1]; ctx.globalAlpha = 0.9;
      ctx.fillRect(x, y - hh, w, hh);
      y -= hh;
    }});
    ctx.globalAlpha = 1;
    const _step = Math.max(1, Math.round(n / 8));
    if (i === n - 1 || (i % _step === 0 && n - 1 - i >= _step / 2)) {{
      ctx.fillStyle = fg; ctx.textAlign = 'center'; ctx.textBaseline = 'top';
      ctx.fillText(h.hour, x + w / 2, H - padB + 3);
    }}
  }});
}}


function renderCo2(data, el) {{
  if (!data || !data.enabled) {{
    el.innerHTML = '<p class="info-msg">' + t('web.co2.not_enabled', 'CO\u2082 tracking is not enabled. Enable it in Settings \u2192 ENTSO-E.') + '</p>';
    return;
  }}
  const green = data.green_threshold || 150;
  const dirty = data.dirty_threshold || 400;
  const ci = data.current_intensity || 0;
  const ciColor = _co2Color(ci, green, dirty);
  const srcLabel = data.current_source === 'entsoe_cbf' ? 'ENTSO-E + Cross-Border' : (data.current_source === 'entsoe' ? 'ENTSO-E' :
    (data.current_source === 'configured' ? t('web.co2.src_configured', 'set value, no live data') : data.current_source));

  // ── Live intensity hero card ──
  let html = '<div class="card" style="text-align:center;padding:16px">';
  html += '<div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px;margin-bottom:4px">' + t('web.co2.current', 'Current Grid CO\u2082') + '</div>';
  html += '<div id="co2-hero-value" style="font-size:42px;font-weight:700;color:' + ciColor + '">' + ci.nf(0) + ' <span style="font-size:16px">g/kWh</span></div>';
  var _heroTs = data.intensity_hour_ts ? new Date(data.intensity_hour_ts * 1000) : null;
  var _heroTsStr = _heroTs ? seaFmt.dateTime(_heroTs) : '';
  html += '<div id="co2-hero-ts" style="font-size:11px;color:var(--muted);margin-top:2px">' + esc(data.zone || '') + ' \xb7 ' + esc(srcLabel) + (_heroTsStr ? ' \xb7 ' + _heroTsStr : '') + '</div>';
  html += '</div>';

  // ── 6h Forecast strip (trend + weather) ──
  html += '<div id="co2-forecast-wrap" style="margin-top:8px">' + _renderCo2Forecast(data, green, dirty) + '</div>';
  _co2FcSig = _co2FcSignature(data);

  // ── Summary cards — each period carries its own effective intensity ──
  const FP = data.footprint || {{}};
  function _fpSub(k) {{
    const f = FP[k];
    if (!f || !(f.load_kwh > 0)) return 'CO₂';
    return (f.effective_intensity || 0).nf(0) + '\u202fg/kWh · ' + (f.load_kwh || 0).nf(0) + '\u202fkWh';
  }}
  html += '<div class="card" style="margin-top:8px"><div class="metric-grid">';
  html += metricCardHtml(t('web.costs.today', 'Today'), fmt(data.co2_today_kg, 2, 'kg'), _fpSub('today'));
  html += metricCardHtml(t('web.costs.week', 'Week'), fmt(data.co2_week_kg, 2, 'kg'), _fpSub('week'));
  html += metricCardHtml(t('web.costs.month', 'Month'), fmt(data.co2_month_kg, 2, 'kg'), _fpSub('month'));
  html += metricCardHtml(t('web.costs.year', 'Year'), fmt(data.co2_year_kg, 2, 'kg'), _fpSub('year'));
  html += metricCardHtml(t('web.co2.trees', 'Trees (eq.)'), (data.tree_days||0).nf(0) + ' ' + t('web.dash.tree_days', 'tree-days'), '🌳');
  html += metricCardHtml(t('web.co2.car', 'Car km avoided'), (data.car_km||0).nf(0) + '\u202fkm', '🚗');
  html += '</div></div>';
  if (data.plugs_only) html += _plugsNoteHtml();

  // ── Origin & manufacturing — the one-bus chain, per period ──────────
  // Every consumed kWh is charged the mix of its hour: grid import at the
  // grid mix, direct PV at the panels' manufacturing footprint, battery
  // discharge at what was stored (PV or grid) plus the storage's own
  // manufacturing. Feed-in is charged nothing and credited as avoided in the
  // grid. Owner and tenant share the same hourly mix, so they always add up.
  window._co2FpData = FP;
  if (data.footprint_present && FP.month) {{
    html += '<div class="card" style="margin-top:8px" id="co2-origin-card">' + _co2OriginHtml(FP, window._co2FpPeriod || 'month', data) + '</div>';
  }}

  // ── Last 24 h by origin (stacked hours) ──
  const src24 = data.sources_24h || [];
  if (src24.length > 1 && data.chain && data.chain.has_supply) {{
    let gG = 0, gP = 0, gB = 0, kG = 0, kP = 0, kB = 0, kE = 0;
    src24.forEach(function(h) {{ gG += h.g_grid; gP += h.g_pv; gB += h.g_bat; kG += h.kwh_grid; kP += h.kwh_pv; kB += h.kwh_bat; kE += h.kwh_export; }});
    const gT = gG + gP + gB, kT = kG + kP + kB;
    html += '<div class="card" style="margin-top:8px">';
    html += '<div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:6px">';
    html += '<div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px">' + t('web.co2.origin_24h', 'Where the last 24 h came from') + '</div>';
    html += '<div style="font-size:11px;color:var(--muted)">' + (gT/1000).nf(2) + '\u202fkg · ' + kT.nf(1) + '\u202fkWh · ' + (kT > 0 ? (gT/kT).nf(0) : '–') + '\u202fg/kWh</div>';
    html += '</div>';
    html += '<canvas id="co2-origin-canvas" style="width:100%;height:150px;margin-top:6px"></canvas>';
    html += '<div style="display:flex;flex-wrap:wrap;gap:10px;font-size:11px;margin-top:6px">';
    html += '<span><span class="co2-dot" style="background:' + SRC_COL.grid + '"></span>' + t('web.co2.src_grid', 'Grid') + ' ' + (gG/1000).nf(2) + '\u202fkg · ' + kG.nf(1) + '\u202fkWh</span>';
    html += '<span><span class="co2-dot" style="background:' + SRC_COL.solar + '"></span>' + t('web.co2.src_pv', 'PV (manufacturing)') + ' ' + (gP/1000).nf(2) + '\u202fkg · ' + kP.nf(1) + '\u202fkWh</span>';
    html += '<span><span class="co2-dot" style="background:' + SRC_COL.battery + '"></span>' + t('web.co2.src_battery', 'Battery') + ' ' + (gB/1000).nf(2) + '\u202fkg · ' + kB.nf(1) + '\u202fkWh</span>';
    if (kE > 0) html += '<span style="color:var(--muted)">' + t('web.co2.src_export', 'Fed in') + ' ' + kE.nf(1) + '\u202fkWh · 0 g</span>';
    html += '</div></div>';
  }}

  // ── Trend + Best/Worst + Renewables row ──
  const hourly = data.hourly || [];
  if (hourly.length > 1) {{
    const vals = hourly.map(function(h){{ return h.intensity; }});
    const avgI = vals.reduce(function(s,v){{ return s+v; }},0) / vals.length;
    const minI = Math.min.apply(null, vals);
    const maxI = Math.max.apply(null, vals);
    const minH = hourly[vals.indexOf(minI)];
    const maxH = hourly[vals.indexOf(maxI)];
    // Trend: compare last 6h vs previous 6h
    const recent = vals.slice(-6);
    const prev = vals.slice(-12, -6);
    const recentAvg = recent.length ? recent.reduce(function(s,v){{return s+v;}},0)/recent.length : 0;
    const prevAvg = prev.length ? prev.reduce(function(s,v){{return s+v;}},0)/prev.length : recentAvg;
    const trendPct = prevAvg > 0 ? Math.round((recentAvg - prevAvg) / prevAvg * 100) : 0;
    const trendIcon = trendPct < -5 ? '📉' : trendPct > 5 ? '📈' : '➡️';
    const trendColor = trendPct < -5 ? '#16a34a' : trendPct > 5 ? '#dc2626' : 'var(--muted)';
    // Renewables share from fuel mix
    const mixObj = data.fuel_mix || {{}};
    const renewKeys = ['biomass','solar','wind_onshore','wind_offshore','hydro_run','hydro_reservoir','hydro_pumped','geothermal','marine','other_renewable'];
    let renewMW = 0, totalMW = 0;
    Object.keys(mixObj).forEach(function(k){{ totalMW += (mixObj[k].mw||0); if (renewKeys.indexOf(k)>=0) renewMW += (mixObj[k].mw||0); }});
    const renewPct = totalMW > 0 ? Math.round(renewMW / totalMW * 100) : 0;

    html += '<div class="nilm-two-col" style="margin-top:8px">';
    // Analytics card
    html += '<div class="card"><div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px;margin-bottom:8px">' + t('web.co2.analytics','CO₂ analysis') + '</div>';
    html += '<div style="display:grid;grid-template-columns:repeat(3,1fr);gap:8px">';
    html += '<div class="nilm-stat"><span class="nilm-stat-val" style="color:' + _co2Color(avgI,green,dirty) + '">' + avgI.nf(0) + '</span><span class="nilm-stat-lbl">' + t('web.co2.avg','Average') + ' g/\u2060kWh</span></div>';
    html += '<div class="nilm-stat"><span class="nilm-stat-val" style="color:' + _co2Color(minI,green,dirty) + '">' + minI.nf(0) + '</span><span class="nilm-stat-lbl">' + t('web.co2.min','Minimum') + ' (' + esc(seaFmt.clock(minH.hour)) + ')</span></div>';
    html += '<div class="nilm-stat"><span class="nilm-stat-val" style="color:' + _co2Color(maxI,green,dirty) + '">' + maxI.nf(0) + '</span><span class="nilm-stat-lbl">' + t('web.co2.max','Maximum') + ' (' + esc(seaFmt.clock(maxH.hour)) + ')</span></div>';
    html += '</div>';
    html += '<div style="margin-top:10px;display:flex;align-items:center;gap:8px;padding:8px;background:var(--bg);border-radius:8px">';
    html += '<span style="font-size:20px">' + trendIcon + '</span>';
    html += '<div><div style="font-weight:600;font-size:13px;color:' + trendColor + '">' + t('web.co2.trend','Trend') + ': ' + (trendPct > 0 ? '+' : '') + trendPct + '%</div>';
    html += '<div style="font-size:11px;color:var(--muted)">' + t('web.co2.trend_hint','Last 6h vs. previous 6h') + '</div></div>';
    html += '</div></div>';

    // Renewables + score card
    html += '<div class="card"><div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px;margin-bottom:8px">' + t('web.co2.green_score','Green-power score') + '</div>';
    // Score ring
    const scoreColor = renewPct >= 70 ? '#16a34a' : renewPct >= 40 ? '#d97706' : '#dc2626';
    html += '<div style="text-align:center">';
    html += '<canvas id="co2-renew-ring" style="width:120px;height:120px"></canvas>';
    html += '<div style="font-size:24px;font-weight:800;margin-top:-76px;position:relative;color:' + scoreColor + '">' + renewPct + '%</div>';
    html += '<div style="font-size:11px;color:var(--muted);position:relative;margin-top:2px">' + t('web.co2.renewables','Renewables') + '</div>';
    html += '<div style="margin-top:28px"></div>';
    html += '</div>';
    // Current intensity score
    const score = ci <= green ? 'A' : ci <= (green + dirty) / 3 ? 'B' : ci <= (green + dirty) * 2 / 3 ? 'C' : ci <= dirty ? 'D' : 'E';
    const scoreBg = {{'A':'#16a34a','B':'#65a30d','C':'#d97706','D':'#ea580c','E':'#dc2626'}}[score];
    html += '<div style="display:flex;justify-content:center;gap:4px;margin-top:8px">';
    ['A','B','C','D','E'].forEach(function(s) {{
      const bg = s === score ? (scoreBg + '') : 'var(--bg)';
      const fg = s === score ? '#fff' : 'var(--muted)';
      html += '<div style="width:28px;height:28px;border-radius:6px;background:' + bg + ';color:' + fg + ';display:flex;align-items:center;justify-content:center;font-weight:700;font-size:13px">' + s + '</div>';
    }});
    html += '</div>';
    html += '<div style="text-align:center;font-size:11px;color:var(--muted);margin-top:4px">' + t('web.co2.rating','Rating') + ': ' + score + '</div>';
    html += '</div></div>';
  }}

  // ── Intensity chart with range selector ──
  if (hourly.length > 0) {{
    html += '<div class="card" style="margin-top:8px">';
    const curRange = data._range || '24h';
    html += '<div style="display:flex;align-items:center;gap:8px;margin-bottom:8px">';
    html += '<div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px">' + t('web.co2.chart_title', 'CO\u2082 Intensity') + '</div>';
    ['24h','7d','30d','all'].forEach(function(r) {{
      const active = r === curRange ? 'background:var(--accent);color:#fff;' : 'background:var(--chipbg);color:var(--fg);';
      html += '<button onclick="loadCo2(\\u0027' + r + '\\u0027)" style="border:none;border-radius:8px;padding:4px 10px;font-size:11px;cursor:pointer;' + active + '">' + r + '</button>';
    }});
    html += '</div>';
    html += '<canvas id="co2-chart" height="160" style="width:100%"></canvas>';

    // ── Heatmap strip ──
    html += '<div style="display:flex;gap:1px;margin-top:8px;border-radius:6px;overflow:hidden;height:24px" id="co2-heatmap">';
    hourly.forEach(function(h) {{
      const c = _co2Color(h.intensity, green, dirty);
      html += '<div style="flex:1;background:' + c + '" title="' + esc(seaFmt.clock(h.hour)) + ': ' + h.intensity.nf(0) + '\u202fg/kWh"></div>';
    }});
    html += '</div>';
    html += '<div style="display:flex;justify-content:space-between;font-size:10px;color:var(--muted);margin-top:2px"><span>' + esc(seaFmt.clock(hourly[0].hour)) + '</span><span>' + esc(seaFmt.clock(hourly[hourly.length-1].hour)) + '</span></div>';
    html += '</div>';
  }}

  // ── Device CO₂ rates — on the mix of THIS instant, not the grid mix ──
  const rates = data.device_rates || [];
  const lm = data.live_mix;
  window._co2LastData = data;
  if (rates.length > 0) {{
    html += '<div class="card" style="margin-top:8px">';
    html += '<div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:6px">';
    html += '<div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px">' + t('web.co2.device_rates', 'CO₂ per Device (live)') + '</div>';
    if (lm) {{
      html += '<div id="co2-live-mix" style="font-size:11px;color:var(--muted)">' + _co2LiveMixText(lm) + '</div>';
    }}
    html += '</div>';
    if (lm && (lm.load_w > 0)) {{
      html += '<div id="co2-live-mix-bar" style="display:flex;height:8px;border-radius:4px;overflow:hidden;margin:6px 0 4px;background:var(--chipbg)">' + _co2LiveMixBar(lm) + '</div>';
    }}
    html += '<table style="width:100%;font-size:13px;border-collapse:collapse">';
    html += '<tr style="border-bottom:1px solid var(--border)"><th style="text-align:left;padding:4px">' + t('web.dash.device', 'Device') + '</th><th style="text-align:right;padding:4px">W</th><th style="text-align:right;padding:4px">g CO₂/h</th></tr>';
    html += '<tbody id="co2-rates-tbody">';
    rates.forEach(function(r) {{
      html += '<tr style="border-bottom:1px solid var(--border)"><td style="padding:4px">' + esc(r.name) + (r.role === 'tenant' ? ' <span style="font-size:10px;color:var(--muted)">👤</span>' : '') + '</td><td style="text-align:right;padding:4px">' + r.watts.nf(0) + '</td><td style="text-align:right;padding:4px;font-weight:600">' + r.co2_g_h.nf(1) + '</td></tr>';
    }});
    html += '</tbody>';
    html += '</table></div>';
  }}

  // ── Fuel mix ──
  const mix = data.fuel_mix || {{}};
  const mixKeys = Object.keys(mix).sort(function(a,b) {{
    return (mix[b].share_pct || 0) - (mix[a].share_pct || 0);
  }});
  const fuelColors = {{biomass:'#8bc34a',lignite:'#795548',coal_gas:'#9e9e9e',gas:'#ff9800',hard_coal:'#616161',oil:'#212121',oil_shale:'#424242',peat:'#a1887f',geothermal:'#ff5722',hydro_pumped:'#29b6f6',hydro_run:'#0288d1',hydro_reservoir:'#01579b',marine:'#00bcd4',nuclear:'#7c4dff',other_renewable:'#66bb6a',solar:'#fdd835',waste:'#bdbdbd',wind_offshore:'#26c6da',wind_onshore:'#4dd0e1',other:'#e0e0e0'}};
  if (mixKeys.length > 0) {{
    html += '<div class="nilm-two-col" style="margin-top:8px">';
    // Donut chart
    html += '<div class="card">';
    html += '<div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px;margin-bottom:6px">' + t('web.co2.fuel_mix', 'Generation Mix') + (data.fuel_mix_hour ? ' (' + esc(data.fuel_mix_hour) + ')' : '') + '</div>';
    html += '<canvas id="co2-fuel-donut" style="width:100%;height:200px"></canvas>';
    html += '<div id="co2-fuel-legend" style="margin-top:6px"></div>';
    html += '</div>';

    // Table
    html += '<div class="card">';
    html += '<div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px;margin-bottom:6px">' + t('web.co2.fuel_detail', 'Generation detail') + '</div>';
    // Stacked bar on top
    html += '<div style="display:flex;border-radius:6px;overflow:hidden;height:16px;margin-bottom:8px">';
    mixKeys.forEach(function(k) {{
      const m = mix[k];
      if (m.share_pct > 0.5) {{
        html += '<div style="flex:' + m.share_pct + ';background:' + (fuelColors[k]||'#999') + '" title="' + esc(m.name) + ': ' + m.share_pct.nf(1) + '%"></div>';
      }}
    }});
    html += '</div>';
    html += '<div style="max-height:240px;overflow-y:auto">';
    html += '<table style="width:100%;font-size:12px;border-collapse:collapse">';
    html += '<tr style="border-bottom:1px solid var(--border)"><th style="text-align:left;padding:3px">' + t('web.co2.fuel', 'Fuel') + '</th><th style="text-align:right;padding:3px">MW</th><th style="text-align:right;padding:3px">%</th><th style="text-align:right;padding:3px">g/kWh</th></tr>';
    mixKeys.forEach(function(k) {{
      const m = mix[k];
      const barW = Math.max(2, Math.round(m.share_pct));
      html += '<tr style="border-bottom:1px solid var(--border)"><td style="padding:3px;font-size:11px"><span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:' + (fuelColors[k]||'#999') + ';margin-right:4px;vertical-align:middle"></span>' + esc(m.name) + '</td><td style="text-align:right;padding:3px">' + m.mw.nf(0) + '</td><td style="text-align:right;padding:3px">' + m.share_pct.nf(1) + '</td><td style="text-align:right;padding:3px">' + m.factor.nf(0) + '</td></tr>';
    }});
    html += '</table></div></div>';
    html += '</div>';
  }}

  // ── 24h CO₂ per consumer, each hour stacked by origin ──
  const devHourly = data.device_hourly_co2 || [];
  if (devHourly.length > 0) {{
    devHourly.forEach(function(dev, idx) {{
      const bars = dev.bars || [];
      if (bars.length === 0) return;
      const maxCo2 = Math.max.apply(null, bars.map(function(b) {{ return b.co2_g; }})) || 1;
      html += '<div class="card" style="margin-top:8px">';
      html += '<div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:6px">';
      html += '<div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px">' + esc(dev.name) + (dev.role === 'tenant' ? ' 👤' : '') + '</div>';
      html += '<div style="font-size:11px;color:var(--muted)">' + (dev.total_co2_g / 1000).nf(2) + '\u202fkg CO₂ · ' + (dev.total_kwh||0).nf(1) + '\u202fkWh · ' + (dev.total_kwh > 0 ? (dev.total_co2_g / dev.total_kwh).nf(0) : '–') + '\u202fg/kWh (24h)</div>';
      html += '</div>';
      html += '<div style="display:flex;align-items:flex-end;gap:1px;height:60px;margin-top:6px">';
      bars.forEach(function(b) {{
        const pct = maxCo2 > 0 ? (b.co2_g / maxCo2 * 100) : 0;
        const tot = b.co2_g || 0;
        const title = esc(seaFmt.clock(b.hour)) + ': ' + tot.nf(0) + '\u202fg CO₂ · ' + b.kwh.nf(3) + '\u202fkWh · ' + (b.intensity||0).nf(0) + '\u202fg/kWh (' + t('web.co2.src_grid','Grid') + ' ' + (b.g_grid||0).nf(0) + ' / PV ' + (b.g_pv||0).nf(0) + ' / ' + t('web.co2.src_battery','Battery') + ' ' + (b.g_bat||0).nf(0) + '\u202fg)';
        html += '<div style="flex:1;display:flex;flex-direction:column-reverse;height:' + Math.max(1, pct) + '%;min-height:1px;border-radius:2px 2px 0 0;overflow:hidden" title="' + title + '">';
        if (tot > 0) {{
          html += '<div style="flex:' + (b.g_grid||0) + ';background:' + SRC_COL.grid + '"></div>';
          html += '<div style="flex:' + (b.g_pv||0) + ';background:' + SRC_COL.solar + '"></div>';
          html += '<div style="flex:' + (b.g_bat||0) + ';background:' + SRC_COL.battery + '"></div>';
        }}
        html += '</div>';
      }});
      html += '</div>';
      html += '<div style="display:flex;justify-content:space-between;font-size:10px;color:var(--muted);margin-top:2px"><span>' + esc(seaFmt.clock(bars[0].hour)) + '</span><span>' + esc(seaFmt.clock(bars[bars.length-1].hour)) + '</span></div>';
      html += '</div>';
    }});
  }}

  el.innerHTML = html;

  // ── Draw canvases (deferred to ensure layout) ──
  if (hourly.length > 1 || src24.length > 1) {{
    requestAnimationFrame(function() {{
      if (hourly.length > 1) {{
        _drawCo2Chart(hourly, green, dirty, data.forecast || []);
        _drawCo2RenewRing();
        _drawCo2FuelDonut(mixKeys, mix, fuelColors);
      }}
      _drawCo2OriginChart(src24);
    }});
  }}
}}

function _co2LiveMixText(lm) {{
  if (!lm) return '';
  if (!(lm.load_w > 0)) return t('web.co2.mix_now', 'Mix now') + ': ' + (lm.intensity||0).nf(0) + '\u202fg/kWh';
  return t('web.co2.mix_now', 'Mix now') + ': ' + (lm.intensity||0).nf(0) + '\u202fg/kWh · '
    + t('web.co2.src_grid','Grid') + ' ' + Math.round((lm.grid||0)*100) + '% · PV ' + Math.round((lm.pv||0)*100) + '% · '
    + t('web.co2.src_battery','Battery') + ' ' + Math.round((lm.battery||0)*100) + '%';
}}
function _co2LiveMixBar(lm) {{
  return '<div style="flex:' + (lm.grid||0) + ';background:' + SRC_COL.grid + '"></div><div style="flex:' + (lm.pv||0) + ';background:' + SRC_COL.solar + '"></div><div style="flex:' + (lm.battery||0) + ';background:' + SRC_COL.battery + '"></div>';
}}
function _drawCo2FuelDonut(mixKeys, mix, fuelColors) {{
  const canvas = document.getElementById('co2-fuel-donut');
  const legend = document.getElementById('co2-fuel-legend');
  if (!canvas || !mixKeys || !mixKeys.length) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * dpr; canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const W = rect.width, H = rect.height;
  const cx = W/2, cy = H/2, R = Math.min(cx,cy)-8, r = R*0.55;
  // A pane that is still hidden (the background prefetch renders into it)
  // measures 0x0, which makes the radius negative and throws — aborting the
  // rest of the render. Nothing can be painted at this size anyway; the pane
  // draws for real when it is opened.
  if (!(R > 0)) return;
  const total = mixKeys.reduce(function(s,k){{ return s + (mix[k].mw||0); }}, 0) || 1;
  let angle = -Math.PI/2;
  let legHtml = '<div style="display:flex;flex-wrap:wrap;gap:4px">';
  mixKeys.forEach(function(k) {{
    const m = mix[k];
    if (m.share_pct < 0.5) return;
    const slice = (m.mw / total) * Math.PI * 2;
    const col = fuelColors[k] || '#999';
    ctx.fillStyle = col;
    ctx.beginPath(); ctx.arc(cx,cy,R,angle,angle+slice); ctx.arc(cx,cy,r,angle+slice,angle,true); ctx.closePath(); ctx.fill();
    angle += slice;
    legHtml += '<span style="font-size:10px;display:flex;align-items:center;gap:2px"><span style="width:8px;height:8px;border-radius:50%;background:'+col+';display:inline-block"></span>'+esc(m.name)+' '+m.share_pct.nf(1)+'%</span>';
  }});
  ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--fg')||'#111';
  ctx.font = 'bold 14px sans-serif'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
  ctx.fillText(Math.round(total) + ' MW', cx, cy-6);
  ctx.font = '10px sans-serif'; ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--muted')||'#666';
  ctx.fillText(t('web.tenants.total', 'Total'), cx, cy+8);
  legHtml += '</div>';
  if (legend) legend.innerHTML = legHtml;
}}

function _drawCo2RenewRing() {{
  const canvas = document.getElementById('co2-renew-ring');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * dpr; canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const W = rect.width, H = rect.height;
  const cx = W/2, cy = H/2, R = Math.min(cx,cy)-4, lw = 10;
  // A pane that is still hidden (the background prefetch renders into it)
  // measures 0x0, which makes the radius negative and throws — aborting the
  // rest of the render. Nothing can be painted at this size anyway; the pane
  // draws for real when it is opened.
  if (!(R > lw / 2)) return;
  // Get renewable percentage from the rendered text
  const valEl = canvas.parentElement && canvas.parentElement.querySelector('div[style*="font-weight:800"]');
  const pct = valEl ? parseInt(valEl.textContent) || 0 : 0;
  const angle = (pct / 100) * Math.PI * 2;
  // Background ring
  ctx.strokeStyle = getComputedStyle(document.body).getPropertyValue('--border') || '#333';
  ctx.lineWidth = lw;
  ctx.beginPath(); ctx.arc(cx, cy, R - lw/2, 0, Math.PI * 2); ctx.stroke();
  // Filled ring
  const col = pct >= 70 ? '#16a34a' : pct >= 40 ? '#d97706' : '#dc2626';
  ctx.strokeStyle = col; ctx.lineCap = 'round';
  ctx.beginPath(); ctx.arc(cx, cy, R - lw/2, -Math.PI/2, -Math.PI/2 + angle); ctx.stroke();
}}

function _drawCo2Chart(hourly, green, dirty, forecast) {{
    forecast = forecast || [];
    const canvas = document.getElementById('co2-chart');
    if (canvas) {{
      const ctx = canvas.getContext('2d');
      const dpr = window.devicePixelRatio || 1;
      const rect = canvas.getBoundingClientRect();
      canvas.width = rect.width * dpr;
      canvas.height = rect.height * dpr;
      ctx.scale(dpr, dpr);
      const W = rect.width, H = rect.height;
      const pad = {{top: 10, right: 10, bottom: 24, left: 44}};
      const cW = W - pad.left - pad.right;
      const cH = H - pad.top - pad.bottom;

      // Total span = historical hours + forecast hours along the same x-axis
      const nHist = hourly.length;
      const nFc = forecast.length;
      const nTotal = nHist + nFc;
      const denom = Math.max(1, nTotal - 1);

      const vals = hourly.map(function(h) {{ return h.intensity; }});
      const fcVals = forecast.map(function(p) {{ return p.intensity_g_per_kwh; }});
      const allVals = vals.concat(fcVals);
      const maxV = Math.max(dirty * 1.1, (allVals.length ? Math.max.apply(null, allVals) : 0) * 1.1);
      const minV = 0;

      // Grid lines
      ctx.strokeStyle = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';
      ctx.lineWidth = 0.5;
      for (let i = 0; i <= 4; i++) {{
        const y = pad.top + cH - (cH * i / 4);
        ctx.beginPath(); ctx.moveTo(pad.left, y); ctx.lineTo(pad.left + cW, y); ctx.stroke();
        ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
        ctx.font = '10px sans-serif';
        ctx.textAlign = 'right';
        ctx.fillText((minV + (maxV - minV) * i / 4).nf(0), pad.left - 4, y + 3);
      }}

      // Threshold lines
      function drawThreshold(val, color) {{
        const y = pad.top + cH - (cH * (val - minV) / (maxV - minV));
        if (y >= pad.top && y <= pad.top + cH) {{
          ctx.setLineDash([4, 3]);
          ctx.strokeStyle = color;
          ctx.lineWidth = 1;
          ctx.beginPath(); ctx.moveTo(pad.left, y); ctx.lineTo(pad.left + cW, y); ctx.stroke();
          ctx.setLineDash([]);
        }}
      }}
      drawThreshold(green, '#4caf50');
      drawThreshold(dirty, '#e53935');

      // Helper: x position for index across the combined history+forecast axis
      function xAt(i) {{ return pad.left + (cW * i / denom); }}
      function yAt(v) {{ return pad.top + cH - (cH * (v - minV) / (maxV - minV)); }}

      // Area fill (history only)
      ctx.beginPath();
      hourly.forEach(function(h, i) {{
        const x = xAt(i);
        const y = yAt(h.intensity);
        if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      }});
      const histEndX = xAt(nHist - 1);
      ctx.lineTo(histEndX, pad.top + cH);
      ctx.lineTo(pad.left, pad.top + cH);
      ctx.closePath();
      ctx.fillStyle = 'rgba(76,175,80,0.12)';
      ctx.fill();

      // Solid history line with gradient color
      hourly.forEach(function(h, i) {{
        if (i === 0) return;
        const x0 = xAt(i - 1);
        const y0 = yAt(hourly[i-1].intensity);
        const x1 = xAt(i);
        const y1 = yAt(h.intensity);
        ctx.strokeStyle = _co2Color((hourly[i-1].intensity + h.intensity) / 2, green, dirty);
        ctx.lineWidth = 2.5;
        ctx.beginPath(); ctx.moveTo(x0, y0); ctx.lineTo(x1, y1); ctx.stroke();
      }});

      // ── Forecast continuation: dashed line + soft fill, hour markers ──
      if (nFc > 0 && nHist > 0) {{
        // Bridge from last historical point to first forecast point
        const lastH = hourly[nHist - 1];
        const xBridge0 = xAt(nHist - 1);
        const yBridge0 = yAt(lastH.intensity);

        // Dashed line through forecast
        ctx.setLineDash([5, 4]);
        ctx.lineWidth = 2;
        let xPrev = xBridge0, yPrev = yBridge0, vPrev = lastH.intensity;
        forecast.forEach(function(p, i) {{
          const xC = xAt(nHist + i);
          const yC = yAt(p.intensity_g_per_kwh);
          ctx.strokeStyle = _co2Color((vPrev + p.intensity_g_per_kwh) / 2, green, dirty);
          ctx.beginPath(); ctx.moveTo(xPrev, yPrev); ctx.lineTo(xC, yC); ctx.stroke();
          xPrev = xC; yPrev = yC; vPrev = p.intensity_g_per_kwh;
        }});
        ctx.setLineDash([]);

        // Forecast area fill
        ctx.beginPath();
        ctx.moveTo(xBridge0, pad.top + cH);
        ctx.lineTo(xBridge0, yBridge0);
        forecast.forEach(function(p, i) {{
          ctx.lineTo(xAt(nHist + i), yAt(p.intensity_g_per_kwh));
        }});
        ctx.lineTo(xAt(nHist + nFc - 1), pad.top + cH);
        ctx.closePath();
        ctx.fillStyle = 'rgba(106,167,255,0.10)';
        ctx.fill();

        // Forecast point markers
        forecast.forEach(function(p, i) {{
          const xC = xAt(nHist + i);
          const yC = yAt(p.intensity_g_per_kwh);
          ctx.fillStyle = _co2Color(p.intensity_g_per_kwh, green, dirty);
          ctx.beginPath(); ctx.arc(xC, yC, 3, 0, Math.PI * 2); ctx.fill();
          ctx.strokeStyle = 'rgba(255,255,255,0.5)';
          ctx.lineWidth = 1;
          ctx.stroke();
        }});

        // Forecast caption above the strip
        ctx.fillStyle = '#6aa7ff';
        ctx.font = '10px sans-serif';
        ctx.textAlign = 'left';
        ctx.fillText(t('web.co2.forecast_label','\u2192 6h forecast'), xBridge0 + 4, pad.top + 10);
      }}

      // "Now" vertical marker — sits between history and forecast when forecast is present
      const nowTs = Date.now() / 1000;
      if (nHist > 1 && hourly[0].ts && hourly[nHist - 1].ts) {{
        const tFirst = hourly[0].ts;
        const tStepCo2 = hourly[1].ts - hourly[0].ts || 3600;
        const tLast = hourly[nHist - 1].ts + tStepCo2;
        let nowX = null;
        if (nFc > 0) {{
          // Anchor "now" at the boundary between history and forecast
          nowX = xAt(nHist - 1) + (xAt(nHist) - xAt(nHist - 1)) * 0.5;
        }} else if (nowTs >= tFirst && nowTs <= tLast) {{
          const fracN = (nowTs - tFirst) / (tLast - tFirst);
          nowX = pad.left + fracN * cW * (nHist - 1) / denom;
        }}
        if (nowX !== null) {{
          ctx.strokeStyle = '#ff1744';
          ctx.lineWidth = 2;
          ctx.setLineDash([4, 3]);
          ctx.beginPath(); ctx.moveTo(nowX, pad.top); ctx.lineTo(nowX, pad.top + cH); ctx.stroke();
          ctx.setLineDash([]);
          ctx.fillStyle = '#ff1744';
          ctx.font = '10px sans-serif';
          ctx.textAlign = 'center';
          ctx.fillText(t('web.flow.now','Now').toLowerCase(), nowX, pad.top - 2);
        }}
      }}

      // X-axis labels (history + key forecast hours)
      ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
      ctx.font = '10px sans-serif';
      ctx.textAlign = 'center';
      const step = Math.max(1, Math.floor(nHist / 6));
      hourly.forEach(function(h, i) {{
        if (i % step === 0 || i === nHist - 1) {{
          ctx.fillText(h.hour, xAt(i), pad.top + cH + 14);
        }}
      }});
      // Forecast labels: first and last forecast hour
      if (nFc > 0) {{
        ctx.fillStyle = '#6aa7ff';
        const labelHours = [0, nFc - 1];
        labelHours.forEach(function(i) {{
          if (i < 0 || i >= nFc) return;
          const ts = forecast[i].hour_ts;
          const d = new Date(ts * 1000);
          const lbl = seaFmt.time(d);
          ctx.fillText('+' + (i + 1) + 'h', xAt(nHist + i), pad.top + cH + 14);
        }});
      }}
    }}
}}

/* ──────────────────────────────────────────────
   SOLAR TAB
────────────────────────────────────────────── */
let solarPeriod = 'today';
function initSolar() {{
  const row = document.getElementById('solar-periods');
  if (row.children.length === 0) {{
    const _periodLbls = {{
      'today': t('web.costs.today', 'Today'),
      'week': t('web.costs.week', 'Week'),
      'month': t('web.costs.month', 'Month'),
      'year': t('web.costs.year', 'Year'),
    }};
    ['today','week','month','year'].forEach(function(p) {{
      const btn = document.createElement('button');
      btn.className = 'btn btn-outline btn-sm';
      btn.textContent = _periodLbls[p] || (p.charAt(0).toUpperCase() + p.slice(1));
      btn.dataset.period = p;
      btn.addEventListener('click', function() {{
        solarPeriod = p;
        row.querySelectorAll('.btn').forEach(function(b) {{ b.classList.remove('btn-accent'); }});
        btn.classList.add('btn-accent');
        loadSolar(p);
      }});
      row.appendChild(btn);
    }});
    row.children[0].classList.add('btn-accent');
  }}
  loadSolar(solarPeriod);
}}

async function loadSolar(period) {{
  if (window.loadSurplus) loadSurplus();
  const el = document.getElementById('solar-content');
  const quiet = _quietRefresh;
  _spinner(el, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const r = await fetch(seaUrl('/api/solar?period=') + period);
    if (!r.ok) throw new Error(r.status);
    const data = await r.json();
    if (!_tabSkipRender('solar', el, data)) renderSolar(data, el);
  }} catch(e) {{
    _tabFail(el, e, quiet);
  }}
}}

// (Solar/PV quick-config removed — all settings are managed in the Settings
// menu only, the single source of truth. The Solar tab links to /settings#sec-solar.)

function renderSolar(data, el) {{
  if (data.configured === false || data.enabled === false) {{
    el.innerHTML = '<p class="info-msg">' + t('web.dash.solar_not_configured', 'Solar monitoring is not configured.') + '</p>' +
      '<div style="margin-top:8px;text-align:center"><a class="btn btn-outline btn-sm" href="' + seaUrl('/settings#sec-solar') + '">⚙️ ' + t('web.dash.configure_in_settings', 'Configure in Settings') + '</a></div>';
    return;
  }}
  window._solarData = data;
  const pv = data.pv_kwh || 0, direct = data.direct_kwh || 0, exp = data.feed_in_kwh || 0;
  const bat = data.battery || {{}};
  const chgPv = Math.max(0, (bat.charge_kwh || 0) - (bat.charge_from_grid_kwh || 0));
  const load = data.household_kwh || 0, imp = data.grid_kwh || 0, dis = bat.discharge_kwh || 0;
  const rangeLbl = data.range ? (data.range.start === data.range.end ? seaFmt.iso(data.range.start) : seaFmt.iso(data.range.start) + ' – ' + seaFmt.iso(data.range.end)) : '';
  const pct = function(a, b) {{ return b > 0 ? Math.round(a / b * 100) : 0; }};
  const cardHead = function(title, right) {{
    return '<div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:6px"><div style="font-size:12px;font-weight:650;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px">' + title + '</div>' + (right ? '<div style="font-size:11px;color:var(--muted)">' + right + '</div>' : '') + '</div>';
  }};
  const flowBar = function(parts) {{
    let h = '<div style="display:flex;height:14px;border-radius:7px;overflow:hidden;background:var(--chipbg);margin-top:6px">';
    parts.forEach(function(p) {{ if (p[0] > 0) h += '<div style="flex:' + p[0] + ';background:' + p[1] + '" title="' + esc(p[2]) + ' ' + p[0].nf(1) + '\u202fkWh"></div>'; }});
    h += '</div><div style="display:flex;flex-wrap:wrap;gap:4px 12px;font-size:11px;margin-top:4px">';
    parts.forEach(function(p) {{ h += '<span><span class="co2-dot" style="background:' + p[1] + '"></span>' + esc(p[2]) + ' <b>' + p[0].nf(1) + '\u202fkWh</b> <span style="color:var(--muted)">' + pct(p[0], p[3]) + '%</span></span>'; }});
    return h + '</div>';
  }};

  let html = '';
  // ── 1. Where the sun went / what served the house ─────────────────────
  html += '<div class="card">' + cardHead('☀️ ' + t('web.solar.sun_to_house', 'From the roof to the house'), rangeLbl);
  html += '<div class="nilm-two-col" style="margin-top:8px">';
  html += '<div><div style="font-size:24px;font-weight:700">' + pv.nf(1) + ' <span style="font-size:13px;color:var(--muted)">kWh ' + t('web.dash.pv_production', 'PV production') + '</span></div>';
  html += flowBar([[direct, SRC_COL.solar, t('web.solar.used_directly', 'Used directly'), pv], [chgPv, SRC_COL.battery, t('web.solar.into_battery', 'Into the battery'), pv], [exp, '#60a5fa', t('web.dash.feed_in', 'Feed-in'), pv]]);
  html += '</div>';
  html += '<div><div style="font-size:24px;font-weight:700">' + load.nf(1) + ' <span style="font-size:13px;color:var(--muted)">kWh ' + t('web.solar.house_used', 'House consumption') + '</span></div>';
  html += flowBar([[direct, SRC_COL.solar, t('web.solar.from_sun', 'From the sun'), load], [dis, SRC_COL.battery, t('web.solar.from_battery', 'From the battery'), load], [imp, SRC_COL.grid, t('web.solar.from_grid', 'From the grid'), load]]);
  html += '</div></div>';
  html += '<div class="metric-grid" data-layout-ok="last card fills the row by design" style="margin-top:10px">';
  html += metricCardHtml(t('web.dash.autarky', 'Autarky'), fmt(data.autarky_pct, 1, '%'), t('web.solar.autarky_note', 'of the load not bought'));
  html += metricCardHtml(t('web.solar.self_rate', 'Self-consumption rate'), fmt(data.self_consumption_pct, 1, '%'), t('web.solar.self_rate_note', 'of the production kept'));
  html += metricCardHtml(t('web.dash.savings', 'Savings'), fmt(data.savings_eur, 2, '€'), (data.served_kwh || 0).nf(1) + '\u202fkWh × ' + (data.unit_price || 0).nf(3) + '\u202f€');
  html += metricCardHtml(t('web.dash.revenue', 'Revenue'), fmt(data.revenue_eur, 2, '€'), exp.nf(1) + '\u202fkWh × ' + (data.feed_in_tariff || 0).nf(3) + '\u202f€');
  html += metricCardHtml(t('web.solar.grid_cost', 'Grid cost'), fmt(data.grid_cost_eur, 2, '€'), imp.nf(1) + '\u202fkWh ' + t('web.dash.grid_draw', 'Grid draw'));
  if ((data.tenant_kwh || 0) > 0) html += metricCardHtml(t('web.co2.tenant', 'Tenant'), fmt(data.tenant_kwh, 1, 'kWh'), t('web.solar.tenant_note', 'inside the house consumption'));
  if (data.specific_yield_kwh_per_kwp != null) html += metricCardHtml(t('web.solar.specific_yield', 'Specific yield'), fmt(data.specific_yield_kwh_per_kwp, 1, 'kWh/kWp'), (data.kw_peak || 0).nf(1) + '\u202fkWp');
  html += '</div></div>';

  // ── 2. Today's course ──────────────────────────────────────────────────
  const ht = data.hourly_today || [];
  if (ht.length > 1) {{
    let tp = 0, tl = 0; ht.forEach(function(h) {{ tp += h.pv_kwh; tl += h.load_kwh; }});
    html += '<div class="card" style="margin-top:8px">' + cardHead('🕒 ' + t('web.solar.today_course', 'Today, hour by hour'), tp.nf(1) + '\u202fkWh PV · ' + tl.nf(1) + '\u202fkWh ' + t('web.solar.load', 'load'));
    html += '<canvas id="solar-today-canvas" style="width:100%;height:190px;margin-top:6px"></canvas>';
    html += '<div style="display:flex;flex-wrap:wrap;gap:4px 12px;font-size:11px;margin-top:4px">' +
      '<span><span class="co2-dot" style="background:' + SRC_COL.solar + '"></span>PV</span>' +
      '<span><span class="co2-dot" style="background:#94a3b8"></span>' + t('web.solar.load', 'Load') + '</span>' +
      '<span><span class="co2-dot" style="background:' + SRC_COL.battery + '"></span>' + t('web.solar.battery_pm', 'Battery (+ charge / − discharge)') + '</span>' +
      '<span><span class="co2-dot" style="background:' + SRC_COL.grid + '"></span>' + t('web.solar.grid_pm', 'Grid (+ import / − export)') + '</span></div>';
    html += '</div>';
  }}

  // ── 3. Days ────────────────────────────────────────────────────────────
  const dl = data.daily || [];
  if (dl.length > 1) {{
    const title = (data.period === 'today' || data.period === 'week') ? t('web.solar.last_30_days', 'The last 30 days') : t('web.solar.days_of_period', 'Day by day');
    html += '<div class="card" style="margin-top:8px">' + cardHead('📅 ' + title, t('web.solar.days_note', 'PV split into direct use, battery and feed-in · grid import below the line'));
    html += '<canvas id="solar-days-canvas" style="width:100%;height:200px;margin-top:6px"></canvas>';
    html += '<div style="display:flex;flex-wrap:wrap;gap:4px 12px;font-size:11px;margin-top:4px">' +
      '<span><span class="co2-dot" style="background:' + SRC_COL.solar + '"></span>' + t('web.solar.used_directly', 'Used directly') + '</span>' +
      '<span><span class="co2-dot" style="background:' + SRC_COL.battery + '"></span>' + t('web.solar.into_battery', 'Into the battery') + '</span>' +
      '<span><span class="co2-dot" style="background:#60a5fa"></span>' + t('web.dash.feed_in', 'Feed-in') + '</span>' +
      '<span><span class="co2-dot" style="background:' + SRC_COL.grid + '"></span>' + t('web.dash.grid_draw', 'Grid draw') + '</span>' +
      '<span><span style="display:inline-block;width:14px;border-top:2px dashed #e2e8f0;vertical-align:middle;margin-right:4px"></span>' + t('web.dash.autarky', 'Autarky') + '\u202f%</span></div>';
    html += '</div>';
  }}

  // ── 4. Expectation ─────────────────────────────────────────────────────
  const fc = data.forecast;
  if (fc && fc.available && fc.days && fc.days.length) {{
    html += '<div class="card" style="margin-top:8px">' + cardHead('🔮 ' + t('web.solar.forecast_title', 'The days ahead'),
      t('web.solar.forecast_note', 'irradiance forecast × the measured yield of this roof · lately {{avg}} kWh/day').replace('{{avg}}', (fc.calibration && fc.calibration.recent_avg_kwh_per_day || 0).nf(1)));
    html += '<div style="overflow-x:auto"><table class="solar-fc-table" style="width:100%;font-size:12px;border-collapse:collapse;margin-top:8px">';
    html += '<tr style="color:var(--muted);font-size:10px;text-transform:uppercase;letter-spacing:.4px"><th style="text-align:left;padding:3px 4px">' + t('web.solar.day', 'Day') + '</th><th style="text-align:right;padding:3px 4px">☀️ PV</th><th class="col-narrow" style="text-align:right;padding:3px 4px">' + t('web.solar.load', 'Load') + '</th><th class="col-narrow" style="text-align:right;padding:3px 4px">🔋</th><th style="text-align:right;padding:3px 4px">' + t('web.dash.grid_draw', 'Grid draw') + '</th><th style="text-align:right;padding:3px 4px">' + t('web.dash.feed_in', 'Feed-in') + '</th><th style="text-align:right;padding:3px 4px">' + t('web.dash.autarky', 'Autarky') + '</th><th style="text-align:right;padding:3px 4px">€</th></tr>';
    const maxPv = Math.max.apply(null, fc.days.map(function(d) {{ return d.pv_kwh; }})) || 1;
    fc.days.forEach(function(d) {{
      const cloud = d.cloud_pct == null ? '' : (d.cloud_pct < 30 ? '☀️' : d.cloud_pct < 70 ? '⛅' : '☁️');
      const dt = new Date(d.date + 'T12:00:00');
      const lbl = dt.toLocaleDateString(_locale(), {{weekday: 'short', day: '2-digit', month: '2-digit'}}) + (d.partial ? ' *' : '');
      html += '<tr style="border-top:1px solid var(--border)"><td style="padding:4px;white-space:nowrap">' + cloud + ' ' + esc(lbl) + (d.temp_max_c != null ? ' <span style="color:var(--muted)">' + d.temp_max_c.nf(0) + '°</span>' : '') + '</td>';
      html += '<td style="padding:4px;text-align:right;white-space:nowrap"><span style="display:inline-block;width:' + Math.round(d.pv_kwh / maxPv * 60) + 'px;height:8px;background:' + SRC_COL.solar + ';border-radius:4px;vertical-align:middle;margin-right:4px"></span><b>' + d.pv_kwh.nf(1) + '</b></td>';
      html += '<td class="col-narrow" style="padding:4px;text-align:right">' + d.load_kwh.nf(1) + '</td>';
      html += '<td class="col-narrow" style="padding:4px;text-align:right;color:var(--muted)">+' + d.charge_kwh.nf(1) + ' / −' + d.discharge_kwh.nf(1) + '</td>';
      html += '<td style="padding:4px;text-align:right;color:' + (d.import_kwh > 0.5 ? SRC_COL.grid : 'var(--muted)') + '">' + d.import_kwh.nf(1) + '</td>';
      html += '<td style="padding:4px;text-align:right;color:' + (d.export_kwh > 0.5 ? '#60a5fa' : 'var(--muted)') + '">' + d.export_kwh.nf(1) + '</td>';
      html += '<td style="padding:4px;text-align:right"><b>' + d.autarky_pct.nf(0) + '%</b></td>';
      html += '<td style="padding:4px;text-align:right;white-space:nowrap">' + (d.cost_eur > 0 ? '−' + d.cost_eur.nf(2) : '') + (d.revenue_eur > 0 ? ' +' + d.revenue_eur.nf(2) : '') + (d.cost_eur <= 0 && d.revenue_eur <= 0 ? '0.00' : '') + '</td></tr>';
    }});
    html += '</table></div>';
    let sPv = 0, sImp = 0, sExp = 0, sCost = 0, sRev = 0;
    fc.days.forEach(function(d) {{ if (!d.partial) {{ sPv += d.pv_kwh; sImp += d.import_kwh; sExp += d.export_kwh; sCost += d.cost_eur; sRev += d.revenue_eur; }} }});
    html += '<div style="font-size:11px;color:var(--muted);margin-top:6px">' + t('web.solar.forecast_sum', 'Next {{n}} full days: {{pv}} kWh PV, {{imp}} kWh from the grid (≈ {{cost}} €), {{exp}} kWh fed in (≈ {{rev}} €). Calibrated on {{cal}} days; * today is a partial day.')
      .replace('{{n}}', fc.days.filter(function(d) {{ return !d.partial; }}).length).replace('{{pv}}', sPv.nf(0)).replace('{{imp}}', sImp.nf(1)).replace('{{cost}}', sCost.nf(2)).replace('{{exp}}', sExp.nf(1)).replace('{{rev}}', sRev.nf(2)).replace('{{cal}}', fc.calibration ? fc.calibration.days : '?') + '</div>';
    html += '</div>';
  }} else if (fc && fc.available === false) {{
    html += '<div class="card" style="margin-top:8px">' + cardHead('🔮 ' + t('web.solar.forecast_title', 'The days ahead'), '') + '<div style="font-size:12px;color:var(--muted);margin-top:6px">' +
      (fc.reason === 'no_site' ? t('web.solar.forecast_no_site', 'No location set — enter latitude/longitude under Settings › Weather to get a PV forecast.') :
       fc.reason === 'no_weather' ? t('web.solar.forecast_no_weather', 'The irradiance forecast could not be fetched right now.') :
       t('web.solar.forecast_no_cal', 'Not enough production history yet to calibrate this roof — come back after a few sunny days.')) + '</div></div>';
  }}

  // ── 5. Battery ─────────────────────────────────────────────────────────
  if (bat.present) {{
    html += '<div class="card" style="margin-top:8px">' + cardHead('🔋 ' + t('web.solar.battery_title', 'Battery'), (bat.capacity_kwh ? bat.capacity_kwh.nf(1) + '\u202fkWh' : ''));
    if (bat.soc_pct != null) {{
      html += '<div style="display:flex;align-items:center;gap:10px;margin-top:8px"><div style="flex:1;height:14px;border-radius:7px;background:var(--chipbg);overflow:hidden"><div style="width:' + Math.max(0, Math.min(100, bat.soc_pct)) + '%;height:100%;background:' + SRC_COL.battery + '"></div></div><b>' + bat.soc_pct.nf(0) + '\u202f%</b></div>';
    }}
    html += '<div class="metric-grid" style="margin-top:8px">';
    html += metricCardHtml(t('web.solar.charged', 'Charged'), fmt(bat.charge_kwh, 1, 'kWh'), bat.charge_from_grid_kwh > 0.05 ? t('web.solar.of_it_grid', '{{v}} kWh of it from the grid').replace('{{v}}', bat.charge_from_grid_kwh.nf(1)) : t('web.solar.all_from_sun', 'all from the sun'));
    html += metricCardHtml(t('web.solar.discharged', 'Discharged'), fmt(bat.discharge_kwh, 1, 'kWh'), (bat.share_of_load_pct || 0).nf(0) + '% ' + t('web.solar.of_the_load', 'of the load'));
    if (bat.cycles != null) html += metricCardHtml(t('web.solar.cycles', 'Full cycles'), fmt(bat.cycles, 2, ''), (bat.cycles_per_day || 0).nf(2) + ' ' + t('web.solar.per_day', 'per day'));
    if (bat.efficiency_pct != null) html += metricCardHtml(t('web.solar.roundtrip', 'Round trip'), fmt(bat.efficiency_pct, 1, '%'), t('web.solar.losses', 'losses') + ' ' + (bat.losses_kwh || 0).nf(1) + '\u202fkWh');
    html += '</div></div>';
  }}

  // ── 6. Months of the year ──────────────────────────────────────────────
  const ml = (data.monthly || []).filter(function(m) {{ return m.has_data; }});
  if (ml.length > 0) {{
    let yp = 0; (data.monthly || []).forEach(function(m) {{ yp += m.pv_kwh; }});
    html += '<div class="card" style="margin-top:8px">' + cardHead('🗓️ ' + t('web.solar.this_year', 'This year, month by month'), yp.nf(0) + '\u202fkWh PV');
    html += '<canvas id="solar-months-canvas" style="width:100%;height:170px;margin-top:6px"></canvas>';
    html += '<div style="display:flex;flex-wrap:wrap;gap:4px 12px;font-size:11px;margin-top:4px"><span><span class="co2-dot" style="background:' + SRC_COL.solar + '"></span>PV</span><span><span class="co2-dot" style="background:#94a3b8"></span>' + t('web.solar.load', 'Load') + '</span><span><span class="co2-dot" style="background:#60a5fa"></span>' + t('web.dash.feed_in', 'Feed-in') + '</span></div>';
    html += '</div>';
  }}

  // ── 7. CO₂ (the CO₂ tab's own numbers) + records + economics ───────────
  const c = data.co2 || {{}};
  html += '<div class="nilm-two-col" style="margin-top:8px">';
  html += '<div class="card">' + cardHead('🌱 CO₂', (c.effective_intensity == null ? '–' : c.effective_intensity.nf(0) + '\u202fg/kWh ' + t('web.solar.effective', 'effective')) + ' · ' + t('web.dash.co2_intensity', 'Grid intensity') + ' ' + (c.grid_intensity || 0).nf(0));
  html += '<div class="metric-grid" style="margin-top:8px">';
  html += metricCardHtml(t('web.co2.solar_saved', 'Avoided by solar'), fmt(data.co2_saved_self_kg, 2, 'kg'), t('web.co2.saved_self_note', 'own use vs. buying it from the grid'));
  html += metricCardHtml(t('web.co2.export_saved', 'Avoided in the grid'), fmt(data.co2_saved_export_kg, 2, 'kg'), t('web.co2.export_saved_note', 'your surplus displaced grid power elsewhere'));
  html += metricCardHtml(t('web.dash.co2_grid', 'CO₂ grid'), fmt(c.grid_kg, 2, 'kg'), (c.grid_import_kwh || 0).nf(1) + '\u202fkWh');
  html += metricCardHtml(t('web.dash.co2_embodied', 'CO₂ embodied'), fmt(data.co2_embodied_kg, 2, 'kg'), t('web.solar.embodied_note', 'panels {{pv}} · storage {{bat}}').replace('{{pv}}', (c.pv_embodied_kg || 0).nf(2)).replace('{{bat}}', ((c.battery_kg || 0)).nf(2)));
  html += '</div><div style="font-size:11px;color:var(--muted);margin-top:6px">' + t('web.solar.co2_same', 'Same figures and rule as the CO₂ tab: every hour is one bus.') + '</div></div>';

  const rec = data.records || {{}};
  const am = data.amortization || {{}};
  html += '<div class="card">' + cardHead('🏆 ' + t('web.solar.records', 'Records & economics'), rec.days_with_data ? rec.days_with_data + ' ' + t('web.solar.days_measured', 'days measured') : '');
  html += '<div class="metric-grid" data-layout-ok="last card fills the row by design" style="margin-top:8px">';
  if (rec.best_pv_day) html += metricCardHtml(t('web.solar.best_day', 'Best day'), fmt(rec.best_pv_day.kwh, 1, 'kWh'), seaFmt.iso(rec.best_pv_day.date));
  if (rec.peak_w > 0) html += metricCardHtml(t('web.solar.peak', 'Peak power'), fmt(rec.peak_w / 1000, 2, 'kW'), rec.peak_ts ? seaFmt.date(new Date(rec.peak_ts * 1000)) : '');
  html += metricCardHtml(t('web.solar.grid_free_days', 'Grid-free days'), String(rec.grid_free_days || 0), t('web.solar.grid_free_note', 'days with < 0.05 kWh bought').replace(/(\\d)\\s+(\\S+)/, '$1\u202f$2'));
  if (am.annual_savings_eur != null) html += metricCardHtml(t('web.solar.annual_benefit', 'Benefit / yr'), fmt(am.annual_savings_eur, 0, '€'), (am.basis_days < 300 ? t('web.solar.extrapolated', 'extrapolated from {{n}} days').replace('{{n}}', am.basis_days) : t('web.solar.measured_year', 'measured over a year')));
  if (am.annual_pv_kwh != null) html += metricCardHtml(t('web.solar.annual_pv', 'PV / yr'), fmt(am.annual_pv_kwh, 0, 'kWh'), am.specific_yield_kwh_per_kwp != null ? am.specific_yield_kwh_per_kwp.nf(0) + '\u202fkWh/kWp' : t('web.solar.set_kwp', 'set kWp in Settings for kWh/kWp'));
  if (am.payback_years != null) html += metricCardHtml(t('web.solar.payback', 'Payback'), fmt(am.payback_years, 1) + ' ' + t('web.solar.years', 'yr'), am.amortized_pct != null ? am.amortized_pct.nf(0) + '% ' + t('web.solar.amortized', 'Amortized') : '');
  if (am.co2_payback_years != null) html += metricCardHtml(t('web.solar.co2_payback', 'CO₂ payback'), fmt(am.co2_payback_years, 1) + ' ' + t('web.solar.years', 'yr'), (am.co2_embodied_total_kg || 0).nf(0) + '\u202fkg ' + t('web.solar.to_build', 'to build the plant'));
  html += '</div>';
  if (am.investment_eur == null || !(data.kw_peak > 0)) html += '<div style="font-size:11px;color:var(--muted);margin-top:6px">' + t('web.solar.more_with_settings', 'Enter kWp, investment and installation year under Settings › Solar for yield per kWp, payback and CO₂ payback.') + '</div>';
  html += '</div></div>';

  html += '<div style="margin-top:8px;text-align:center"><a class="btn btn-outline btn-sm" href="' + seaUrl('/settings#sec-solar') + '">⚙️ ' + t('web.dash.configure_in_settings', 'Configure in Settings') + '</a></div>';
  el.innerHTML = html;
  _zoomReg('solar', function() {{
    _drawSolarToday(ht);
    _drawSolarDays(dl);
    _drawSolarMonths(data.monthly || []);
  }});
}}

function _cvSetup(id) {{
  const cv = document.getElementById(id);
  if (!cv) return null;
  const rect = cv.getBoundingClientRect();
  if (!(rect.width > 0 && rect.height > 0)) return null;
  const dpr = window.devicePixelRatio || 1;
  cv.width = rect.width * dpr; cv.height = rect.height * dpr;
  const ctx = cv.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  const css = getComputedStyle(document.body);
  return {{ctx: ctx, W: rect.width, H: rect.height, muted: (css.getPropertyValue('--muted') || '#888').trim(), grid: 'rgba(128,128,128,0.25)'}};
}}

function _drawSolarToday(ht) {{
  const c = _cvSetup('solar-today-canvas');
  if (!c || !ht || ht.length < 2) return;
  const ctx = c.ctx, W = c.W, H = c.H, PL = 38, PR = 6, PT = 8, PB = 18;
  const n = ht.length, iw = W - PL - PR, ih = H - PT - PB;
  let maxV = 0.1;
  ht.forEach(function(h) {{ maxV = Math.max(maxV, h.pv_kwh, h.load_kwh, Math.abs(h.grid_kwh), Math.abs(h.battery_kwh)); }});
  const zeroY = PT + ih * 0.7;                 // negatives (export / discharge) below
  const yPos = function(v) {{ return zeroY - v / maxV * ih * 0.7; }};
  const yNeg = function(v) {{ return zeroY + v / maxV * ih * 0.3; }};
  const x = function(i) {{ return PL + (i + 0.5) * iw / n; }};
  ctx.font = '9px system-ui,sans-serif'; ctx.textAlign = 'right'; ctx.fillStyle = c.muted; ctx.strokeStyle = c.grid; ctx.lineWidth = 1;
  [0, 0.5, 1].forEach(function(f) {{ const yy = Math.round(yPos(maxV * f)) + 0.5; ctx.beginPath(); ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.fillText((maxV * f).nf(1), PL - 4, yy + 3); }});
  const bw = iw / n * 0.36;
  ht.forEach(function(h, i) {{
    const b = h.battery_kwh, g = h.grid_kwh;
    ctx.globalAlpha = 0.85;
    ctx.fillStyle = SRC_COL.battery; if (b > 0) ctx.fillRect(x(i) - bw, yPos(b), bw, zeroY - yPos(b)); else if (b < 0) ctx.fillRect(x(i) - bw, zeroY, bw, yNeg(-b) - zeroY);
    ctx.fillStyle = SRC_COL.grid; if (g > 0) ctx.fillRect(x(i), yPos(g), bw, zeroY - yPos(g)); else if (g < 0) ctx.fillRect(x(i), zeroY, bw, yNeg(-g) - zeroY);
    ctx.globalAlpha = 1;
  }});
  // PV area
  ctx.beginPath(); ctx.moveTo(x(0), zeroY);
  ht.forEach(function(h, i) {{ ctx.lineTo(x(i), yPos(h.pv_kwh)); }});
  ctx.lineTo(x(n - 1), zeroY); ctx.closePath(); ctx.fillStyle = SRC_COL.solar; ctx.globalAlpha = 0.35; ctx.fill(); ctx.globalAlpha = 1;
  ctx.beginPath(); ht.forEach(function(h, i) {{ i ? ctx.lineTo(x(i), yPos(h.pv_kwh)) : ctx.moveTo(x(i), yPos(h.pv_kwh)); }}); ctx.strokeStyle = SRC_COL.solar; ctx.lineWidth = 2; ctx.stroke();
  // Load line
  ctx.beginPath(); ht.forEach(function(h, i) {{ i ? ctx.lineTo(x(i), yPos(h.load_kwh)) : ctx.moveTo(x(i), yPos(h.load_kwh)); }}); ctx.strokeStyle = '#94a3b8'; ctx.lineWidth = 2; ctx.stroke();
  ctx.strokeStyle = c.muted; ctx.lineWidth = 1; ctx.beginPath(); ctx.moveTo(PL, Math.round(zeroY) + 0.5); ctx.lineTo(W - PR, Math.round(zeroY) + 0.5); ctx.stroke();
  ctx.fillStyle = c.muted; ctx.textAlign = 'center';
  ht.forEach(function(h, i) {{ if (i % Math.max(1, Math.round(n / 8)) === 0) ctx.fillText(h.hour, x(i), H - 4); }});
}}

function _drawSolarDays(dl) {{
  const c = _cvSetup('solar-days-canvas');
  if (!c || !dl || dl.length < 2) return;
  const ctx = c.ctx, W = c.W, H = c.H, PL = 38, PR = 30, PT = 8, PB = 18;
  const n = dl.length, iw = W - PL - PR, ih = H - PT - PB;
  let maxP = 0.1, maxI = 0.1;
  dl.forEach(function(d) {{ maxP = Math.max(maxP, d.pv_kwh); maxI = Math.max(maxI, d.import_kwh); }});
  const topH = ih * (maxI > 0 ? 0.72 : 0.9), botH = ih - topH;
  const zeroY = PT + topH;
  const x = function(i) {{ return PL + i * iw / n; }};
  const bw = Math.max(2, iw / n * 0.72);
  ctx.font = '9px system-ui,sans-serif'; ctx.textAlign = 'right'; ctx.fillStyle = c.muted; ctx.strokeStyle = c.grid; ctx.lineWidth = 1;
  [0.5, 1].forEach(function(f) {{ const yy = Math.round(zeroY - topH * f) + 0.5; ctx.beginPath(); ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.fillText((maxP * f).nf(0), PL - 4, yy + 3); }});
  dl.forEach(function(d, i) {{
    let y = zeroY;
    [[d.direct_kwh, SRC_COL.solar], [d.charge_kwh, SRC_COL.battery], [d.export_kwh, '#60a5fa']].forEach(function(s) {{
      const hh = s[0] / maxP * topH; if (hh <= 0) return;
      ctx.fillStyle = s[1]; ctx.globalAlpha = 0.9; ctx.fillRect(x(i) + (iw / n - bw) / 2, y - hh, bw, hh); y -= hh;
    }});
    if (d.import_kwh > 0) {{ const hh = d.import_kwh / maxI * botH; ctx.fillStyle = SRC_COL.grid; ctx.fillRect(x(i) + (iw / n - bw) / 2, zeroY + 1, bw, hh); }}
    ctx.globalAlpha = 1;
  }});
  ctx.strokeStyle = c.muted; ctx.beginPath(); ctx.moveTo(PL, Math.round(zeroY) + 0.5); ctx.lineTo(W - PR, Math.round(zeroY) + 0.5); ctx.stroke();
  // autarky line (right axis 0..100)
  ctx.setLineDash([4, 3]); ctx.strokeStyle = '#e2e8f0'; ctx.lineWidth = 1.5; ctx.beginPath(); let started = false;
  dl.forEach(function(d, i) {{ if (d.autarky_pct == null) return; const yy = zeroY - d.autarky_pct / 100 * topH; started ? ctx.lineTo(x(i) + iw / n / 2, yy) : ctx.moveTo(x(i) + iw / n / 2, yy); started = true; }});
  ctx.stroke(); ctx.setLineDash([]);
  ctx.fillStyle = c.muted; ctx.textAlign = 'left'; ctx.fillText('100%', W - PR + 3, zeroY - topH + 3); ctx.fillText('0%', W - PR + 3, zeroY + 3);
  ctx.textAlign = 'center';
  const _st = Math.max(1, Math.round(n / 7));
  dl.forEach(function(d, i) {{ if (i === n - 1 || (i % _st === 0 && n - 1 - i >= _st / 2)) ctx.fillText(d.date.slice(5), x(i) + iw / n / 2, H - 4); }});
}}

function _drawSolarMonths(ml) {{
  const c = _cvSetup('solar-months-canvas');
  if (!c || !ml || !ml.length) return;
  const ctx = c.ctx, W = c.W, H = c.H, PL = 40, PR = 6, PT = 8, PB = 18;
  const n = ml.length, iw = W - PL - PR, ih = H - PT - PB;
  let maxV = 1; ml.forEach(function(m) {{ maxV = Math.max(maxV, m.pv_kwh, m.load_kwh); }});
  const x = function(i) {{ return PL + i * iw / n; }};
  const bw = iw / n * 0.26;
  ctx.font = '9px system-ui,sans-serif'; ctx.textAlign = 'right'; ctx.fillStyle = c.muted; ctx.strokeStyle = c.grid;
  [0.5, 1].forEach(function(f) {{ const yy = Math.round(PT + ih * (1 - f)) + 0.5; ctx.beginPath(); ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.fillText((maxV * f).nf(0), PL - 4, yy + 3); }});
  ml.forEach(function(m, i) {{
    const x0 = x(i) + (iw / n - bw * 3) / 2;
    ctx.globalAlpha = m.has_data ? 0.9 : 0.25;
    ctx.fillStyle = SRC_COL.solar; ctx.fillRect(x0, PT + ih - m.pv_kwh / maxV * ih, bw, m.pv_kwh / maxV * ih);
    ctx.fillStyle = '#94a3b8'; ctx.fillRect(x0 + bw, PT + ih - m.load_kwh / maxV * ih, bw, m.load_kwh / maxV * ih);
    ctx.fillStyle = '#60a5fa'; ctx.fillRect(x0 + bw * 2, PT + ih - m.export_kwh / maxV * ih, bw, m.export_kwh / maxV * ih);
    ctx.globalAlpha = 1; ctx.fillStyle = c.muted; ctx.textAlign = 'center'; var _ml = m.month ? _monthName(m.month - 1, 'short').replace(/\\.$/, '') : m.label;
    // the language's short name may be wider than the slot (Russian, Czech): then the narrow form
    if (m.month && ctx.measureText(_ml).width > iw / n - 3 && _ml.length > 3) _ml = _ml.slice(0, 3);
    if (m.month && ctx.measureText(_ml).width > iw / n + 1) _ml = _monthName(m.month - 1, 'narrow');
    ctx.fillText(_ml, x(i) + iw / n / 2, H - 4);
  }});
}}

/* ──────────────────────────────────────────────
   WEATHER TAB
────────────────────────────────────────────── */
let weatherLoaded = false;
function initWeather() {{
  loadWeather();
}}
// Whose consumption the correlation uses: the whole home (default, every
// consumer counted once) or one device picked in the list.
function _wxFillDevices() {{
  const sel = document.getElementById('weather-device');
  if (!sel || sel.options.length) return sel;
  const all = document.createElement('option');
  all.value = ''; all.textContent = t('web.weather.scope_all', 'Whole home (all devices)');
  sel.appendChild(all);
  const devs = typeof DEVICES !== 'undefined' ? DEVICES : [];
  devs.forEach(function(d) {{
    const o = document.createElement('option');
    o.value = d.key || d[0] || ''; o.textContent = d.name || d[1] || o.value;
    if (o.value) sel.appendChild(o);
  }});
  sel.selectedIndex = 0;
  return sel;
}}
async function loadWeather() {{
  const el = document.getElementById('weather-content');
  const quiet = _quietRefresh;
  const sel = _wxFillDevices();
  const dk = sel ? (sel.value || '') : '';
  _spinner(el, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const r = await fetch(seaUrl('/api/weather_correlation') + (dk ? '?device_key=' + encodeURIComponent(dk) : ''));
    if (!r.ok) throw new Error(r.status);
    const d = await r.json();
    renderWeather(d, el);
  }} catch(e) {{
    _tabFail(el, e, quiet);
  }}
}}

function _wxCard(icon, label, value) {{
  return '<div class="card"><div class="metric-label">' + icon + ' ' + label + '</div><div class="metric-value">' + value + '</div></div>';
}}
function _wxSectionTitle(text) {{
  return '<div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:6px;text-transform:uppercase;letter-spacing:.5px">' + text + '</div>';
}}

function _wxCredit(d) {{
  // Open-Meteo and MET Norway publish under CC BY 4.0: name the source.
  if (!d || !d.credit) return '';
  return '<div class="wx-credit" style="margin-top:8px;font-size:11px;color:var(--muted);text-align:right">'
    + esc(t('web.weather.credit', 'Weather data: {{src}}').replace('{{src}}', d.credit)) + '</div>';
}}

// kWh with as many decimals as the size needs: a 4 W plug (0.004 kWh/h) and a
// whole home (0.3 kWh/h) both stay readable.
function _wxKwh(v) {{
  if (v == null || !isFinite(v)) return '\u2013';
  var a = Math.abs(v);
  if (a === 0) return '0';
  if (a >= 100) return v.nf(0);
  if (a >= 10) return v.nf(1);
  if (a >= 1) return v.nf(2);
  return v.toPrecision(2);
}}
// Axis tick text: decimals follow the tick step, so ticks never all read 0.00.
function _wxKwhTick(v, step) {{
  if (Math.abs(v) < 1e-12) return '0';
  var s = Math.abs(step || 0);
  var dec = s >= 10 ? 0 : (s >= 1 ? 1 : (s > 0 ? Math.min(6, Math.ceil(-Math.log10(s)) + 1) : 2));
  return v.nf(dec);
}}
// Whole degrees without a "-0".
function _wxDeg(v) {{
  return String(Math.round(v) || 0);
}}
function _wxScopeHint(d) {{
  if (!d || d.scope !== 'home' || !d.device_count) return '';
  var names = (d.home_names || []).join(', ');
  return '<div class="wx-scope" style="margin:-2px 0 8px;font-size:11px;color:var(--muted)">'
    + esc(t('web.weather.scope_hint', 'Whole home: sum of {{n}} devices, each counted once.').replace('{{n}}', d.device_count))
    + (names ? ' <span style="opacity:.85">(' + esc(names) + ')</span>' : '') + '</div>';
}}

function renderWeather(d, el) {{
  if (!d.ok) {{
    el.innerHTML = '<p class="info-msg">' + esc(d.error || t('web.weather.no_data', 'No weather data.')) + '</p>';
    return;
  }}
  var html = '';
  var cur = d.current;

  // Stale banner: live fetch failed, we're showing the last stored observation.
  if (d.current_stale && d.current_as_of) {{
    html += '<div class="card" style="margin-bottom:10px;display:flex;align-items:center;gap:8px;border-left:3px solid #f59e0b">';
    html += '<span style="font-size:18px">⚠️</span>';
    html += '<div style="font-size:12px;color:var(--muted)">' + t('web.weather.stale', 'Live weather unavailable – showing last reading') + ' (' + _wxAgo(d.current_as_of) + ')</div></div>';
  }}

  // Current weather hero
  if (cur) {{
    var desc = (cur.description || '').charAt(0).toUpperCase() + (cur.description || '').slice(1);
    if (desc) {{
      html += '<div class="card" style="text-align:center;margin-bottom:10px">';
      html += '<div style="font-size:28px;font-weight:700">' + (cur.temp_c != null ? cur.temp_c.nf(1) + ' \u00b0C' : '\u2013') + '</div>';
      html += '<div style="font-size:13px;color:var(--muted);margin-top:2px">' + esc(desc) + '</div>';
      if (cur.feels_like_c != null) html += '<div style="font-size:11px;color:var(--muted);margin-top:2px">' + t('web.weather.feels_like', 'Feels like') + ' ' + cur.feels_like_c.nf(1) + ' \u00b0C</div>';
      html += '</div>';
    }}
    html += '<div class="nilm-metrics">';
    html += _wxCard('\U0001f321\ufe0f', t('web.weather.temp', 'Temperature'), cur.temp_c != null ? cur.temp_c.nf(1) + ' \u00b0C' : '\u2013');
    html += _wxCard('\U0001f4a7', t('web.weather.humidity', 'Humidity'), cur.humidity_pct != null ? Math.round(cur.humidity_pct) + '\u202f%' : '\u2013');
    html += _wxCard('\U0001f4a8', t('web.weather.wind', 'Wind'), cur.wind_speed_ms != null ? cur.wind_speed_ms.nf(1) + '\u202fm/s' : '\u2013');
    html += _wxCard('\u2601\ufe0f', t('web.weather.clouds', 'Cloud cover'), cur.clouds_pct != null ? Math.round(cur.clouds_pct) + '\u202f%' : '\u2013');
    html += _wxCard('\U0001f9ed', t('web.weather.pressure', 'Pressure'), cur.pressure_hpa ? Math.round(cur.pressure_hpa) + ' hPa' : '\u2013');
    html += _wxCard('\U0001f321\ufe0f', t('web.weather.feels_like', 'Feels like'), cur.feels_like_c != null ? cur.feels_like_c.nf(1) + ' \u00b0C' : '\u2013');
    html += '</div>';
    html += _wxCredit(d);
  }}

  // Correlation statistics
  if (d.correlation) {{
    var c = d.correlation;
    html += '<div style="margin-top:14px">' + _wxSectionTitle(t('web.weather.correlation', 'Weather-Energy Correlation')) + '</div>';
    html += _wxScopeHint(d);
    var interpIcon = '\u2753', interpText = '', interpColor = 'var(--muted)';
    if (c.r_value != null) {{
      if (c.r_value < -0.4) {{ interpIcon = '\u2744\ufe0f'; interpText = t('web.weather.heating', 'Strong heating correlation'); interpColor = '#3498db'; }}
      else if (c.r_value > 0.4) {{ interpIcon = '\u2600\ufe0f'; interpText = t('web.weather.cooling', 'Strong cooling correlation'); interpColor = '#e67e22'; }}
      else {{ interpIcon = '\u2705'; interpText = t('web.weather.none', 'No significant weather dependency'); interpColor = '#27ae60'; }}
      interpText += ' (r = ' + c.r_value.nf(3) + ')';
    }}
    html += '<div class="card" style="margin-bottom:10px;display:flex;align-items:center;gap:10px">';
    html += '<span style="font-size:28px">' + interpIcon + '</span>';
    html += '<div><div style="font-size:14px;font-weight:600;color:' + interpColor + '">' + interpText + '</div>';
    html += '<div style="font-size:11px;color:var(--muted)">' + (c.data_points || 0) + ' ' + t('web.weather.data_points', 'data points') + ', ' + (c.days_covered || 0) + ' ' + t('web.weather.days', 'days') + '</div>';
    html += '</div></div>';

    html += '<div class="nilm-metrics">';
    html += _wxCard('\U0001f4ca', 'Pearson r', c.r_value != null ? c.r_value.nf(3) : '\u2013');
    html += _wxCard('\u2744\ufe0f', 'HDD', c.hdd != null ? c.hdd.nf(1) : '\u2013');
    html += _wxCard('\u2600\ufe0f', 'CDD', c.cdd != null ? c.cdd.nf(1) : '\u2013');
    html += _wxCard('\u26a1', t('web.weather.total_kwh', 'Total kWh'), c.total_kwh != null ? _wxKwh(c.total_kwh) : '\u2013');
    html += _wxCard('\u2744\ufe0f', 'kWh/HDD', c.kwh_per_hdd != null ? c.kwh_per_hdd.nf(2) : '\u2013');
    html += _wxCard('\u2600\ufe0f', 'kWh/CDD', c.kwh_per_cdd != null ? c.kwh_per_cdd.nf(2) : '\u2013');
    html += '</div>';

    // Temperature zone breakdown
    if (c.avg_kwh_cold != null || c.avg_kwh_mild != null || c.avg_kwh_warm != null) {{
      html += '<div class="card" style="margin-top:10px">' + _wxSectionTitle(t('web.weather.temp_zones', 'Consumption by Temperature Zone')) + '</div>';
      html += '<div class="nilm-metrics" style="margin-top:0">';
      html += _wxCard('\u2744\ufe0f', '< 10\u00b0C (' + t('web.weather.cold', 'Cold') + ')', c.avg_kwh_cold != null ? _wxKwh(c.avg_kwh_cold) + '\u202fkWh/h' : '\u2013');
      html += _wxCard('\U0001f33f', '10\u201320\u00b0C (' + t('web.weather.mild', 'Mild') + ')', c.avg_kwh_mild != null ? _wxKwh(c.avg_kwh_mild) + '\u202fkWh/h' : '\u2013');
      html += _wxCard('\U0001f525', '> 20\u00b0C (' + t('web.weather.warm', 'Warm') + ')', c.avg_kwh_warm != null ? _wxKwh(c.avg_kwh_warm) + '\u202fkWh/h' : '\u2013');
      html += '</div>';
    }}

    // Humidity correlation
    if (d.humidity_corr) {{
      html += '<div class="card" style="margin-top:10px;display:flex;align-items:center;gap:10px">';
      html += '<span style="font-size:22px">\U0001f4a7</span>';
      html += '<div><div style="font-size:12px;font-weight:600">' + t('web.weather.humidity_corr', 'Humidity Correlation') + '</div>';
      html += '<div style="font-size:11px;color:var(--muted)">Pearson r = ' + d.humidity_corr.r_value.nf(3) + '</div></div></div>';
    }}
  }}

  // Comfort zone chart
  if (d.comfort_zones && d.comfort_zones.length > 0) {{
    html += '<div class="card" style="margin-top:10px">' + _wxSectionTitle(t('web.weather.comfort', 'Comfort Zone Analysis')) + '';
    html += '<canvas id="wx-comfort-chart" style="width:100%;height:180px"></canvas></div>';
  }}

  // Charts side by side
  if (d.paired && d.paired.length >= 3) {{
    html += '<div class="nilm-two-col" style="margin-top:10px">';
    html += '<div class="card">' + _wxSectionTitle(t('web.weather.scatter', 'Temperature vs. Consumption')) + '';
    html += '<canvas id="weather-scatter" style="width:100%;height:240px"></canvas>';
    html += '<div style="display:flex;gap:8px;justify-content:center;margin-top:6px;font-size:10px;color:var(--muted)">';
    html += '<span>\U0001f319 0\u20136h</span><span>\U0001f305 6\u201312h</span><span>\u2600\ufe0f 12\u201318h</span><span>\U0001f306 18\u201324h</span></div></div>';
    html += '<div class="card">' + _wxSectionTitle(t('web.weather.timeline', 'Hourly Timeline')) + '';
    html += '<canvas id="weather-timeline" style="width:100%;height:240px"></canvas></div>';
    html += '</div>';
  }}

  // Daily temperature range + consumption
  if (d.daily && d.daily.length >= 2) {{
    html += '<div class="card" style="margin-top:10px">' + _wxSectionTitle(t('web.weather.daily_range', 'Daily Temperature Range & Consumption')) + '';
    html += '<canvas id="wx-daily-chart" style="width:100%;height:220px"></canvas></div>';
  }}

  // Best / Worst energy days
  if (d.daily && d.daily.length >= 3) {{
    var sortedDays = d.daily.slice().sort(function(a,b){{ return a.kwh - b.kwh; }});
    var best3 = sortedDays.slice(0, 3);
    var worst3 = sortedDays.slice(-3).reverse();
    html += '<div class="nilm-two-col" style="margin-top:10px">';
    html += '<div class="card">' + _wxSectionTitle(t('web.weather.best_days', 'Best Energy Days'));
    best3.forEach(function(dy, i) {{
      var medal = ['\U0001f947','\U0001f948','\U0001f949'][i] || '';
      html += '<div style="display:flex;justify-content:space-between;align-items:center;padding:4px 0;border-bottom:1px solid var(--border);font-size:12px">';
      html += '<span>' + medal + ' ' + dy.date + '</span>';
      html += '<span style="display:flex;gap:12px"><span style="color:#3498db;font-weight:600">' + _wxKwh(dy.kwh) + '\u202fkWh</span>';
      html += '<span style="color:#e74c3c">' + dy.temp_min.nf(0) + '\u2013' + dy.temp_max.nf(0) + '\u00b0C</span></span></div>';
    }});
    html += '</div>';
    html += '<div class="card">' + _wxSectionTitle(t('web.weather.worst_days', 'Worst Energy Days'));
    worst3.forEach(function(dy) {{
      html += '<div style="display:flex;justify-content:space-between;align-items:center;padding:4px 0;border-bottom:1px solid var(--border);font-size:12px">';
      html += '<span>' + dy.date + '</span>';
      html += '<span style="display:flex;gap:12px"><span style="color:#e74c3c;font-weight:600">' + _wxKwh(dy.kwh) + '\u202fkWh</span>';
      html += '<span style="color:#e74c3c">' + dy.temp_min.nf(0) + '\u2013' + dy.temp_max.nf(0) + '\u00b0C</span></span></div>';
    }});
    html += '</div></div>';
  }}

  // Never leave the pane blank: if the live fetch gave us neither current
  // conditions nor any correlation/history yet, show a friendly note instead
  // of an empty frame.
  if (!html) {{
    html = '<div class="card" style="text-align:center;padding:24px">' +
      '<div style="font-size:34px;margin-bottom:8px">🌦️</div>' +
      '<div style="font-size:14px;font-weight:600;margin-bottom:4px">' + t('web.weather.collecting', 'Collecting weather data…') + '</div>' +
      '<div style="color:var(--muted);font-size:12px">' + t('web.weather.collecting_hint', 'The first readings appear once weather has been polled a few times.') + '</div></div>';
  }}

  el.innerHTML = html;

  if (d.paired && d.paired.length >= 3) setTimeout(function() {{ _drawWeatherCharts(d); }}, 50);
  if (d.comfort_zones && d.comfort_zones.length > 0) setTimeout(function() {{ _drawWxComfortChart(d.comfort_zones); }}, 60);
  if (d.daily && d.daily.length >= 2) setTimeout(function() {{ _drawWxDailyChart(d.daily); }}, 70);
}}

function _wxAgo(ts) {{
  var secs = Math.max(0, Math.floor(Date.now() / 1000 - ts));
  if (secs < 3600) return Math.max(1, Math.round(secs / 60)) + ' ' + t('web.unit.min','min');
  if (secs < 86400) return Math.round(secs / 3600) + ' ' + t('web.unit.h','h');
  return Math.round(secs / 86400) + ' ' + t('web.unit.d','d');
}}
function _weatherHourColor(h) {{
  var hue = (240 + h * 15) % 360;
  var sat = 70;
  var lgt = (h >= 6 && h <= 20) ? 55 : 35;
  return 'hsl(' + hue + ',' + sat + '%,' + lgt + '%)';
}}
function _wxTempColor(t) {{
  if (t < 0) return '#2980b9';
  if (t < 10) return '#3498db';
  if (t < 20) return '#27ae60';
  if (t < 30) return '#e67e22';
  return '#e74c3c';
}}
function _wxInitCanvas(id) {{
  var el = document.getElementById(id);
  if (!el) return null;
  var dpr = window.devicePixelRatio || 1;
  var rect = el.getBoundingClientRect();
  el.width = rect.width * dpr; el.height = rect.height * dpr;
  var ctx = el.getContext('2d'); ctx.scale(dpr, dpr);
  return {{ctx: ctx, W: rect.width, H: rect.height}};
}}

function _drawWxComfortChart(zones) {{
  var c = _wxInitCanvas('wx-comfort-chart');
  if (!c) return;
  var ctx = c.ctx, W = c.W, H = c.H;
  var muted = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
  var pad = {{top: 8, right: 16, bottom: 20, left: 60}};
  var cW = W - pad.left - pad.right;
  var cH = H - pad.top - pad.bottom;
  var n = zones.length;
  var barH = Math.min(22, (cH / n) - 4);
  var maxKwh = Math.max.apply(null, zones.map(function(z){{ return z.avg_kwh; }})) * 1.15 || 1;
  var colors = ['#2980b9','#3498db','#27ae60','#2ecc71','#f1c40f','#e67e22','#e74c3c','#c0392b'];
  zones.forEach(function(z, i) {{
    var y = pad.top + (cH * i / n) + (cH / n - barH) / 2;
    var bw = cW * (z.avg_kwh / maxKwh);
    ctx.fillStyle = colors[i % colors.length]; ctx.globalAlpha = 0.8;
    ctx.fillRect(pad.left, y, bw, barH); ctx.globalAlpha = 1;
    ctx.fillStyle = muted; ctx.font = '10px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText(z.range + '\u00b0C', pad.left - 4, y + barH / 2 + 3);
    ctx.fillStyle = colors[i % colors.length]; ctx.textAlign = 'left'; ctx.font = '10px sans-serif';
    ctx.fillText(_wxKwh(z.avg_kwh) + '\u202fkWh/h (' + z.count + ')', pad.left + bw + 4, y + barH / 2 + 3);
  }});
}}

function _drawWxDailyChart(daily) {{
  var c = _wxInitCanvas('wx-daily-chart');
  if (!c) return;
  var ctx = c.ctx, W = c.W, H = c.H;
  var muted = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
  var border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';
  var pad = {{top: 12, right: 48, bottom: 28, left: 48}};
  var cW = W - pad.left - pad.right, cH = H - pad.top - pad.bottom;
  var n = daily.length;
  var allTemps = []; daily.forEach(function(d) {{ allTemps.push(d.temp_min); allTemps.push(d.temp_max); }});
  var minT = Math.min.apply(null, allTemps) - 2, maxT = Math.max.apply(null, allTemps) + 2;
  var maxK = Math.max.apply(null, daily.map(function(d){{ return d.kwh; }})) * 1.15 || 1;
  var barW = Math.max(2, (cW / n) - 2);

  ctx.strokeStyle = border; ctx.lineWidth = 0.5;
  for (var i = 0; i <= 4; i++) {{ var gy = pad.top + cH - (cH * i / 4); ctx.beginPath(); ctx.moveTo(pad.left, gy); ctx.lineTo(pad.left + cW, gy); ctx.stroke(); }}
  ctx.fillStyle = '#3498db'; ctx.font = '10px sans-serif'; ctx.textAlign = 'right';
  for (var i = 0; i <= 4; i++) {{ var gy = pad.top + cH - (cH * i / 4); ctx.fillText(_wxKwhTick(maxK * i / 4, maxK / 4), pad.left - 4, gy + 3); }}
  ctx.fillStyle = '#e74c3c'; ctx.textAlign = 'left';
  for (var i = 0; i <= 4; i++) {{ var gy = pad.top + cH - (cH * i / 4); ctx.fillText(_wxDeg(minT + (maxT - minT) * i / 4) + '\u00b0', pad.left + cW + 4, gy + 3); }}

  ctx.fillStyle = 'rgba(52,152,219,0.5)';
  daily.forEach(function(d, i) {{ var x = pad.left + (cW * i / n) + 1; var bh = cH * (d.kwh / maxK); ctx.fillRect(x, pad.top + cH - bh, barW, bh); }});

  daily.forEach(function(d, i) {{
    var x = pad.left + (cW * (i + 0.5) / n);
    var yMin = pad.top + cH - cH * (d.temp_min - minT) / (maxT - minT);
    var yMax = pad.top + cH - cH * (d.temp_max - minT) / (maxT - minT);
    ctx.strokeStyle = _wxTempColor(d.temp_avg); ctx.lineWidth = 3;
    ctx.beginPath(); ctx.moveTo(x, yMin); ctx.lineTo(x, yMax); ctx.stroke();
    var yAvg = pad.top + cH - cH * (d.temp_avg - minT) / (maxT - minT);
    ctx.beginPath(); ctx.arc(x, yAvg, 3, 0, Math.PI * 2);
    ctx.fillStyle = _wxTempColor(d.temp_avg); ctx.fill();
  }});

  ctx.fillStyle = muted; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
  var step = Math.max(1, Math.floor(n / (W < 400 ? 4 : 8)));
  for (var i = 0; i < n; i += step) {{ ctx.fillText(daily[i].date.slice(5), pad.left + (cW * (i + 0.5) / n), pad.top + cH + 16); }}
  ctx.fillStyle = '#3498db'; ctx.font = '10px sans-serif';
  ctx.save(); ctx.translate(12, pad.top + cH / 2); ctx.rotate(-Math.PI / 2); ctx.textAlign = 'center'; ctx.fillText('kWh', 0, 0); ctx.restore();
  ctx.fillStyle = '#e74c3c';
  ctx.save(); ctx.translate(W - 6, pad.top + cH / 2); ctx.rotate(Math.PI / 2); ctx.textAlign = 'center'; ctx.fillText('\u00b0C', 0, 0); ctx.restore();
}}

function _drawWeatherCharts(d) {{
  var pts = d.paired;
  var muted = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
  var border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';

  var sc = _wxInitCanvas('weather-scatter');
  if (sc) {{
    var ctx = sc.ctx, W = sc.W, H = sc.H;
    var pad = {{top: 12, right: 16, bottom: 28, left: 48}};
    var cW = W - pad.left - pad.right, cH = H - pad.top - pad.bottom;
    var temps = pts.map(function(p) {{ return p.temp; }});
    var kwhs = pts.map(function(p) {{ return p.kwh; }});
    var minT = Math.min.apply(null, temps) - 1, maxT = Math.max.apply(null, temps) + 1;
    var minK = 0, maxK = Math.max.apply(null, kwhs) * 1.1 || 1;

    ctx.strokeStyle = border; ctx.lineWidth = 0.5;
    ctx.fillStyle = muted; ctx.font = '10px sans-serif'; ctx.textAlign = 'right';
    for (var i = 0; i <= 4; i++) {{ var gy = pad.top + cH - (cH * i / 4); ctx.beginPath(); ctx.moveTo(pad.left, gy); ctx.lineTo(pad.left + cW, gy); ctx.stroke(); ctx.fillText(_wxKwhTick(minK + (maxK - minK) * i / 4, (maxK - minK) / 4), pad.left - 4, gy + 3); }}
    ctx.textAlign = 'center';
    for (var j = 0; j <= 4; j++) {{ var gx = pad.left + (cW * j / 4); ctx.fillText(_wxDeg(minT + (maxT - minT) * j / 4) + '\u00b0', gx, pad.top + cH + 16); }}
    ctx.fillStyle = muted; ctx.font = '10px sans-serif';
    ctx.save(); ctx.translate(12, pad.top + cH / 2); ctx.rotate(-Math.PI / 2); ctx.textAlign = 'center'; ctx.fillText('kWh', 0, 0); ctx.restore();
    ctx.textAlign = 'center'; ctx.fillText('\u00b0C', pad.left + cW / 2, H - 2);

    pts.forEach(function(p) {{
      var x = pad.left + cW * (p.temp - minT) / (maxT - minT);
      var y = pad.top + cH - cH * (p.kwh - minK) / (maxK - minK);
      ctx.beginPath(); ctx.arc(x, y, 3.5, 0, Math.PI * 2);
      ctx.fillStyle = _weatherHourColor(p.hour_of_day || 0);
      ctx.globalAlpha = 0.7; ctx.fill();
    }});
    ctx.globalAlpha = 1.0;

    if (d.correlation && d.correlation.slope != null) {{
      var sl = d.correlation.slope, ic = d.correlation.intercept;
      var y1 = pad.top + cH - cH * ((sl * minT + ic) - minK) / (maxK - minK);
      var y2 = pad.top + cH - cH * ((sl * maxT + ic) - minK) / (maxK - minK);
      ctx.setLineDash([6, 3]); ctx.strokeStyle = '#e74c3c'; ctx.lineWidth = 1.5; ctx.globalAlpha = 0.7;
      ctx.beginPath(); ctx.moveTo(pad.left, y1); ctx.lineTo(pad.left + cW, y2); ctx.stroke();
      ctx.setLineDash([]); ctx.globalAlpha = 1.0;
    }}
  }}

  var tc = _wxInitCanvas('weather-timeline');
  if (tc) {{
    var sorted = pts.slice().sort(function(a, b) {{ return a.ts - b.ts; }});
    if (sorted.length > 72) sorted = sorted.slice(sorted.length - 72);
    var ctx2 = tc.ctx, W2 = tc.W, H2 = tc.H;
    var pad2 = {{top: 12, right: 48, bottom: 28, left: 48}};
    var cW2 = W2 - pad2.left - pad2.right, cH2 = H2 - pad2.top - pad2.bottom;
    var kwhs2 = sorted.map(function(p) {{ return p.kwh; }});
    var temps2 = sorted.map(function(p) {{ return p.temp; }});
    var maxK2 = Math.max.apply(null, kwhs2) * 1.15 || 1;
    var minT2 = Math.min.apply(null, temps2) - 1, maxT2 = Math.max.apply(null, temps2) + 1;
    var n = sorted.length, barW = Math.max(1, (cW2 / n) - 1);

    ctx2.strokeStyle = border; ctx2.lineWidth = 0.5;
    ctx2.fillStyle = '#3498db'; ctx2.font = '10px sans-serif'; ctx2.textAlign = 'right';
    for (var gi = 0; gi <= 4; gi++) {{ var gy2 = pad2.top + cH2 - (cH2 * gi / 4); ctx2.beginPath(); ctx2.moveTo(pad2.left, gy2); ctx2.lineTo(pad2.left + cW2, gy2); ctx2.stroke(); ctx2.fillText(_wxKwhTick(maxK2 * gi / 4, maxK2 / 4), pad2.left - 4, gy2 + 3); }}
    ctx2.fillStyle = '#e74c3c'; ctx2.textAlign = 'left';
    for (var gj = 0; gj <= 4; gj++) {{ var gy3 = pad2.top + cH2 - (cH2 * gj / 4); ctx2.fillText(_wxDeg(minT2 + (maxT2 - minT2) * gj / 4) + '\u00b0', pad2.left + cW2 + 4, gy3 + 3); }}
    ctx2.fillStyle = 'rgba(52,152,219,0.6)';
    sorted.forEach(function(p, i) {{ var x = pad2.left + (cW2 * i / n) + 1; var bh = cH2 * (p.kwh / maxK2); ctx2.fillRect(x, pad2.top + cH2 - bh, barW, bh); }});
    ctx2.strokeStyle = '#e74c3c'; ctx2.lineWidth = 2; ctx2.globalAlpha = 0.85;
    ctx2.beginPath();
    sorted.forEach(function(p, i) {{ var x = pad2.left + (cW2 * (i + 0.5) / n); var y = pad2.top + cH2 - cH2 * (p.temp - minT2) / (maxT2 - minT2); if (i === 0) ctx2.moveTo(x, y); else ctx2.lineTo(x, y); }});
    ctx2.stroke(); ctx2.globalAlpha = 1.0;

    ctx2.fillStyle = muted; ctx2.font = '9px sans-serif'; ctx2.textAlign = 'center';
    var maxLabels = W2 < 400 ? 4 : (W2 < 600 ? 5 : 8);
    var step = Math.max(1, Math.floor(n / maxLabels));
    for (var li = 0; li < n; li += step) {{ var dt = new Date(sorted[li].ts * 1000); var lbl = seaFmt.dayMonth(dt); if (W2 >= 400) lbl += ' ' + seaFmt.hourLabel(dt.getHours()); ctx2.fillText(lbl, pad2.left + (cW2 * (li + 0.5) / n), pad2.top + cH2 + 16); }}
    ctx2.fillStyle = '#3498db'; ctx2.font = '10px sans-serif';
    ctx2.save(); ctx2.translate(12, pad2.top + cH2 / 2); ctx2.rotate(-Math.PI / 2); ctx2.textAlign = 'center'; ctx2.fillText('kWh', 0, 0); ctx2.restore();
    ctx2.fillStyle = '#e74c3c';
    ctx2.save(); ctx2.translate(W2 - 6, pad2.top + cH2 / 2); ctx2.rotate(Math.PI / 2); ctx2.textAlign = 'center'; ctx2.fillText('\u00b0C', 0, 0); ctx2.restore();
  }}
}}

/* ──────────────────────────────────────────────
   COMPARE TAB
────────────────────────────────────────────── */
let cmpInitialized = false;
function initCompare() {{
  if (cmpInitialized) return;
  cmpInitialized = true;

  const ctrl = document.getElementById('cmp-controls');
  const today = new Date().toISOString().slice(0,10);
  const monthAgo = new Date(Date.now() - 30*86400000).toISOString().slice(0,10);

  const devOptions = DEVICES.map(function(d) {{
    return '<option value="' + esc(d.key) + '">' + esc(d.name||d.key) + '</option>';
  }}).join('');

  ctrl.innerHTML =
    '<div class="card">' +
      '<div class="card-title">' + t('web.dash.device_a', 'Device A') + '</div>' +
      '<div class="controls-row">' +
        '<select id="cmp-da">' + devOptions + '</select>' +
        '<input type="date" id="cmp-fa" value="' + monthAgo + '">' +
        '<input type="date" id="cmp-ta" value="' + today + '">' +
      '</div>' +
      '<div class="card-title" style="margin-top:8px">' + t('web.dash.device_b', 'Device B') + '</div>' +
      '<div class="controls-row">' +
        '<select id="cmp-db">' + devOptions + '</select>' +
        '<input type="date" id="cmp-fb" value="' + monthAgo + '">' +
        '<input type="date" id="cmp-tb" value="' + today + '">' +
      '</div>' +
      '<div class="controls-row" style="margin-top:8px">' +
        '<select id="cmp-unit"><option value="kWh">kWh</option><option value="eur">\u20ac</option></select>' +
        '<select id="cmp-gran"><option value="total">' + t('web.dash.gran.total', 'Total') + '</option><option value="daily">' + t('web.dash.gran.daily', 'Daily') + '</option><option value="weekly">' + t('web.dash.gran.weekly', 'Weekly') + '</option><option value="monthly">' + t('web.dash.gran.monthly', 'Monthly') + '</option></select>' +
        '<button class="btn btn-accent" onclick="loadCompare()">' + t('web.dash.compare', 'Compare') + '</button>' +
      '</div>' +
    '</div>';

  // Quick presets
  const quick = document.getElementById('cmp-quick');
  const presets = [
    ['month', t('web.costs.month', 'Month')],
    ['quarter', t('web.dash.quarter', 'Quarter')],
    ['halfyear', t('web.dash.halfyear', 'Half Year')],
    ['year', t('web.costs.year', 'Year')],
  ];
  let qhtml = '<div class="controls-row">';
  presets.forEach(function(p) {{
    qhtml += '<button class="btn btn-outline btn-sm" onclick="loadComparePreset(\\'' + p[0] + '\\')">' + p[1] + '</button>';
  }});
  qhtml += '<label class="cmp-spot-label" style="display:inline-flex;align-items:center;gap:4px;margin-left:12px;font-size:12px;cursor:pointer">' +
    '<input type="checkbox" id="cmp-spot" onchange="loadCompare()"> ' + t('compare.vs_dynamic', 'vs. dynamic tariff') + '</label>';
  qhtml += '</div>';
  quick.innerHTML = qhtml;
}}

async function loadComparePreset(preset) {{
  const result = document.getElementById('cmp-result');
  const quiet = _quietRefresh;
  _spinner(result, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    // Auto-granularity per preset: month→daily, quarter→weekly, halfyear/year→monthly
    const autoGran = preset === 'month' ? 'daily'
      : preset === 'quarter' ? 'weekly'
      : (preset === 'halfyear' || preset === 'year') ? 'monthly'
      : ((document.getElementById('cmp-gran')||{{}}).value||'total');
    const spotChk = document.getElementById('cmp-spot');
    const spotMode = spotChk && spotChk.checked ? '&mode=spot' : '';
    const url = seaUrl('/api/compare?preset=') + preset +
      '&device_a=' + encodeURIComponent((document.getElementById('cmp-da')||{{}}).value||'') +
      '&device_b=' + encodeURIComponent((document.getElementById('cmp-db')||{{}}).value||'') +
      '&unit=' + ((document.getElementById('cmp-unit')||{{}}).value||'kWh') +
      '&gran=' + autoGran + spotMode;
    const r = await fetch(url);
    if (!r.ok) throw new Error(r.status);
    const data = await r.json();
    renderCompare(data, result);
  }} catch(e) {{
    _tabFail(result, e, quiet);
  }}
}}

async function loadCompare() {{
  const result = document.getElementById('cmp-result');
  const quiet = _quietRefresh;
  _spinner(result, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const da = document.getElementById('cmp-da').value;
    const fa = document.getElementById('cmp-fa').value;
    const ta = document.getElementById('cmp-ta').value;
    const db = document.getElementById('cmp-db').value;
    const fb = document.getElementById('cmp-fb').value;
    const tb = document.getElementById('cmp-tb').value;
    const unit = document.getElementById('cmp-unit').value;
    const gran = document.getElementById('cmp-gran').value;
    const spotChk2 = document.getElementById('cmp-spot');
    const spotMode2 = spotChk2 && spotChk2.checked ? '&mode=spot' : '';
    const url = seaUrl('/api/compare?device_a=') + encodeURIComponent(da) +
      '&from_a=' + fa + '&to_a=' + ta +
      '&device_b=' + encodeURIComponent(db) +
      '&from_b=' + fb + '&to_b=' + tb +
      '&unit=' + unit + '&gran=' + gran + spotMode2;
    const r = await fetch(url);
    if (!r.ok) throw new Error(r.status);
    const data = await r.json();
    renderCompare(data, result);
  }} catch(e) {{
    _tabFail(result, e, quiet);
  }}
}}

function renderCompare(data, el) {{
  if (!data || !data.ok) {{ el.innerHTML = '<p class="info-msg">' + t('web.no_data', 'No data.') + '</p>'; return; }}
  const unit = data.unit || 'kWh';
  const ta = data.total_a || 0;
  const tb = data.total_b || 0;
  const delta = data.delta || (ta - tb);
  const pct = data.delta_pct || (tb !== 0 ? ((delta / Math.abs(tb)) * 100) : 0);
  const lA = data.label_a || data.name_a || data.device_a || 'A';
  const lB = data.label_b || data.name_b || data.device_b || 'B';
  const deltaColor = delta > 0 ? '#dc2626' : delta < 0 ? '#16a34a' : 'var(--muted)';
  const deltaIcon = delta > 0 ? '📈' : delta < 0 ? '📉' : '➡️';

  let html = '';

  /* ── Summary metrics ── */
  html += '<div class="nilm-metrics" style="margin-bottom:12px">';
  html += _nilmMetricCard('🔵', esc(data.name_a || data.device_a || 'A'), fmt(ta,1,unit), (data.days_a||0) + ' ' + t('web.cmp.days','Days'));
  html += _nilmMetricCard('🟠', esc(data.name_b || data.device_b || 'B'), fmt(tb,1,unit), (data.days_b||0) + ' ' + t('web.cmp.days','Days'));
  html += _nilmMetricCard(deltaIcon, t('web.cmp.delta','Difference'), '<span style="color:'+deltaColor+'">' + (delta>=0?'+':'') + fmt(delta,1,unit) + '</span>', (pct>=0?'+':'') + fmt(pct,1) + '%');
  const avgA = data.avg_a || 0, avgB = data.avg_b || 0;
  const avgDelta = avgA - avgB;
  const avgCol = avgDelta > 0 ? '#dc2626' : avgDelta < 0 ? '#16a34a' : 'var(--muted)';
  html += _nilmMetricCard('📊', t('web.cmp.daily_avg','Daily average'), fmt(avgA,2) + ' / ' + fmt(avgB,2), '<span style="color:'+avgCol+'">'+t('web.cmp.delta','Diff')+': '+(avgDelta>=0?'+':'')+fmt(avgDelta,2)+' '+unit+'</span>', true);
  html += '</div>';

  /* ── Visual comparison (A vs B bars) ── */
  html += '<div class="nilm-two-col" style="margin-bottom:12px">';
  // Side-by-side total comparison
  html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.cmp.total','Total comparison') + '</div>';
  const maxTotal = Math.max(ta, tb) || 1;
  html += '<div style="margin-bottom:12px">';
  html += '<div style="display:flex;align-items:center;gap:8px;margin-bottom:6px">';
  html += '<span style="font-size:11px;color:#3b82f6;min-width:20px">A</span>';
  html += '<div style="flex:1;height:24px;background:var(--bg);border-radius:6px;overflow:hidden"><div style="width:' + Math.round(ta/maxTotal*100) + '%;height:100%;background:#3b82f6;border-radius:6px;display:flex;align-items:center;padding-left:6px"><span style="font-size:10px;color:#fff;font-weight:700">' + fmt(ta,1) + ' ' + unit + '</span></div></div></div>';
  html += '<div style="display:flex;align-items:center;gap:8px">';
  html += '<span style="font-size:11px;color:#f59e0b;min-width:20px">B</span>';
  html += '<div style="flex:1;height:24px;background:var(--bg);border-radius:6px;overflow:hidden"><div style="width:' + Math.round(tb/maxTotal*100) + '%;height:100%;background:#f59e0b;border-radius:6px;display:flex;align-items:center;padding-left:6px"><span style="font-size:10px;color:#fff;font-weight:700">' + fmt(tb,1) + ' ' + unit + '</span></div></div></div>';
  html += '</div>';
  // Delta indicator
  html += '<div style="text-align:center;margin-top:12px;padding:10px;background:var(--bg);border-radius:8px">';
  html += '<div style="font-size:28px">' + deltaIcon + '</div>';
  html += '<div style="font-size:20px;font-weight:800;color:' + deltaColor + '">' + (pct>=0?'+':'') + fmt(pct,1) + '%</div>';
  html += '<div style="font-size:11px;color:var(--muted)">' + (delta>=0?'+':'') + fmt(delta,1) + ' ' + unit + '</div>';
  html += '</div></div>';

  // Daily average comparison
  html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.cmp.avg_compare','Daily average comparison') + '</div>';
  html += '<canvas id="cmp-avg-chart" style="width:100%;height:180px"></canvas></div>';
  html += '</div>';

  /* ── Time series chart ── */
  html += '<div class="card" style="margin-bottom:12px">';
  html += '<div style="display:flex;align-items:center;gap:10px;margin-bottom:8px">';
  html += '<div style="font-size:14px;font-weight:700">' + t('web.cmp.timeline','Timeline') + '</div>';
  html += '<span style="font-size:11px;display:flex;align-items:center;gap:3px"><span style="width:12px;height:4px;background:#3b82f6;border-radius:2px;display:inline-block"></span>' + esc(lA) + '</span>';
  html += '<span style="font-size:11px;display:flex;align-items:center;gap:3px"><span style="width:12px;height:4px;background:#f59e0b;border-radius:2px;display:inline-block"></span>' + esc(lB) + '</span>';
  html += '</div>';
  html += '<canvas class="bar-chart" id="cmp-canvas"></canvas></div>';

  /* ── Cumulative chart ── */
  if (data.values_a && data.values_b && data.values_a.length > 1) {{
    html += '<div class="card" style="margin-bottom:12px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.cmp.cumulative','Cumulative') + '</div>';
    html += '<canvas id="cmp-cumul-chart" style="width:100%;height:180px"></canvas></div>';
  }}

  el.innerHTML = html;

  /* ── Draw charts ── */
  requestAnimationFrame(function() {{
    // Main comparison bars
    const canvas = document.getElementById('cmp-canvas');
    if (data.values_a && data.values_b && data.labels && data.labels.length > 1) {{
      drawBars(canvas, data.labels, [
        {{ values: data.values_a, color: 'rgba(59,130,246,0.75)', label: lA }},
        {{ values: data.values_b, color: 'rgba(245,158,11,0.75)', label: lB }}
      ], {{ unit: unit }});
    }} else {{
      drawBars(canvas, [lA, lB], [
        {{ values: [ta, 0], color: 'rgba(59,130,246,0.75)', label: lA }},
        {{ values: [0, tb], color: 'rgba(245,158,11,0.75)', label: lB }}
      ], {{ unit: unit }});
    }}
    // Average comparison
    _drawBarChart('cmp-avg-chart', [t('web.cmp.a','A') + ' (' + fmt(avgA,2) + ')', t('web.cmp.b','B') + ' (' + fmt(avgB,2) + ')'], [avgA, avgB], {{colors: ['#3b82f6','#f59e0b'], decimals: 2}});
    // Cumulative line chart
    if (data.values_a && data.values_b && data.values_a.length > 1) {{
      _drawCmpCumulative(data);
    }}
  }});
}}

function _drawCmpCumulative(data) {{
  const canvas = document.getElementById('cmp-cumul-chart');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio||1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width*dpr; canvas.height = rect.height*dpr;
  ctx.scale(dpr,dpr);
  const W = rect.width, H = rect.height;
  const pad = {{top:8,right:8,bottom:20,left:44}};
  const cW = W-pad.left-pad.right, cH = H-pad.top-pad.bottom;

  // Build cumulative
  const cumA = [], cumB = [];
  let sa = 0, sb = 0;
  for (let i = 0; i < data.values_a.length; i++) {{
    sa += data.values_a[i]||0;
    sb += (data.values_b[i]||0);
    cumA.push(sa); cumB.push(sb);
  }}
  const maxV = Math.max(sa, sb, 0.1) * 1.1;
  const n = cumA.length;
  const fg = getComputedStyle(document.body).getPropertyValue('--muted')||'#999';
  const border = getComputedStyle(document.body).getPropertyValue('--border')||'#e0e0e0';

  // Grid
  ctx.strokeStyle = border; ctx.lineWidth = 0.5;
  for (let i=0;i<=4;i++) {{
    const y = pad.top+cH-(cH*i/4);
    ctx.beginPath(); ctx.moveTo(pad.left,y); ctx.lineTo(pad.left+cW,y); ctx.stroke();
    ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText((maxV*i/4).nf(0), pad.left-4, y+3);
  }}

  // Line A
  ctx.strokeStyle = '#3b82f6'; ctx.lineWidth = 2.5;
  ctx.beginPath();
  cumA.forEach(function(v,i){{
    const x = pad.left+(i/(n-1||1))*cW;
    const y = pad.top+cH-(v/maxV)*cH;
    if(i===0)ctx.moveTo(x,y);else ctx.lineTo(x,y);
  }});
  ctx.stroke();

  // Line B
  ctx.strokeStyle = '#f59e0b'; ctx.lineWidth = 2.5;
  ctx.beginPath();
  cumB.forEach(function(v,i){{
    const x = pad.left+(i/(n-1||1))*cW;
    const y = pad.top+cH-(v/maxV)*cH;
    if(i===0)ctx.moveTo(x,y);else ctx.lineTo(x,y);
  }});
  ctx.stroke();

  // End labels
  ctx.fillStyle = '#3b82f6'; ctx.font = 'bold 10px sans-serif'; ctx.textAlign = 'right';
  ctx.fillText(fmt(sa,0) + ' ' + (data.unit||''), pad.left+cW, pad.top+cH-(sa/maxV)*cH-4);
  ctx.fillStyle = '#f59e0b';
  ctx.fillText(fmt(sb,0) + ' ' + (data.unit||''), pad.left+cW, pad.top+cH-(sb/maxV)*cH+12);
}}

/* ──────────────────────────────────────────────
   BAR CHART
────────────────────────────────────────────── */
function drawBars(canvas, labels, series, opts) {{
  opts = opts || {{}};
  const unit = opts.unit || '';
  const dpr = window.devicePixelRatio || 1;
  const W = canvas.offsetWidth || 300;
  const H = canvas.offsetHeight || 220;
  canvas.width = W * dpr;
  canvas.height = H * dpr;
  const ctx = canvas.getContext('2d');
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, W, H);

  const cs = getComputedStyle(document.documentElement);
  const fg = cs.getPropertyValue('--fg').trim() || '#111';
  const muted = cs.getPropertyValue('--muted').trim() || '#888';
  const border = cs.getPropertyValue('--border').trim() || 'rgba(0,0,0,0.1)';

  const padL = 48, padR = 12, padT = 16, padB = 54;
  const cW = W - padL - padR;
  const cH = H - padT - padB;

  const allVals = [];
  series.forEach(function(s) {{ allVals.push(...s.values); }});
  const maxV = Math.max(...allVals, 0.001);

  // Y grid
  const yTicks = 5;
  ctx.strokeStyle = border;
  ctx.lineWidth = 1;
  ctx.fillStyle = muted;
  ctx.font = '10px system-ui';
  ctx.textAlign = 'right';
  for (let i = 0; i <= yTicks; i++) {{
    const v = (maxV / yTicks) * i;
    const y = padT + cH - (v / maxV) * cH;
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(padL + cW, y);
    ctx.stroke();
    ctx.fillText(v.nf(1), padL - 4, y + 3);
  }}

  // Bars
  const n = labels.length;
  const groupW = cW / n;
  const barW = Math.max(2, Math.min(18, (groupW - 4) / series.length));

  series.forEach(function(s, si) {{
    ctx.fillStyle = s.color;
    labels.forEach(function(lbl, li) {{
      const v = s.values[li] || 0;
      const bh = (v / maxV) * cH;
      const x = padL + li * groupW + (groupW - barW * series.length) / 2 + si * barW;
      const y = padT + cH - bh;
      ctx.fillRect(x, y, barW - 1, bh);
    }});
  }});

  // X labels
  ctx.fillStyle = muted;
  ctx.textAlign = 'center';
  ctx.font = '9px system-ui';
  labels.forEach(function(lbl, li) {{
    const x = padL + li * groupW + groupW / 2;
    const maxLbl = 8;
    const text = lbl.length > maxLbl ? lbl.slice(0, maxLbl) + '…' : lbl;
    ctx.save();
    ctx.translate(x, padT + cH + 8);
    ctx.rotate(-Math.PI / 4);
    ctx.fillText(text, 0, 0);
    ctx.restore();
  }});

  // Legend
  ctx.textAlign = 'left';
  ctx.font = '10px system-ui';
  series.forEach(function(s, i) {{
    const lx = padL + i * 90;
    ctx.fillStyle = s.color;
    ctx.fillRect(lx, H - 14, 10, 10);
    ctx.fillStyle = fg;
    ctx.fillText(s.label, lx + 14, H - 5);
  }});
}}

/* ──────────────────────────────────────────────
   ANOMALIES TAB
────────────────────────────────────────────── */
async function loadAnomalies() {{
  const el = document.getElementById('anom-content');
  const quiet = _quietRefresh;
  _spinner(el, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const r = await fetch(seaUrl('/api/anomalies'));
    if (!r.ok) throw new Error(r.status);
    const data = await r.json();
    if (!_tabSkipRender('anomalies', el, data)) renderAnomalies(data, el);
  }} catch(e) {{
    _tabFail(el, e, quiet);
  }}
}}

function renderAnomalies(data, el) {{
  let html = '';
  const enabled = data.enabled !== false;
  const events = data.events || [];
  const tc = data.type_counts || {{}};
  const dc = data.device_counts || {{}};
  const typeIcons = {{unusual_daily:'📊', night_consumption:'🌙', power_peak_time:'⚡'}};
  const typeColors = {{unusual_daily:'#3b82f6', night_consumption:'#8b5cf6', power_peak_time:'#f59e0b'}};
  const typeLabels = {{unusual_daily: t('anomaly.type.unusual_daily','Unusual daily consumption'), night_consumption: t('anomaly.type.night_consumption','Elevated night consumption'), power_peak_time: t('anomaly.type.power_peak_time','Peak at unusual time')}};

  /* ── Status badges ── */
  html += '<div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:12px">';
  html += '<span class="badge ' + (enabled ? 'badge-green' : 'badge-red') + '">' +
    (enabled ? t('web.dash.anomaly_enabled', 'Enabled') : t('web.dash.anomaly_disabled', 'Disabled')) + '</span>';
  if (data.model) html += '<span class="badge badge-yellow">' + esc(t('anomaly.model.' + data.model, String(data.model).replace(/_/g, ' '))) + '</span>';
  if (data.sigma_threshold) html += '<span class="badge badge-yellow">\u03c3 \u2265 ' + data.sigma_threshold + '</span>';
  html += '<span class="badge badge-yellow">' + (data.total_count||0) + ' Events</span>';
  html += '</div>';

  if (events.length === 0) {{
    html += '<div class="card" style="text-align:center;padding:30px">';
    html += '<div style="font-size:40px;margin-bottom:10px">✅</div>';
    html += '<div style="font-size:16px;font-weight:600;margin-bottom:6px">' + t('web.dash.no_anomalies_title','No anomalies detected') + '</div>';
    html += '<div style="color:var(--muted);font-size:13px">' + t('web.dash.no_anomalies', 'All devices behave normally.') + '</div></div>';
    el.innerHTML = html;
    return;
  }}

  /* ── Overview metrics ── */
  html += '<div class="nilm-metrics" style="margin-bottom:12px">';
  html += _nilmMetricCard('🔍', t('web.anom.total','Total anomalies'), data.total_count || events.length, t('web.anom.last_days','Last 7 days'));
  html += _nilmMetricCard('📊', t('web.anom.types','Types detected'), Object.keys(tc).length, Object.keys(tc).map(function(k){{ return (typeIcons[k]||'') + ' ' + (tc[k]||0); }}).join('  '));
  html += _nilmMetricCard('📡', t('web.anom.devices','Devices affected'), Object.keys(dc).length, t('web.anom.of_total','of all devices'));
  html += _nilmMetricCard('⚠️', t('web.anom.max_sigma','Max deviation'), (data.max_sigma||0) + '\u03c3', t('web.anom.avg','Avg') + ': ' + (data.avg_sigma||0) + '\u03c3');
  html += '</div>';

  /* ── Type breakdown + Device breakdown (side by side) ── */
  html += '<div class="nilm-two-col" style="margin-bottom:12px">';

  // Type donut
  html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.anom.by_type','By type') + '</div>';
  html += '<canvas id="anom-type-donut" style="width:100%;height:180px"></canvas>';
  html += '<div id="anom-type-legend" style="margin-top:6px"></div></div>';

  // Device breakdown
  html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.anom.by_device','By device') + '</div>';
  const devKeys = Object.keys(dc).sort(function(a,b){{ return dc[b].count - dc[a].count; }});
  if (devKeys.length === 0) {{
    html += '<p style="color:var(--muted);font-size:13px">—</p>';
  }} else {{
    const maxDc = Math.max.apply(null, devKeys.map(function(k){{ return dc[k].count; }})) || 1;
    devKeys.forEach(function(dk) {{
      const d = dc[dk];
      const pct = Math.round(d.count / maxDc * 100);
      html += '<div style="margin-bottom:8px">';
      html += '<div style="display:flex;justify-content:space-between;font-size:13px;margin-bottom:2px"><span style="font-weight:600">' + esc(d.name) + '</span><span style="color:var(--muted)">' + d.count + ' Events</span></div>';
      html += '<div style="background:var(--bg);border-radius:4px;height:8px;overflow:hidden">';
      html += '<div style="width:' + pct + '%;height:100%;background:var(--accent);border-radius:4px"></div>';
      html += '</div>';
      // Type chips
      html += '<div style="display:flex;gap:3px;margin-top:3px;flex-wrap:wrap">';
      Object.keys(d.types||{{}}).forEach(function(t2) {{
        html += '<span style="font-size:10px;background:' + (typeColors[t2]||'var(--chipbg)') + '22;color:' + (typeColors[t2]||'var(--fg)') + ';padding:1px 6px;border-radius:6px">' + (typeIcons[t2]||'') + ' ' + d.types[t2] + '</span>';
      }});
      html += '</div></div>';
    }});
  }}
  html += '</div></div>';

  /* ── Sigma distribution chart ── */
  html += '<div class="card" style="margin-bottom:12px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.anom.sigma_dist','Sigma distribution') + '</div>';
  html += '<canvas id="anom-sigma-chart" style="width:100%;height:120px"></canvas></div>';

  /* ── Event timeline ── */
  html += '<div class="card" style="margin-bottom:12px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.anom.timeline','Event timeline') + '</div>';
  html += '<div class="nilm-timeline">';
  events.slice(0, 50).forEach(function(ev) {{
    const ts = ev.timestamp ? new Date(ev.timestamp) : null;
    const timeStr = ts ? seaFmt.date(ts) + ' ' + seaFmt.timeSec(ts) : '';
    const at = ev.anomaly_type || ev.type || 'unknown';
    const icon = typeIcons[at] || '❓';
    const col = typeColors[at] || 'var(--accent)';
    const sigmaBar = ev.sigma ? Math.min(100, Math.round(ev.sigma / 5 * 100)) : 0;
    html += '<div class="nilm-tl-item">';
    html += '<div class="nilm-tl-dot" style="background:' + col + '"></div>';
    html += '<div class="nilm-tl-body">';
    html += '<div style="display:flex;justify-content:space-between;align-items:center">';
    html += '<span style="font-weight:600;font-size:13px">' + icon + ' ' + esc(typeLabels[at] || at) + '</span>';
    html += '<span style="font-size:11px;color:var(--muted)">' + timeStr + '</span>';
    html += '</div>';
    html += '<div style="font-size:12px;color:var(--muted)">' + esc(ev.device_name || '') + (ev.value !== undefined ? ' · ' + fmt(ev.value, 1) + (at === 'unusual_daily' || at === 'night_consumption' ? ' kWh' : ' W') : '') + ' · <strong>\u03c3=' + fmt(ev.sigma||0, 1) + '</strong></div>';
    if (ev.description) html += '<div style="font-size:11px;color:var(--muted);margin-top:2px">' + esc(ev.description) + '</div>';
    // Sigma bar
    html += '<div style="display:flex;gap:4px;align-items:center;margin-top:3px"><div style="flex:1;height:4px;background:var(--bg);border-radius:2px;overflow:hidden"><div style="width:' + sigmaBar + '%;height:100%;background:' + col + ';border-radius:2px"></div></div><span style="font-size:9px;color:var(--muted)">' + fmt(ev.sigma||0,1) + '\u03c3</span></div>';
    html += '</div></div>';
  }});
  html += '</div></div>';

  el.innerHTML = html;

  /* ── Draw canvases ── */
  requestAnimationFrame(function() {{
    _anomDrawTypeDonut(tc, typeColors, typeLabels, typeIcons);
    _anomDrawSigmaChart(events);
  }});
}}

function _anomDrawTypeDonut(tc, typeColors, typeLabels, typeIcons) {{
  const canvas = document.getElementById('anom-type-donut');
  const legend = document.getElementById('anom-type-legend');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio||1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width*dpr; canvas.height = rect.height*dpr;
  ctx.scale(dpr,dpr);
  const W = rect.width, H = rect.height;
  const cx = W/2, cy = H/2, R = Math.min(cx,cy)-8, r = R*0.55;
  // A pane that is still hidden (the background prefetch renders into it)
  // measures 0x0, which makes the radius negative and throws — aborting the
  // rest of the render. Nothing can be painted at this size anyway; the pane
  // draws for real when it is opened.
  if (!(R > 0)) return;
  const keys = Object.keys(tc);
  const total = keys.reduce(function(s,k){{ return s+tc[k]; }},0)||1;
  let angle = -Math.PI/2;
  let legHtml = '<div style="display:flex;flex-wrap:wrap;gap:6px">';
  keys.forEach(function(k) {{
    const count = tc[k];
    const slice = (count/total)*Math.PI*2;
    const col = typeColors[k]||'#999';
    ctx.fillStyle = col;
    ctx.beginPath(); ctx.arc(cx,cy,R,angle,angle+slice); ctx.arc(cx,cy,r,angle+slice,angle,true); ctx.closePath(); ctx.fill();
    angle += slice;
    legHtml += '<span style="font-size:10px;display:flex;align-items:center;gap:2px"><span style="width:8px;height:8px;border-radius:50%;background:'+col+';display:inline-block"></span>'+(typeIcons[k]||'')+' '+esc(typeLabels[k]||k)+' ('+count+')</span>';
  }});
  ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--fg')||'#111';
  ctx.font = 'bold 18px sans-serif'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
  ctx.fillText(total, cx, cy-6);
  ctx.font = '10px sans-serif'; ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--muted')||'#666';
  ctx.fillText('Events', cx, cy+10);
  legHtml += '</div>';
  if (legend) legend.innerHTML = legHtml;
}}

function _anomDrawSigmaChart(events) {{
  const canvas = document.getElementById('anom-sigma-chart');
  if (!canvas) return;
  // Bucket sigmas into bins: 2-3, 3-4, 4-5, 5+
  const bins = [0,0,0,0,0];
  const binLabels = ['2-3\u03c3','3-4\u03c3','4-5\u03c3','5-6\u03c3','6+\u03c3'];
  events.forEach(function(ev) {{
    const s = ev.sigma || ev.sigma_count || 0;
    if (s < 2) return;
    else if (s < 3) bins[0]++;
    else if (s < 4) bins[1]++;
    else if (s < 5) bins[2]++;
    else if (s < 6) bins[3]++;
    else bins[4]++;
  }});
  const colors = bins.map(function(_,i){{ return ['#3b82f6','#f59e0b','#f97316','#ef4444','#dc2626'][i]; }});
  _drawBarChart('anom-sigma-chart', binLabels, bins, {{colors:colors, decimals:0}});
}}

/* ──────────────────────────────────────────────
   SIMPLE CANVAS BAR CHART (like CO₂ tab)
────────────────────────────────────────────── */
function _drawBarChart(canvasId, labels, values, options) {{
  const canvas = document.getElementById(canvasId);
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * dpr;
  canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const W = rect.width, H = rect.height;
  const pad = options.pad || {{top: 14, right: 14, bottom: 28, left: 44}};
  const cW = W - pad.left - pad.right;
  const cH = H - pad.top - pad.bottom;
  if (cW <= 0 || cH <= 0) return;
  const maxV = Math.max.apply(null, values.concat([0.01])) * 1.15;
  const colors = options.colors || values.map(function() {{ return '#3498db'; }});
  const barW = Math.max(1, (cW / values.length) - 2);
  const fg = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
  const border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';
  // Grid
  ctx.strokeStyle = border; ctx.lineWidth = 0.5;
  for (let i = 0; i <= 4; i++) {{
    const y = pad.top + cH - (cH * i / 4);
    ctx.beginPath(); ctx.moveTo(pad.left, y); ctx.lineTo(pad.left + cW, y); ctx.stroke();
    ctx.fillStyle = fg; ctx.font = '10px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText((maxV * i / 4).nf(options.decimals !== undefined ? options.decimals : 1), pad.left - 4, y + 3);
  }}
  // Bars
  values.forEach(function(v, i) {{
    const x = pad.left + (cW * i / values.length) + 1;
    const h = (v / maxV) * cH;
    ctx.fillStyle = colors[i] || '#3498db';
    ctx.fillRect(x, pad.top + cH - h, barW, h);
  }});
  // X labels
  ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
  const step = Math.max(1, Math.floor(labels.length / Math.min(labels.length, 12)));
  labels.forEach(function(lbl, i) {{
    if (i % step === 0 || i === labels.length - 1) {{
      const x = pad.left + (cW * i / values.length) + barW / 2;
      ctx.fillText(lbl, x, pad.top + cH + 14);
    }}
  }});
  // Threshold line
  if (options.threshold !== undefined) {{
    const y = pad.top + cH - (cH * options.threshold / maxV);
    ctx.setLineDash([4, 3]); ctx.strokeStyle = options.thresholdColor || '#e53935'; ctx.lineWidth = 1.5;
    ctx.beginPath(); ctx.moveTo(pad.left, y); ctx.lineTo(pad.left + cW, y); ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle = options.thresholdColor || '#e53935'; ctx.font = '9px sans-serif'; ctx.textAlign = 'left';
    ctx.fillText(options.thresholdLabel || '', pad.left + cW + 2, y + 3);
  }}
  // Title
  if (options.title) {{
    ctx.fillStyle = fg; ctx.font = 'bold 11px sans-serif'; ctx.textAlign = 'left';
    ctx.fillText(options.title, pad.left, pad.top - 2);
  }}
}}

/* ──────────────────────────────────────────────
   FORECAST TAB
────────────────────────────────────────────── */
async function loadForecast() {{
  const sel = document.getElementById('forecast-device');
  if (!sel.options.length) {{
    const devs = typeof DEVICES !== 'undefined' ? DEVICES : [];
    devs.forEach(function(d) {{
      const o = document.createElement('option');
      o.value = d.key || d[0] || ''; o.textContent = d.name || d[1] || '';
      sel.appendChild(o);
    }});
    if (sel.options.length) sel.selectedIndex = 0;
  }}
  const dk = sel.value || '';
  const cont = document.getElementById('forecast-cards');
  const quiet = _quietRefresh;
  _spinner(cont, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const r = await fetch(seaUrl('/api/forecast?device_key=') + encodeURIComponent(dk));
    if (!r.ok) throw new Error(r.status);
    const d = await r.json();
    if (d.no_data) {{ if (!_tabHasContent(cont)) cont.innerHTML = '<p class="info-msg">' + t('web.lit.forecast_min','Not enough data for forecast (min. 3 days).') + '</p>'; return; }}
    renderForecast(d);
  }} catch(e) {{
    _tabFail(cont, e, quiet);
  }}
}}
async function loadSolarForecastSection() {{
  const host = document.getElementById('fc-solar');
  if (!host) return;
  try {{
    const r = await fetch(seaUrl('/api/solar_forecast'));
    if (!r.ok) throw new Error(r.status);
    const d = await r.json();
    if (!d.ok || d.available === false) {{ host.innerHTML = ''; return; }}
    _renderSolarForecast(d, host);
  }} catch (e) {{ host.innerHTML = ''; }}
}}
function _renderSolarForecast(d, host) {{
  const fc = d.forecast || {{}}, M = d.month || {{}}, N = d.next_30_days || {{}};
  const cardHead = function(title, right) {{
    return '<div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:6px"><div class="card-title" style="margin:0">' + title + '</div>' + (right ? '<div style="font-size:11px;color:var(--muted)">' + right + '</div>' : '') + '</div>';
  }};
  let html = '<div class="card" style="margin-top:12px">' + cardHead('☀️🔋 ' + t('web.fc.solar_title', 'Solar & storage outlook'),
    t('web.fc.solar_note', 'next 7 days from the irradiance forecast, then the roof’s recent average bent by the season'));
  html += '<div class="nilm-metrics" style="margin-top:10px">';
  let s7 = 0, imp7 = 0, exp7 = 0, aut7n = 0, aut7s = 0;
  (fc.days || []).forEach(function(x) {{ if (!x.partial) {{ s7 += x.pv_kwh; imp7 += x.import_kwh; exp7 += x.export_kwh; aut7s += x.autarky_pct; aut7n++; }} }});
  html += _nilmMetricCard('☀️', t('web.fc.pv_7d', 'PV next 7 days'), s7.nf(0) + '\u202fkWh', (fc.calibration ? t('web.fc.lately', 'lately') + ' ' + (fc.calibration.recent_avg_kwh_per_day || 0).nf(1) + '\u202fkWh/d' : ''));
  html += _nilmMetricCard('🏠', t('web.fc.autarky_7d', 'Self-supply next 7 days'), (aut7n ? (aut7s / aut7n).nf(0) : '–') + '\u202f%', imp7.nf(1) + '\u202fkWh ' + t('web.flow.grid_import', 'Grid import').toLowerCase());
  html += _nilmMetricCard('📅', t('web.fc.month_end_pv', 'Month end PV'), (M.expected ? M.expected.pv : 0).nf(0) + '\u202fkWh', (M.so_far ? M.so_far.pv.nf(0) : 0) + ' ' + t('web.fc.so_far', 'so far') + ' · ' + esc(M.label || ''));
  html += _nilmMetricCard('💶', t('web.fc.month_end_money', 'Month end'), '−' + (M.expected_cost_eur || 0).nf(2) + ' / +' + (M.expected_revenue_eur || 0).nf(2) + '\u202f€', t('web.fc.grid_vs_feed', 'grid cost vs. feed-in revenue') + (M.expected_autarky_pct != null ? ' · ' + M.expected_autarky_pct.nf(0) + '\u202f% ' + t('web.flow.autark', 'self-supplied') : ''));
  html += _nilmMetricCard('🗓️', t('web.fc.next_30', 'Next 30 days'), (N.pv_kwh || 0).nf(0) + '\u202fkWh PV', (N.autarky_pct != null ? N.autarky_pct.nf(0) + '\u202f% · ' : '') + '−' + (N.cost_eur || 0).nf(2) + ' / +' + (N.revenue_eur || 0).nf(2) + '\u202f€');
  if (N.battery_cycles != null) html += _nilmMetricCard('🔋', t('web.fc.battery_30', 'Battery next 30 days'), (N.battery_kwh || 0).nf(0) + '\u202fkWh', N.battery_cycles.nf(1) + ' ' + t('web.solar.cycles', 'Full cycles').toLowerCase());
  html += '</div>';
  html += '<canvas id="fc-solar-canvas" style="width:100%;height:210px;margin-top:10px"></canvas>';
  html += '<div style="display:flex;flex-wrap:wrap;gap:4px 12px;font-size:11px;margin-top:4px">' +
    '<span><span class="co2-dot" style="background:' + SRC_COL.solar + '"></span>' + t('web.fc.pv_weather', 'PV (weather forecast)') + '</span>' +
    '<span><span class="co2-dot" style="background:' + SRC_COL.solar + ';opacity:.45"></span>' + t('web.fc.pv_clim', 'PV (seasonal average)') + '</span>' +
    '<span><span class="co2-dot" style="background:#94a3b8"></span>' + t('web.solar.load', 'Load') + '</span>' +
    '<span><span class="co2-dot" style="background:' + SRC_COL.grid + '"></span>' + t('web.flow.grid_import', 'Grid import') + '</span>' +
    '<span><span class="co2-dot" style="background:#60a5fa"></span>' + t('web.dash.feed_in', 'Feed-in') + '</span></div>';
  html += '</div>';
  host.innerHTML = html;
  _fcSolarHz = d.horizon || [];
  requestAnimationFrame(function() {{ _drawFcSolar(_fcSolarHz); }});
}}
var _fcSolarHz = null;
function _drawFcSolar(hz) {{
  const c = _cvSetup('fc-solar-canvas');
  if (!c || !hz || hz.length < 2) return;
  const ctx = c.ctx, W = c.W, H = c.H, PL = 36, PR = 6, PT = 8, PB = 18;
  const n = hz.length, iw = W - PL - PR, ih = H - PT - PB;
  let maxV = 1; hz.forEach(function(h) {{ maxV = Math.max(maxV, h.pv_kwh, h.load_kwh); }});
  const topH = ih * 0.75, botH = ih - topH, zeroY = PT + topH;
  let maxB = 0.1; hz.forEach(function(h) {{ maxB = Math.max(maxB, h.import_kwh, h.export_kwh); }});
  const x = function(i) {{ return PL + i * iw / n; }};
  const bw = Math.max(2, iw / n * 0.7);
  ctx.font = '9px system-ui,sans-serif'; ctx.textAlign = 'right'; ctx.fillStyle = c.muted; ctx.strokeStyle = c.grid; ctx.lineWidth = 1;
  [0.5, 1].forEach(function(f) {{ const yy = Math.round(zeroY - topH * f) + 0.5; ctx.beginPath(); ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.fillText((maxV * f).nf(0), PL - 4, yy + 3); }});
  hz.forEach(function(h, i) {{
    const hh = h.pv_kwh / maxV * topH;
    ctx.fillStyle = SRC_COL.solar; ctx.globalAlpha = h.source === 'weather' ? 0.9 : 0.4;
    ctx.fillRect(x(i) + (iw / n - bw) / 2, zeroY - hh, bw, hh);
    ctx.globalAlpha = 0.85;
    if (h.import_kwh > 0) {{ ctx.fillStyle = SRC_COL.grid; ctx.fillRect(x(i) + (iw / n - bw) / 2, zeroY + 1, bw / 2, h.import_kwh / maxB * botH); }}
    if (h.export_kwh > 0) {{ ctx.fillStyle = '#60a5fa'; ctx.fillRect(x(i) + (iw / n - bw) / 2 + bw / 2, zeroY + 1, bw / 2, h.export_kwh / maxB * botH); }}
    ctx.globalAlpha = 1;
  }});
  ctx.beginPath(); hz.forEach(function(h, i) {{ const xx = x(i) + iw / n / 2, yy = zeroY - h.load_kwh / maxV * topH; i ? ctx.lineTo(xx, yy) : ctx.moveTo(xx, yy); }});
  ctx.strokeStyle = '#94a3b8'; ctx.lineWidth = 2; ctx.stroke();
  ctx.strokeStyle = c.muted; ctx.lineWidth = 1; ctx.beginPath(); ctx.moveTo(PL, Math.round(zeroY) + 0.5); ctx.lineTo(W - PR, Math.round(zeroY) + 0.5); ctx.stroke();
  // weather / climatology boundary
  const wb = hz.findIndex(function(h) {{ return h.source !== 'weather'; }});
  if (wb > 0) {{ ctx.setLineDash([3, 3]); ctx.strokeStyle = c.muted; ctx.beginPath(); ctx.moveTo(x(wb) + 0.5, PT); ctx.lineTo(x(wb) + 0.5, H - PB); ctx.stroke(); ctx.setLineDash([]); }}
  ctx.fillStyle = c.muted; ctx.textAlign = 'center';
  const st = Math.max(1, Math.round(n / 8));
  hz.forEach(function(h, i) {{ if (i === n - 1 || (i % st === 0 && n - 1 - i >= st / 2)) ctx.fillText(h.date.slice(5), x(i) + iw / n / 2, H - 4); }});
}}

function renderForecast(d) {{
  const trendPct = d.trend_pct_per_month || 0;
  const trendIcon = trendPct > 0.5 ? '📈' : trendPct < -0.5 ? '📉' : '➡️';
  const trendColor = trendPct > 0.5 ? '#dc2626' : trendPct < -0.5 ? '#16a34a' : 'var(--muted)';
  const histKwh = (d.history_kwh || []);
  const totalHistKwh = histKwh.reduce(function(s,v){{ return s+v; }}, 0);
  const histDays = histKwh.length;

  let html = '';

  /* ── Overview metrics ── */
  html += '<div class="nilm-metrics" style="margin-bottom:12px">';
  html += _nilmMetricCard('📊', t('web.fc.avg_daily','Daily average'), (d.avg_daily_kwh||0).nf(1) + '\u202fkWh', esc(d.device_name||''));
  html += _nilmMetricCard(trendIcon, t('web.fc.trend','Trend'), '<span style="color:' + trendColor + '">' + (trendPct > 0 ? '+' : '') + trendPct.nf(1) + '%</span>', t('web.fc.per_month','per month'));
  html += _nilmMetricCard('📅', t('web.fc.next_month','Next month'), (d.forecast_next_month_kwh||0).nf(0) + '\u202fkWh', fmt(d.forecast_next_month_cost||0, 2) + '\u202f\u20ac');
  html += _nilmMetricCard('📆', t('web.fc.next_year','Next year'), (d.forecast_year_kwh||0).nf(0) + '\u202fkWh', fmt(d.forecast_year_cost||0, 0) + '\u202f\u20ac');
  html += '</div>';

  /* ── Trend + cost comparison ── */
  html += '<div class="nilm-two-col" style="margin-bottom:12px">';
  // Trend card
  html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.fc.trend_analysis','Trend analysis') + '</div>';
  html += '<div style="display:flex;align-items:center;gap:12px;margin-bottom:10px">';
  html += '<span style="font-size:36px">' + trendIcon + '</span>';
  html += '<div><div style="font-size:20px;font-weight:800;color:' + trendColor + '">' + (trendPct > 0 ? '+' : '') + trendPct.nf(1) + '% / ' + t('web.fc.month','Month') + '</div>';
  html += '<div style="font-size:12px;color:var(--muted)">' + t('web.fc.based_on','Based on') + ' ' + histDays + ' ' + t('web.fc.days_data','days of data') + '</div></div></div>';
  // History summary
  html += '<div style="display:grid;grid-template-columns:1fr 1fr;gap:8px">';
  html += '<div style="background:var(--bg);border-radius:8px;padding:8px;text-align:center"><div style="font-size:18px;font-weight:700">' + totalHistKwh.nf(0) + '</div><div style="font-size:10px;color:var(--muted)">kWh (' + histDays + 'd)</div></div>';
  const avgW = d.avg_daily_kwh ? (d.avg_daily_kwh * 1000 / 24).nf(0) : '0';
  html += '<div style="background:var(--bg);border-radius:8px;padding:8px;text-align:center"><div style="font-size:18px;font-weight:700">' + avgW + '</div><div style="font-size:10px;color:var(--muted)">' + t('web.fc.avg_w','Avg W') + '</div></div>';
  html += '</div></div>';

  // Cost projection card
  html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.fc.cost_projection','Cost projection') + '</div>';
  html += '<canvas id="fc-cost-bars" style="width:100%;height:160px"></canvas>';
  html += '</div></div>';

  /* ── Main chart with confidence band ── */
  html += '<div class="card" style="margin-bottom:12px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.fc.history_forecast','History + forecast') + '</div>';
  html += '<div style="display:flex;gap:12px;font-size:11px;color:var(--muted);margin-bottom:6px">';
  html += '<span><span style="display:inline-block;width:12px;height:4px;background:#3b82f6;border-radius:2px;vertical-align:middle;margin-right:3px"></span>' + t('web.fc.history','History') + '</span>';
  html += '<span><span style="display:inline-block;width:12px;height:4px;background:#ef4444;border-radius:2px;vertical-align:middle;margin-right:3px"></span>' + t('web.fc.forecast','Forecast') + '</span>';
  if (d.forecast_upper && d.forecast_upper.length) html += '<span><span style="display:inline-block;width:12px;height:8px;background:rgba(239,68,68,0.15);border-radius:2px;vertical-align:middle;margin-right:3px"></span>' + t('web.fc.confidence','Confidence') + '</span>';
  html += '</div>';
  html += '<canvas id="fc-main-chart" style="width:100%;height:200px"></canvas></div>';

  /* ── Weekday + Hourly profiles ── */
  html += '<div class="nilm-two-col" style="margin-bottom:12px">';
  html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.fc.weekday','Weekday profile') + '</div>';
  html += '<canvas id="fc-weekday-chart" style="width:100%;height:150px"></canvas>';
  html += '<div style="font-size:11px;color:var(--muted);margin-top:4px;text-align:center">' + t('web.fc.weekday_hint','Factor relative to average (1.0 = normal)') + '</div></div>';
  html += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.fc.hourly','Hourly profile') + '</div>';
  html += '<canvas id="fc-hourly-chart" style="width:100%;height:150px"></canvas>';
  html += '<div style="font-size:11px;color:var(--muted);margin-top:4px;text-align:center">' + t('web.fc.hourly_hint','Factor relative to daily average') + '</div></div>';
  html += '</div>';

  html += '<div id="fc-solar"></div>';
  document.getElementById('forecast-cards').innerHTML = html;
  loadSolarForecastSection();

  _zoomReg('forecast', function() {{
    if (_fcSolarHz) _drawFcSolar(_fcSolarHz);
    // Main chart with confidence band
    _fcDrawMainChart(d);
    // Cost projection bars
    _fcDrawCostBars(d);
    // Weekday profile
    if (d.weekday_profile) {{
      const days = [t('web.fc.mon','Mon'),t('web.fc.tue','Tue'),t('web.fc.wed','Wed'),t('web.fc.thu','Thu'),t('web.fc.fri','Fri'),t('web.fc.sat','Sat'),t('web.fc.sun','Sun')];
      const vals = days.map(function(_, i) {{ return d.weekday_profile[String(i)] || d.weekday_profile[i] || 1.0; }});
      const wdColors = vals.map(function(v) {{ return v > 1.1 ? '#e74c3c' : v < 0.9 ? '#27ae60' : '#3498db'; }});
      _drawBarChart('fc-weekday-chart', days, vals, {{ colors: wdColors, threshold: 1.0, thresholdColor: 'rgba(128,128,128,0.4)', thresholdLabel: '1.0', decimals: 2 }});
    }}
    // Hourly profile
    if (d.hourly_profile) {{
      const hrs = Array.from({{ length: 24 }}, function(_, i) {{ return String(i).padStart(2,'0'); }});
      const vals = hrs.map(function(h) {{ return d.hourly_profile[String(parseInt(h))] || d.hourly_profile[parseInt(h)] || 1.0; }});
      const hColors = vals.map(function(v) {{ return v > 1.3 ? '#e74c3c' : v > 1.1 ? '#f39c12' : v < 0.7 ? '#27ae60' : '#3498db'; }});
      _drawBarChart('fc-hourly-chart', hrs, vals, {{ colors: hColors, threshold: 1.0, thresholdColor: 'rgba(128,128,128,0.4)', thresholdLabel: '1.0', decimals: 2 }});
    }}
  }});
}}

function _fcDrawMainChart(d) {{
  const canvas = document.getElementById('fc-main-chart');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * dpr; canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const W = rect.width, H = rect.height;
  const pad = {{top:10,right:10,bottom:24,left:40}};
  const cW = W-pad.left-pad.right, cH = H-pad.top-pad.bottom;

  const hDates = d.history_dates || [];
  const hVals = d.history_kwh || [];
  const fDates = d.forecast_dates || [];
  const fVals = d.forecast_kwh || [];
  const fUp = d.forecast_upper || [];
  const fLo = d.forecast_lower || [];
  const allVals = hVals.concat(fVals).concat(fUp);
  const n = hDates.length + fDates.length;
  if (n === 0) return;
  const maxV = Math.max.apply(null, allVals.concat([0.1])) * 1.15;
  const barW = Math.max(2, (cW / n) - 1.5);
  const fg = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
  const border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';

  // Grid
  ctx.strokeStyle = border; ctx.lineWidth = 0.5;
  for (let i = 0; i <= 4; i++) {{
    const y = pad.top + cH - (cH * i / 4);
    ctx.beginPath(); ctx.moveTo(pad.left, y); ctx.lineTo(pad.left + cW, y); ctx.stroke();
    ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText((maxV * i / 4).nf(1), pad.left - 4, y + 3);
  }}

  // Confidence band (draw first, behind bars)
  if (fUp.length && fLo.length) {{
    ctx.fillStyle = 'rgba(239,68,68,0.12)';
    ctx.beginPath();
    for (let i = 0; i < fUp.length; i++) {{
      const x = pad.left + ((hDates.length + i) / n) * cW + barW / 2;
      const y = pad.top + cH - (fUp[i] / maxV) * cH;
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    }}
    for (let i = fLo.length - 1; i >= 0; i--) {{
      const x = pad.left + ((hDates.length + i) / n) * cW + barW / 2;
      const y = pad.top + cH - (Math.max(0, fLo[i]) / maxV) * cH;
      ctx.lineTo(x, y);
    }}
    ctx.closePath(); ctx.fill();
  }}

  // History bars
  hVals.forEach(function(v, i) {{
    const x = pad.left + (i / n) * cW + 0.5;
    const h = (v / maxV) * cH;
    ctx.fillStyle = '#3b82f6';
    ctx.beginPath();
    if (ctx.roundRect) ctx.roundRect(x, pad.top + cH - h, barW, h, [2,2,0,0]);
    else ctx.rect(x, pad.top + cH - h, barW, h);
    ctx.fill();
  }});

  // Forecast bars
  fVals.forEach(function(v, i) {{
    const x = pad.left + ((hDates.length + i) / n) * cW + 0.5;
    const h = (v / maxV) * cH;
    ctx.fillStyle = 'rgba(239,68,68,0.75)';
    ctx.beginPath();
    if (ctx.roundRect) ctx.roundRect(x, pad.top + cH - h, barW, h, [2,2,0,0]);
    else ctx.rect(x, pad.top + cH - h, barW, h);
    ctx.fill();
  }});

  // Divider line between history and forecast
  if (hDates.length > 0 && fDates.length > 0) {{
    const dx = pad.left + (hDates.length / n) * cW;
    ctx.strokeStyle = 'rgba(128,128,128,0.5)'; ctx.lineWidth = 1; ctx.setLineDash([4,3]);
    ctx.beginPath(); ctx.moveTo(dx, pad.top); ctx.lineTo(dx, pad.top + cH); ctx.stroke();
    ctx.setLineDash([]);
  }}

  // X labels (sparse)
  const allDates = hDates.concat(fDates);
  const step = Math.max(1, Math.floor(n / 10));
  ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
  allDates.forEach(function(dt, i) {{
    if (i % step === 0) {{
      const x = pad.left + (i / n) * cW + barW / 2;
      ctx.fillText(dt.substring(5), x, pad.top + cH + 14);
    }}
  }});
}}

function _fcDrawCostBars(d) {{
  const labels = [t('web.fc.month_short','Month'), t('web.fc.year_short','Year')];
  const vals = [d.forecast_next_month_cost || 0, d.forecast_year_cost || 0];
  const colors = ['#f59e0b', '#ef4444'];
  _drawBarChart('fc-cost-bars', labels, vals, {{ colors: colors, decimals: 0 }});
}}

/* ──────────────────────────────────────────────
   STANDBY TAB
────────────────────────────────────────────── */
async function loadStandby() {{
  const cont = document.getElementById('standby-cards');
  const quiet = _quietRefresh;
  _spinner(cont, quiet, '<p class="loading-msg">' + t('web.loading','Loading…') + '</p>');
  try {{
    const r = await fetch(seaUrl('/api/standby'));
    if (!r.ok) throw new Error(r.status);
    const data = await r.json();
    if (!_tabSkipRender('standby', cont, data)) renderStandby(data);
  }} catch(e) {{
    _tabFail(cont, e, quiet);
  }}
  loadBaseload();
}}

/* ── Base-load finder: night minimum, monthly course, constant night consumers ── */
async function loadBaseload() {{
  const box = document.getElementById('bl-card');
  if (!box) return;
  try {{
    const r = await fetch(seaUrl('/api/baseload'));
    if (!r.ok) throw new Error(r.status);
    renderBaseload(await r.json(), box);
  }} catch(e) {{
    box.innerHTML = '';
  }}
}}

function renderBaseload(d, box) {{
  if (!d || !d.ok) {{ box.innerHTML = ''; return; }}
  const lang = document.documentElement.lang || 'de';
  function num(v, dig) {{
    return Number(v).toLocaleString(lang, {{minimumFractionDigits: dig, maximumFractionDigits: dig}});
  }}
  let h = '<div class="card" style="margin-bottom:10px"><div class="card-title">' + t('web.bl.title', 'Base load at night') + '</div>';
  if (!d.has_data) {{
    box.innerHTML = h + '<p class="info-msg">' + t('web.bl.nodata', 'Not enough nights measured yet (at least 3 nights between 2 and 5 a.m.).') + '</p></div>';
    return;
  }}
  h += '<div style="font-size:11px;color:var(--muted);margin-bottom:6px">' + t('web.bl.hint', 'Typical power between 2 and 5 a.m. over the last 30 days: what keeps running while everyone sleeps.') + '</div>';
  h += '<div class="metric-grid">';
  let chg = '';
  if (d.change_pct != null) chg = (d.change_pct > 0 ? '\u25b2 +' : d.change_pct < 0 ? '\u25bc ' : '\u25b6 ') + num(d.change_pct, 1) + '\u202f% ' + t('web.bl.vs_prev', 'against last month');
  h += metricCardHtml(t('web.bl.current', 'Base load'), num(d.current_w, 0) + '\u202fW', chg);
  h += metricCardHtml(t('web.bl.annual', 'Per year at this level'), num(d.annual_kwh, 0) + '\u202fkWh',
    d.annual_cost_eur != null ? num(d.annual_cost_eur, 0) + '\u202f\u20ac' : '');
  h += '</div>';
  const ms = d.months || [];
  if (ms.length) {{
    const mx = Math.max.apply(null, ms.map(function(m) {{ return m.watts; }}).concat([0.0001]));
    h += '<div class="card-title" style="margin-top:12px;font-size:13px">' + t('web.bl.months', 'Course by month') + '</div>' +
      '<table class="data-table fit-table" style="width:100%;table-layout:fixed;font-size:12px"><tbody>';
    ms.forEach(function(m) {{
      const w = Math.max(2, Math.round(m.watts / mx * 100));
      const mn = new Intl.DateTimeFormat(lang, {{month: 'short', year: '2-digit'}}).format(new Date(m.month + '-15T12:00:00'));
      h += '<tr><td style="width:24%;padding:5px 4px">' + esc(mn) + '</td>' +
        '<td style="padding:5px 4px"><div style="height:8px;border-radius:4px;background:var(--accent,#3b82f6);width:' + w + '%"></div></td>' +
        '<td style="width:22%;text-align:right;padding:5px 4px;white-space:nowrap">' + num(m.watts, 0) + '\u202fW</td></tr>';
    }});
    h += '</tbody></table>';
  }}
  h += '<div class="card-title" style="margin-top:12px;font-size:13px">' + t('web.bl.devices', 'Constant night consumers (over 5 W)') + '</div>';
  if (d.devices && d.devices.length) {{
    h += '<table class="data-table fit-table" style="width:100%;table-layout:fixed;font-size:12px"><tbody>';
    d.devices.forEach(function(x) {{
      h += '<tr><td style="padding:5px 4px;word-break:break-word">' + (x.key ? '<a href="#" style="display:inline-block;min-width:44px;min-height:44px;line-height:44px" onclick="openDeviceSheet(' + esc(JSON.stringify(x.key)).replace(/&quot;/g, '&#39;') + ');return false">' + esc(x.name) + '</a>' : esc(x.name)) + '</td>' +
        '<td style="width:22%;text-align:right;padding:5px 4px;white-space:nowrap">' + num(x.watts, 0) + '\u202fW</td>' +
        '<td style="width:26%;text-align:right;padding:5px 4px;white-space:nowrap">' + num(x.annual_kwh, 0) + '\u202fkWh</td></tr>';
    }});
    h += '</tbody></table>';
  }} else {{
    h += '<p class="info-msg">' + t('web.bl.no_devices', 'No single device stays above 5 W at night.') + '</p>';
  }}
  box.innerHTML = h + '</div>';
}}
/* ── Device sheet: consumption, cost, standby and previous year of one meter ── */
function openDeviceSheet(key) {{
  try {{ localStorage.setItem('sea_device', key); }} catch(e) {{}}
  switchPane('device', null);
}}
async function loadDeviceSheet() {{
  const box = document.getElementById('device-sheet');
  if (!box) return;
  let key = '';
  try {{ key = localStorage.getItem('sea_device') || ''; }} catch(e) {{}}
  if (!key) {{ switchPane('standby', null); return; }}
  try {{
    const r = await fetch(seaUrl('/api/device_sheet?key=' + encodeURIComponent(key)));
    if (!r.ok) throw new Error(r.status);
    renderDeviceSheet(await r.json(), box);
  }} catch(e) {{
    box.innerHTML = '<p class="info-msg">' + t('web.ds.unavailable', 'This device sheet is not available.') + '</p>';
  }}
}}
function renderDeviceSheet(d, box) {{
  const lang = document.documentElement.lang || 'de';
  function num(v, dig) {{ return Number(v).toLocaleString(lang, {{minimumFractionDigits: dig, maximumFractionDigits: dig}}); }}
  const back = '<a href="#" class="btn" style="min-height:44px;display:inline-flex;align-items:center;margin-bottom:10px" onclick="switchPane(\\'standby\\', null);return false">\u2190 ' + t('web.ds.back', 'Standby') + '</a>';
  if (!d || !d.ok) {{ box.innerHTML = back + '<p class="info-msg">' + t('web.ds.unavailable', 'This device sheet is not available.') + '</p>'; return; }}
  let h = back + '<div class="card" style="margin-bottom:10px"><div class="card-title">' + esc(d.name) + '</div>';
  if (!d.has_data) {{
    box.innerHTML = h + '<p class="info-msg">' + t('web.ds.nodata', 'No measurements for this device yet.') + '</p></div>';
    return;
  }}
  const titles = {{day: t('web.ds.day', 'Today'), week: t('web.ds.week', 'Last 7 days'), year: t('web.ds.year', 'Year so far')}};
  h += '<div class="metric-grid">';
  (d.periods || []).forEach(function(p) {{
    if (p.kwh == null) {{ h += metricCardHtml(titles[p.id], '\u2013', ''); return; }}
    let sub = p.cost != null ? num(p.cost, 2) + '\u202f\u20ac' : '';
    if (p.delta_pct != null) sub += (sub ? ' \u00b7 ' : '') + (p.delta_pct > 0 ? '\u25b2 +' : p.delta_pct < 0 ? '\u25bc ' : '\u25b6 ') + num(p.delta_pct, 1) + '\u202f% ' + t('web.ds.vs_prev', 'against last year');
    h += metricCardHtml(titles[p.id], num(p.kwh, 2) + '\u202fkWh', sub);
  }});
  const sb = d.standby;
  if (sb && sb.kwh != null) {{
    h += metricCardHtml(t('web.ds.standby', 'Standby'), num(sb.kwh, 1) + '\u202fkWh',
      (sb.share_pct != null ? num(sb.share_pct, 1) + '\u202f% \u00b7 ' : '') + (sb.cost != null ? num(sb.cost, 2) + '\u202f\u20ac \u00b7 ' : '') + num(sb.hours, 0) + '\u202fh');
  }}
  h += '</div>';
  if (sb && sb.kwh != null) h += '<div style="font-size:11px;color:var(--muted);margin-top:6px">' + t('web.ds.standby_hint', 'Standby: hours in which the device stays below 10 W, with the energy of exactly those hours (this year).') + '</div>';
  const ms = (d.months || []).filter(function(m) {{ return m.kwh != null; }});
  if (ms.length) {{
    const mx = Math.max.apply(null, ms.map(function(m) {{ return m.kwh; }}).concat([0.0001]));
    h += '<div class="card-title" style="margin-top:12px;font-size:13px">' + t('web.ds.months', 'By month') + '</div>' +
      '<table class="data-table fit-table" style="width:100%;table-layout:fixed;font-size:12px"><tbody>';
    ms.forEach(function(m) {{
      const w = Math.max(2, Math.round(m.kwh / mx * 100));
      const mn = new Intl.DateTimeFormat(lang, {{month: 'short'}}).format(new Date(d.year + '-' + String(m.month).padStart(2, '0') + '-15T12:00:00'));
      h += '<tr><td style="width:18%;padding:5px 4px">' + esc(mn) + '</td>' +
        '<td style="padding:5px 4px"><div style="height:8px;border-radius:4px;background:var(--accent,#3b82f6);width:' + w + '%"></div></td>' +
        '<td style="width:24%;text-align:right;padding:5px 4px;white-space:nowrap">' + num(m.kwh, 1) + '\u202fkWh</td>' +
        '<td style="width:22%;text-align:right;padding:5px 4px;white-space:nowrap">' + (m.cost != null ? num(m.cost, 2) + '\u202f\u20ac' : '') + '</td></tr>';
    }});
    h += '</tbody></table>';
  }}
  h += '<div style="margin-top:12px;display:flex;gap:8px;flex-wrap:wrap">' +
    '<a href="#" class="btn" style="min-height:44px;display:inline-flex;align-items:center" onclick="switchPane(\\'costs\\', null);return false">' + t('web.ds.to_year', 'Year in review') + '</a>' +
    '<a href="#" class="btn" style="min-height:44px;display:inline-flex;align-items:center" onclick="switchPane(\\'standby\\', null);return false">' + t('web.ds.to_baseload', 'Base-load list') + '</a></div>';
  box.innerHTML = h + '</div>';
}}
function renderStandby(d) {{
  const wrap = document.getElementById('standby-table-wrap');
  const devs = d.devices || [];
  const nDev = devs.length;

  /* ── Summary cards ── */
  const highCount = devs.filter(function(x){{ return x.risk==='high'; }}).length;
  const medCount = devs.filter(function(x){{ return x.risk==='medium'; }}).length;
  const lowCount = devs.filter(function(x){{ return x.risk==='low'; }}).length;
  const avgBase = nDev ? Math.round(devs.reduce(function(s,x){{ return s+x.base_load_w; }},0)/nDev) : 0;

  let html = '<div class="nilm-metrics" style="margin-bottom:12px">';
  html += _nilmMetricCard('\u26a0\ufe0f', t('web.standby.annual_cost','Standby cost/year'), (d.total_annual_standby_cost||0).nf(0) + '\u202f\u20ac', t('web.standby.all_devices','All devices'));
  html += _nilmMetricCard('\u26a1', t('web.standby.annual_kwh','Standby kWh/year'), (d.total_annual_standby_kwh||0).nf(0) + '\u202fkWh', t('web.standby.wasted','Wasted energy'));
  html += _nilmMetricCard('📊', t('web.standby.avg_base','Average base load'), avgBase + ' W', nDev + ' ' + t('web.standby.devices','Devices'));
  html += _nilmMetricCard('🚨', t('web.standby.risk_overview','Risk overview'),
    '<span style="color:#dc2626">' + highCount + '</span> / <span style="color:#d97706">' + medCount + '</span> / <span style="color:#16a34a">' + lowCount + '</span>',
    t('web.standby.high_med_low','High / Medium / Low'));
  html += '</div>';

  // No device with enough data: no summary row of zeros, only the hint below
  // ("nothing measured yet" is not "0 € standby").
  document.getElementById('standby-cards').innerHTML = nDev ? html : '';

  if (!nDev) {{
    wrap.innerHTML = '<div class="card" style="text-align:center;padding:30px">' +
      '<div style="font-size:40px;margin-bottom:10px">🔌</div>' +
      '<div style="font-size:16px;font-weight:600;margin-bottom:6px">' + t('web.standby.no_data_title','No standby data') + '</div>' +
      '<div style="color:var(--muted);font-size:13px">' + t('web.standby.no_data_hint','At least 6 hours of data needed in the last {days} days.').replace('{{days}}', d.analysis_days||30) + '</div></div>';
    return;
  }}

  let cards = '';

  /* ── Cost pie + cost bar (side by side) ── */
  cards += '<div class="nilm-two-col" style="margin-bottom:10px">';
  cards += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.standby.cost_breakdown','Cost breakdown') + '</div>';
  cards += '<canvas id="sb-cost-pie" style="width:100%;height:200px"></canvas>';
  cards += '<div id="sb-cost-pie-legend" style="margin-top:6px"></div></div>';
  cards += '<div class="card"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.standby.cost_ranking','Cost ranking') + '</div>';
  cards += '<canvas id="sb-cost-bar" style="width:100%;height:200px"></canvas></div>';
  cards += '</div>';

  /* ── Per-device detail cards ── */
  cards += '<div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.standby.per_device','Device details') + '</div>';
  cards += '<div class="sb-dev-grid" data-cols="' + Math.min(nDev, 4) + '">';
  devs.forEach(function(dev, idx) {{
    const rc = dev.risk === 'high' ? '#dc2626' : dev.risk === 'medium' ? '#d97706' : '#16a34a';
    const riskLabel = dev.risk === 'high' ? t('web.standby.risk_high','HIGH') : dev.risk === 'medium' ? t('web.standby.risk_med','MEDIUM') : t('web.standby.risk_low','LOW');
    cards += '<div class="nilm-pattern-card" style="border-left:4px solid ' + rc + '">';
    cards += '<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px">';
    cards += '<span style="font-weight:700;font-size:14px">' + esc(dev.device_name) + '</span>';
    cards += '<span class="badge" style="background:' + rc + '22;color:' + rc + ';font-size:10px">' + riskLabel + '</span>';
    cards += '</div>';
    // Stats grid
    cards += '<div style="display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin-bottom:8px">';
    cards += '<div class="nilm-stat"><span class="nilm-stat-val">' + dev.base_load_w + '</span><span class="nilm-stat-lbl">' + t('web.standby.base_w','Base load W') + '</span></div>';
    cards += '<div class="nilm-stat"><span class="nilm-stat-val">' + (dev.night_median_w||dev.base_load_w) + '</span><span class="nilm-stat-lbl">' + t('web.standby.night_w','Night W') + '</span></div>';
    cards += '<div class="nilm-stat"><span class="nilm-stat-val">' + (dev.standby_pct||0).nf(0) + '%</span><span class="nilm-stat-lbl">' + t('web.standby.time_pct','Standby time') + '</span></div>';
    cards += '<div class="nilm-stat"><span class="nilm-stat-val">' + dev.annual_standby_kwh + '</span><span class="nilm-stat-lbl">kWh/' + t('web.standby.year','Year') + '</span></div>';
    cards += '<div class="nilm-stat"><span class="nilm-stat-val">' + dev.annual_standby_cost + ' \u20ac</span><span class="nilm-stat-lbl">\u20ac/' + t('web.standby.year','Year') + '</span></div>';
    cards += '<div class="nilm-stat"><span class="nilm-stat-val">' + dev.standby_share_pct + '%</span><span class="nilm-stat-lbl">' + t('web.standby.share','Share') + '</span></div>';
    cards += '</div>';
    // Standby vs active mini bar
    const activePct = Math.max(0, 100 - (dev.standby_share_pct||0));
    cards += '<div style="display:flex;gap:4px;align-items:center;margin-bottom:6px;font-size:10px">';
    cards += '<span style="color:' + rc + '">' + t('web.standby.standby','Standby') + '</span>';
    cards += '<div style="flex:1;height:8px;background:var(--bg);border-radius:4px;overflow:hidden">';
    cards += '<div style="width:' + (dev.standby_share_pct||0) + '%;height:100%;background:' + rc + ';border-radius:4px"></div>';
    cards += '</div>';
    cards += '<span style="color:var(--muted)">' + t('web.standby.active','Active') + '</span></div>';
    // 24h mini profile
    cards += '<canvas class="sb-24h-mini" data-idx="' + idx + '" style="width:100%;height:60px"></canvas>';
    cards += '</div>';
  }});
  cards += '</div>';

  /* ── Full 24h comparison chart (all devices overlaid) ── */
  if (devs.length > 1) {{
    cards += '<div class="card" style="margin-top:10px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.standby.compare_24h','24h comparison all devices') + '</div>';
    cards += '<canvas id="sb-24h-all" style="width:100%;height:180px"></canvas>';
    cards += '<div id="sb-24h-legend" style="margin-top:6px"></div></div>';
  }}

  /* ── Savings potential ── */
  cards += '<div class="card" style="margin-top:10px"><div style="font-size:14px;font-weight:700;margin-bottom:8px">' + t('web.standby.savings','Savings potential') + '</div>';
  cards += '<div style="display:grid;grid-template-columns:1fr;gap:6px">';
  devs.forEach(function(dev) {{
    if (dev.annual_standby_cost < 5) return;
    const rc = dev.risk === 'high' ? '#dc2626' : dev.risk === 'medium' ? '#d97706' : '#16a34a';
    cards += '<div style="display:flex;align-items:center;gap:10px;padding:8px;background:var(--bg);border-radius:8px">';
    cards += '<span style="font-size:16px">💡</span>';
    cards += '<div style="flex:1;min-width:0">';
    cards += '<div style="font-weight:600;font-size:13px">' + esc(dev.device_name) + '</div>';
    cards += '<div style="font-size:12px;color:var(--muted)">' + t('web.standby.savings_tip','A smart plug or timer saves') + ' <strong style="color:' + rc + '">' + dev.annual_standby_cost + ' \u20ac/' + t('web.standby.year','Year') + '</strong></div>';
    cards += '</div></div>';
  }});
  cards += '</div></div>';

  wrap.innerHTML = cards;

  /* ── Draw all canvases ── */
  _zoomReg('standby', function() {{
    _sbDrawCostPie(devs);
    _sbDrawCostBar(devs);
    _sbDraw24hMinis(devs);
    if (devs.length > 1) _sbDraw24hAll(devs);
  }});
}}

function _sbDrawCostPie(devs) {{
  const canvas = document.getElementById('sb-cost-pie');
  const legend = document.getElementById('sb-cost-pie-legend');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * dpr; canvas.height = rect.height * dpr;
  ctx.scale(dpr, dpr);
  const W = rect.width, H = rect.height;
  const cx = W/2, cy = H/2, R = Math.min(cx,cy)-10, r = R*0.55;
  // A pane that is still hidden (the background prefetch renders into it)
  // measures 0x0, which makes the radius negative and throws — aborting the
  // rest of the render. Nothing can be painted at this size anyway; the pane
  // draws for real when it is opened.
  if (!(R > 0)) return;
  const total = devs.reduce(function(s,x){{ return s+x.annual_standby_cost; }},0) || 1;
  const colors = ['#dc2626','#d97706','#16a34a','#3b82f6','#8b5cf6','#ec4899','#14b8a6','#f97316','#6366f1','#06b6d4'];
  let angle = -Math.PI/2;
  let legHtml = '<div style="display:flex;flex-wrap:wrap;gap:4px">';
  devs.forEach(function(dev,i) {{
    const slice = (dev.annual_standby_cost/total)*Math.PI*2;
    const col = colors[i%colors.length];
    ctx.fillStyle = col;
    ctx.beginPath(); ctx.arc(cx,cy,R,angle,angle+slice); ctx.arc(cx,cy,r,angle+slice,angle,true); ctx.closePath(); ctx.fill();
    angle += slice;
    legHtml += '<span style="font-size:10px;display:flex;align-items:center;gap:2px"><span style="width:8px;height:8px;border-radius:50%;background:'+col+';display:inline-block"></span>'+esc(dev.device_name)+' ('+dev.annual_standby_cost+'\u20ac)</span>';
  }});
  ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--fg')||'#111';
  ctx.font = 'bold 16px sans-serif'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
  ctx.fillText(total.nf(0) + '\u202f\u20ac', cx, cy-6);
  ctx.font = '10px sans-serif'; ctx.fillStyle = getComputedStyle(document.body).getPropertyValue('--muted')||'#666';
  ctx.fillText('/' + t('web.standby.year','Year'), cx, cy+10);
  legHtml += '</div>';
  if (legend) legend.innerHTML = legHtml;
}}

function _sbDrawCostBar(devs) {{
  const names = devs.map(function(x){{ return x.device_name.substring(0,14); }});
  const costs = devs.map(function(x){{ return x.annual_standby_cost; }});
  const cols = devs.map(function(x){{ return x.risk==='high'?'#dc2626':x.risk==='medium'?'#d97706':'#16a34a'; }});
  _drawBarChart('sb-cost-bar', names, costs, {{colors:cols, decimals:0}});
}}

function _sbDraw24hMinis(devs) {{
  devs.forEach(function(dev, idx) {{
    const canvas = document.querySelector('.sb-24h-mini[data-idx="'+idx+'"]');
    if (!canvas || !dev.hourly_profile || dev.hourly_profile.length !== 24) return;
    const ctx = canvas.getContext('2d');
    const dpr = window.devicePixelRatio||1;
    const rect = canvas.getBoundingClientRect();
    canvas.width = rect.width*dpr; canvas.height = rect.height*dpr;
    ctx.scale(dpr,dpr);
    const W = rect.width, H = rect.height;
    const pad = {{top:4,right:4,bottom:14,left:28}};
    const cW = W-pad.left-pad.right, cH = H-pad.top-pad.bottom;
    const hp = dev.hourly_profile;
    const maxV = Math.max.apply(null,hp.concat([1]))*1.15;
    const barW = Math.max(2,(cW/24)-1.5);
    const rc = dev.risk==='high'?'#dc2626':dev.risk==='medium'?'#d97706':'#16a34a';
    const fg = getComputedStyle(document.body).getPropertyValue('--muted')||'#999';
    // Standby threshold line
    const thY = pad.top+cH-(dev.base_load_w/maxV)*cH;
    ctx.strokeStyle = rc; ctx.lineWidth = 1; ctx.setLineDash([3,3]);
    ctx.beginPath(); ctx.moveTo(pad.left,thY); ctx.lineTo(pad.left+cW,thY); ctx.stroke();
    ctx.setLineDash([]);
    // Bars
    hp.forEach(function(v,i) {{
      const x = pad.left+(i/24)*cW+0.5;
      const h = (v/maxV)*cH;
      const y = pad.top+cH-h;
      ctx.fillStyle = v <= dev.base_load_w*2 ? rc+'88' : 'hsl(210,60%,55%)';
      ctx.beginPath();
      if (ctx.roundRect) ctx.roundRect(x,y,barW,h,[1,1,0,0]);
      else {{ ctx.rect(x,y,barW,h); }}
      ctx.fill();
      if (i%6===0) {{
        ctx.fillStyle = fg; ctx.font = '8px sans-serif'; ctx.textAlign = 'center';
        ctx.fillText(String(i).padStart(2,'0'), x+barW/2, pad.top+cH+10);
      }}
    }});
    // Y axis label
    ctx.fillStyle = fg; ctx.font = '8px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText(Math.round(maxV)+'W', pad.left-3, pad.top+6);
    ctx.fillText('0', pad.left-3, pad.top+cH+2);
  }});
}}

function _sbDraw24hAll(devs) {{
  const canvas = document.getElementById('sb-24h-all');
  const legend = document.getElementById('sb-24h-legend');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio||1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width*dpr; canvas.height = rect.height*dpr;
  ctx.scale(dpr,dpr);
  const W = rect.width, H = rect.height;
  const pad = {{top:8,right:8,bottom:20,left:40}};
  const cW = W-pad.left-pad.right, cH = H-pad.top-pad.bottom;
  const colors = ['#3b82f6','#dc2626','#d97706','#16a34a','#8b5cf6','#ec4899','#14b8a6','#f97316'];
  // Find global max
  let maxV = 1;
  devs.forEach(function(dev) {{
    if (dev.hourly_profile) maxV = Math.max(maxV, Math.max.apply(null, dev.hourly_profile));
  }});
  maxV *= 1.15;
  const fg = getComputedStyle(document.body).getPropertyValue('--muted')||'#999';
  const border = getComputedStyle(document.body).getPropertyValue('--border')||'#e0e0e0';
  // Grid
  ctx.strokeStyle = border; ctx.lineWidth = 0.5;
  for (let i=0;i<=4;i++) {{
    const y = pad.top+cH-(cH*i/4);
    ctx.beginPath(); ctx.moveTo(pad.left,y); ctx.lineTo(pad.left+cW,y); ctx.stroke();
    ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText(Math.round(maxV*i/4)+'W', pad.left-4, y+3);
  }}
  // Hour labels
  for (let h=0;h<24;h+=3) {{
    const x = pad.left+(h/24)*cW;
    ctx.fillStyle = fg; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
    ctx.fillText(String(h).padStart(2,'0'), x, pad.top+cH+14);
  }}
  // Lines per device
  let legHtml = '<div style="display:flex;flex-wrap:wrap;gap:6px">';
  devs.forEach(function(dev,di) {{
    if (!dev.hourly_profile || dev.hourly_profile.length!==24) return;
    const col = colors[di%colors.length];
    ctx.strokeStyle = col; ctx.lineWidth = 2;
    ctx.beginPath();
    dev.hourly_profile.forEach(function(v,h) {{
      const x = pad.left+(h/23)*cW;
      const y = pad.top+cH-(v/maxV)*cH;
      if (h===0) ctx.moveTo(x,y); else ctx.lineTo(x,y);
    }});
    ctx.stroke();
    // Dots
    ctx.fillStyle = col;
    dev.hourly_profile.forEach(function(v,h) {{
      if (h%3!==0) return;
      const x = pad.left+(h/23)*cW;
      const y = pad.top+cH-(v/maxV)*cH;
      ctx.beginPath(); ctx.arc(x,y,2.5,0,Math.PI*2); ctx.fill();
    }});
    legHtml += '<span style="font-size:10px;display:flex;align-items:center;gap:2px"><span style="width:10px;height:3px;background:'+col+';display:inline-block;border-radius:2px"></span>'+esc(dev.device_name)+'</span>';
  }});
  legHtml += '</div>';
  if (legend) legend.innerHTML = legHtml;
}}

/* ──────────────────────────────────────────────
   SANKEY / ENERGY FLOW TAB
────────────────────────────────────────────── */
let _sankeyPeriod = 'today';
let _flowTimer = null;
const FLOW_COL = {{pv: '#fdd835', battery: '#22c55e', grid: '#ef4444', export: '#60a5fa', house: '#cba6f7', tenant: '#94e2d5', owner: '#b4befe'}};
function initSankeyPeriods() {{
  const el = document.getElementById('sankey-periods');
  if (el.children.length) return;
  const labels = {{ now: t('web.flow.now', 'Now'), today: t('web.costs.today', 'Today'), yesterday: t('web.flow.yesterday', 'Yesterday'),
                   week: t('web.costs.week', 'Week'), month: t('web.costs.month', 'Month'), year: t('web.costs.year', 'Year') }};
  ['now', 'today', 'yesterday', 'week', 'month', 'year'].forEach(function(p) {{
    const btn = document.createElement('button');
    btn.className = 'btn btn-outline btn-sm' + (p === _sankeyPeriod ? ' btn-accent' : '');
    btn.textContent = labels[p] || p;
    btn.addEventListener('click', function() {{
      _sankeyPeriod = p;
      el.querySelectorAll('.btn').forEach(function(b) {{ b.classList.remove('btn-accent'); }});
      btn.classList.add('btn-accent');
      loadSankey();
    }});
    el.appendChild(btn);
  }});
}}
async function loadSankey() {{
  initSankeyPeriods();
  const cont = document.getElementById('sankey-cards');
  if (_flowTimer) {{ clearTimeout(_flowTimer); _flowTimer = null; }}
  const quiet = _quietRefresh || !!document.getElementById('flow-svg');
  _spinner(cont, quiet, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
  try {{
    const r = await fetch(seaUrl('/api/energy_flow?period=') + _sankeyPeriod);
    if (!r.ok) throw new Error(r.status);
    const data = await r.json();
    if (!data.ok) throw new Error(data.error || 'error');
    if (!_tabSkipRender('sankey', cont, data)) renderEnergyFlow(data, cont);
    if (_sankeyPeriod === 'now' && currentPane === 'sankey') {{
      _flowTimer = setTimeout(function() {{ if (currentPane === 'sankey' && _sankeyPeriod === 'now') loadSankey(); }}, 5000);
    }}
  }} catch(e) {{
    cont.innerHTML = '<p class="error-msg">' + t('web.error_label', 'Error') + ': ' + esc(_friendlyErr(e)) + '</p>';
  }}
}}
function _plugsNoteHtml() {{
  // Shown only for an installation of plugs only (no meter): where the numbers come from.
  return '<div class="plugs-note" style="margin:8px 2px 0;font-size:12px;line-height:1.45;color:var(--muted)">\u2139\ufe0f ' +
    esc(t('web.plugs_only.note', 'No meter is set up, so these figures are the sum of the plugs. Grid import and feed-in are not measured and not shown; CO\u2082 is the consumption times the grid mix.')) + '</div>';
}}
function _fv(v, unit) {{
  // kWh with a sensible number of decimals; W as integers.
  if (unit === 'W') return Math.round(v) + '\u202fW';
  if (v >= 100) return v.nf(0) + '\u202fkWh';
  if (v >= 10) return v.nf(1) + '\u202fkWh';
  return v.nf(2) + '\u202fkWh';
}}
function renderEnergyFlow(d, cont) {{
  const unit = d.unit || 'kWh';
  const wrap0 = document.getElementById('flow-wrap');
  const narrow = (wrap0 ? wrap0.clientWidth : cont.clientWidth) < 640;
  const topo = _efTopoSig(d, narrow);
  // Same picture, new numbers: patch texts and line widths in place. Rebuilding
  // the SVG restarts every running dot at zero — five seconds is exactly the
  // rhythm that reads as "the page twitches".
  if (cont.dataset.efTopo === topo && cont.dataset.efUnit === unit && cont.querySelector('#flow-svg')) {{
    try {{ if (_efPatch(d, cont)) return; }} catch (e) {{ /* fall through to a full build */ }}
  }}
  cont.dataset.efTopo = topo; cont.dataset.efUnit = unit;
  const S = d.sources || {{}}, K = d.sinks || {{}}, H = d.house || {{}};
  const cons = d.consumers || [];
  let html = '';
  // ── KPI strip ──
  html += '<div class="card" style="margin-bottom:10px"><div class="metric-grid" id="ef-kpi">';
  const _m = function(id, label, value, sub) {{
    return '<div class="metric-card"><div class="metric-label">' + esc(label) + '</div><div class="metric-value" data-ef="' + id + '.v">' + esc(value) + '</div><div class="metric-sub" data-ef="' + id + '.s">' + (sub ? esc(sub) : '&nbsp;') + '</div></div>';
  }};
  const k = _efKpis(d);
  html += _m('house', t('web.flow.house_total', 'House total'), k.house.v, k.house.s);
  if (d.has_pv) html += _m('pv', '☀️ PV', k.pv.v, k.pv.s);
  if (d.has_supply) html += _m('aut', t('web.dash.autarky', 'Autarky'), k.aut.v, k.aut.s);
  if (d.has_battery) html += _m('bat', '🔋 ' + t('web.co2.src_battery', 'Battery'), k.bat.v, k.bat.s);
  if (d.has_grid_meter) html += _m('grid', '🔌 ' + t('web.co2.src_grid', 'Grid'), k.grid.v, k.grid.s);
  html += _m('co2', 'CO₂', k.co2.v, k.co2.s);   // always there: no hours yet reads "no data yet", never 0 g/kWh
  html += '</div></div>';
  // ── Diagram ──
  html += '<div class="card" style="padding:10px 6px"><div id="flow-wrap" style="width:100%"></div>';
  html += '<div style="display:flex;flex-wrap:wrap;gap:4px 14px;font-size:11px;margin:4px 8px 0">';
  if (d.has_pv) html += '<span><span class="co2-dot" style="background:' + FLOW_COL.pv + '"></span>PV</span>';
  if (d.has_battery) html += '<span><span class="co2-dot" style="background:' + FLOW_COL.battery + '"></span>' + t('web.co2.src_battery', 'Battery') + '</span>';
  if (!d.plugs_only) html += '<span><span class="co2-dot" style="background:' + FLOW_COL.grid + '"></span>' + t('web.flow.grid_import', 'Grid import') + '</span>';
  if (d.has_grid_meter) html += '<span><span class="co2-dot" style="background:' + FLOW_COL.export + '"></span>' + t('web.dash.feed_in', 'Feed-in') + '</span>';
  html += '<span style="color:var(--muted)">' + (unit === 'W' ? t('web.flow.live_note', 'live, refreshes every 5 s') : t('web.flow.width_note', 'line width = energy · dots run with the flow')) + '</span>';
  if (d.tenant_bus && d.has_supply) html += '<span style="color:var(--muted)">👤 ' + t('flow.tenant_rule', 'Tenant: grid-parallel — PV surplus and grid only, never the battery') + '</span>';
  html += '</div></div>';
  if (d.plugs_only) html += _plugsNoteHtml();
  // ── Consumers ──
  if (cons.length) {{
    html += '<div class="card" style="margin-top:10px"><div class="card-title">' + t('web.flow.consumers', 'Consumers') + '</div>';
    cons.forEach(function(c) {{
      const r = _efConsumerTexts(c, d);
      html += '<div style="padding:7px 0;border-top:1px solid var(--border)" data-efc="' + esc(c.key) + '"><div style="display:flex;justify-content:space-between;align-items:baseline;gap:8px;flex-wrap:wrap">';
      html += '<div><b>' + esc(c.name) + '</b>' + (c.role === 'tenant' ? ' <span style="font-size:10px;color:var(--muted)">👤 ' + t('web.co2.tenant', 'Tenant') + '</span>' : '') + (c.net_of && c.net_of.length ? ' <span style="font-size:10px;color:var(--muted)">' + t('web.flow.net_of', 'net of') + ' ' + esc(c.net_of.join(', ')) + '</span>' : '') + '</div>';
      html += '<div style="font-size:12px"><b data-ef="c.v">' + esc(r.v) + '</b> <span style="color:var(--muted)" data-ef="c.p">' + esc(r.p) + '</span></div></div>';
      if (d.has_supply) {{
        html += '<div style="display:flex;height:8px;border-radius:4px;overflow:hidden;background:var(--chipbg);margin-top:5px" data-ef="c.bar">' +
          '<div style="flex:' + r.f[0] + ';background:' + FLOW_COL.pv + '"></div><div style="flex:' + r.f[1] + ';background:' + FLOW_COL.battery + '"></div><div style="flex:' + r.f[2] + ';background:' + FLOW_COL.grid + '"></div></div>';
        html += '<div style="font-size:10px;color:var(--muted);margin-top:3px" data-ef="c.m">' + esc(r.m) + '</div>';
      }}
      html += '</div>';
    }});
    html += '</div>';
  }}
  cont.innerHTML = html;
  _drawEnergyFlowSvg(d, document.getElementById('flow-wrap'));
}}
function _efKpis(d) {{
  const unit = d.unit || 'kWh';
  const S = d.sources || {{}}, K = d.sinks || {{}}, H = d.house || {{}};
  const _fvs = function(v) {{ return unit === 'W' ? Math.round(v) : (v >= 100 ? v.nf(0) : v.nf(1)); }};
  return {{
    house: {{v: _fv(H.load || 0, unit), s: unit === 'W' ? t('web.flow.right_now', 'right now') : (d.plugs_only ? '' : (t('web.flow.consumers_sum', 'meters') + ' ' + _fv(H.consumers_sum || 0, unit)))}},
    pv: {{v: _fv(S.pv || 0, unit), s: H.self_consumption_pct != null ? H.self_consumption_pct.nf(0) + '% ' + t('web.flow.kept', 'kept in the house') : ''}},
    aut: {{v: H.autarky_pct != null ? H.autarky_pct.nf(0) + '\u202f%' : '–', s: t('web.flow.grid_share', 'grid') + ' ' + _fv(S.grid || 0, unit)}},
    bat: {{v: '↓' + _fvs(K.battery || 0) + ' ↑' + _fvs(S.battery || 0) + '\u202f' + unit, s: d.battery_soc_pct != null ? d.battery_soc_pct.nf(0) + '\u202f% SOC' : t('web.flow.in_out', 'in · out')}},
    grid: {{v: '↓' + _fvs(S.grid || 0) + ' ↑' + _fvs(K.grid || 0) + '\u202f' + unit, s: t('web.flow.import_export', 'import · export')}},
    // No consumption measured yet (just after midnight, nothing synced): the intensity is unknown, not 0.
    co2: (H.intensity == null)
      ? {{v: '–', s: t('web.flow.co2_pending', 'No data yet')}}
      : {{v: unit === 'W' ? (H.co2_g_per_h || 0).nf(0) + '\u202fg/h' : (H.co2_kg || 0).nf(2) + '\u202fkg', s: H.intensity.nf(0) + '\u202fg/kWh'}}
  }};
}}
function _efConsumerTexts(c, d) {{
  const unit = d.unit || 'kWh', H = d.house || {{}};
  const total = Math.max(H.load || 0, 0.001);
  const share = c.kwh / total * 100;
  const out = {{v: _fv(c.kwh, unit), p: share.nf(0) + '%', f: [c.pv || 0, c.battery || 0, c.grid || 0], m: ''}};
  if (c.kwh > 0) out.m = 'PV ' + Math.round(c.pv / c.kwh * 100) + '% · ' + t('web.co2.src_battery', 'Battery') + ' ' + Math.round(c.battery / c.kwh * 100) + '% · ' + t('web.co2.src_grid', 'Grid') + ' ' + Math.round(c.grid / c.kwh * 100) + '%' + (c.co2_g != null ? ' · ' + (c.co2_g / 1000).nf(2) + '\u202fkg CO₂' : '');
  return out;
}}
/* Which edges exist, which speed class each runs at, which consumers hang off
   the house, portrait or landscape — everything that decides the SHAPE of the
   drawing. Values only move the numbers and widths. */
function _efTopoSig(d, narrow) {{
  const S = d.sources || {{}}, K = d.sinks || {{}}, H = d.house || {{}};
  const cons = (d.consumers || []).slice(0, 8);
  const vals = [S.pv, S.battery, S.grid, K.battery, K.grid, H.load].concat(cons.map(function(c) {{ return c.kwh; }})).filter(function(v) {{ return v > 0; }});
  const vmax = Math.max.apply(null, vals.length ? vals : [1]);
  const parts = [narrow ? 'n' : 'w', d.has_pv ? 1 : 0, d.has_battery ? 1 : 0, d.has_grid_meter ? 1 : 0, d.has_supply ? 1 : 0, d.tenant_bus ? 1 : 0, H.autarky_pct != null ? 1 : 0, (K.grid || 0) > (S.grid || 0) ? 'x' : 'i'];
  const fl = _efFloor(d);
  (d.flows || []).forEach(function(f) {{ if (f.v > fl) parts.push(f.from + '>' + f.to + ':' + _efSpeedClass(f.v, vmax, f.from + '>' + f.to)); }});
  cons.forEach(function(c) {{ parts.push('c:' + c.key + ':' + c.role + ':' + _efSpeedClass(c.kwh, vmax, 'c:' + c.key)); }});
  return parts.join('|');
}}
/* Speed class 0–4 with two kinds of calm: the scale is a 1-2-5 step above the
   largest flow (so a house that draws 20 W more does not reclass every edge),
   and an edge that hovers at a class boundary keeps the class it had. */
let _efPrevCls = {{}};
function _efNiceMax(v) {{ const p = Math.pow(10, Math.floor(Math.log10(Math.max(v, 1e-9)))); const m = v / p; return (m <= 1 ? 1 : (m <= 2 ? 2 : (m <= 5 ? 5 : 10))) * p; }}
function _efSpeedClass(v, vmax, key) {{
  if (!(v > 0)) return 0;
  const r = 4 * Math.sqrt(v / _efNiceMax(vmax));
  let c = Math.max(1, Math.round(r));
  const prev = key != null ? _efPrevCls[key] : undefined;
  if (prev != null && prev >= 1 && Math.abs(c - prev) === 1 && Math.abs(r - (prev + (c > prev ? 0.5 : -0.5))) < 0.2) c = prev;
  if (key != null) _efPrevCls[key] = c;
  return c;
}}
function _efFloor(d) {{ return (d.unit || 'kWh') === 'W' ? 15 : 0.005; }}
function _efSetText(root, sel, text) {{
  const el = root.querySelector(sel); if (!el) return;
  if (el.textContent !== text) el.textContent = text;
}}
function _efPatch(d, cont) {{
  const unit = d.unit || 'kWh';
  const S = d.sources || {{}}, K = d.sinks || {{}}, H = d.house || {{}};
  const cons = (d.consumers || []).slice(0, 8);
  const k = _efKpis(d);
  for (const id in k) {{ _efSetText(cont, '[data-ef="' + id + '.v"]', k[id].v); _efSetText(cont, '[data-ef="' + id + '.s"]', k[id].s || ' '); }}
  // consumers list
  (d.consumers || []).forEach(function(c) {{
    const row = cont.querySelector('[data-efc="' + CSS.escape(c.key) + '"]'); if (!row) return;
    const r = _efConsumerTexts(c, d);
    _efSetText(row, '[data-ef="c.v"]', r.v); _efSetText(row, '[data-ef="c.p"]', r.p); _efSetText(row, '[data-ef="c.m"]', r.m);
    const bar = row.querySelector('[data-ef="c.bar"]');
    if (bar && bar.children.length === 3) for (let i = 0; i < 3; i++) {{ const fx = String(r.f[i]); if (bar.children[i].style.flex !== fx) bar.children[i].style.flex = fx; }}
  }});
  // svg: widths, titles, node texts
  const svg = cont.querySelector('#flow-svg'); if (!svg) return false;
  const vals = [S.pv, S.battery, S.grid, K.battery, K.grid, H.load].concat(cons.map(function(c) {{ return c.kwh; }})).filter(function(v) {{ return v > 0; }});
  const vmax = Math.max.apply(null, vals.length ? vals : [1]);
  const width = function(v) {{ return v > 0 ? 2 + 18 * Math.sqrt(v / _efNiceMax(vmax)) : 0; }};
  const flows = d.flows || [];
  svg.querySelectorAll('path[data-e]').forEach(function(p) {{
    const key = p.getAttribute('data-e'); let v = 0;
    if (key.charAt(0) === 'c' && key.charAt(1) === ':') {{ const c = cons.find(function(x) {{ return x.key === key.slice(2); }}); v = c ? c.kwh : 0; }}
    else {{ const f = flows.find(function(x) {{ return x.from + '>' + x.to === key; }}); v = f ? f.v : 0; }}
    const w = width(v).toFixed(1); if (p.getAttribute('stroke-width') !== w) p.setAttribute('stroke-width', w);
    const tt = p.querySelector('title'); if (tt) {{ const lab = p.getAttribute('data-label') + ' ' + _fv(v, unit); if (tt.textContent !== lab) tt.textContent = lab; }}
  }});
  const nt = _efNodeTexts(d);
  for (const id in nt) _efSetText(svg, '[data-n="' + id + '"]', nt[id]);
  const aut = H.autarky_pct != null ? Math.max(0, Math.min(100, H.autarky_pct)) : null;
  const ring = svg.querySelector('[data-n="ring"]');
  if (ring && aut != null) {{ const circ = parseFloat(ring.getAttribute('data-circ')); const da = (circ * aut / 100).toFixed(1) + ' ' + circ.toFixed(1); if (ring.getAttribute('stroke-dasharray') !== da) ring.setAttribute('stroke-dasharray', da); }}
  return true;
}}
function _efNodeTexts(d) {{
  const unit = d.unit || 'kWh';
  const S = d.sources || {{}}, K = d.sinks || {{}}, H = d.house || {{}};
  const cons = (d.consumers || []).slice(0, 8);
  const aut = H.autarky_pct != null ? Math.max(0, Math.min(100, H.autarky_pct)) : null;   // null without a meter
  const o = {{
    'pv.v': _fv(S.pv || 0, unit), 'pv.s': H.self_consumption_pct != null ? H.self_consumption_pct.nf(0) + '% ' + t('web.flow.kept_short', 'kept') : '',
    'bat.v': d.battery_soc_pct != null ? d.battery_soc_pct.nf(0) + '\u202f%' : _fv(S.battery || 0, unit), 'bat.s': '↓ ' + _fv(K.battery || 0, unit) + '  ↑ ' + _fv(S.battery || 0, unit),
    'grid.v': _fv(((K.grid || 0) > (S.grid || 0)) ? K.grid : (S.grid || 0), unit), 'grid.s': '↓ ' + _fv(S.grid || 0, unit) + '  ↑ ' + _fv(K.grid || 0, unit),
    'house.v': _fv(H.load || 0, unit), 'house.s': aut != null ? aut.nf(0) + '\u202f% ' + t('web.flow.autark', 'self-supplied') : t('web.flow.house', 'House')
  }};
  cons.forEach(function(c) {{ o['c.' + c.key + '.v'] = _fv(c.kwh, unit); o['c.' + c.key + '.s'] = (H.load || 0) > 0 ? Math.round(c.kwh / H.load * 100) + '%' : ''; }});
  return o;
}}

function _drawEnergyFlowSvg(d, wrap) {{
  if (!wrap) return;
  const unit = d.unit || 'kWh';
  const S = d.sources || {{}}, K = d.sinks || {{}}, H = d.house || {{}};
  const cons = (d.consumers || []).slice(0, 8);
  const narrow = wrap.clientWidth < 640;
  const reduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const flows = d.flows || [];
  const fv = function(a, b) {{ const f = flows.find(function(x) {{ return x.from === a && x.to === b; }}); return f ? f.v : 0; }};
  const vals = [S.pv, S.battery, S.grid, K.battery, K.grid, H.load].concat(cons.map(function(c) {{ return c.kwh; }})).filter(function(v) {{ return v > 0; }});
  const vmax = Math.max.apply(null, vals.length ? vals : [1]);
  const width = function(v) {{ return v > 0 ? 2 + 18 * Math.sqrt(v / _efNiceMax(vmax)) : 0; }};
  // Layout. Up to five consumers the picture is the one it always was. With more,
  // the wide drawing staggers them over two columns and the narrow one lays
  // three to a row, so that no circle covers the name of the one above it.
  // A house without a meter has no source column: no grid node is drawn, and
  // the house moves up/left into the space that would have been theirs.
  const many = cons.length > 5, bare = !!d.plugs_only;
  const perRow = (narrow && many) ? 3 : 4, rows = Math.max(1, Math.ceil(cons.length / perRow));
  const dy = (narrow && bare) ? 220 : 0;
  const W = narrow ? 360 : 1000, HH = narrow ? 470 + rows * 120 - dy : Math.max(520, many ? 160 + 52 * (cons.length - 1) : 140 + cons.length * 70);
  const house = narrow ? {{x: 180, y: 330 - dy}} : {{x: bare ? 300 : 500, y: HH / 2}};
  const nodes = {{}};
  if (narrow) {{
    nodes.pv = {{x: 180, y: 66}}; nodes.battery = {{x: 62, y: 225}}; nodes.grid = {{x: 298, y: 225}};
  }} else {{
    nodes.pv = {{x: 120, y: 90}}; nodes.battery = {{x: 120, y: HH / 2}}; nodes.grid = {{x: 120, y: HH - 90}};
  }}
  cons.forEach(function(c, i) {{
    if (narrow) {{
      const row = Math.floor(i / perRow), inRow = Math.min(perRow, cons.length - row * perRow), col = i % perRow;
      c._x = W * (col + 1) / (inRow + 1); c._y = 490 + row * 120 - dy;
    }}
    else if (many) {{ const n = cons.length; c._x = (i % 2 === 0) ? 770 : 910; c._y = 80 + i * (HH - 160) / (n - 1); }}
    else {{ const n = cons.length; c._x = 880; c._y = n === 1 ? HH / 2 : 80 + i * (HH - 160) / (n - 1); }}
  }});
  const R = narrow ? 32 : 40, RH = narrow ? 50 : 64;
  let defs = '', paths = '', dots = '', nodesHtml = '';
  let pid = 0;
  const path = function(a, b, curve) {{
    // cubic from a to b; curve: 'h' horizontal tangents, 'v' vertical, 'arc-left' bulge
    if (curve === 'v') return 'M' + a.x + ',' + a.y + ' C' + a.x + ',' + ((a.y + b.y) / 2) + ' ' + b.x + ',' + ((a.y + b.y) / 2) + ' ' + b.x + ',' + b.y;
    if (curve === 'arcl') {{ const cx = Math.min(a.x, b.x) - 80; return 'M' + a.x + ',' + a.y + ' C' + cx + ',' + a.y + ' ' + cx + ',' + b.y + ' ' + b.x + ',' + b.y; }}
    if (curve === 'arcr') {{ const cx = Math.max(a.x, b.x) + 80; return 'M' + a.x + ',' + a.y + ' C' + cx + ',' + a.y + ' ' + cx + ',' + b.y + ' ' + b.x + ',' + b.y; }}
    return 'M' + a.x + ',' + a.y + ' C' + ((a.x + b.x) / 2) + ',' + a.y + ' ' + ((a.x + b.x) / 2) + ',' + b.y + ' ' + b.x + ',' + b.y;
  }};
  // Dot count and speed come from the speed CLASS (0–4), not the raw value, so
  // the patch path can leave the animations alone until the class changes.
  const fl = _efFloor(d);
  const edge = function(key, a, b, v, col, curve, label) {{
    if (!(v > fl)) return;
    const w = width(v), id = 'fp' + (pid++), cls = _efSpeedClass(v, vmax, key);
    paths += '<path id="' + id + '" data-e="' + esc(key) + '" data-label="' + esc(label) + '" d="' + path(a, b, curve) + '" fill="none" stroke="' + col + '" stroke-opacity="0.28" stroke-width="' + w.toFixed(1) + '" stroke-linecap="round"><title>' + esc(label) + ' ' + _fv(v, unit) + '</title></path>';
    if (!reduced) {{
      const n = Math.max(1, Math.min(6, 1 + cls));
      const dur = (6 - cls).toFixed(2);
      for (let k = 0; k < n; k++) {{
        dots += '<circle r="' + Math.max(2.2, w * 0.28).toFixed(1) + '" fill="' + col + '"><animateMotion dur="' + dur + 's" repeatCount="indefinite" begin="' + (-(k / n) * dur).toFixed(2) + 's"><mpath href="#' + id + '"/></animateMotion></circle>';
      }}
    }}
  }};
  // Edges: sources → house, pv → battery / grid, grid → battery, house → consumers
  const hL = {{x: house.x - RH + 6, y: house.y}}, hT = {{x: house.x, y: house.y - RH + 6}}, hR = {{x: house.x + RH - 6, y: house.y}}, hB = {{x: house.x, y: house.y + RH - 6}};
  if (narrow) {{
    edge('pv>house', {{x: nodes.pv.x, y: nodes.pv.y + R}}, hT, fv('pv', 'house'), FLOW_COL.pv, 'v', 'PV → ' + t('web.flow.house', 'House'));
    edge('pv>battery', {{x: nodes.pv.x - R + 6, y: nodes.pv.y + 10}}, {{x: nodes.battery.x, y: nodes.battery.y - R}}, fv('pv', 'battery'), FLOW_COL.pv, 'v', 'PV → ' + t('web.co2.src_battery', 'Battery'));
    edge('pv>grid', {{x: nodes.pv.x + R - 6, y: nodes.pv.y + 10}}, {{x: nodes.grid.x, y: nodes.grid.y - R}}, fv('pv', 'grid'), FLOW_COL.export, 'v', t('web.dash.feed_in', 'Feed-in'));
    edge('battery>house', {{x: nodes.battery.x + R, y: nodes.battery.y}}, hL, fv('battery', 'house'), FLOW_COL.battery, 'h', t('web.co2.src_battery', 'Battery') + ' → ' + t('web.flow.house', 'House'));
    edge('grid>house', {{x: nodes.grid.x - R, y: nodes.grid.y}}, hR, fv('grid', 'house'), FLOW_COL.grid, 'h', t('web.flow.grid_import', 'Grid import'));
    edge('grid>battery', {{x: nodes.grid.x, y: nodes.grid.y + R}}, {{x: nodes.battery.x, y: nodes.battery.y + R}}, fv('grid', 'battery'), FLOW_COL.grid, 'v', t('web.co2.src_grid', 'Grid') + ' → ' + t('web.co2.src_battery', 'Battery'));
    cons.forEach(function(c) {{ edge('c:' + c.key, hB, {{x: c._x, y: c._y - R}}, c.kwh, c.role === 'tenant' ? FLOW_COL.tenant : FLOW_COL.owner, 'v', c.name); }});
  }} else {{
    edge('pv>house', {{x: nodes.pv.x + R, y: nodes.pv.y}}, hL, fv('pv', 'house'), FLOW_COL.pv, 'h', 'PV → ' + t('web.flow.house', 'House'));
    edge('pv>battery', {{x: nodes.pv.x, y: nodes.pv.y + R}}, {{x: nodes.battery.x, y: nodes.battery.y - R}}, fv('pv', 'battery'), FLOW_COL.pv, 'arcl', 'PV → ' + t('web.co2.src_battery', 'Battery'));
    edge('pv>grid', {{x: nodes.pv.x - R, y: nodes.pv.y}}, {{x: nodes.grid.x - R, y: nodes.grid.y}}, fv('pv', 'grid'), FLOW_COL.export, 'arcl', t('web.dash.feed_in', 'Feed-in'));
    edge('battery>house', {{x: nodes.battery.x + R, y: nodes.battery.y}}, hL, fv('battery', 'house'), FLOW_COL.battery, 'h', t('web.co2.src_battery', 'Battery') + ' → ' + t('web.flow.house', 'House'));
    edge('grid>house', {{x: nodes.grid.x + R, y: nodes.grid.y}}, hL, fv('grid', 'house'), FLOW_COL.grid, 'h', t('web.flow.grid_import', 'Grid import'));
    edge('grid>battery', {{x: nodes.grid.x, y: nodes.grid.y - R}}, {{x: nodes.battery.x, y: nodes.battery.y + R}}, fv('grid', 'battery'), FLOW_COL.grid, 'arcl', t('web.co2.src_grid', 'Grid') + ' → ' + t('web.co2.src_battery', 'Battery'));
    cons.forEach(function(c) {{ edge('c:' + c.key, hR, {{x: c._x - R, y: c._y}}, c.kwh, c.role === 'tenant' ? FLOW_COL.tenant : FLOW_COL.owner, 'h', c.name); }});
  }}
  // Nodes
  const nt = _efNodeTexts(d);
  const node = function(nid, p, r, col, icon, title, opacity, vfs) {{
    let h = '<g opacity="' + (opacity == null ? 1 : opacity) + '">';
    h += '<circle cx="' + p.x + '" cy="' + p.y + '" r="' + r + '" fill="' + col + '" fill-opacity="0.16" stroke="' + col + '" stroke-width="2.5"/>';
    h += '<text x="' + p.x + '" y="' + (p.y - r * 0.18) + '" text-anchor="middle" font-size="' + (r * 0.62) + '">' + icon + '</text>';
    h += '<text x="' + p.x + '" y="' + (p.y + r * 0.42) + '" text-anchor="middle" font-size="' + (vfs || 12) + '" font-weight="700" fill="var(--fg)" data-n="' + esc(nid) + '.v">' + esc(nt[nid + '.v']) + '</text>';
    h += '<text x="' + p.x + '" y="' + (p.y + r + 15) + '" text-anchor="middle" font-size="12" font-weight="650" fill="var(--fg)">' + esc(title) + '</text>';
    h += '<text x="' + p.x + '" y="' + (p.y + r + 29) + '" text-anchor="middle" font-size="10.5" fill="var(--muted)" data-n="' + esc(nid) + '.s">' + esc(nt[nid + '.s'] || '') + '</text>';
    return h + '</g>';
  }};
  if (d.has_pv) nodesHtml += node('pv', nodes.pv, R, FLOW_COL.pv, '☀️', 'PV');
  if (d.has_battery) nodesHtml += node('bat', nodes.battery, R, FLOW_COL.battery, '🔋', t('web.co2.src_battery', 'Battery'));
  if (!bare) nodesHtml += node('grid', nodes.grid, R, (K.grid || 0) > (S.grid || 0) ? FLOW_COL.export : FLOW_COL.grid, '🔌', t('web.co2.src_grid', 'Grid'), d.has_grid_meter || !d.has_supply ? 1 : 0.35);
  // House with autarky ring
  const aut = H.autarky_pct != null ? Math.max(0, Math.min(100, H.autarky_pct)) : null;
  nodesHtml += '<circle cx="' + house.x + '" cy="' + house.y + '" r="' + RH + '" fill="' + FLOW_COL.house + '" fill-opacity="0.12" stroke="var(--border)" stroke-width="6"/>';
  if (aut != null) {{
    const circ = 2 * Math.PI * RH;
    nodesHtml += '<circle data-n="ring" data-circ="' + circ.toFixed(3) + '" cx="' + house.x + '" cy="' + house.y + '" r="' + RH + '" fill="none" stroke="' + FLOW_COL.battery + '" stroke-width="6" stroke-linecap="round" stroke-dasharray="' + (circ * aut / 100).toFixed(1) + ' ' + circ.toFixed(1) + '" transform="rotate(-90 ' + house.x + ' ' + house.y + ')"/>';
  }}
  nodesHtml += '<text x="' + house.x + '" y="' + (house.y - 16) + '" text-anchor="middle" font-size="26">🏠</text>';
  nodesHtml += '<text x="' + house.x + '" y="' + (house.y + 10) + '" text-anchor="middle" font-size="15" font-weight="800" fill="var(--fg)" data-n="house.v">' + esc(nt['house.v']) + '</text>';
  nodesHtml += '<text x="' + house.x + '" y="' + (house.y + 27) + '" text-anchor="middle" font-size="10.5" fill="var(--muted)" data-n="house.s">' + esc(nt['house.s']) + '</text>';
  cons.forEach(function(c) {{
    const _lim = (narrow && many) ? 11 : 14;
    nodesHtml += node('c.' + c.key, {{x: c._x, y: c._y}}, R * 0.85, c.role === 'tenant' ? FLOW_COL.tenant : FLOW_COL.owner, c.role === 'tenant' ? '👤' : '🏡', c.name.length > _lim ? c.name.slice(0, _lim - 1) + '…' : c.name, 1, (narrow && many) ? 10 : 12);
  }});
  let svg = '<svg id="flow-svg" viewBox="0 0 ' + W + ' ' + HH + '" width="100%" style="display:block;max-height:' + (narrow ? 900 : 640) + 'px;font-family:inherit">' + defs + paths + dots + nodesHtml + '</svg>';
  wrap.innerHTML = svg;
}}
/* ──────────────────────────────────────────────
   UTILITIES
────────────────────────────────────────────── */
function esc(s) {{
  if (s === null || s === undefined) return '';
  return String(s)
    .replace(/&/g,'&amp;')
    .replace(/</g,'&lt;')
    .replace(/>/g,'&gt;')
    .replace(/"/g,'&quot;');
}}

/* ──────────────────────────────────────────────
   BOOT
────────────────────────────────────────────── */
_loadLsSettings();

  /* ── Smart Schedule ── */
  window._ssDuration = 3;
  async function loadSmartSched() {{
    const el = document.getElementById('ss-content');
    _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
    try {{
      const r = await fetch(seaUrl('/api/smart_schedule?duration=') + window._ssDuration);
      if (!r.ok) throw new Error(r.status);
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      renderSmartSched(d.data, el);
    }} catch(e) {{
      el.innerHTML = '<p class="error-msg">' + t('web.error_label', 'Error') + ': ' + _friendlyErr(e) + '</p>';
    }}
  }}
  function _ssFmtDateTime(ts) {{
    const d = new Date(ts*1000);
    const now = new Date();
    const today = new Date(now.getFullYear(), now.getMonth(), now.getDate());
    const tomorrow = new Date(today.getTime() + 86400000);
    const dayStart = new Date(d.getFullYear(), d.getMonth(), d.getDate());
    const wday = d.toLocaleDateString(document.documentElement.lang || 'de', {{weekday:'long'}});
    const dateStr = seaFmt.date(d);
    const timeStr = seaFmt.time(d);
    let prefix = wday + ', ' + dateStr;
    if (dayStart.getTime() === today.getTime()) prefix = t('web.sched.today','Today · {day}', {{day: wday}});
    else if (dayStart.getTime() === tomorrow.getTime()) prefix = t('web.sched.tomorrow','Tomorrow · {day}', {{day: wday}});
    return {{ prefix: prefix, date: dateStr, time: timeStr }};
  }}
  function renderSmartSched(data, el) {{
    const durOpts = [1,2,3,4,6,8];
    let durSel = '<div style="display:flex;align-items:center;gap:8px;margin-bottom:10px;flex-wrap:wrap">' +
      '<span style="font-size:12px;color:var(--muted)">' + t('smart_sched.duration', 'Duration:') + '</span>';
    durOpts.forEach(function(h){{
      const active = h === Number(window._ssDuration);
      durSel += '<button onclick="window._ssDuration=' + h + ';loadSmartSched()" style="padding:4px 10px;border-radius:6px;border:1px solid ' + (active?'#ff9800':'var(--border)') + ';background:' + (active?'#ff9800':'transparent') + ';color:' + (active?'#fff':'var(--fg)') + ';cursor:pointer;font-size:12px;font-weight:' + (active?'600':'400') + '">' + h + ' h</button>';
    }});
    durSel += '</div>';

    const blocks = data.blocks || [];
    if (!blocks.length) {{
      el.innerHTML = durSel + '<div class="card" style="padding:14px"><p class="info-msg">' + t('web.sched.no_spot','No spot price data for the next 24h. Enable spot prices in settings or wait for data to be fetched.') + '</p></div>';
      return;
    }}
    const fixed = data.fixed_ct || 0;
    const avg24 = data.avg_24h_ct || 0;
    const cheap = data.cheapest_hour_ct || 0;
    const exp = data.most_expensive_hour_ct || 0;

    // Context card – what does this tab do?
    let html = durSel;
    html += '<div class="card" style="margin-bottom:10px;padding:12px;background:linear-gradient(135deg,rgba(255,152,0,0.08),rgba(255,152,0,0.02));border-left:3px solid #ff9800">' +
      '<div style="font-size:13px;font-weight:650;color:#ff9800;margin-bottom:4px">' + t('web.sched.ctx_title','⏱ Cheapest time windows in the next 24h') + '</div>' +
      '<div style="font-size:12px;color:var(--muted);line-height:1.5">' + t('web.sched.ctx_body','Start your <b>energy-hungry appliances</b> (washing machine, dishwasher, dryer, EV, heat pump) during one of the windows below — that is when spot power is cheapest. Savings are compared to your fixed price.') + '</div>' +
      '</div>';

    // 24h context tiles
    html += '<div class="metric-grid" style="margin-bottom:10px">' +
      metricCardHtml(t('web.sched.avg24','Ø 24h spot'), avg24.nf(1) + '\u202fct/kWh', t('web.sched.average','Average')) +
      metricCardHtml(t('plots.dynprice.fixed','Fixed price'), fixed.nf(1) + '\u202fct/kWh', t('web.sched.your_tariff','Your tariff')) +
      metricCardHtml(t('web.sched.cheapest_hour','Cheapest hour'), cheap.nf(1) + '\u202fct/kWh', '') +
      metricCardHtml(t('web.sched.expensive_hour','Most expensive hour'), exp.nf(1) + '\u202fct/kWh', '') +
      '</div>';

    // Top-3 blocks
    blocks.forEach(function(b, idx) {{
      const st = _ssFmtDateTime(b.start_ts);
      const en = _ssFmtDateTime(b.end_ts);
      const saveCtKwh = b.savings_vs_fixed_ct_per_kwh || 0;
      const saveTotalCt = saveCtKwh * (b.block_hours || 1); // ct saved per kWh × duration (rough multiplier)
      const saveColor = saveCtKwh > 0 ? '#4caf50' : (saveCtKwh < 0 ? '#e53935' : 'var(--muted)');
      const rank = idx === 0 ? '🥇' : (idx === 1 ? '🥈' : '🥉');
      const borderColor = idx === 0 ? '#ff9800' : 'var(--border)';
      const borderWidth = idx === 0 ? '2px' : '1px';
      const vsFixedText = saveCtKwh > 0
        ? _nbShort(t('web.sched.save_vs_fixed','Save {v} vs. fixed price', {{v: '<b style="color:#4caf50">' + saveCtKwh.nf(1) + '\u202fct/kWh</b>'}}))
        : (saveCtKwh < 0 ? t('web.sched.more_than_fixed','{v} more than fixed price', {{v: '<b style="color:#e53935">' + Math.abs(saveCtKwh).nf(1) + '\u202fct/kWh</b>'}}) : t('web.sched.same_as_fixed','Same price as fixed tariff'));

      html += '<div class="card" style="margin-bottom:8px;border:' + borderWidth + ' solid ' + borderColor + ';padding:12px">' +
        '<div style="display:flex;justify-content:space-between;align-items:start;flex-wrap:wrap;gap:10px">' +
        '<div style="flex:1;min-width:200px">' +
          '<div style="font-size:18px;font-weight:700">' + rank + ' ' + st.time + ' – ' + en.time + '</div>' +
          '<div style="font-size:12px;color:var(--muted);margin-top:2px">' + st.prefix + ' · ' + t('web.sched.window_h','{h} h window', {{h: b.block_hours}}) + '</div>' +
          '<div style="font-size:12px;margin-top:6px">' + vsFixedText + '</div>' +
        '</div>' +
        '<div style="text-align:right;min-width:120px">' +
          '<div style="font-size:22px;font-weight:700;color:' + saveColor + '">' + b.avg_price_ct.nf(1) + '</div>' +
          '<div style="font-size:10px;color:var(--muted);text-transform:uppercase;letter-spacing:0.5px">ct/kWh Ø</div>' +
        '</div>' +
        '</div>' +
        '<div style="margin-top:10px;padding-top:8px;border-top:1px dashed var(--border);font-size:11px;color:var(--muted)">' +
          _nbShort(t('web.sched.example','💡 At 2 kWh usage (e.g. washing machine): {saving} vs. fixed price · {total} total', {{
            saving: '<b style="color:' + saveColor + '">' + (saveCtKwh >= 0 ? '-' : '+') + Math.abs(saveCtKwh * 2).nf(0) + '\u202fct</b>',
            total: '<b>' + (b.avg_price_ct * 2).nf(0) + '\u202fct</b>'}})) +
        '</div>' +
        '</div>';
    }});

    // Footer hint
    html += '<div style="margin-top:10px;font-size:11px;color:var(--muted);text-align:center;line-height:1.5">' +
      t('web.sched.footer','Prices incl. grid fee, electricity tax, CHP/§19/offshore surcharges, supplier margin and VAT from your spot-price settings. Zone: {zone} · Updated hourly.', {{zone: (data.zone || '?')}}) +
      '</div>';

    el.innerHTML = html;
  }}

  /* ── EV Log ── */
  let _evWindowDays = 7;               // only the week preset is still a rolling window
  let _evPreset = 'month_now';         // '' = the user's own From/To range
  let _evStart = '';
  let _evEnd = '';
  function _evIso(d) {{
    return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') +
           '-' + String(d.getDate()).padStart(2, '0');
  }}
  // Month presets are WHOLE calendar months and never reach into the running
  // one — "letzter Monat" means the month before this one, not the last 30
  // days. `new Date(y, m, 0)` is day 0 of the following month, i.e. the last
  // day of month m-1; same construction the tenants tab uses for its invoice
  // periods (_tenantsLastFullPeriod), so both agree on what a full month is.
  function _evPresetRange(name) {{
    const now = new Date();
    const y = now.getFullYear(), m = now.getMonth();
    const letzterVollerMonat = new Date(y, m, 0);
    if (name === 'month_now')  return {{ start: _evIso(new Date(y, m, 1)),     end: _evIso(now) }};
    if (name === 'month_prev') return {{ start: _evIso(new Date(y, m - 1, 1)), end: _evIso(letzterVollerMonat) }};
    if (name === 'm3')         return {{ start: _evIso(new Date(y, m - 3, 1)), end: _evIso(letzterVollerMonat) }};
    if (name === 'm6')         return {{ start: _evIso(new Date(y, m - 6, 1)), end: _evIso(letzterVollerMonat) }};
    return null;                       // 'week' rolls, '' is the custom range
  }}
  function _evQuery() {{
    if (_evPreset === 'week') return 'days=' + _evWindowDays;
    const r = _evPreset ? _evPresetRange(_evPreset) : null;
    const a = r ? r.start : _evStart, b = r ? r.end : _evEnd;
    return (a && b)
      ? ('start=' + encodeURIComponent(a) + '&end=' + encodeURIComponent(b))
      : ('days=' + _evWindowDays);
  }}
  // Name the period the way a person would: a whole month is "September 2026",
  // a run of whole months "June – August 2026". Falls back to the two dates.
  function _evPeriodLabel(data) {{
    const a = data.window_start, b = data.window_end;
    if (!a || !b) {{
      return t('web.ev.last_n_days', 'last {{n}} days', {{n: data.window_days || _evWindowDays}});
    }}
    const da = new Date(a + 'T00:00:00'), db = new Date(b + 'T00:00:00');
    const istMonatsanfang = da.getDate() === 1;
    const istMonatsende = db.getDate() === new Date(db.getFullYear(), db.getMonth() + 1, 0).getDate();
    if (istMonatsanfang && istMonatsende) {{
      try {{
        const opt = {{ month: 'long', year: 'numeric' }};
        const sa = da.toLocaleDateString(_locale(), opt);
        const sb = db.toLocaleDateString(_locale(), opt);
        return (sa === sb) ? sa : (sa + ' – ' + sb);
      }} catch (e) {{}}
    }}
    return a + ' – ' + b;
  }}
  function evExportCsv(per) {{
    window.location.href = seaUrl('/api/ev_export.csv?') + _evQuery() + '&per=' + per;
  }}
  async function loadEvLog() {{
    const el = document.getElementById('ev-content');
    _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
    try {{
      const r = await fetch(seaUrl('/api/ev_sessions?') + _evQuery());
      if (!r.ok) throw new Error(r.status);
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      if (!_tabSkipRender('ev_log', el, d.data)) renderEvLog(d.data, el);
    }} catch(e) {{
      el.innerHTML = '<p class="error-msg">' + t('web.error_label', 'Error') + ': ' + _friendlyErr(e) + '</p>';
    }}
  }}
  window.evSetPreset = function(name, btn) {{
    _evPreset = name;
    _evStart = ''; _evEnd = '';          // a preset always leaves the custom range
    const bar = btn && btn.parentElement;
    if (bar) bar.querySelectorAll('button').forEach(function(b) {{ b.classList.toggle('active', b === btn); }});
    const row = document.getElementById('ev-custom-row');
    if (row) row.style.display = 'none';
    loadEvLog();
  }};
  // Show/hide the From/To row. Kept in the DOM (not re-rendered) so the two
  // date fields never lose what the user has typed while the tab reloads.
  window.evToggleCustom = function(btn) {{
    const row = document.getElementById('ev-custom-row');
    if (!row) return;
    const auf = row.style.display === 'none' || !row.style.display;
    row.style.display = auf ? 'flex' : 'none';
    if (btn) btn.classList.toggle('active', auf && !!(_evStart && _evEnd));
  }};
  window.evApplyCustom = function() {{
    const a = document.getElementById('ev-cust-from');
    const b = document.getElementById('ev-cust-to');
    if (!a || !b || !a.value || !b.value) return;
    if (a.value > b.value) {{ const h = a.value; a.value = b.value; b.value = h; }}
    _evStart = a.value; _evEnd = b.value;
    _evPreset = '';                      // von jetzt an gilt der eigene Zeitraum
    loadEvLog();
  }};
  function _evHeatmap(sessions, days, endeIso) {{
    // Am ENDE des gewaehlten Zeitraums verankern, nicht an heute: mit
    // Kalendermonaten kann das Fenster komplett in der Vergangenheit liegen,
    // und ein von heute rueckwaerts gezaehltes Gitter waere dann leer.
    const today = endeIso ? new Date(endeIso + 'T00:00:00') : new Date();
    today.setHours(0,0,0,0);
    const byDay = {{}};
    let maxKwh = 0;
    sessions.forEach(function(se) {{
      const d = new Date(se.start_ts*1000); d.setHours(0,0,0,0);
      const k = d.getTime();
      byDay[k] = (byDay[k] || 0) + se.energy_kwh;
      if (byDay[k] > maxKwh) maxKwh = byDay[k];
    }});
    const cells = [];
    for (let i = days - 1; i >= 0; i--) {{
      const d = new Date(today.getTime() - i*86400000);
      const k = d.getTime();
      const kwh = byDay[k] || 0;
      const ratio = maxKwh > 0 ? Math.min(1, kwh / maxKwh) : 0;
      const bg = kwh > 0
        ? 'rgba(76,175,80,' + (0.18 + ratio*0.72).toFixed(2) + ')'
        : 'rgba(255,255,255,0.04)';
      // _locale(): die Sprache der SEITE, nicht die des Browsers — im EV-Tab
      // schon einmal auseinandergelaufen (zwei Uhrzeitformate in einer Karte).
      const lbl = d.toLocaleDateString(_locale(), {{day:'2-digit', month:'2-digit'}}) + ': ' + kwh.nf(1) + '\u202fkWh';
      cells.push('<div title="' + esc(lbl) + '" style="aspect-ratio:1;border-radius:4px;background:' + bg + ';border:1px solid var(--border)"></div>');
    }}
    return '<div style="display:grid;grid-template-columns:repeat(' + Math.min(days, 30) + ',1fr);gap:3px">' + cells.join('') + '</div>';
  }}
  function _evMonthlyBars(monthlyKwh, priceEurKwh) {{
    if (!monthlyKwh || !monthlyKwh.length) return '';
    const maxKwh = Math.max.apply(null, monthlyKwh.map(function(m){{ return m.kwh; }}).concat([1]));
    const W = 800, H = 240;
    const padL = 40, padR = 8, padT = 28, padB = 34;
    const innerW = W - padL - padR;
    const innerH = H - padT - padB;
    const n = monthlyKwh.length;
    const barW = innerW / n;
    const monthAbbr = [0,1,2,3,4,5,6,7,8,9,10,11].map(function(i) {{ return _monthName(i, 'short').replace(/\\.$/, ''); }});
    let svg = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" preserveAspectRatio="xMidYMid meet" style="display:block">';
    svg += '<defs><linearGradient id="evbar-grad" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#66bb6a"/><stop offset="100%" stop-color="#2e7d32"/></linearGradient></defs>';
    [0, 0.25, 0.5, 0.75, 1].forEach(function(f) {{
      const v = f * maxKwh;
      const y = padT + innerH - f * innerH;
      svg += '<line x1="' + padL + '" y1="' + y + '" x2="' + (W - padR) + '" y2="' + y + '" stroke="var(--border)" stroke-width="0.5" opacity="0.4"/>';
      svg += '<text x="' + (padL - 4) + '" y="' + (y + 3) + '" font-size="9" text-anchor="end" fill="var(--muted)">' + (v >= 100 ? v.nf(0) : v.nf(1)) + '</text>';
    }});
    monthlyKwh.forEach(function(item, i) {{
      const x = padL + i * barW;
      const w = Math.max(2, barW * 0.7);
      const dx = (barW - w) / 2;
      const h = item.kwh > 0 ? (item.kwh / maxKwh) * innerH : 0;
      const y = padT + innerH - h;
      const isEmpty = item.kwh === 0;
      const tipKwh = item.month + ': ' + item.kwh.nf(1) + '\u202fkWh' + (item.cost != null ? ' · ' + item.cost.nf(2) + '\u202f€' : '');
      if (isEmpty) {{
        svg += '<rect x="' + (x + dx) + '" y="' + (padT + innerH - 1) + '" width="' + w + '" height="2" fill="var(--border)" opacity="0.5"><title>' + esc(item.month + ': ' + t('web.ev.monthly_no_data', 'no charging')) + '</title></rect>';
      }} else {{
        svg += '<rect x="' + (x + dx) + '" y="' + y + '" width="' + w + '" height="' + h + '" fill="url(#evbar-grad)" rx="2"><title>' + esc(tipKwh) + '</title></rect>';
        // kWh value label: above the bar when there is headroom, otherwise
        // inside the top of the bar (white) so tall bars are still labelled.
        if (h > 4) {{
          const hasHeadroom = y > padT + 10;
          const labelY = hasHeadroom ? (y - 4) : (y + 11);
          const labelFill = hasHeadroom ? 'var(--text)' : '#fff';
          svg += '<text x="' + (x + barW/2) + '" y="' + labelY + '" font-size="9" text-anchor="middle" fill="' + labelFill + '" font-weight="600">' + item.kwh.nf(item.kwh >= 100 ? 0 : 1) + '</text>';
        }}
      }}
      const ym = item.month.split('-');
      const mIdx = parseInt(ym[1], 10) - 1;
      if (n <= 6 || i === 0 || i === n - 1 || mIdx === 0 || (n - 1 - i) % 3 === 0) {{
        const label = monthAbbr[mIdx];
        const yearTag = mIdx === 0 ? " '" + ym[0].substring(2) : '';
        svg += '<text x="' + (x + barW/2) + '" y="' + (H - padB + 14) + '" font-size="9" text-anchor="middle" fill="var(--muted)">' + label + yearTag + '</text>';
      }}
    }});
    svg += '</svg>';
    const total = monthlyKwh.reduce(function(s, m){{ return s + m.kwh; }}, 0);
    const totalCost = monthlyKwh.reduce(function(s, m){{ return s + (m.cost || 0); }}, 0);
    const filled = monthlyKwh.filter(function(m){{ return m.kwh > 0; }}).length;
    return svg + '<div style="display:flex;justify-content:space-between;align-items:baseline;margin-top:6px;font-size:11px;color:var(--muted)">' +
      '<span>' + t('web.ev.monthly_filled', '{{n}} months with charging', {{n: filled}}) + '</span>' +
      '<span><b style="color:var(--text)">' + total.nf(1) + '\u202fkWh</b>' +
        (totalCost > 0 ? ' · <b style="color:var(--text)">' + totalCost.nf(2) + '\u202f€</b>' : '') +
        ' ' + t('web.ev.monthly_total_suffix', 'total') +
      '</span>' +
    '</div>';
  }}
  function _evSourceStackedBar(sol, bat, grid) {{
    const tot = sol + bat + grid;
    if (tot <= 0) return '';
    const seg = function(v, c, label) {{
      if (v <= 0) return '';
      return '<div title="' + esc(label + ' ' + v.nf(2) + '\u202fkWh') +
        '" style="height:100%;width:' + (v/tot*100).toFixed(2) + '%;background:' + c + '"></div>';
    }};
    return '<div style="margin-top:4px;height:10px;border-radius:5px;overflow:hidden;display:flex;background:var(--border)">' +
      seg(sol, EV_SRC.solar, t('web.ev.src_solar','Solar')) +
      seg(bat, EV_SRC.battery, t('web.ev.src_battery','Battery')) +
      seg(grid, EV_SRC.grid, t('web.ev.src_grid','Grid')) +
      '</div>';
  }}
  /* ── Where a charge's energy came from ─────────────────────────────────
     Colours follow the ones the app already uses: the solar yellow of the
     generation mix, the battery tab's green, and its red for what had to be
     bought. Anything not attributed keeps the old neutral green bar — a charge
     nobody measured must not look like free sunshine. */
  const EV_SRC = {{solar:'#fdd835', battery:'#22c55e', grid:'#ef4444'}};
  function _evSourceParts(x) {{
    if (!x || x.cost_model !== 'source') return null;
    const sk = +x.solar_kwh || 0, bk = +x.battery_kwh || 0, gk = +x.grid_kwh || 0;
    const tot = sk + bk + gk;
    if (tot <= 0) return null;
    return {{s: sk/tot, b: bk/tot, g: gk/tot, sk: sk, bk: bk, gk: gk}};
  }}
  function _evEnergyBar(x, fillPct) {{
    const p = _evSourceParts(x);
    let inner;
    if (!p) {{
      inner = '<div style="height:100%;width:100%;background:linear-gradient(90deg,#4caf50,#81c784)"></div>';
    }} else {{
      const seg = function(f, c, label) {{
        if (f <= 0.0005) return '';
        return '<div title="' + esc(label) + '" style="height:100%;width:' +
          (f*100).toFixed(2) + '%;background:' + c + '"></div>';
      }};
      inner = seg(p.s, EV_SRC.solar, t('web.ev.src_solar','Solar') + ' ' + p.sk.nf(2) + '\u202fkWh') +
              seg(p.b, EV_SRC.battery, t('web.ev.src_battery','Battery') + ' ' + p.bk.nf(2) + '\u202fkWh') +
              seg(p.g, EV_SRC.grid, t('web.ev.src_grid','Grid') + ' ' + p.gk.nf(2) + '\u202fkWh');
    }}
    return '<div style="margin-top:8px;height:5px;background:var(--border);border-radius:3px;overflow:hidden">' +
      '<div style="height:100%;width:' + fillPct.toFixed(1) + '%;display:flex;border-radius:3px;overflow:hidden">' +
      inner + '</div></div>';
  }}
  /* One chip: the colour of the bar segment, then what it is, then how much.
     Same shape the NILM and cost donuts use for their legends — a 10 px round
     dot in the series colour followed by the name. The name is not optional:
     a yellow/green/red bar with only ☀/■/⚡ next to it says nothing, and red
     against green is exactly the pair a colour-blind reader cannot separate. */
  function _evChip(col, label, value, title) {{
    return '<span style="font-size:11px;display:flex;align-items:center;gap:4px;white-space:nowrap"' +
      (title ? ' title="' + esc(title) + '"' : '') + '>' +
      '<span style="width:10px;height:10px;border-radius:50%;background:' + col +
        ';display:inline-block;flex:none"></span>' + esc(label) +
      (value ? ' <span style="color:var(--muted)">' + esc(value) + '</span>' : '') +
    '</span>';
  }}
  function _evLegendRow(parts, style) {{
    const chips = parts.filter(Boolean).map(function(p) {{ return _evChip(p[0], p[1], p[2], p[3]); }});
    if (!chips.length) return '';
    return '<div style="display:flex;flex-wrap:wrap;gap:4px 12px;align-items:center;' +
      (style || '') + '">' + chips.join('') + '</div>';
  }}
  /* The full key, shown once above the list so every little bar below it can
     be read — and repeated under the overview bar, because that is the other
     place a coloured bar appears. */
  function _evSourceKey(style) {{
    return _evLegendRow([[EV_SRC.solar, t('web.ev.src_solar','Solar'), ''],
                         [EV_SRC.battery, t('web.ev.src_battery','Battery'), ''],
                         [EV_SRC.grid, t('web.ev.src_grid','Grid'), '']], style);
  }}
  function _evSourceLine(x) {{
    const p = _evSourceParts(x);
    if (!p) return '';
    const bit = function(f, kwh, c, label) {{
      if (f <= 0.0005) return null;
      // Percent on screen, kWh in the tooltip: three "67 % · 19.38 kWh" chips
      // wrap to three lines on a phone, and the kWh follow from the charge's
      // own total anyway. The overview card carries the kWh per source.
      return [c, label, Math.round(f*100) + '%', label + ' ' + kwh.nf(2) + '\u202fkWh'];
    }};
    return _evLegendRow([bit(p.s, p.sk, EV_SRC.solar, t('web.ev.src_solar','Solar')),
                         bit(p.b, p.bk, EV_SRC.battery, t('web.ev.src_battery','Battery')),
                         bit(p.g, p.gk, EV_SRC.grid, t('web.ev.src_grid','Grid'))],
                        'margin-top:7px;color:var(--fg)');
  }}
  /* A charge is "surplus" when almost nothing was bought for it. The threshold
     is deliberately not 0 %: a wallbox ramps and the house blinks, so a real
     surplus charge still buys a few hundred watt-hours at the edges. */
  function _evIsSurplus(x) {{
    const p = _evSourceParts(x);
    return !!p && p.g <= 0.10;
  }}
  function _evSurplusBadge(x) {{
    if (!_evIsSurplus(x)) return '';
    const p = _evSourceParts(x);
    const lbl = p.g <= 0.0005 ? t('web.ev.surplus_full','Surplus charge')
                              : t('web.ev.surplus_mostly','Mostly surplus');
    return '<span style="font-size:10px;font-weight:600;color:#b58900;background:rgba(253,216,53,0.18);' +
      'padding:1px 6px;border-radius:10px;margin-left:4px" title="' +
      esc(t('web.ev.surplus_hint','Charged from your own PV and battery — only the grid share costs money')) +
      '">\u2600 ' + esc(lbl) + '</span>';
  }}
  /* ── The charge curve, coloured by what fed the car ────────────────────
     Click a charge to unfold it. The area under the wallbox curve is stacked
     sun / battery / grid at every minute, so "when was there grid draw" is a
     glance rather than a calculation — including the very common case of all
     three at once.

     The open panels are kept in a module-level set, not in the DOM: the tab
     refreshes on a timer, and a repaint that closed the panel the user is
     reading would be worse than no panel at all. */
  const _evOpen = new Set();
  const _evCurves = {{}};        // id -> payload, so a repaint redraws instantly

  function _evCurveBox(id) {{
    return document.getElementById('evc-' + id);
  }}
  async function evToggleCurve(id, start, end) {{
    const box = _evCurveBox(id);
    if (!box) return;
    if (_evOpen.has(id)) {{
      _evOpen.delete(id); box.innerHTML = ''; box.style.display = 'none'; return;
    }}
    _evOpen.add(id);
    box.style.display = 'block';
    if (_evCurves[id]) {{ _evDrawCurve(id); return; }}
    box.innerHTML = '<div style="font-size:11px;color:var(--muted);padding:8px 0">' +
      esc(t('web.ev.curve_loading', 'Loading charge curve…')) + '</div>';
    try {{
      const r = await fetch(seaUrl('/api/ev_charge_curve?start=') + start + '&end=' + end);
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      _evCurves[id] = d.data;
      _evDrawCurve(id);
    }} catch (e) {{
      box.innerHTML = '<div style="font-size:11px;color:var(--muted);padding:8px 0">' +
        esc(t('web.ev.curve_failed', 'The charge curve could not be loaded.')) + '</div>';
    }}
  }}

  function _evFmtMin(sec) {{
    const m = Math.round((sec || 0) / 60);
    return _fmtMinutes(m);
  }}

  function _evDrawCurve(id) {{
    const box = _evCurveBox(id), d = _evCurves[id];
    if (!box || !d) return;
    if (!d.available || !d.ts || d.ts.length < 2) {{
      box.innerHTML = '<div style="font-size:11px;color:var(--muted);padding:8px 0">' +
        esc(t('web.ev.curve_none', 'No source measurement covers this charge.')) + '</div>';
      return;
    }}
    const sec = d.seconds || {{}};
    const kwh = d.kwh || {{}};
    // How MUCH each source delivered — the number the reader came for; how
    // long it flowed stays in the tooltip. The three add up to the charge the
    // same way the price does (pro-rata on the shared bus).
    // Three houses, three headings. A house with no PV and no battery gets the
    // whole curve in grid red \u2014 that is its truth, not a fallback \u2014 and its
    // legend must not name two sources it does not have. A house that HAS
    // generation but no attribution for this window gets the course of the
    // charge and is told plainly that the colours are missing, not zero.
    const nurNetz = d.split === 'grid_only', ohneSplit = d.split === 'unknown';
    const _kv = function(k) {{ return (kwh[k] != null ? (+kwh[k]).nf(2) + '\u202fkWh' : _evFmtMin(sec[k])); }};
    const _tt = function(label, k) {{ return label + ' \u00b7 ' + _evFmtMin(sec[k]); }};
    const runs = ohneSplit ? '' : _evLegendRow(
      nurNetz
        ? [[EV_SRC.grid, t('web.ev.src_grid','Grid'), _kv('grid'), _tt(t('web.ev.src_grid','Grid'), 'grid')]]
        : [[EV_SRC.solar, t('web.ev.src_solar','Solar'), _kv('solar'), _tt(t('web.ev.src_solar','Solar'), 'solar')],
           [EV_SRC.battery, t('web.ev.src_battery','Battery'), _kv('battery'), _tt(t('web.ev.src_battery','Battery'), 'battery')],
           [EV_SRC.grid, t('web.ev.src_grid','Grid'), _kv('grid'), _tt(t('web.ev.src_grid','Grid'), 'grid')]],
      'margin-top:6px');
    const kopf = nurNetz
      ? esc(t('web.ev.curve_title_grid', 'Charge curve \u2014 all from the grid'))
        + ' \u00b7 ' + esc(t('web.ev.curve_grid_note',
                          'no PV or battery meter set up here'))
      : (ohneSplit
        ? esc(t('web.ev.curve_title_plain', 'Charge curve')) + ' \u00b7 ' +
          esc(t('web.ev.curve_split_unknown',
                'the course is measured, the sources behind it are not'))
        : esc(t('web.ev.curve_title', 'Charge curve by source')) + ' \u00b7 ' +
          esc(t('web.ev.curve_delivered', 'what each source delivered \u2014 of {{t}} in {{d}}',
                  {{t: (kwh.total != null ? (+kwh.total).nf(2) + '\u202fkWh' : '?'), d: _evFmtMin(sec.total)}})));
    box.innerHTML =
      '<div style="font-size:11px;color:var(--muted);margin:2px 0 4px">' +
        kopf +
      '</div>' +
      '<canvas id="evcv-' + esc(id) + '" style="width:100%;height:150px;display:block"></canvas>' +
      '<div id="evct-' + esc(id) + '" style="font-size:11px;color:var(--muted);min-height:15px;margin-top:2px"></div>' +
      runs;
    _evPaintCurve(id);
  }}

  function _evPaintCurve(id, hoverX) {{
    const d = _evCurves[id];
    const cv = document.getElementById('evcv-' + id);
    if (!cv || !d) return;
    const dpr = window.devicePixelRatio || 1;
    const rect = cv.getBoundingClientRect();
    // A pane still hidden measures 0×0; painting then throws and kills the rest
    // of the render (same trap the cost donut documents).
    if (!(rect.width > 0 && rect.height > 0)) return;
    cv.width = rect.width * dpr; cv.height = rect.height * dpr;
    const ctx = cv.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const W = rect.width, H = rect.height, PR = 6, PT = 8, PB = 16;
    ctx.clearRect(0, 0, W, H);

    const ts = d.ts, n = ts.length;
    const peak = Math.max.apply(null, d.load_w) || 1;
    const yMax = peak * 1.08;

    const ACHSENSCHRIFT = '9px system-ui,sans-serif';
    const _kwLabel = function(v) {{ return (v/1000).nf(1) + '\u202fkW'; }};
    // The left gutter is MEASURED, not assumed. A fixed 34 px fit "9.9 kW" and
    // cut the leading digit off "11.8 kW" — the axis then read 1.8 kW for a
    // charge that pulled eleven, which is worse than no axis at all. Measured
    // with the font the labels are actually drawn in, not a guessed average.
    ctx.font = ACHSENSCHRIFT;
    let _breit = 0;
    for (let k = 0; k <= 3; k++) {{
      const m = ctx.measureText ? ctx.measureText(_kwLabel(yMax * k / 3)) : null;
      if (m && m.width) _breit = Math.max(_breit, m.width);
    }}
    const PL = Math.max(34, Math.ceil(_breit) + 9);
    const iw = W - PL - PR, ih = H - PT - PB;
    const x = function(i) {{ return PL + (ts[i]-ts[0]) / Math.max(1, ts[n-1]-ts[0]) * iw; }};
    const y = function(v) {{ return PT + ih - (v / yMax) * ih; }};

    const css = getComputedStyle(document.body);
    const grid = (css.getPropertyValue('--border') || '#ddd').trim() || '#ddd';
    const muted = (css.getPropertyValue('--muted') || '#888').trim() || '#888';

    // Grid + kW labels
    ctx.strokeStyle = grid; ctx.fillStyle = muted;
    ctx.font = ACHSENSCHRIFT; ctx.textAlign = 'right'; ctx.lineWidth = 1;
    for (let k = 0; k <= 3; k++) {{
      const v = yMax * k / 3, yy = Math.round(y(v)) + 0.5;
      ctx.globalAlpha = 0.5; ctx.beginPath();
      ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.globalAlpha = 1;
      ctx.fillText(_kwLabel(v), PL - 4, yy + 3);
    }}

    // Stacked bands, sun at the bottom: the free part carries the curve and the
    // bought part sits visibly on top of it.
    const bands = [[d.solar_w, EV_SRC.solar], [d.battery_w, EV_SRC.battery],
                   [d.grid_w, EV_SRC.grid]];
    const base = new Float64Array(n);
    bands.forEach(function(b) {{
      const arr = b[0];
      // A band that is zero everywhere is not drawn at all. It used to be
      // filled with zero height — invisible, but it put a colour on the canvas
      // for a source this house may not even have.
      if (!arr || !arr.some(function(v) {{ return v > 0; }})) return;
      ctx.fillStyle = b[1]; ctx.globalAlpha = 0.85;
      ctx.beginPath();
      for (let i = 0; i < n; i++) ctx.lineTo(x(i), y(base[i] + (arr[i]||0)));
      for (let i = n - 1; i >= 0; i--) ctx.lineTo(x(i), y(base[i]));
      ctx.closePath(); ctx.fill(); ctx.globalAlpha = 1;
      for (let i = 0; i < n; i++) base[i] += (arr[i]||0);
    }});

    // The measured wallbox curve on top — the bands must meet it everywhere.
    ctx.strokeStyle = muted; ctx.lineWidth = 1.2; ctx.globalAlpha = 0.85;
    ctx.beginPath();
    for (let i = 0; i < n; i++) ctx.lineTo(x(i), y(d.load_w[i]));
    ctx.stroke(); ctx.globalAlpha = 1;

    // Stretches no supply meter saw: hatched, never coloured.
    if (d.measured) {{
      ctx.fillStyle = muted; ctx.globalAlpha = 0.12;
      for (let i = 0; i < n; i++) if (!d.measured[i]) {{
        const x0 = x(i), x1 = (i+1 < n ? x(i+1) : x0 + 1);
        ctx.fillRect(x0, PT, Math.max(1, x1-x0), ih);
      }}
      ctx.globalAlpha = 1;
    }}

    // Time axis: first and last stamp.
    ctx.fillStyle = muted; ctx.font = '9px system-ui,sans-serif';
    const hhmm = function(tsec) {{
      return new Date(tsec*1000).toLocaleTimeString(_locale(),
        {{hour:'2-digit', minute:'2-digit'}});
    }};
    ctx.textAlign = 'left';  ctx.fillText(hhmm(ts[0]), PL, H - 4);
    ctx.textAlign = 'right'; ctx.fillText(hhmm(ts[n-1]), W - PR, H - 4);

    if (hoverX != null) {{
      let i = 0, best = 1e9;
      for (let k = 0; k < n; k++) {{ const dd = Math.abs(x(k) - hoverX); if (dd < best) {{ best = dd; i = k; }} }}
      ctx.strokeStyle = muted; ctx.globalAlpha = 0.6; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(x(i), PT); ctx.lineTo(x(i), PT+ih); ctx.stroke();
      ctx.globalAlpha = 1;
      const tip = document.getElementById('evct-' + id);
      if (tip) {{
        const kw = function(v) {{ return ((v||0)/1000).nf(2) + '\u202fkW'; }};
        tip.innerHTML = hhmm(ts[i]) + ' \u00b7 ' + kw(d.load_w[i]) + ' \u00b7 ' +
          _evLegendRow([[EV_SRC.solar, t('web.ev.src_solar','Solar'), kw(d.solar_w[i])],
                        [EV_SRC.battery, t('web.ev.src_battery','Battery'), kw(d.battery_w[i])],
                        [EV_SRC.grid, t('web.ev.src_grid','Grid'), kw(d.grid_w[i])]],
                       'display:inline-flex;vertical-align:middle;margin-left:6px');
      }}
    }}
  }}

  // One delegated listener for every curve, installed once: a listener per card
  // would stack up on each of the tab's timed repaints.
  if (!window.__evCurveHover) {{
    window.__evCurveHover = true;
    document.addEventListener('mousemove', function(e) {{
      const cv = e.target && e.target.id && String(e.target.id).indexOf('evcv-') === 0
        ? e.target : null;
      if (!cv) return;
      const id = cv.id.slice(5);
      _evPaintCurve(id, e.clientX - cv.getBoundingClientRect().left);
    }}, true);
  }}

  /* The click target and the box the curve unfolds into. Only offered where a
     source split exists — without one there is nothing to colour. */
  function _evCurveHandle(x, id) {{
    // The curve used to hang on the source split: no PV meter, no
    // button \u2014 although the wallbox meter knows the exact course of every
    // charge, split or not. What needs a split is the COLOURING, not the
    // curve. A house on pure grid power gets it in one colour.
    if (!x || !x.start_ts || !x.end_ts) return '';
    const open = _evOpen.has(id);
    return '<div style="margin-top:6px">' +
      '<button onclick="evToggleCurve(&#39;' + esc(id) + '&#39;,' + x.start_ts + ',' + x.end_ts + ')" ' +
        'style="background:none;border:none;padding:0;cursor:pointer;color:var(--muted);' +
        'font-size:11px;display:flex;align-items:center;gap:4px">' +
        '<span id="evx-' + esc(id) + '">' + (open ? '\u25be' : '\u25b8') + '</span>' +
        esc(t('web.ev.show_curve', 'Show charge curve')) + '</button>' +
      '<div id="evc-' + esc(id) + '" style="display:' + (open ? 'block' : 'none') + '"></div>' +
    '</div>';
  }}
  function _evSessionCard(se) {{
    // _locale(), not []: [] is the *browser's* locale, so the card header read
    // "17:28" while the curve axis right under it read "05:28 PM" — two clock
    // formats in one card. _locale() follows <html lang>, which is what the
    // dashboard documents ("a French user does not read a German 24h stamp").
    const sd = new Date(se.start_ts*1000);
    const dur = Math.max(1, Math.round((se.end_ts - se.start_ts) / 60));
    const hh = _fmtMinutes(dur);
    const peakKw = (se.peak_power_w/1000).nf(1);
    const avgKw  = (se.avg_power_w/1000).nf(1);
    const dateStr = sd.toLocaleDateString(_locale(), {{weekday:'short', day:'2-digit', month:'short'}});
    const timeStr = sd.toLocaleTimeString(_locale(), {{hour:'2-digit', minute:'2-digit'}});
    const fillPct = Math.min(100, (se.energy_kwh / 30) * 100);
    const delTitle = t('web.ev.delete_entry', 'Delete entry');
    const idAttr = esc(se.session_id || '');
    return '<div class="card" style="padding:12px;margin-bottom:8px;position:relative">' +
      '<button onclick="deleteEvSession(&#39;' + idAttr + '&#39;)" title="' + esc(delTitle) +
        '" style="position:absolute;top:8px;right:8px;background:none;border:none;cursor:pointer;color:var(--muted);font-size:14px;padding:4px;line-height:1">🗑</button>' +
      '<div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;padding-right:24px">' +
        '<div>' +
          '<div style="font-weight:600;font-size:13px">' + esc(dateStr) + ' · ' + esc(timeStr) +
            _evSurplusBadge(se) + '</div>' +
          '<div style="font-size:11px;color:var(--muted);margin-top:2px">' + hh + ' · ⌀ ' + avgKw + ' kW · ' + t('web.nilm.peak','Peak').toLowerCase() + ' ' + peakKw + ' kW</div>' +
        '</div>' +
        '<div style="text-align:right">' +
          '<div style="font-size:18px;font-weight:700">' + se.energy_kwh.nf(1) + ' <span style="font-size:11px;color:var(--muted);font-weight:400">kWh</span></div>' +
          '<div style="font-size:12px;color:var(--muted)">' + se.cost_eur.nf(2) + '\u202f€</div>' +
        '</div>' +
      '</div>' +
      _evEnergyBar(se, fillPct) + _evSourceLine(se) +
      _evCurveHandle(se, se.session_id) +
    '</div>';
  }}
  function _evChargeCard(g) {{
    // A group of one physical charge. Single-session groups render exactly like
    // a normal session card (deletable); multi-session groups show the merged
    // totals with an expandable list of the individual sessions.
    if (!g.sessions || (g.session_count || 1) <= 1) {{
      return _evSessionCard((g.sessions && g.sessions[0]) || g);
    }}
    const sd = new Date(g.start_ts*1000);
    const ed = new Date(g.end_ts*1000);
    const spanMin = Math.max(1, Math.round((g.end_ts - g.start_ts) / 60));
    const spanStr = _fmtMinutes(spanMin);
    const avgKw = (g.avg_power_w/1000).nf(1);
    const peakKw = (g.peak_power_w/1000).nf(1);
    const dateStr = sd.toLocaleDateString(_locale(), {{weekday:'short', day:'2-digit', month:'short'}});
    const t1 = sd.toLocaleTimeString(_locale(), {{hour:'2-digit', minute:'2-digit'}});
    const t2 = ed.toLocaleTimeString(_locale(), {{hour:'2-digit', minute:'2-digit'}});
    const fillPct = Math.min(100, (g.energy_kwh / 30) * 100);
    const badge = t('web.ev.part_sessions', '{{n}}× interrupted', {{n: g.session_count}});
    const delTitle = t('web.ev.delete_entry', 'Delete entry');
    const sub = g.sessions.slice().reverse().map(function(se) {{
      const ssd = new Date(se.start_ts*1000);
      const sdur = Math.max(1, Math.round((se.end_ts - se.start_ts) / 60));
      const idAttr = esc(se.session_id || '');
      return '<div style="display:flex;justify-content:space-between;gap:8px;padding:5px 0;border-top:1px solid var(--border);font-size:11px;color:var(--muted)">' +
        '<span>' + ssd.toLocaleTimeString(_locale(), {{hour:'2-digit', minute:'2-digit'}}) + ' · ' + sdur + ' ' + t('web.unit.min','min') + '</span>' +
        '<span>' + se.energy_kwh.nf(2) + '\u202fkWh · ' + se.cost_eur.nf(2) + '\u202f€ ' +
          '<button onclick="deleteEvSession(&#39;' + idAttr + '&#39;)" title="' + esc(delTitle) +
            '" style="background:none;border:none;cursor:pointer;color:var(--muted);font-size:12px;padding:0 2px;line-height:1">🗑</button></span>' +
      '</div>';
    }}).join('');
    return '<div class="card" style="padding:12px;margin-bottom:8px">' +
      '<div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap">' +
        '<div>' +
          '<div style="font-weight:600;font-size:13px">' + esc(dateStr) + ' · ' + esc(t1) + '–' + esc(t2) +
            ' <span style="font-size:10px;font-weight:600;color:#4caf50;background:rgba(76,175,80,0.14);padding:1px 6px;border-radius:10px;margin-left:4px" title="' +
              esc(t('web.ev.grouped_hint', 'Surplus charging paused and resumed — merged into one charge')) + '">⚡ ' + esc(badge) + '</span>' +
            _evSurplusBadge(g) + '</div>' +
          '<div style="font-size:11px;color:var(--muted);margin-top:2px">' + spanStr + ' · ⌀ ' + avgKw + ' kW · ' + t('web.nilm.peak','Peak').toLowerCase() + ' ' + peakKw + ' kW</div>' +
        '</div>' +
        '<div style="text-align:right">' +
          '<div style="font-size:18px;font-weight:700">' + g.energy_kwh.nf(1) + ' <span style="font-size:11px;color:var(--muted);font-weight:400">kWh</span></div>' +
          '<div style="font-size:12px;color:var(--muted)">' + g.cost_eur.nf(2) + '\u202f€</div>' +
        '</div>' +
      '</div>' +
      _evEnergyBar(g, fillPct) + _evSourceLine(g) +
      _evCurveHandle(g, g.group_id) +
      '<details style="margin-top:8px"><summary style="cursor:pointer;font-size:11px;color:var(--muted)">' +
        esc(t('web.ev.show_parts', 'Show {{n}} individual sessions', {{n: g.session_count}})) + '</summary>' +
        '<div style="margin-top:2px">' + sub + '</div>' +
      '</details>' +
    '</div>';
  }}
  function renderEvLog(data, el) {{
    const win = data.window_days || _evWindowDays;
    const sessions = data.sessions || [];
    const winBtn = function(name, label) {{
      const active = (_evPreset === name) ? ' active' : '';
      return '<button class="filter-btn' + active + '" onclick="evSetPreset(\\u0027' + name +
             '\\u0027,this)">' + esc(label) + '</button>';
    }};
    const eigen = (_evPreset === '');
    let html = '<div class="filter-bar" style="margin-bottom:6px">' +
      winBtn('week',       t('web.ev.win_week',       'Week')) +
      winBtn('month_now',  t('web.ev.win_month_now',  'This month')) +
      winBtn('month_prev', t('web.ev.win_month_prev', 'Previous month')) +
      winBtn('m3',         t('web.ev.win_3months',    '3 months')) +
      winBtn('m6',         t('web.ev.win_6months',    '6 months')) +
      '<button class="filter-btn' + (eigen ? ' active' : '') + '" onclick="evToggleCustom(this)">' +
        esc(t('web.ev.win_custom', 'Custom')) + '</button>' +
    '</div>' +
    '<div id="ev-custom-row" style="display:' + (eigen ? 'flex' : 'none') +
      ';gap:8px;flex-wrap:wrap;align-items:center;font-size:12px;color:var(--muted);margin-bottom:10px">' +
      '<label>' + esc(t('web.ev.from', 'From')) +
        ' <input type="date" id="ev-cust-from" value="' + esc(data.window_start || '') + '"></label>' +
      '<label>' + esc(t('web.ev.to', 'To')) +
        ' <input type="date" id="ev-cust-to" value="' + esc(data.window_end || '') + '"></label>' +
      '<button class="btn small" onclick="evApplyCustom()">' +
        esc(t('web.ev.apply', 'Apply')) + '</button>' +
    '</div>';

    // CSV for the period the bar shows (accountant, tax return): per charge
    // or per day, same figures as the overview below.
    if (sessions.length) {{
      html += '<div id="ev-export-row" class="filter-bar" style="margin-bottom:10px;align-items:center">' +
        '<span style="font-size:12px;color:var(--muted);margin-right:4px">' +
          esc(t('web.ev.export_csv', 'Export as CSV')) + '</span>' +
        '<button class="filter-btn" onclick="evExportCsv(\\u0027session\\u0027)">' +
          esc(t('web.ev.export_per_session', 'Per charge')) + '</button>' +
        '<button class="filter-btn" onclick="evExportCsv(\\u0027day\\u0027)">' +
          esc(t('web.ev.export_per_day', 'Per day')) + '</button>' +
      '</div>';
    }}

    html += '<div class="card" style="margin-bottom:10px"><div class="card-title">🚗 ' +
      t('web.ev.overview', 'Charging overview') + ' · ' +
      esc(_evPeriodLabel(data)) + '</div>' +
      '<div class="metric-grid">' +
      metricCardHtml(t('web.ev.sessions', 'Sessions'), String(data.total_sessions || 0)) +
      metricCardHtml(t('web.ev.total_energy', 'Total energy'), (data.total_kwh || 0).nf(1) + '\u202fkWh') +
      metricCardHtml(t('web.ev.total_cost', 'Total cost'), (data.total_cost || 0).nf(2) + '\u202f€') +
      metricCardHtml(t('web.ev.avg_per_session', '⌀ per session'), (data.avg_kwh_per_session || 0).nf(1) + '\u202fkWh') +
      metricCardHtml(t('web.ev.avg_duration', '⌀ duration'), (data.avg_duration_min || 0).nf(0) + '\u202f' + t('web.unit.min','min')) +
      '</div></div>';

    // ── Where the charged energy came from ──────────────────────────────────
    // Only shown once at least one charge was really attributed; when it was
    // not, the note below says why instead of quietly showing three zeros.
    const sp = data.source_pricing || {{}};
    const srcKwh = (+data.total_solar_kwh || 0) + (+data.total_battery_kwh || 0) +
                   (+data.total_grid_kwh || 0);
    if (sp.active && srcKwh > 0) {{
      const solK = +data.total_solar_kwh || 0, batK = +data.total_battery_kwh || 0,
            gridK = +data.total_grid_kwh || 0;
      const pctOf = function(v) {{ return Math.round(v / srcKwh * 100) + '%'; }};
      const wouldBe = +data.cost_if_all_grid || 0;
      const paid = +data.total_cost || 0;
      const saved = Math.max(0, wouldBe - paid);
      const ownPct = Math.round((solK + batK) / srcKwh * 100);
      const swatch = function(c, label, value, sub) {{
        return '<div class="metric-card">' +
          '<div class="metric-label"><span style="color:' + c + '">\u25a0</span> ' + esc(label) + '</div>' +
          '<div class="metric-value">' + esc(value) + '</div>' +
          '<div class="metric-sub">' + esc(sub) + '</div></div>';
      }};
      html += '<div class="card" style="margin-bottom:10px">' +
        '<div class="card-title">\u2600 ' + t('web.ev.source_title', 'Where the energy came from') +
          ' <span style="font-size:11px;color:var(--muted);font-weight:400">' +
          esc(t('web.ev.source_sub', '{{n}} of {{m}} charges measured',
                {{n: sp.priced || 0, m: sp.entries || 0}})) +
          ((+sp.unpriced_kwh > 0.05)
            ? ' \u00b7 ' + esc(t('web.ev.src_unmeasured', '{{k}} kWh not measured, full tariff',
                                 {{k: (+sp.unpriced_kwh).nf(1)}}))
            : '') +
          '</span></div>' +
        '<div class="metric-grid">' +
          swatch(EV_SRC.solar, t('web.ev.src_solar','Solar'), solK.nf(1) + '\u202fkWh', pctOf(solK)) +
          swatch(EV_SRC.battery, t('web.ev.src_battery','Battery'), batK.nf(1) + '\u202fkWh', pctOf(batK)) +
          swatch(EV_SRC.grid, t('web.ev.src_grid','Grid'), gridK.nf(1) + '\u202fkWh', pctOf(gridK)) +
          metricCardHtml(t('web.ev.self_supplied','Self-supplied'), ownPct + '%',
                         t('web.ev.of_charged','of the charged energy')) +
          metricCardHtml(t('web.ev.saved_vs_grid','Saved'), saved.nf(2) + '\u202f€',
                         t('web.ev.vs_all_grid','vs. {{c}} € all from the grid', {{c: wouldBe.nf(2)}})) +
        '</div>' +
        _evSourceStackedBar(solK, batK, gridK) +
        _evLegendRow([[EV_SRC.solar, t('web.ev.src_solar','Solar'), solK.nf(1) + '\u202fkWh'],
                      [EV_SRC.battery, t('web.ev.src_battery','Battery'), batK.nf(1) + '\u202fkWh'],
                      [EV_SRC.grid, t('web.ev.src_grid','Grid'), gridK.nf(1) + '\u202fkWh']],
                     'margin-top:8px') +
      '</div>';
    }} else if (sp.mode && sp.mode !== 'flat') {{
      const why = ({{
        no_meter: t('web.ev.src_no_meter',
          'No grid meter with a PV or battery series is configured — every kWh is priced at the full tariff. Set them under Settings › Solar and PV/battery data source.'),
        no_data: t('web.ev.src_no_data',
          'No charge in this window is covered by the grid/PV measurement, so all of them keep the full tariff.'),
        error: t('web.ev.src_error', 'The source split could not be computed for this window.')
      }})[sp.reason];
      if (why) {{
        html += '<div class="card" style="margin-bottom:10px;padding:10px 12px">' +
          '<p class="info-msg" style="margin:0">\u2139 ' + esc(why) + '</p></div>';
      }}
    }}

    // 24-month wallbox consumption chart (independent of the days-filter — shows
    // the whole tracked history regardless of how the session window is set).
    const monthlyKwh = data.monthly_kwh || [];
    const monthlyPrice = data.monthly_price_eur_kwh;
    const monthlyThreshold = data.monthly_threshold_w;
    if (monthlyKwh.length) {{
      const titleLeft = '📊 ' + t('web.ev.monthly_chart', 'Wallbox usage') + ' · ' +
        t('web.ev.last_n_months', 'last {{n}} months', {{n: monthlyKwh.length}});
      const titleRight = (monthlyPrice != null && monthlyPrice > 0)
        ? '<span style="font-size:11px;color:var(--muted);font-weight:400;text-transform:none">' +
          monthlyPrice.toLocaleString(_locale(), {{minimumFractionDigits: 2, maximumFractionDigits: 2}}) + '\u202f€/kWh' +
          (monthlyThreshold ? ' · ≥' + monthlyThreshold + ' W' : '') +
          '</span>'
        : '';
      html += '<div class="card" style="margin-bottom:10px">' +
        '<div class="card-title" style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:6px">' +
          '<span>' + titleLeft + '</span>' + titleRight +
        '</div>' +
        _evMonthlyBars(monthlyKwh, monthlyPrice) +
      '</div>';
    }}

    if (!sessions.length) {{
      html += '<div class="card" style="padding:14px"><p class="info-msg">' +
        t('web.ev.none_in_window', 'No charge sessions detected in this window.') + '</p></div>';
      el.innerHTML = html;
      return;
    }}

    const heatDays = Math.min(30, win);
    // Deckt das Gitter den ganzen Zeitraum ab, tragt es dessen Namen; deckt es
    // nur dessen Ende ab (Fenster > 30 Tage), nennt es die zwei Tage ehrlich.
    let heatLabel;
    if (heatDays >= win) {{
      heatLabel = _evPeriodLabel(data);
    }} else {{
      const hE = data.window_end ? new Date(data.window_end + 'T00:00:00') : new Date();
      const hS = new Date(hE.getTime() - (heatDays - 1) * 86400000);
      heatLabel = _evIso(hS) + ' – ' + _evIso(hE);
    }}
    html += '<div class="card" style="margin-bottom:10px"><div class="card-title">' +
      t('web.ev.daily_energy', 'Daily energy') + ' · ' + esc(heatLabel) + '</div>' +
      _evHeatmap(sessions, heatDays, data.window_end) +
    '</div>';

    // When grouping is on, show one entry per physical charge (fragmented
    // surplus sessions merged) — expandable to the individual sessions.
    const useCharges = !!data.grouping_enabled && Array.isArray(data.charges) && data.charges.length > 0;
    const items = useCharges ? data.charges : sessions;
    const renderFn = useCharges ? _evChargeCard : _evSessionCard;
    const headLabel = useCharges ? t('web.ev.charges', 'Charges') : t('web.ev.sessions', 'Sessions');
    const countNote = useCharges
      ? t('web.ev.n_charges_note', '{{c}} charges · {{s}} sessions', {{c: data.charges.length, s: sessions.length}})
      : t('web.ev.n_total', '{{n}} total', {{n: sessions.length}});
    // The key sits with the list, not only up in the overview: 50 cards of
    // three-colour bars scroll far past anything explained at the top.
    const listKey = (sp.active && srcKwh > 0)
      ? _evSourceKey('margin:2px 0 8px;font-weight:400') : '';
    const head = '<div class="card-title" style="display:flex;justify-content:space-between;align-items:baseline">' +
      '<span>' + headLabel + '</span>' +
      '<span style="font-size:11px;color:var(--muted);font-weight:400">' + countNote + '</span>' +
    '</div>' + listKey;
    const list = items.slice().reverse().slice(0, 50).map(renderFn).join('');
    html += '<div>' + head + list + '</div>';

    el.innerHTML = html;
    // The tab repaints on a timer. Anything the user had unfolded must come
    // back, drawn, without a second request — otherwise the panel he is reading
    // vanishes under him every refresh cycle.
    _evOpen.forEach(function(id) {{
      const box = _evCurveBox(id);
      if (!box) return;                       // that charge is out of the window now
      box.style.display = 'block';
      if (_evCurves[id]) _evDrawCurve(id);
    }});
  }}
  async function deleteEvSession(id) {{
    if (!id) return;
    if (!confirm(t('web.ev.confirm_delete', 'Really delete this charging entry?'))) return;
    try {{
      const r = await fetch(seaUrl('/api/ev_session_delete?id=') + encodeURIComponent(id));
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      loadEvLog();
    }} catch(e) {{
      alert(t('web.ev.delete_failed', 'Deletion failed:') + ' ' + _friendlyErr(e));
    }}
  }}

  /* ── Calibration (time-stamped measurement compensation) ── */
  function _calFmtDate(ts) {{
    if (!ts) return '';
    try {{
      return seaFmt.dateTime(new Date(ts * 1000));
    }} catch(e) {{ return String(ts); }}
  }}
  function _calFmtPct(p) {{
    const n = Number(p) || 0;
    return (n >= 0 ? '+' : '') + n.nf(2) + '\u202f%';
  }}
  function _calLocalISOInputValue(d) {{
    const pad = (n) => String(n).padStart(2, '0');
    return d.getFullYear() + '-' + pad(d.getMonth()+1) + '-' + pad(d.getDate()) +
      'T' + pad(d.getHours()) + ':' + pad(d.getMinutes());
  }}
  function _calChartSvg(history) {{
    const W = 520, H = 180, padL = 44, padR = 12, padT = 14, padB = 28;
    // Die synthetische Vorzeit-Stufe (Notiz ":pre", ts=1) gehoert nicht in die
    // Kurve — sie wuerde die Zeitachse bis 1970 aufziehen.
    const real = (history || []).filter(h => !String(h.note || '').endsWith(':pre'));
    if (!(history || []).length) return '';   // the table below already says "no entries yet"
    if (!real.length) {{
      return '<div style="color:var(--muted);font-size:12px;text-align:center;padding:30px 0">' +
        t('calibration.no_data', 'No calibration entries yet.') + '</div>';
    }}
    const pts = real.slice().sort((a,b) => a.effective_from_ts - b.effective_from_ts);
    const nowTs = Math.floor(Date.now() / 1000);
    const t0 = pts[0].effective_from_ts;
    const t1 = Math.max(nowTs, pts[pts.length - 1].effective_from_ts + 86400);
    const span = Math.max(1, t1 - t0);
    const vals = pts.map(p => Number(p.percent) || 0);
    let vMin = Math.min(...vals, 0);
    let vMax = Math.max(...vals, 0);
    if (vMin === vMax) {{ vMin -= 1; vMax += 1; }}
    const pad = (vMax - vMin) * 0.15;
    vMin -= pad; vMax += pad;
    const vSpan = vMax - vMin;
    const xOf = (ts) => padL + ((ts - t0) / span) * (W - padL - padR);
    const yOf = (v)  => padT + ((vMax - v) / vSpan) * (H - padT - padB);
    let svg = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" preserveAspectRatio="none" style="display:block">';
    // axes
    svg += '<line x1="' + padL + '" y1="' + (H - padB) + '" x2="' + (W - padR) + '" y2="' + (H - padB) +
      '" stroke="var(--border, #444)" stroke-width="1"/>';
    svg += '<line x1="' + padL + '" y1="' + padT + '" x2="' + padL + '" y2="' + (H - padB) +
      '" stroke="var(--border, #444)" stroke-width="1"/>';
    // zero line
    if (vMin < 0 && vMax > 0) {{
      const y0 = yOf(0);
      svg += '<line x1="' + padL + '" y1="' + y0 + '" x2="' + (W - padR) + '" y2="' + y0 +
        '" stroke="var(--muted)" stroke-width="1" stroke-dasharray="3 4" opacity="0.5"/>';
    }}
    // y ticks
    for (let i = 0; i <= 4; i++) {{
      const v = vMin + (vSpan * i / 4);
      const y = yOf(v);
      svg += '<text x="' + (padL - 4) + '" y="' + (y + 3) + '" font-size="9" fill="var(--muted)" text-anchor="end">' +
        v.nf(1) + '</text>';
    }}
    // step-function path
    let d = '';
    for (let i = 0; i < pts.length; i++) {{
      const x = xOf(pts[i].effective_from_ts);
      const y = yOf(Number(pts[i].percent) || 0);
      if (i === 0) {{ d += 'M ' + x + ' ' + y; }}
      else {{
        const yPrev = yOf(Number(pts[i-1].percent) || 0);
        d += ' L ' + x + ' ' + yPrev + ' L ' + x + ' ' + y;
      }}
    }}
    // extend to now (or last + 1d if all future)
    const xLast = xOf(t1);
    const yLast = yOf(Number(pts[pts.length-1].percent) || 0);
    d += ' L ' + xLast + ' ' + yLast;
    svg += '<path d="' + d + '" fill="none" stroke="var(--accent, #38bdf8)" stroke-width="2"/>';
    // points
    pts.forEach(p => {{
      const x = xOf(p.effective_from_ts);
      const y = yOf(Number(p.percent) || 0);
      svg += '<circle cx="' + x + '" cy="' + y + '" r="3.5" fill="var(--accent, #38bdf8)" stroke="var(--bg, #111)" stroke-width="1.5">' +
        '<title>' + _calFmtDate(p.effective_from_ts) + ': ' + _calFmtPct(p.percent) +
        (p.note ? '  ·  ' + p.note : '') + '</title></circle>';
    }});
    // x-axis labels (first + last)
    svg += '<text x="' + padL + '" y="' + (H - 8) + '" font-size="9" fill="var(--muted)" text-anchor="start">' +
      _calFmtDate(t0).slice(0,10) + '</text>';
    svg += '<text x="' + (W - padR) + '" y="' + (H - 8) + '" font-size="9" fill="var(--muted)" text-anchor="end">' +
      t('calibration.x_now', 'now') + '</text>';
    svg += '</svg>';
    return svg;
  }}
  /* ── Meter cascade (Hauptzähler / Unterzähler) ── */
  let _calMeters = {{ main_meters: [], devices: [] }};
  async function _calLoadMeters() {{
    try {{
      const r = await fetch(seaUrl('/api/meters'));
      const d = await r.json();
      if (d && d.ok) _calMeters = d;
    }} catch(e) {{ /* keep last */ }}
    return _calMeters;
  }}
  function _calField(id, label, type, step, val) {{
    // datetime-local braucht mehr Breite, sonst wird das Datum abgeschnitten.
    const w = (type === 'datetime-local') ? 200 : 130;
    return '<label style="display:flex;flex-direction:column;font-size:10px;color:var(--muted)">' + label +
      '<input type="' + type + '"' + (step ? (' step="' + step + '"') : '') +
      (val ? (' value="' + esc(val) + '"') : '') + ' id="' + id +
      '" style="font-size:13px;padding:4px;width:' + w + 'px"></label>';
  }}
  function _calParentOptions(dev) {{
    let opts = '<option value="">' + t('cal.parent_none', '— nicht zugeordnet') + '</option>';
    (_calMeters.main_meters || []).forEach(m => {{
      const sel = (dev.parent === m.id) ? ' selected' : '';
      opts += '<option value="' + esc(m.id) + '"' + sel + '>' + esc(m.name || m.id) + '</option>';
    }});
    (_calMeters.devices || []).forEach(o => {{
      if (o.key === dev.key || o.kind !== 'em') return;
      const sel = (dev.parent === o.key) ? ' selected' : '';
      opts += '<option value="' + esc(o.key) + '"' + sel + '>↳ ' + esc(o.name) + '</option>';
    }});
    return opts;
  }}
  function _calRenderHierarchy(histDevs) {{
    const meters = _calMeters.main_meters || [];
    const devs = _calMeters.devices || [];
    const histByKey = {{}};
    (histDevs || []).forEach(h => {{ histByKey[h.key] = h; }});
    let html = '<div class="card" style="margin-bottom:14px">';
    html += '<h3 style="margin:0 0 4px">🔌 ' + t('cal.structure_title', 'Zähler-Struktur') + '</h3>';
    html += '<p style="margin:0 0 10px;color:var(--muted);font-size:12px">' +
      t('cal.structure_intro', 'Lege deine Hauptzähler an und ordne jedem Shelly zu, an welchem Zähler er hängt. Die Kalibrierung vergleicht einen Hauptzähler mit der SUMME seiner direkten Unterzähler.') + '</p>';
    if (meters.length) {{
      html += '<table style="width:100%;border-collapse:collapse;font-size:13px;margin-bottom:8px">';
      meters.forEach(m => {{
        const kids = devs.filter(x => x.parent === m.id && x.kind === 'em');
        html += '<tr style="border-bottom:1px solid var(--border)">';
        html += '<td style="padding:5px 6px;font-weight:600">🏠 ' + esc(m.name || m.id) + '</td>';
        html += '<td style="padding:5px 6px;color:var(--muted)">' + (m.serial ? ('SN ' + esc(m.serial)) : '') + '</td>';
        html += '<td style="padding:5px 6px;color:var(--muted)">' + kids.length + ' ' + t('cal.direct_children', 'Unterzähler') + '</td>';
        html += '<td style="padding:5px 6px;text-align:right"><button class="btn btn-sm btn-danger" onclick="deleteMainMeter(\\u0027' + esc(m.id) + '\\u0027)">🗑</button></td>';
        html += '</tr>';
      }});
      html += '</table>';
    }}
    html += '<div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin-bottom:14px">';
    html += '<input id="cal-mm-name" placeholder="' + t('cal.meter_name', 'Hauptzähler-Name') + '" style="font-size:13px;padding:4px;flex:1;min-width:120px">';
    html += '<input id="cal-mm-serial" placeholder="' + t('cal.meter_serial', 'Seriennummer (optional)') + '" style="font-size:13px;padding:4px;flex:1;min-width:120px">';
    html += '<button class="btn btn-sm" onclick="addMainMeter()">➕ ' + t('cal.add_meter', 'Hauptzähler hinzufügen') + '</button>';
    html += '</div>';
    if (devs.length) {{
      html += '<div style="overflow-x:auto;-webkit-overflow-scrolling:touch"><table class="fit-table" style="width:100%;border-collapse:collapse;font-size:13px">';
      html += '<tr style="color:var(--muted);font-size:11px;text-transform:uppercase">' +
        '<th style="text-align:left;padding:4px 6px">' + t('cal.device', 'Gerät') + '</th>' +
        '<th style="text-align:left;padding:4px 6px">' + t('cal.type', 'Typ') + '</th>' +
        '<th style="text-align:left;padding:4px 6px">' + t('cal.hangs_on', 'hängt an') + '</th>' +
        '<th style="text-align:left;padding:4px 6px" title="' + t('cal.deduct_hint', 'Mieter/Unterzähler: wird NICHT kalibriert, sondern vom Zählerstand abgezogen (behält eigenen Aufschlag).') + '">' + t('cal.deduct', 'Abzug') + '</th>' +
        '<th style="text-align:left;padding:4px 6px" title="' + t('cal.net_display_hint', 'Gerät sitzt physisch hinter dem Eltern-Zähler: sein Verbrauch wird in Live-Ansicht und Plots virtuell vom Eltern-Zähler abgezogen (nur Anzeige — die gespeicherte Historie bleibt, „Rohdaten" zeigt wieder alles).') + '">' + t('cal.net_display', 'Netto-Anzeige') + '</th></tr>';
      const _devKeys = new Set(devs.map(x => x.key));
      devs.forEach(dev => {{
        const _isEmChild = dev.kind === 'em' && !!dev.parent;
        const _parentIsDev = dev.kind === 'em' && _devKeys.has(dev.parent);
        html += '<tr style="border-top:1px solid var(--border)">';
        html += '<td style="padding:4px 6px">' + esc(dev.name) + '</td>';
        html += '<td style="padding:4px 6px;color:var(--muted)">' + (dev.kind === 'em' ? ('⚡ ' + t('cal.kind_meter', 'Messgerät')) : ('🔌 ' + t('cal.kind_switch', 'Schalter'))) + '</td>';
        html += '<td style="padding:4px 6px"><select onchange="setDeviceParent(\\u0027' + esc(dev.key) + '\\u0027, this.value)" style="font-size:13px;padding:3px;min-width:9rem;max-width:none;text-overflow:clip">' + _calParentOptions(dev) + '</select></td>';
        html += '<td style="padding:4px 6px">' + (_isEmChild
          ? ('<label style="cursor:pointer;font-size:12px;color:var(--muted)"><input type="checkbox"' + (dev.deduct_from_parent ? ' checked' : '') + ' onchange="setDeviceDeduct(\\u0027' + esc(dev.key) + '\\u0027, this.checked)"> ' + t('cal.deduct_tenant', 'Mieter') + '</label>')
          : '') + '</td>';
        html += '<td style="padding:4px 6px">' + (_parentIsDev
          ? ('<label style="cursor:pointer;font-size:12px;color:var(--muted)"><input type="checkbox"' + (dev.subtract_from_parent_display ? ' checked' : '') + ' onchange="setDeviceNetDisplay(\\u0027' + esc(dev.key) + '\\u0027, this.checked)"> ' + t('cal.net_behind', 'hinter Zähler') + '</label>')
          : '') + '</td>';
        html += '</tr>';
      }});
      html += '</table></div>';
    }}
    meters.forEach(m => {{
      const allKids = devs.filter(x => x.parent === m.id && x.kind === 'em');
      const kids = allKids.filter(x => !x.deduct_from_parent);      // calibrated
      const deductKids = allKids.filter(x => x.deduct_from_parent);  // tenant, subtracted
      if (!kids.length) return;
      const fid = 'calm-' + m.id;
      const readings = (m.readings || []).slice().sort((a,b) => a.ts - b.ts);
      // Bidirektionaler Netzzähler: mindestens eine Ablesung hat einen
      // Einspeise-Stand (2.8.0) → Kalibrierung über Gesamtdurchsatz.
      const bidir = !!m.bidirectional || readings.some(r => Number(r.export_kwh || 0) > 0);
      // Alle kalibrierten Kinder tragen dieselben abgeleiteten Einträge → Historie eines reicht.
      const sharedHist = (histByKey[kids[0].key] && histByKey[kids[0].key].history) ? histByKey[kids[0].key].history : [];
      html += '<div style="margin-top:12px;padding:10px;background:var(--bg);border:1px solid var(--border);border-radius:8px">';
      html += '<div style="font-weight:600;margin-bottom:2px">📏 ' + esc(m.name || m.id) + ' — ' + t('cal.reading_log', 'Zählerstände') + '</div>';
      html += '<div style="font-size:11px;color:var(--muted);margin-bottom:8px">' +
        t('cal.log_intro', 'Trage von Zeit zu Zeit den abgelesenen Zählerstand ein. Die Abweichung zwischen zwei Ablesungen wird automatisch berechnet und rückwirkend auf genau diesen Zeitraum angewendet. Eine einzelne Ablesung ist der Startwert (noch kein Faktor).') +
        ' ' + t('cal.will_sum', 'Summiert') + ': ' + kids.map(k => esc(k.name)).join(' + ') +
        (deductKids.length ? (' &minus; ' + deductKids.map(k => esc(k.name)).join(' &minus; ') + ' (' + t('cal.deducted', 'abgezogen') + ')') : '') + '</div>';
      // Hinweis für einen bidirektionalen Netzanschluss-Zähler (mit PV/Einspeisung).
      html += '<div style="font-size:11px;color:var(--muted);margin-bottom:8px;line-height:1.5">💡 ' +
        t('cal.bidir_hint', 'Netzanschluss-Zähler mit PV? Trage zusätzlich den Einspeise-Stand (2.8.0) ein. Dann wird über den Gesamtdurchsatz (Bezug + Einspeisung) kalibriert — auch dann korrekt, wenn kaum Netzstrom bezogen wird. Der Faktor wirkt nur auf den signierten Netz-Shelly; reine Verbraucher (z. B. Mieter) bleiben außen vor.') + '</div>';
      // Bidirectional, but no period with a feed-in reading at BOTH ends →
      // no throughput factor can be derived yet. Tell the user clearly to also
      // enter the feed-in reading (2.8.0) on a second reading.
      const bidirComplete = readings.some((r, i) => i > 0 &&
        Number(readings[i-1].export_kwh || 0) > 0 && Number(r.export_kwh || 0) >= Number(readings[i-1].export_kwh || 0));
      if (bidir && !bidirComplete) {{
        html += '<div style="font-size:11px;color:var(--warn,#b26b00);background:var(--warn-bg,rgba(255,170,0,.10));border:1px solid var(--warn,#b26b00);border-radius:6px;padding:8px 10px;margin-bottom:8px;line-height:1.5">⚠️ ' +
          t('cal.bidir_need_two', 'Für die bidirektionale Kalibrierung brauchst du zwei vollständige Ablesungen — bei beiden muss der Einspeise-Stand (2.8.0) eingetragen sein. Bislang liegt er nur bei einer Ablesung vor, deshalb kann noch kein Faktor über den Gesamtdurchsatz gebildet werden. Trage bei der nächsten Ablesung auch die Einspeisung ein.') + '</div>';
      }}
      // Trend der Abweichung über die Zeit
      if (sharedHist.length) {{
        html += '<div style="margin:6px 0 10px">' + _calChartSvg(sharedHist) + '</div>';
      }}
      // Aktuell wirksamer Faktor = jüngstes echtes Intervall (nicht :pre). Wird
      // schon HIER (vor der Tabelle) bestimmt, damit die JÜNGSTE Ablesungs-Zeile
      // ihn in "Faktor ab hier" zeigen kann: die neueste Ablesung ist das ENDE des
      // letzten Intervalls, und genau dessen Faktor gilt ab ihr fortlaufend nach
      // vorn. Sie dort mit "—" zu zeigen las sich, als werde die frisch eingetragene
      // Ablesung ignoriert ("dieser Wert wird nicht benutzt").
      const curEntry = sharedHist
        .filter(h => !String(h.note || '').endsWith(':pre'))
        .reduce((a, h) => (a && Number(a.effective_from_ts) >= Number(h.effective_from_ts) ? a : h), null);
      const curPct = curEntry ? (Number(curEntry.percent) || 0) : null;
      // Ablesungen-Tabelle (mit Faktor je Intervall + löschen)
      if (readings.length) {{
        html += '<table style="width:100%;font-size:12px;border-collapse:collapse;margin-bottom:8px">';
        html += '<thead><tr style="text-align:left;color:var(--muted)">' +
          '<th style="padding:3px 6px">' + t('cal.reading_date', 'Ablesung') + '</th>' +
          '<th style="padding:3px 6px;text-align:right">' + (bidir ? t('cal.reading_import', 'Bezug 1.8.0 (kWh)') : t('cal.reading_value', 'Zählerstand (kWh)')) + '</th>' +
          (bidir ? ('<th style="padding:3px 6px;text-align:right">' + t('cal.reading_export', 'Einspeisung 2.8.0 (kWh)') + '</th>') : '') +
          '<th style="padding:3px 6px;text-align:right">' + t('cal.factor_from', 'Faktor ab hier') + '</th><th></th></tr></thead><tbody>';
        for (let i = 0; i < readings.length; i++) {{
          const r = readings[i];
          const isLatest = (i === readings.length - 1);
          let fpct = null;
          let ongoing = false;
          if (!isLatest) {{
            const e = sharedHist.find(h => Number(h.effective_from_ts) === Number(r.ts));
            if (e) fpct = Number(e.percent);
          }} else if (curPct !== null) {{
            // Jüngste Ablesung: der wirksame Faktor läuft ab hier weiter.
            fpct = curPct;
            ongoing = true;
          }}
          html += '<tr style="border-top:1px solid var(--border)">';
          html += '<td style="padding:3px 6px">' + esc(_calFmtDate(r.ts)) + '</td>';
          html += '<td style="padding:3px 6px;text-align:right;font-variant-numeric:tabular-nums">' + Number(r.kwh).nf(2) + '</td>';
          if (bidir) html += '<td style="padding:3px 6px;text-align:right;font-variant-numeric:tabular-nums">' + (Number(r.export_kwh || 0) > 0 ? Number(r.export_kwh).nf(2) : '—') + '</td>';
          html += '<td style="padding:3px 6px;text-align:right;font-variant-numeric:tabular-nums' + (ongoing ? ';font-weight:600' : '') + '">' +
            (fpct === null ? '—' : ((fpct >= 0 ? '+' : '') + fpct.nf(2) + '\u202f%' +
              (ongoing ? (' <span style="font-weight:400;color:var(--muted)">↩ ' + t('cal.ongoing', 'läuft weiter') + '</span>') : ''))) + '</td>';
          html += '<td style="padding:3px 6px;text-align:right"><button class="btn btn-sm btn-danger" onclick="deleteMeterReading(\\u0027' + esc(m.id) + '\\u0027, ' + Number(r.ts) + ')">×</button></td>';
          html += '</tr>';
        }}
        html += '</tbody></table>';
      }} else {{
        html += '<div style="font-size:12px;color:var(--muted);margin-bottom:8px">' + t('cal.no_readings', 'Noch keine Ablesung — trage den aktuellen Zählerstand als Startwert ein.') + '</div>';
      }}
      // Aktuell wirksamer Faktor = jüngstes echtes Intervall (nicht :pre). Prominent
      // angezeigt, damit unmissverständlich klar ist, welcher Prozentwert gerade auf
      // den Zähler angewandt wird. curEntry/curPct wurden bereits oberhalb der Tabelle
      // bestimmt (die jüngste Ablesungs-Zeile zeigt ihn dort als "läuft weiter").
      if (curEntry) {{
        const cp = curPct;
        html += '<div style="font-size:13px;margin:2px 0 8px;padding:6px 10px;background:var(--bg2,rgba(34,197,94,.08));border:1px solid var(--border);border-radius:6px">🎯 <b>' +
          t('cal.current_factor', 'Aktuell wirksamer Faktor') + ': ' +
          (cp >= 0 ? '+' : '') + cp.nf(2) + '\u202f%</b> <span style="color:var(--muted);font-size:11px">(' +
          t('cal.since', 'seit') + ' ' + esc(_calFmtDate(curEntry.effective_from_ts)) + ')</span></div>';
      }}
      // Faktor für Verbrauch VOR der ersten Ablesung (gewichteter Gesamtfaktor)
      const preEntry = sharedHist.find(h => String(h.note || '').endsWith(':pre'));
      if (preEntry) {{
        const pp = Number(preEntry.percent) || 0;
        html += '<div style="font-size:11px;color:var(--muted);margin-bottom:8px">↤ ' +
          t('cal.pre_factor', 'Vor der ersten Ablesung (gewichteter Gesamtfaktor)') + ': <b>' +
          (pp >= 0 ? '+' : '') + pp.nf(2) + '\u202f%</b></div>';
      }}
      // Neue Ablesung
      html += '<div style="display:flex;gap:6px;flex-wrap:wrap;align-items:flex-end">';
      html += _calField(fid + '-rt', t('cal.reading_when', 'Datum/Zeit der Ablesung'), 'datetime-local', '', _calLocalISOInputValue(new Date()));
      html += _calField(fid + '-rv', (bidir ? t('cal.reading_import', 'Bezug 1.8.0 (kWh)') : t('cal.reading_value', 'Zählerstand (kWh)')), 'number', '0.001', '');
      // Optionales Einspeise-Feld (2.8.0): ausfüllen macht den Zähler bidirektional.
      html += _calField(fid + '-re', t('cal.reading_export_opt', 'Einspeisung 2.8.0 (kWh, optional)'), 'number', '0.001', '');
      html += '<button class="btn btn-sm btn-primary" onclick="addMeterReading(\\u0027' + esc(m.id) + '\\u0027, \\u0027' + fid + '\\u0027)">' + t('cal.add_reading', 'Ablesung hinzufügen') + '</button>';
      html += '</div><div id="' + fid + '-res" style="font-size:12px;margin-top:8px"></div>';
      // Ist-Faktor je Unterzähler (read-only)
      html += '<div style="font-size:11px;color:var(--muted);margin-top:8px;line-height:1.6">';
      kids.forEach(k => {{
        const h = histByKey[k.key];
        const pct = h ? (Number(h.compensation_percent) || 0) : 0;
        html += '<span style="display:inline-block;margin-right:14px">' + esc(k.name) + ': <b>' +
          (pct >= 0 ? '+' : '') + pct.nf(2) + '\u202f%</b></span>';
      }});
      html += '</div>';
      html += '</div>';
    }});
    html += '</div>';
    return html;
  }}
  async function addMainMeter() {{
    const name = (document.getElementById('cal-mm-name').value || '').trim();
    const serial = (document.getElementById('cal-mm-serial').value || '').trim();
    if (!name) {{ alert(t('cal.err_name', 'Bitte einen Namen eingeben.')); return; }}
    try {{
      await fetch(seaUrl('/api/meters'), {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{name:name, serial:serial}})}});
      await loadCalibration();
    }} catch(e) {{ alert(_friendlyErr(e)); }}
  }}
  async function deleteMainMeter(id) {{
    if (!confirm(t('cal.confirm_del_meter', 'Diesen Hauptzähler löschen? Zugeordnete Geräte werden nur gelöst, nicht gelöscht.'))) return;
    try {{
      await fetch(seaUrl('/api/meters/') + encodeURIComponent(id), {{method:'DELETE'}});
      await loadCalibration();
    }} catch(e) {{ alert(_friendlyErr(e)); }}
  }}
  async function setDeviceParent(key, parent) {{
    try {{
      await fetch(seaUrl('/api/devices/') + encodeURIComponent(key), {{method:'PUT', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{parent: parent}})}});
      await loadCalibration();
    }} catch(e) {{ alert(_friendlyErr(e)); }}
  }}
  async function setDeviceDeduct(key, checked) {{
    try {{
      await fetch(seaUrl('/api/devices/') + encodeURIComponent(key), {{method:'PUT', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{deduct_from_parent: !!checked}})}});
      await loadCalibration();
    }} catch(e) {{ alert(_friendlyErr(e)); }}
  }}
  async function setDeviceNetDisplay(key, checked) {{
    try {{
      await fetch(seaUrl('/api/devices/') + encodeURIComponent(key), {{method:'PUT', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{subtract_from_parent_display: !!checked}})}});
      await loadCalibration();
    }} catch(e) {{ alert(_friendlyErr(e)); }}
  }}
  async function addMeterReading(meterId, fid) {{
    const t0 = document.getElementById(fid + '-rt').value;
    const v = document.getElementById(fid + '-rv').value;
    const expEl = document.getElementById(fid + '-re');
    const exp = expEl ? expEl.value : '';
    const res = document.getElementById(fid + '-res');
    if (!t0 || v === '') {{
      if (res) res.innerHTML = '<span style="color:var(--danger)">' + t('cal.err_reading', 'Bitte Datum und Zählerstand eingeben.') + '</span>';
      return;
    }}
    const payload = {{ts: t0, kwh: parseFloat(v)}};
    if (exp !== '') payload.export_kwh = parseFloat(exp);
    try {{
      const r = await fetch(seaUrl('/api/meters/') + encodeURIComponent(meterId) + '/reading', {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify(payload)}});
      const d = await r.json();
      if (!d.ok) {{ if (res) res.innerHTML = '<span style="color:var(--danger)">' + (d.error || 'Fehler') + '</span>'; return; }}
      await loadCalibration();
    }} catch(e) {{ if (res) res.innerHTML = '<span style="color:var(--danger)">' + _friendlyErr(e) + '</span>'; }}
  }}
  async function deleteMeterReading(meterId, ts) {{
    if (!confirm(t('cal.confirm_del_reading', 'Diese Ablesung löschen? Die betroffenen Zeiträume werden neu berechnet.'))) return;
    try {{
      await fetch(seaUrl('/api/meters/') + encodeURIComponent(meterId) + '/reading/' + encodeURIComponent(ts), {{method:'DELETE'}});
      await loadCalibration();
    }} catch(e) {{ alert(_friendlyErr(e)); }}
  }}
  async function calibrateMeter(meterId, fid) {{
    const ms = document.getElementById(fid + '-ms').value;
    const me = document.getElementById(fid + '-me').value;
    const ps = document.getElementById(fid + '-ps').value;
    const pe = document.getElementById(fid + '-pe').value;
    const res = document.getElementById(fid + '-res');
    if (ms === '' || me === '' || !ps || !pe) {{
      if (res) res.innerHTML = '<span style="color:var(--danger)">' + t('cal.err_fields', 'Bitte alle Felder ausfüllen.') + '</span>';
      return;
    }}
    try {{
      const r = await fetch(seaUrl('/api/compensation/calibrate_meter'), {{method:'POST', headers:{{'Content-Type':'application/json'}}, body: JSON.stringify({{
        meter_id: meterId, meter_start: parseFloat(ms), meter_end: parseFloat(me), start: ps, end: pe, effective_from: ps
      }})}});
      const d = await r.json();
      if (!d.ok) {{ if (res) res.innerHTML = '<span style="color:var(--danger)">' + (d.error || 'Fehler') + '</span>'; return; }}
      if (res) res.innerHTML = '<span style="color:#22c55e">✓ ' + t('cal.applied', 'Faktor') + ' ' + Number(d.percent).nf(2) +
        '\u202f% (' + t('cal.meter', 'Zähler') + ' ' + d.meter_kwh + ' / ' + t('cal.measured', 'gemessen') + ' ' + d.raw_kwh + ' kWh) → ' + (d.children || []).join(', ') + '</span>';
      setTimeout(loadCalibration, 1800);
    }} catch(e) {{ if (res) res.innerHTML = '<span style="color:var(--danger)">' + _friendlyErr(e) + '</span>'; }}
  }}
  function _calRenderDeviceCard(dev) {{
    const formId = 'cal-form-' + dev.key;
    const tableId = 'cal-tbl-' + dev.key;
    const chartId = 'cal-chart-' + dev.key;
    const nowLocal = _calLocalISOInputValue(new Date());
    const fallbackBadge = (dev.compensation_percent || 0) !== 0
      ? '<span style="font-size:11px;color:var(--muted);font-weight:400"> · ' +
        t('calibration.pre_history', 'pre-history') + ' ' + _calFmtPct(dev.compensation_percent) + '</span>'
      : '';

    let html = '<div class="card" style="margin-bottom:14px">';
    html += '<div style="display:flex;justify-content:space-between;align-items:baseline;margin-bottom:8px;flex-wrap:wrap;gap:6px">';
    html += '<h3 style="margin:0">' + esc(dev.name) + ' <span style="font-size:11px;color:var(--muted);font-weight:400">' + esc(dev.key) + '</span>' + fallbackBadge + '</h3>';
    html += '<button class="btn btn-sm" onclick="document.getElementById(\\u0027' + formId + '\\u0027).style.display=\\u0027block\\u0027">+ ' +
      t('calibration.add', 'New entry') + '</button>';
    html += '</div>';

    // Chart
    html += '<div id="' + chartId + '" style="margin-bottom:10px">' + _calChartSvg(dev.history || []) + '</div>';

    // Table
    html += '<div id="' + tableId + '">';
    if (!dev.history || !dev.history.length) {{
      html += '<p style="color:var(--muted);font-size:12px;margin:0">' +
        t('calibration.empty', 'No calibration entries yet.') + '</p>';
    }} else {{
      html += '<table style="width:100%;font-size:12px;border-collapse:collapse">';
      html += '<thead><tr style="text-align:left;color:var(--muted)">' +
        '<th style="padding:4px 6px">' + t('calibration.col_when', 'Effective from') + '</th>' +
        '<th style="padding:4px 6px;text-align:right">' + t('calibration.col_pct', 'Factor') + '</th>' +
        '<th style="padding:4px 6px;text-align:right">' + t('calibration.col_delta', 'Δ') + '</th>' +
        '<th style="padding:4px 6px">' + t('calibration.col_meter', 'Meter Δ kWh') + '</th>' +
        '<th style="padding:4px 6px">' + t('calibration.col_note', 'Note') + '</th>' +
        '<th style="padding:4px 6px"></th></tr></thead><tbody>';
      const sorted = dev.history.slice().sort((a,b) => b.effective_from_ts - a.effective_from_ts);
      for (let i = 0; i < sorted.length; i++) {{
        const h = sorted[i];
        const prev = sorted[i + 1];
        const delta = prev ? (Number(h.percent) - Number(prev.percent)) : null;
        const deltaStr = delta == null ? '—' :
          ((delta >= 0 ? '+' : '') + delta.nf(2));
        const meterStr = (h.meter_kwh && h.meter_kwh > 0)
          ? (Number(h.meter_kwh).nf(2) + ' / ' + Number(h.raw_kwh || 0).nf(2))
          : '—';
        html += '<tr style="border-top:1px solid var(--border,#333)">';
        html += '<td style="padding:4px 6px">' + esc(_calFmtDate(h.effective_from_ts)) + '</td>';
        html += '<td style="padding:4px 6px;text-align:right;font-variant-numeric:tabular-nums">' + esc(_calFmtPct(h.percent)) + '</td>';
        html += '<td style="padding:4px 6px;text-align:right;color:var(--muted);font-variant-numeric:tabular-nums">' + esc(deltaStr) + '</td>';
        html += '<td style="padding:4px 6px;color:var(--muted)">' + esc(meterStr) + '</td>';
        html += '<td style="padding:4px 6px">' + esc(h.note || '') + '</td>';
        html += '<td style="padding:4px 6px;text-align:right"><button class="btn btn-sm btn-danger" ' +
          'onclick="deleteCalibrationEntry(\\u0027' + dev.key + '\\u0027, ' + h.effective_from_ts + ')">×</button></td>';
        html += '</tr>';
      }}
      html += '</tbody></table>';
    }}
    html += '</div>';

    // Add form (hidden by default)
    html += '<div id="' + formId + '" style="display:none;margin-top:12px;padding:10px;border:1px solid var(--border,#333);border-radius:6px">';
    html += '<div style="display:flex;flex-wrap:wrap;gap:10px;align-items:flex-end">';
    html += '<label style="display:flex;flex-direction:column;font-size:11px;color:var(--muted)">' +
      t('calibration.field_effective', 'Effective from') +
      '<input type="datetime-local" id="' + formId + '-eff" value="' + nowLocal + '" style="font-size:13px;padding:4px"></label>';
    html += '<label style="display:flex;flex-direction:column;font-size:11px;color:var(--muted)">' +
      t('calibration.field_mode', 'Mode') +
      '<select id="' + formId + '-mode" onchange="_calToggleMode(\\u0027' + formId + '\\u0027)" style="font-size:13px;padding:4px">' +
      '<option value="percent">' + t('calibration.mode_percent', 'Direct % value') + '</option>' +
      '<option value="meter">' + t('calibration.mode_meter', 'Compute from meter reading') + '</option>' +
      '</select></label>';
    html += '<label class="cal-pct-only" style="display:flex;flex-direction:column;font-size:11px;color:var(--muted)">' +
      t('calibration.field_percent', 'Percent (e.g. 2.5 for +2.5 %)') +
      '<input type="number" step="0.01" id="' + formId + '-pct" value="0" style="font-size:13px;padding:4px;width:120px"></label>';
    html += '<label class="cal-meter-only" style="display:none;flex-direction:column;font-size:11px;color:var(--muted)">' +
      t('calibration.field_meter_start', 'Meter start (kWh)') +
      '<input type="number" step="0.001" id="' + formId + '-mstart" style="font-size:13px;padding:4px;width:120px"></label>';
    html += '<label class="cal-meter-only" style="display:none;flex-direction:column;font-size:11px;color:var(--muted)">' +
      t('calibration.field_meter_end', 'Meter end (kWh)') +
      '<input type="number" step="0.001" id="' + formId + '-mend" style="font-size:13px;padding:4px;width:120px"></label>';
    html += '<label class="cal-meter-only" style="display:none;flex-direction:column;font-size:11px;color:var(--muted)">' +
      t('calibration.field_range_start', 'Range start') +
      '<input type="datetime-local" id="' + formId + '-rstart" style="font-size:13px;padding:4px"></label>';
    html += '<label class="cal-meter-only" style="display:none;flex-direction:column;font-size:11px;color:var(--muted)">' +
      t('calibration.field_range_end', 'Range end') +
      '<input type="datetime-local" id="' + formId + '-rend" value="' + nowLocal + '" style="font-size:13px;padding:4px"></label>';
    html += '<label style="display:flex;flex-direction:column;font-size:11px;color:var(--muted);flex:1;min-width:200px">' +
      t('calibration.field_note', 'Note (optional)') +
      '<input type="text" id="' + formId + '-note" maxlength="200" style="font-size:13px;padding:4px"></label>';
    html += '</div>';
    html += '<div style="margin-top:10px;display:flex;gap:8px;justify-content:flex-end">';
    html += '<button class="btn btn-sm" onclick="document.getElementById(\\u0027' + formId + '\\u0027).style.display=\\u0027none\\u0027">' +
      t('calibration.cancel', 'Cancel') + '</button>';
    html += '<button class="btn btn-sm btn-primary" onclick="addCalibrationEntry(\\u0027' + dev.key + '\\u0027, \\u0027' + formId + '\\u0027)">' +
      t('calibration.save', 'Save entry') + '</button>';
    html += '</div></div>';

    html += '</div>';
    return html;
  }}
  function _calToggleMode(formId) {{
    const sel = document.getElementById(formId + '-mode');
    const form = document.getElementById(formId);
    if (!sel || !form) return;
    const mode = sel.value;
    form.querySelectorAll('.cal-pct-only').forEach(e => {{ e.style.display = (mode === 'percent') ? 'flex' : 'none'; }});
    form.querySelectorAll('.cal-meter-only').forEach(e => {{ e.style.display = (mode === 'meter') ? 'flex' : 'none'; }});
  }}
  async function loadCalibration() {{
    const el = document.getElementById('cal-content');
    if (!el) return;
    _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
    try {{
      const r = await fetch(seaUrl('/api/compensation/history'));
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      const devs = d.devices || [];
      await _calLoadMeters();
      if (!devs.length) {{
        el.innerHTML = '<div class="card"><p style="color:var(--muted);text-align:center;padding:30px 0">' +
          t('calibration.no_devices', 'No devices configured yet.') + '</p></div>';
        return;
      }}
      let html = '<div class="card" style="margin-bottom:14px">';
      html += '<h2 style="margin:0 0 6px">📏 ' + t('calibration.title', 'Messgenauigkeit kalibrieren') + '</h2>';
      html += '<p style="margin:0;color:var(--muted);font-size:12px">' +
        t('calibration.intro', 'Lege unten deine Zähler-Struktur an und kalibriere jeden Hauptzähler EINMAL zentral gegen seinen abgelesenen Zählerstand — die App verteilt den Faktor auf seine Unterzähler. Du musst also nicht jeden Zähler einzeln eingeben. Einzelne Geräte ohne Hauptzähler kannst du weiter unten separat kalibrieren.') +
        '</p></div>';
      // Meter cascade first: define main meters + assign devices, then calibrate a
      // main meter against the SUM of its direct sub-meters (central, not per sub-meter).
      html += _calRenderHierarchy(devs);
      // Per-device cards ONLY for devices NOT attached to the cascade (parent empty).
      // Anything with a parent is calibrated centrally via its main meter, so a
      // separate per-device entry would be redundant (and could set inconsistent values).
      const parentByKey = {{}};
      (_calMeters.devices || []).forEach(x => {{ parentByKey[x.key] = x.parent || ''; }});
      const standalone = devs.filter(dev => !(parentByKey[dev.key] || ''));
      if (standalone.length) {{
        html += '<div class="card" style="margin-bottom:8px"><h3 style="margin:0;font-size:14px">' +
          t('cal.standalone_title', 'Einzelne Geräte (ohne Hauptzähler)') + '</h3>' +
          '<p style="margin:4px 0 0;color:var(--muted);font-size:12px">' +
          t('cal.standalone_intro', 'Diese Geräte hängen an keinem Hauptzähler und werden hier einzeln kalibriert.') + '</p></div>';
        standalone.forEach(dev => {{ html += _calRenderDeviceCard(dev); }});
      }}
      el.innerHTML = html;
    }} catch(e) {{
      el.innerHTML = '<p class="error-msg">' + t('calibration.error', 'Error:') + ' ' + _friendlyErr(e) + '</p>';
    }}
  }}
  async function addCalibrationEntry(deviceKey, formId) {{
    const eff = document.getElementById(formId + '-eff').value;
    const mode = document.getElementById(formId + '-mode').value;
    const note = document.getElementById(formId + '-note').value || '';
    if (!eff) {{ alert(t('calibration.err_effective', 'Please pick an effective date.')); return; }}
    const payload = {{ device: deviceKey, effective_from: eff, note: note }};
    if (mode === 'meter') {{
      const mstart = document.getElementById(formId + '-mstart').value;
      const mend = document.getElementById(formId + '-mend').value;
      const rstart = document.getElementById(formId + '-rstart').value;
      const rend = document.getElementById(formId + '-rend').value;
      if (mstart === '' || mend === '') {{ alert(t('calibration.err_meter_missing', 'Meter readings are required for meter-comparison mode.')); return; }}
      payload.meter_start = parseFloat(mstart);
      payload.meter_end = parseFloat(mend);
      if (rstart) payload.raw_start_ts = rstart;
      if (rend) payload.raw_end_ts = rend;
    }} else {{
      payload.percent = parseFloat(document.getElementById(formId + '-pct').value || '0');
    }}
    try {{
      const r = await fetch(seaUrl('/api/compensation/history'), {{
        method: 'POST', headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify(payload)
      }});
      const d = await r.json();
      if (!d.ok) {{ alert((t('calibration.err_save', 'Save failed:') + ' ' + (d.error || ''))); return; }}
      await loadCalibration();
    }} catch(e) {{ alert(t('calibration.err_save', 'Save failed:') + ' ' + _friendlyErr(e)); }}
  }}
  async function deleteCalibrationEntry(deviceKey, ts) {{
    if (!confirm(t('calibration.confirm_delete', 'Delete this calibration entry?'))) return;
    try {{
      const r = await fetch(seaUrl('/api/compensation/history'), {{
        method: 'DELETE', headers: {{'Content-Type': 'application/json'}},
        body: JSON.stringify({{ device: deviceKey, effective_from_ts: ts }})
      }});
      const d = await r.json();
      if (!d.ok) {{ alert(t('calibration.err_delete', 'Delete failed:') + ' ' + (d.error || '')); return; }}
      await loadCalibration();
    }} catch(e) {{ alert(t('calibration.err_delete', 'Delete failed:') + ' ' + _friendlyErr(e)); }}
  }}

  /* ── Tariff Comparison ── */
  async function loadTariff() {{
    const el = document.getElementById('tariff-content');
    _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
    try {{
      const r = await fetch(seaUrl('/api/tariff_compare'));
      if (!r.ok) throw new Error(r.status);
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      renderTariff(d.data, el);
    }} catch(e) {{
      el.innerHTML = '<p class="error-msg">' + t('web.error_label', 'Error') + ': ' + _friendlyErr(e) + '</p>';
    }}
  }}
  function renderTariff(data, el) {{
    const results = data.results || [];
    if (!results.length) {{
      el.innerHTML = '<div class="card" style="padding:14px"><p class="info-msg">' + t('web.lit.no_consumption','No consumption data available.') + '</p></div>';
      return;
    }}
    // Pick currency symbol from the API response so US / GB / CHF / AU users
    // don't see € on every card. Fallback is € for the EU bidding zones.
    const currency = (data.currency || 'EUR').toUpperCase();
    const symMap = {{EUR:'€', USD:'$', GBP:'£', CHF:'CHF', AUD:'A$', NOK:'kr', SEK:'kr', DKK:'kr', PLN:'zł', CZK:'Kč'}};
    const sym = symMap[currency] || currency;
    const country = data.country || '';
    const zone = data.zone || '';
    let html = '';
    // Header: show which country's templates are being compared so the
    // user knows why (e.g.) Octopus / Tibber / Holaluz are in the list.
    if (country || zone) {{
      html += '<div class="card" style="margin-bottom:10px;padding:10px;font-size:12px;color:var(--muted)">' +
        t('web.tariff.country_hint', 'Comparing against representative {country} tariffs (currency: {currency})', {{country: country || zone, currency: currency}}) +
        '</div>';
    }}
    results.forEach(function(r) {{
      const border = r.is_current ? '2px solid #ff9800' : '1px solid var(--border)';
      const sav = r.is_current ? '' : (r.savings_vs_current_eur > 0
        ? '<span style="color:#4caf50;font-weight:600">▼ ' + r.savings_vs_current_eur.nf(0) + '\u202f' + sym + '/' + t('web.tariff.year', 'year') + '</span>'
        : '<span style="color:#e53935">▲ ' + Math.abs(r.savings_vs_current_eur).nf(0) + '\u202f' + sym + '/' + t('web.tariff.year', 'year') + '</span>');
      const badge = r.is_current ? ' <span style="background:#ff9800;color:#fff;font-size:10px;padding:2px 6px;border-radius:8px">' + t('web.tariff.current', 'Current') + '</span>' : '';
      html += '<div class="card" style="border:' + border + '">' +
        '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:4px">' +
        '<div><b style="font-size:14px">' + esc(r.name) + '</b>' + badge +
        '<br><span style="font-size:11px;color:var(--muted)">' + esc(r.provider) + ' · ' + r.tariff_type.toUpperCase() + '</span></div>' +
        '<div style="text-align:right"><div style="font-size:17px;font-weight:700">' + r.annual_cost_eur.nf(0) + '\u202f' +
        sym + '<span style="font-size:11px;font-weight:400;color:var(--muted)">/' + t('web.tariff.year', 'year') + '</span></div>' + sav + '</div>' +
        '</div></div>';
    }});
    el.innerHTML = html;
  }}

  /* ── Battery ── */
  async function loadBattery() {{
    const el = document.getElementById('bat-content');
    _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
    try {{
      const r = await fetch(seaUrl('/api/battery'));
      if (!r.ok) throw new Error(r.status);
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      if (!_tabSkipRender('battery', el, d.data)) renderBattery(d.data, el);
    }} catch(e) {{
      el.innerHTML = '<p class="error-msg">' + t('web.error_label', 'Error') + ': ' + _friendlyErr(e) + '</p>';
    }}
  }}
  function renderBattery(data, el) {{
    const ml = {{charging: t('battery.mode.charging','Charging'),
                 discharging: t('battery.mode.discharging','Discharging'),
                 idle: t('battery.mode.idle','Idle')}};
    const soc = data.soc_pct || 0;
    const pw = data.power_w || 0;
    const cap = data.capacity_kwh || 0;
    const stored = data.stored_kwh || 0;
    const days = data.window_days || 7;
    const ins = data.insights || {{}};
    const st = ins.stats || {{}};
    const srcBadge = (data.soc_source === 'measured')
      ? '<span class="badge badge-green">' + esc(t('battery.src.measured','measured')) + '</span>'
      : '<span class="badge badge-yellow">' + esc(t('battery.src.estimated','estimated')) + '</span>';
    // Power tile: charge green, discharge red, idle neutral.
    const pwCol = pw > 50 ? SRC_COL.battery : (pw < -50 ? SRC_COL.grid : '');
    // ETA to full (charging) / empty (discharging).
    let eta = '—';
    if (cap > 0) {{
      if (pw > 50) {{ const h = (cap - stored) / (pw/1000.0); if (h > 0 && h < 999) eta = t('battery.eta.full','Full in') + ' ' + _fmtDur(h); }}
      else if (pw < -50) {{ const h = stored / (Math.abs(pw)/1000.0); if (h > 0 && h < 999) eta = t('battery.eta.empty','Empty in') + ' ' + _fmtDur(h); }}
    }}
    const effTxt = (data.avg_efficiency_pct||0).nf(1) + '%' +
      (data.efficiency_measured ? '' : ' <span style="font-size:10px;color:var(--muted)">(' + esc(t('battery.nominal','nominal')) + ')</span>');
    const _mcRaw = function(label, valueHtml, sub) {{
      return '<div class="metric-card"><div class="metric-label">' + esc(label) +
        '</div><div class="metric-value">' + valueHtml +
        '</div><div class="metric-sub">' + (sub ? esc(sub) : '&nbsp;') + '</div></div>';
    }};
    const _d1 = function(v) {{ return (v == null ? 0 : v).nf(1); }};
    const _d2 = function(v) {{ return (v == null ? 0 : v).nf(2); }};
    const _eur = function(v) {{ return (v == null ? 0 : v).nf(2) + '\u202f€'; }};
    const socCol = soc >= 80 ? SRC_COL.battery : (soc >= 30 ? SRC_COL.solar : SRC_COL.grid);

    // ── 1 · Now ──
    let html = '<div class="card" style="margin-bottom:10px">' +
      '<div class="card-title">🔋 ' + esc(t('battery.title','Battery storage')) + ' ' + srcBadge + '</div>' +
      '<div class="bat-gauge" title="' + esc(t('battery.soc','State of charge')) + '"><div class="bat-gauge-fill" style="width:' + Math.max(0, Math.min(100, soc)).toFixed(1) + '%;background:' + socCol + '"></div>' +
      '<div class="bat-gauge-text">' + soc.nf(0) + '\u202f%' + (cap > 0 ? ' · ' + stored.nf(1) + ' / ' + cap.nf(1) + '\u202fkWh' : '') + '</div></div>' +
      '<div class="metric-grid">' +
      _mcRaw(t('battery.power','Power'), '<span style="color:' + pwCol + '">' + (pw > 50 ? '↓ ' : (pw < -50 ? '↑ ' : '')) + fmt(Math.abs(pw),0) + '\u202fW</span>', ml[data.mode] || data.mode) +
      metricCardHtml(t('battery.eta','Forecast'), eta) +
      _mcRaw(t('battery.today_in_out','Today'), '<span style="color:' + SRC_COL.battery + '">↓ ' + _d1(data.today_charged_kwh) + '</span> · <span style="color:' + SRC_COL.grid + '">↑ ' + _d1(data.today_discharged_kwh) + '</span>', 'kWh · ' + t('battery.charged','Charged') + ' · ' + t('battery.discharged','Discharged')) +
      _mcRaw(t('battery.efficiency','Efficiency'), effTxt, t('battery.round_trip','round trip')) +
      '</div></div>';

    // ── 2 · Last 24 h: power + SOC ──
    const p24 = data.power_24h || [];
    const tl = data.soc_timeline || [];
    if (p24.length > 10) {{
      html += '<div class="card" style="margin-bottom:10px"><div class="card-title">' + esc(t('battery.last_24h','Last 24 hours')) + '</div>' +
        '<canvas id="bat-24h-canvas" class="bar-chart" style="height:170px;width:100%"></canvas>' +
        '<div class="bat-legend"><span><span class="co2-dot" style="background:' + SRC_COL.battery + '"></span>' + esc(t('battery.charging_w','charging')) + '</span>' +
        '<span><span class="co2-dot" style="background:' + SRC_COL.grid + '"></span>' + esc(t('battery.discharging_w','discharging')) + '</span>' +
        '<span><span class="co2-dot" style="background:#3b82f6"></span>SOC</span></div></div>';
    }}

    // ── 3 · SOC history ──
    if (tl.length > 1) {{
      const ms = data.measured_since_ts || 0;
      const note = ms > 0 && ms > tl[0][0] + 3600
        ? t('battery.measured_since','measured since {{d}} — before that integrated from the meter').replace('{{d}}', new Date(ms * 1000).toLocaleString(_locale(), {{day:'2-digit', month:'2-digit', hour:'2-digit', minute:'2-digit'}}))
        : (ms > 0 ? t('battery.curve_measured','measured curve') : t('battery.curve_integrated','integrated from the meter power, pinned to the measured state of charge'));
      html += '<div class="card" style="margin-bottom:10px"><div class="card-title">' + esc(t('battery.soc_history','Charge history')) + ' (' + days + ' ' + esc(t('battery.days','days')) + ')</div>' +
        '<canvas id="bat-soc-canvas" class="bar-chart" style="height:150px;width:100%"></canvas>' +
        '<div class="bat-legend"><span style="color:var(--muted)">' + esc(note) + '</span></div></div>';
    }}

    // ── 4 · Daily balance, 30 days ──
    const dl = ins.daily || [];
    const dlHas = dl.some(function(d) {{ return d.discharge_kwh > 0 || d.charge_pv_kwh > 0 || d.charge_grid_kwh > 0; }});
    if (dlHas) {{
      let sumIn = 0, sumOut = 0, sumGrid = 0, best = null, nDays = 0, gridDays = 0;
      dl.forEach(function(d) {{ const i = d.charge_pv_kwh + d.charge_grid_kwh; if (i > 0 || d.discharge_kwh > 0) nDays++; sumIn += i; sumOut += d.discharge_kwh; sumGrid += d.charge_grid_kwh; if (d.charge_grid_kwh > 0.05) gridDays++; if (!best || d.discharge_kwh > best.discharge_kwh) best = d; }});
      html += '<div class="card" style="margin-bottom:10px"><div class="card-title">' + esc(t('battery.daily_title','Day by day')) + ' (' + (ins.long_days || 30) + ' ' + esc(t('battery.days','days')) + ')</div>' +
        '<canvas id="bat-days-canvas" class="bar-chart" style="height:180px;width:100%"></canvas>' +
        '<div class="bat-legend"><span><span class="co2-dot" style="background:' + SRC_COL.solar + '"></span>' + esc(t('battery.from_sun','Charged from the sun')) + '</span>' +
        '<span><span class="co2-dot" style="background:' + SRC_COL.grid + '"></span>' + esc(t('battery.from_grid','Charged from the grid')) + '</span>' +
        '<span><span class="co2-dot" style="background:' + SRC_COL.battery + '"></span>' + esc(t('battery.discharged','Discharged')) + '</span>' +
        '<span><span class="co2-dot" style="background:#3b82f6"></span>' + esc(t('battery.soc_range','SOC low · high')) + '</span></div>' +
        '<div class="metric-grid" style="margin-top:8px">' +
        metricCardHtml(t('battery.avg_in_day','Ø charged / day'), _d1(nDays ? sumIn / nDays : 0) + '\u202fkWh', cap > 0 ? (nDays ? sumIn / nDays / cap * 100 : 0).nf(0) + '\u202f% ' + t('battery.of_capacity','of the capacity') : '') +
        metricCardHtml(t('battery.avg_out_day','Ø discharged / day'), _d1(nDays ? sumOut / nDays : 0) + '\u202fkWh', nDays + ' ' + t('battery.days_with_data','days with data')) +
        metricCardHtml(t('battery.best_day','Biggest day'), best ? _d1(best.discharge_kwh) + '\u202fkWh' : '–', best ? new Date(best.date).toLocaleDateString(_locale(), {{day:'2-digit', month:'2-digit'}}) + ' · ' + t('battery.discharged','Discharged').toLowerCase() : '') +
        metricCardHtml(t('battery.grid_days','Days with grid charging'), String(gridDays), _d1(sumGrid) + '\u202fkWh ' + t('battery.from_grid_short','from the grid')) +
        '</div></div>';
    }}

    // ── 5 · Rhythm of the day ──
    const hp = ins.hour_profile || [];
    if (hp.length === 24 && hp.some(function(h) {{ return h.charge_kwh > 0 || h.discharge_kwh > 0; }})) {{
      html += '<div class="card" style="margin-bottom:10px"><div class="card-title">' + esc(t('battery.rhythm_title','Rhythm of the day')) + ' <span style="font-weight:400;color:var(--muted);font-size:12px">Ø ' + (st.short_days || days) + ' ' + esc(t('battery.days','days')) + '</span></div>' +
        '<canvas id="bat-hour-canvas" class="bar-chart" style="height:150px;width:100%"></canvas>' +
        '<div class="bat-legend"><span><span class="co2-dot" style="background:' + SRC_COL.battery + '"></span>' + esc(t('battery.charged','Charged')) + '</span>' +
        '<span><span class="co2-dot" style="background:' + SRC_COL.grid + '"></span>' + esc(t('battery.discharged','Discharged')) + '</span>' +
        '<span><span class="co2-dot" style="background:#3b82f6"></span>Ø SOC</span></div>' +
        '<div class="bat-chips">' +
        (st.typical_full_at ? '<span class="bat-chip">🔋 ' + esc(t('battery.typical_full','typically full at')) + ' <b>' + st.typical_full_at + '</b> <span style="color:var(--muted)">(' + st.days_full + '/' + (st.short_days || days) + ' ' + esc(t('battery.days','days')) + ')</span></span>' : '<span class="bat-chip">🔋 ' + esc(t('battery.never_full','never full in this window')) + '</span>') +
        (st.typical_empty_at ? '<span class="bat-chip">🪫 ' + esc(t('battery.typical_empty','typically empty at')) + ' <b>' + st.typical_empty_at + '</b> <span style="color:var(--muted)">(' + st.days_empty + '/' + (st.short_days || days) + ')</span></span>' : '<span class="bat-chip">🪫 ' + esc(t('battery.never_empty','never empty in this window')) + '</span>') +
        '</div></div>';
    }}

    // ── 6 · Cycles & use ──
    const cyc = ins.cycles || [];
    html += '<div class="card" style="margin-bottom:10px"><div class="card-title">' + esc(t('battery.cycles_title','Cycles & use')) + ' (' + days + ' ' + esc(t('battery.days','days')) + ')</div>' +
      '<div class="metric-grid">' +
      metricCardHtml(t('battery.cycles','Full cycles'), (data.equivalent_cycles != null ? data.equivalent_cycles.nf(2) : String(data.cycle_count)), st.cycles_per_year_est != null ? '≈ ' + st.cycles_per_year_est.nf(0) + ' ' + t('battery.per_year','per year') : '') +
      metricCardHtml(t('battery.avg_dod','Ø depth of discharge'), st.avg_dod_pct != null ? st.avg_dod_pct.nf(0) + '\u202f%' : '–', cyc.length + ' ' + t('battery.cycles_found','cycles found')) +
      metricCardHtml(t('battery.throughput','Throughput / day'), _d1(st.throughput_kwh_per_day) + '\u202fkWh', st.capacity_turnover_pct != null ? st.capacity_turnover_pct.nf(0) + '\u202f% ' + t('battery.of_capacity','of the capacity') : '') +
      metricCardHtml(t('battery.time_full','Time full'), st.full_share_pct != null ? st.full_share_pct.nf(0) + '\u202f%' : '–', t('battery.time_full_note','surplus had nowhere to go')) +
      metricCardHtml(t('battery.time_empty','Time empty'), st.empty_share_pct != null ? st.empty_share_pct.nf(0) + '\u202f%' : '–', t('battery.time_empty_note','the house ran on the grid')) +
      metricCardHtml(t('battery.period_in_out','Charged · discharged'), _d1(data.total_charged_kwh) + ' · ' + _d1(data.total_discharged_kwh), 'kWh · ' + days + ' ' + t('battery.days','days')) +
      '</div>';
    if (cyc.length) {{
      html += '<div style="overflow-x:auto;margin-top:8px"><table class="bat-cycles"><thead><tr><th style="text-align:left">' + esc(t('battery.cycle_start','Start')) + '</th><th class="col-narrow">' + esc(t('battery.cycle_duration','Duration')) + '</th><th>↓ kWh</th><th>↑ kWh</th><th>' + esc(t('battery.dod_short','DoD')) + '</th><th>η</th></tr></thead><tbody>';
      cyc.slice().reverse().slice(0, 8).forEach(function(c) {{
        const s = new Date(c.start_ts * 1000), e = new Date(c.end_ts * 1000);
        const _nar = window.innerWidth < 520;
        html += '<tr><td style="text-align:left">' + s.toLocaleDateString(_locale(), _nar ? {{day:'2-digit', month:'2-digit'}} : {{weekday:'short', day:'2-digit', month:'2-digit'}}) + ' ' + s.toLocaleTimeString(_locale(), {{hour:'2-digit', minute:'2-digit'}}) + '</td>' +
          '<td class="col-narrow">' + _fmtDur((c.end_ts - c.start_ts) / 3600) + '</td>' +
          '<td style="color:' + SRC_COL.battery + '">' + _d1(c.charge_kwh) + '</td><td style="color:' + SRC_COL.grid + '">' + _d1(c.discharge_kwh) + '</td>' +
          '<td>' + c.depth_pct.nf(0) + '\u202f%</td><td>' + (c.measured && c.efficiency_pct > 0 ? c.efficiency_pct.nf(0) + '\u202f%' : '<span style="color:var(--muted)">–</span>') + '</td></tr>';
      }});
      html += '</tbody></table></div>';
      if (!cyc.some(function(c) {{ return c.measured; }})) html += '<div style="font-size:10.5px;color:var(--muted);margin-top:4px">' + esc(t('battery.eta_needs_measured','η per cycle appears once the curve is measured (a day after this version started)')) + '</div>';
    }}
    html += '</div>';

    // ── 7 · Money ──
    const mo = ins.money;
    if (mo && mo.discharged_kwh > 0) {{
      html += '<div class="card" style="margin-bottom:10px"><div class="card-title">💶 ' + esc(t('battery.money_title','What the battery earns')) + ' (' + (mo.days || 30) + ' ' + esc(t('battery.days','days')) + ')</div>' +
        '<div class="metric-grid">' +
        metricCardHtml(t('battery.money_net','Net benefit'), _eur(mo.net_eur), '≈ ' + (mo.year_est_eur || 0).nf(0) + '\u202f€ ' + t('battery.per_year','per year') + ' · ' + t('battery.seasonal','seasonally weighted')) +
        metricCardHtml(t('battery.money_value','Grid power replaced'), _eur(mo.value_eur), _d1(mo.discharged_kwh) + '\u202fkWh × ' + (ins.unit_price || 0).nf(2) + '\u202f€') +
        metricCardHtml(t('battery.money_forgone','Feed-in given up'), '− ' + _eur(mo.pv_charge_forgone_eur), t('battery.money_forgone_note','the PV charge would have been paid') + ' ' + (ins.feed_in_tariff || 0).nf(3) + '\u202f€/kWh') +
        metricCardHtml(t('battery.money_grid','Grid charging paid'), '− ' + _eur(mo.grid_charge_cost_eur), mo.per_kwh_eur != null ? _d2(mo.per_kwh_eur) + '\u202f€ ' + t('battery.per_kwh_out','per kWh delivered') : '') +
        '</div></div>';
    }}

    // ── 8 · Origin of what is inside — the CO₂ chain's view of the battery.
    const org = data.origin;
    if (org) {{
      html += '<div class="card" style="margin-bottom:10px"><div class="card-title">' + esc(t('battery.origin_title','Where the stored energy came from')) + ' (' + days + ' ' + esc(t('battery.days','days')) + ')</div>' +
        '<div style="display:flex;height:10px;border-radius:5px;overflow:hidden;background:var(--chipbg);margin:6px 0 8px">' +
        '<div style="flex:' + (org.pv_charged_kwh||0) + ';background:' + SRC_COL.solar + '"></div><div style="flex:' + (org.grid_charged_kwh||0) + ';background:' + SRC_COL.grid + '"></div></div>' +
        '<div class="metric-grid">' +
        metricCardHtml(t('battery.from_sun','Charged from the sun'), (org.pv_charged_kwh||0).nf(1) + '\u202fkWh', (100 - (org.grid_share_pct||0)).nf(0) + '\u202f%') +
        metricCardHtml(t('battery.from_grid','Charged from the grid'), (org.grid_charged_kwh||0).nf(1) + '\u202fkWh', (org.grid_share_pct||0).nf(0) + '\u202f%') +
        metricCardHtml(t('battery.kwh_carries','A kWh out carries'), (org.intensity_g_per_kwh||0).nf(0) + '\u202fg CO₂', t('battery.incl_mfg','incl. {{v}} g manufacturing').replace('{{v}}', (org.manufacturing_g_per_kwh||0).nf(0))) +
        metricCardHtml(t('battery.avoided','Avoided by the battery'), (org.avoided_kg||0).nf(2) + '\u202fkg', (org.share_of_load_pct||0).nf(0) + '\u202f% ' + t('web.solar.of_the_load','of the load')) +
        '</div></div>';
    }}

    el.innerHTML = html;
    _zoomReg('battery', function() {{
      try {{ _drawBat24h(p24, tl); }} catch (e) {{}}
      try {{ _drawBatSoc(tl, data.measured_since_ts || 0); }} catch (e) {{}}
      try {{ if (dlHas) _drawBatDays(dl); }} catch (e) {{}}
      try {{ _drawBatHours(hp); }} catch (e) {{}}
    }});
  }}

  // ── charts ──
  // A centred axis label that never leaves the canvas: the last day or hour
  // label sits near the right edge, and a wider word (ru weekday, 390 px
  // phone) used to be cut off there.
  function _fillCentered(ctx, txt, x, y, W) {{
    const half = ctx.measureText(txt).width / 2;
    ctx.fillText(txt, Math.max(half + 1, Math.min(W - half - 1, x)), y);
  }}
  function _batAxisTime(ctx, c, PL, PR, H, t0, t1, stepH) {{
    const iw = c.W - PL - PR;
    ctx.fillStyle = c.muted; ctx.textAlign = 'center'; ctx.font = '9px system-ui,sans-serif';
    const first = new Date(t0 * 1000); first.setMinutes(0, 0, 0);
    let tt = Math.floor(first.getTime() / 1000);
    while (tt < t1) {{
      const d = new Date(tt * 1000);
      if (d.getHours() % stepH === 0) {{
        const x = PL + (tt - t0) / (t1 - t0) * iw;
        if (x >= PL && x <= c.W - PR - 12) _fillCentered(ctx, seaFmt.hourLabel(d.getHours()), x, H - 4, c.W);
      }}
      tt += 3600;
    }}
  }}
  function _drawBat24h(p24, tl) {{
    const c = _cvSetup('bat-24h-canvas');
    if (!c || !p24 || p24.length < 10) return;
    const ctx = c.ctx, W = c.W, H = c.H, PL = 40, PR = 34, PT = 8, PB = 18;
    const iw = W - PL - PR, ih = H - PT - PB;
    const t1 = p24[p24.length - 1][0], t0 = Math.min(p24[0][0], t1 - 86400);
    let maxW = 100; p24.forEach(function(p) {{ maxW = Math.max(maxW, Math.abs(p[1])); }});
    maxW = Math.ceil(maxW / 500) * 500;
    const zeroY = PT + ih / 2;
    const x = function(ts) {{ return PL + (ts - t0) / (t1 - t0) * iw; }};
    const yW = function(w) {{ return zeroY - w / maxW * ih / 2; }};
    ctx.font = '9px system-ui,sans-serif'; ctx.textAlign = 'right'; ctx.fillStyle = c.muted; ctx.strokeStyle = c.grid; ctx.lineWidth = 1;
    [-1, -0.5, 0, 0.5, 1].forEach(function(f) {{ const yy = Math.round(yW(maxW * f)) + 0.5; ctx.beginPath(); ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.fillText((f === 0 ? '0' : (maxW * f / 1000).nf(1) + '\u202fkW'), PL - 4, yy + 3); }});
    // power as thin bars (charge up, green; discharge down, red)
    const bw = Math.max(1, iw / p24.length);
    p24.forEach(function(p) {{
      const w = p[1]; if (Math.abs(w) < 20) return;
      ctx.fillStyle = w > 0 ? SRC_COL.battery : SRC_COL.grid; ctx.globalAlpha = 0.75;
      const xx = x(p[0]);
      if (w > 0) ctx.fillRect(xx - bw / 2, yW(w), bw, zeroY - yW(w)); else ctx.fillRect(xx - bw / 2, zeroY, bw, yW(w) - zeroY);
    }});
    ctx.globalAlpha = 1;
    // SOC on the right axis
    const pts = tl.filter(function(p) {{ return p[0] >= t0 && p[0] <= t1; }});
    if (pts.length > 1) {{
      ctx.strokeStyle = '#3b82f6'; ctx.lineWidth = 2; ctx.beginPath();
      pts.forEach(function(p, i) {{ const yy = PT + ih - p[1] / 100 * ih; i ? ctx.lineTo(x(p[0]), yy) : ctx.moveTo(x(p[0]), yy); }});
      ctx.stroke();
      ctx.fillStyle = '#3b82f6'; ctx.textAlign = 'left';
      ctx.fillText('100 %', W - PR + 3, PT + 8); ctx.fillText('50 %', W - PR + 3, PT + ih / 2 + 3); ctx.fillText('0 %', W - PR + 3, PT + ih);
      const last = pts[pts.length - 1]; ctx.beginPath(); ctx.arc(x(last[0]), PT + ih - last[1] / 100 * ih, 3, 0, Math.PI * 2); ctx.fill();
    }}
    _batAxisTime(ctx, c, PL, PR, H, t0, t1, 4);
  }}
  function _drawBatSoc(tl, measuredSince) {{
    const c = _cvSetup('bat-soc-canvas');
    if (!c || !tl || tl.length < 2) return;
    const ctx = c.ctx, W = c.W, H = c.H, PL = 34, PR = 6, PT = 8, PB = 18;
    const iw = W - PL - PR, ih = H - PT - PB;
    const t0 = tl[0][0], t1 = tl[tl.length - 1][0];
    const x = function(ts) {{ return PL + (ts - t0) / Math.max(1, t1 - t0) * iw; }};
    const y = function(s) {{ return PT + ih - s / 100 * ih; }};
    ctx.font = '9px system-ui,sans-serif'; ctx.textAlign = 'right'; ctx.fillStyle = c.muted; ctx.strokeStyle = c.grid; ctx.lineWidth = 1;
    [0, 50, 100].forEach(function(s) {{ const yy = Math.round(y(s)) + 0.5; ctx.beginPath(); ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.fillText(s + '%', PL - 4, yy + 3); }});
    // day separators + labels
    ctx.textAlign = 'center';
    const d0 = new Date(t0 * 1000); d0.setHours(24, 0, 0, 0);
    for (let tt = Math.floor(d0.getTime() / 1000); tt < t1; tt += 86400) {{
      const xx = Math.round(x(tt)) + 0.5; ctx.strokeStyle = c.grid; ctx.beginPath(); ctx.moveTo(xx, PT); ctx.lineTo(xx, PT + ih); ctx.stroke();
      const dd = new Date(tt * 1000); ctx.fillStyle = c.muted; _fillCentered(ctx, dd.toLocaleDateString(_locale(), {{weekday:'short'}}), x(tt + 43200), H - 4, W);
    }}
    // area + line; integrated stretch dashed
    const seg = function(pts, dashed) {{
      if (pts.length < 2) return;
      ctx.beginPath(); pts.forEach(function(p, i) {{ i ? ctx.lineTo(x(p[0]), y(p[1])) : ctx.moveTo(x(p[0]), y(p[1])); }});
      ctx.lineTo(x(pts[pts.length - 1][0]), PT + ih); ctx.lineTo(x(pts[0][0]), PT + ih); ctx.closePath();
      ctx.fillStyle = 'rgba(59,130,246,' + (dashed ? '0.08' : '0.16') + ')'; ctx.fill();
      ctx.beginPath(); pts.forEach(function(p, i) {{ i ? ctx.lineTo(x(p[0]), y(p[1])) : ctx.moveTo(x(p[0]), y(p[1])); }});
      ctx.strokeStyle = '#3b82f6'; ctx.lineWidth = 1.8; ctx.setLineDash(dashed ? [4, 3] : []); ctx.stroke(); ctx.setLineDash([]);
    }};
    if (measuredSince > t0) {{ seg(tl.filter(function(p) {{ return p[0] <= measuredSince; }}), true); seg(tl.filter(function(p) {{ return p[0] >= measuredSince; }}), false); }}
    else seg(tl, measuredSince === 0);
    // min / max markers
    let mn = tl[0], mx = tl[0]; tl.forEach(function(p) {{ if (p[1] < mn[1]) mn = p; if (p[1] > mx[1]) mx = p; }});
    ctx.fillStyle = c.muted; ctx.textAlign = 'center'; ctx.font = '9px system-ui,sans-serif';
    ctx.fillStyle = SRC_COL.grid; ctx.beginPath(); ctx.arc(x(mn[0]), y(mn[1]), 3, 0, Math.PI * 2); ctx.fill(); ctx.fillText(mn[1].nf(0) + '%', Math.min(W - 16, Math.max(PL + 12, x(mn[0]))), Math.min(PT + ih - 2, y(mn[1]) + 12));
    ctx.fillStyle = SRC_COL.battery; ctx.beginPath(); ctx.arc(x(mx[0]), y(mx[1]), 3, 0, Math.PI * 2); ctx.fill();
  }}
  function _drawBatDays(dl) {{
    const c = _cvSetup('bat-days-canvas');
    if (!c || !dl || dl.length < 2) return;
    const ctx = c.ctx, W = c.W, H = c.H, PL = 36, PR = 30, PT = 8, PB = 18;
    const n = dl.length, iw = W - PL - PR, ih = H - PT - PB;
    let maxV = 0.5; dl.forEach(function(d) {{ maxV = Math.max(maxV, d.charge_pv_kwh + d.charge_grid_kwh, d.discharge_kwh); }});
    const half = ih / 2, zeroY = PT + half;
    const x = function(i) {{ return PL + i * iw / n; }};
    const bw = Math.max(2, iw / n * 0.7);
    ctx.font = '9px system-ui,sans-serif'; ctx.textAlign = 'right'; ctx.fillStyle = c.muted; ctx.strokeStyle = c.grid; ctx.lineWidth = 1;
    [-1, -0.5, 0.5, 1].forEach(function(f) {{ const yy = Math.round(zeroY - f * half) + 0.5; ctx.beginPath(); ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.fillText((maxV * Math.abs(f)).nf(0), PL - 4, yy + 3); }});
    dl.forEach(function(d, i) {{
      const x0 = x(i) + (iw / n - bw) / 2;
      let y = zeroY;
      [[d.charge_pv_kwh, SRC_COL.solar], [d.charge_grid_kwh, SRC_COL.grid]].forEach(function(s) {{ const hh = s[0] / maxV * half; if (hh <= 0) return; ctx.fillStyle = s[1]; ctx.globalAlpha = 0.9; ctx.fillRect(x0, y - hh, bw, hh); y -= hh; }});
      if (d.discharge_kwh > 0) {{ const hh = d.discharge_kwh / maxV * half; ctx.fillStyle = SRC_COL.battery; ctx.globalAlpha = 0.9; ctx.fillRect(x0, zeroY + 1, bw, hh); }}
      ctx.globalAlpha = 1;
    }});
    ctx.strokeStyle = c.muted; ctx.beginPath(); ctx.moveTo(PL, Math.round(zeroY) + 0.5); ctx.lineTo(W - PR, Math.round(zeroY) + 0.5); ctx.stroke();
    // SOC low/high band on the right axis (0..100 over the whole height)
    ctx.strokeStyle = '#3b82f6'; ctx.lineWidth = 1.5; ctx.setLineDash([3, 3]);
    ['soc_max', 'soc_min'].forEach(function(k) {{ let started = false; ctx.beginPath(); dl.forEach(function(d, i) {{ if (d[k] == null) return; const yy = PT + ih - d[k] / 100 * ih; started ? ctx.lineTo(x(i) + iw / n / 2, yy) : ctx.moveTo(x(i) + iw / n / 2, yy); started = true; }}); ctx.stroke(); }});
    ctx.setLineDash([]);
    ctx.fillStyle = '#3b82f6'; ctx.textAlign = 'left'; ctx.fillText('100%', W - PR + 3, PT + 8); ctx.fillText('0%', W - PR + 3, PT + ih);
    ctx.fillStyle = c.muted; ctx.textAlign = 'center';
    const _st = Math.max(1, Math.round(n / Math.max(2, Math.floor(iw / 52))));
    dl.forEach(function(d, i) {{ if (i === n - 1 || (i % _st === 0 && n - 1 - i >= _st / 2)) _fillCentered(ctx, d.date.slice(8) + '.' + d.date.slice(5, 7) + '.', x(i) + iw / n / 2, H - 4, W); }});
  }}
  function _drawBatHours(hp) {{
    const c = _cvSetup('bat-hour-canvas');
    if (!c || !hp || hp.length !== 24) return;
    const ctx = c.ctx, W = c.W, H = c.H, PL = 36, PR = 30, PT = 8, PB = 18;
    const iw = W - PL - PR, ih = H - PT - PB, n = 24;
    let maxV = 0.2; hp.forEach(function(h) {{ maxV = Math.max(maxV, h.charge_kwh, h.discharge_kwh); }});
    const half = ih / 2, zeroY = PT + half;
    const x = function(i) {{ return PL + i * iw / n; }};
    const bw = Math.max(2, iw / n * 0.62);
    ctx.font = '9px system-ui,sans-serif'; ctx.textAlign = 'right'; ctx.fillStyle = c.muted; ctx.strokeStyle = c.grid; ctx.lineWidth = 1;
    [-1, 0, 1].forEach(function(f) {{ const yy = Math.round(zeroY - f * half) + 0.5; ctx.beginPath(); ctx.moveTo(PL, yy); ctx.lineTo(W - PR, yy); ctx.stroke(); ctx.fillText(f === 0 ? '0' : maxV.nf(1), PL - 4, yy + 3); }});
    hp.forEach(function(h, i) {{
      const x0 = x(i) + (iw / n - bw) / 2;
      if (h.charge_kwh > 0) {{ const hh = h.charge_kwh / maxV * half; ctx.fillStyle = SRC_COL.battery; ctx.globalAlpha = 0.9; ctx.fillRect(x0, zeroY - hh, bw, hh); }}
      if (h.discharge_kwh > 0) {{ const hh = h.discharge_kwh / maxV * half; ctx.fillStyle = SRC_COL.grid; ctx.globalAlpha = 0.9; ctx.fillRect(x0, zeroY + 1, bw, hh); }}
      ctx.globalAlpha = 1;
    }});
    ctx.strokeStyle = '#3b82f6'; ctx.lineWidth = 2; ctx.beginPath(); let started = false;
    hp.forEach(function(h, i) {{ if (h.soc_pct == null) return; const yy = PT + ih - h.soc_pct / 100 * ih; started ? ctx.lineTo(x(i) + iw / n / 2, yy) : ctx.moveTo(x(i) + iw / n / 2, yy); started = true; }});
    ctx.stroke();
    ctx.fillStyle = '#3b82f6'; ctx.textAlign = 'left'; ctx.fillText('100%', W - PR + 3, PT + 8); ctx.fillText('0%', W - PR + 3, PT + ih);
    ctx.fillStyle = c.muted; ctx.textAlign = 'center';
    hp.forEach(function(h, i) {{ if (i % 3 === 0) _fillCentered(ctx, String(i).padStart(2, '0'), x(i) + iw / n / 2, H - 4, W); }});
  }}

  // Format a duration in hours as "Xh Ym" / "Ym".
  function _fmtDur(h) {{
    return _fmtMinutes(Math.round(h * 60));
  }}

  /* ── AI Advisor ── */
  async function loadAdvisor() {{
    const el = document.getElementById('advisor-content');
    _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
    try {{
      const r = await fetch(seaUrl('/api/advisor'));
      if (!r.ok) throw new Error(r.status);
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      renderAdvisor(d.data, el);
    }} catch(e) {{
      el.innerHTML = '<p class="error-msg">' + t('web.error_label', 'Error') + ': ' + _friendlyErr(e) + '</p>';
    }}
  }}
  function renderAdvisor(data, el) {{
    let html = '<div class="card" style="margin-bottom:10px;text-align:center">' +
      '<div class="card-title">🤖 ' + t('advisor.card_title','AI Energy Advisor') + '</div>' +
      '<div style="font-size:20px;font-weight:700;color:#4caf50;padding:8px 0">💰 ' +
      t('web.advisor.savings_potential_year','{{v}} €/year savings potential', {{v: (data.total_savings_potential_eur||0).nf(0)}}) + '</div></div>';
    if (data.llm_summary) {{
      html += '<div class="card" style="margin-bottom:10px"><div class="card-title">🤖 ' + t('web.advisor.llm_summary', 'AI summary') + '</div>' +
        '<div style="padding:4px 0">' + esc(data.llm_summary) + '</div></div>';
    }}
    (data.tips || []).forEach(function(tip) {{
      const sav = tip.potential_savings_eur > 0
        ? '<div style="color:#4caf50;font-size:12px;margin-top:4px">💰 ' + tip.potential_savings_eur.nf(0) + '\u202f' + t('web.unit.eur_per_year','€/year') + '</div>'
        : '';
      html += '<div class="card"><div class="card-title">' + tip.icon + ' ' + esc(tip.title) + '</div>' +
        '<div style="color:var(--muted);font-size:12px">' + esc(tip.description) + '</div>' + sav + '</div>';
    }});
    el.innerHTML = html;
  }}

  /* ── Goals & Gamification ── */
  async function loadGoals() {{
    const el = document.getElementById('goals-content');
    _spinner(el, _quietRefresh, '<p class="loading-msg">' + t('web.loading', 'Loading…') + '</p>');
    try {{
      const r = await fetch(seaUrl('/api/goals'));
      if (!r.ok) throw new Error(r.status);
      const d = await r.json();
      if (!d.ok) throw new Error(d.error || 'unknown');
      if (!_tabSkipRender('goals', el, d.data)) renderGoals(d.data, el);
    }} catch(e) {{
      el.innerHTML = '<p class="error-msg">' + t('web.error_label', 'Error') + ': ' + _friendlyErr(e) + '</p>';
    }}
  }}
  function _glBar(pct, h) {{
    h = h || 6;
    return '<div style="height:' + h + 'px;background:var(--border);border-radius:3px;margin-top:4px">' +
      '<div style="height:100%;width:' + Math.min(pct,100) + '%;background:' +
      (pct <= 100 ? '#4caf50' : '#e53935') + ';border-radius:3px"></div></div>';
  }}
  function _glCard(icon, label, value, sub) {{
    return '<div class="card"><div class="metric-label">' + icon + ' ' + label + '</div><div class="metric-value">' + value + '</div>' +
      (sub ? '<div style="font-size:10px;color:var(--muted);margin-top:2px">' + sub + '</div>' : '') + '</div>';
  }}

  function renderGoals(data, el) {{
    var html = '';
    var s = data.streak || {{}};
    var wg = data.weekly_goal || {{}};
    var mg = data.monthly_goal || {{}};

    // ── Level & XP Hero ──────────────────────────────────────
    var lvl = data.level || 1;
    var xp = data.xp || 0;
    var xpNext = data.xp_for_next || 100;
    var xpIn = data.xp_in_level || 0;
    var lpct = data.level_progress_pct || 0;
    var lvlTitle = lvl >= 20 ? '\U0001f451 ' + t('web.goals.rank.master', 'Master') : lvl >= 15 ? '\U0001f48e ' + t('web.goals.rank.diamond', 'Diamond') : lvl >= 10 ? '\U0001f947 ' + t('web.goals.rank.gold', 'Gold') : lvl >= 5 ? '\U0001f948 ' + t('web.goals.rank.silver', 'Silver') : '\U0001f949 ' + t('web.goals.rank.bronze', 'Bronze');
    html += '<div class="card" style="text-align:center;margin-bottom:10px;position:relative;overflow:hidden">';
    html += '<div style="position:absolute;top:0;left:0;height:100%;width:' + lpct + '%;background:rgba(76,175,80,0.08)"></div>';
    html += '<div style="position:relative;z-index:1">';
    html += '<div style="font-size:36px;font-weight:800;color:var(--accent)">' + esc(t('web.goals.level', 'Level')) + ' ' + lvl + '</div>';
    html += '<div style="font-size:13px;color:var(--muted);margin-top:2px">' + lvlTitle + ' \u2022 ' + xp + ' XP</div>';
    html += _glBar(lpct, 8);
    html += '<div style="font-size:10px;color:var(--muted);margin-top:2px">' + xpIn + ' / ' + xpNext + ' XP ' + t('web.goals.to_next', 'to next level') + '</div>';
    html += '</div></div>';

    // ── Streak Hero ──────────────────────────────────────────
    var fire = '';
    for (var fi = 0; fi < Math.min(s.current_days || 0, 10); fi++) fire += '\U0001f525';
    if (!fire) fire = '\u2744\ufe0f';
    html += '<div class="card" style="text-align:center;margin-bottom:10px">';
    html += '<div style="font-size:24px">' + fire + '</div>';
    html += '<div style="font-size:20px;font-weight:700">' + (s.current_days || 0) + ' ' + t('web.goals.streak_days', 'Day streak') + '</div>';
    html += '<div style="font-size:11px;color:var(--muted)">' + t('web.goals.best_streak', 'Best') + ': ' + (s.best_days || 0) + ' ' + t('web.goals.days', 'Days') + '</div>';
    html += '</div>';

    // ── Goal cards (weekly + monthly) ────────────────────────
    html += '<div class="nilm-two-col">';
    // Weekly
    html += '<div class="card">';
    html += '<div style="display:flex;justify-content:space-between;align-items:center">';
    html += '<div class="card-title">\U0001f4c5 ' + t('web.goals.weekly', 'Weekly goal') + '</div>';
    html += '<span style="font-size:18px">' + (!wg.target_kwh ? '' : wg.achieved ? '\u2705' : '\u23f3') + '</span></div>';
    html += '<div style="font-size:22px;font-weight:700;margin:6px 0">' + (wg.actual_kwh||0).nf(1) + ' <span style="font-size:14px;color:var(--muted)">' + (wg.target_kwh ? '/ ' + wg.target_kwh.nf(1) + '\u202f' : '') + 'kWh</span></div>';
    html += _glBar(wg.progress_pct||0, 10);
    html += '<div style="font-size:11px;color:var(--muted);margin-top:4px">';
    if (!wg.target_kwh) html += esc(t('web.goals.none_week', 'No goal yet: it needs one week measured in full. You can also enter your own in the settings.'));
    else if (wg.achieved) html += '\u2705 ' + t('web.goals.achieved', 'On track') + ' \u2013 ' + (wg.saved_kwh||0).nf(1) + '\u202fkWh ' + t('web.goals.saved', 'saved');
    else if ((wg.actual_kwh||0) > (wg.target_kwh||0) && (wg.target_kwh||0) > 0) html += '\u26a0\ufe0f ' + t('web.goals.exceeded', 'Over the goal by {{v}} kWh', {{v: ((wg.actual_kwh||0) - (wg.target_kwh||0)).nf(1)}});
    else html += '\u23f3 ' + t('web.goals.remaining', 'Noch') + ' ' + (wg.remaining_kwh||0).nf(1) + '\u202fkWh ' + t('web.goals.to_go', 'to go');
    html += '</div></div>';
    // Monthly
    html += '<div class="card">';
    html += '<div style="display:flex;justify-content:space-between;align-items:center">';
    html += '<div class="card-title">\U0001f4c6 ' + t('web.goals.monthly', 'Monthly goal') + '</div>';
    html += '<span style="font-size:18px">' + (!mg.target_kwh ? '' : mg.achieved ? '\u2705' : '\u23f3') + '</span></div>';
    html += '<div style="font-size:22px;font-weight:700;margin:6px 0">' + (mg.actual_kwh||0).nf(1) + ' <span style="font-size:14px;color:var(--muted)">' + (mg.target_kwh ? '/ ' + mg.target_kwh.nf(1) + '\u202f' : '') + 'kWh</span></div>';
    html += _glBar(mg.progress_pct||0, 10);
    html += '<div style="font-size:11px;color:var(--muted);margin-top:4px">';
    if (!mg.target_kwh) html += esc(t('web.goals.none_month', 'No goal yet: it needs one month measured in full. You can also enter your own in the settings.'));
    else if (mg.achieved) html += '\u2705 ' + t('web.goals.achieved', 'On track') + ' \u2013 ' + (mg.saved_kwh||0).nf(1) + '\u202fkWh ' + t('web.goals.saved', 'saved');
    else if ((mg.actual_kwh||0) > (mg.target_kwh||0) && (mg.target_kwh||0) > 0) html += '\u26a0\ufe0f ' + t('web.goals.exceeded', 'Over the goal by {{v}} kWh', {{v: ((mg.actual_kwh||0) - (mg.target_kwh||0)).nf(1)}});
    else html += '\u23f3 ' + t('web.goals.remaining', 'Noch') + ' ' + (mg.remaining_kwh||0).nf(1) + '\u202fkWh ' + t('web.goals.to_go', 'to go');
    html += '</div></div>';
    html += '</div>';

    // ── Statistics overview ──────────────────────────────────
    var sav = data.savings_eur || {{}};
    html += '<div class="nilm-metrics" style="margin-top:10px">';
    html += _glCard('\U0001f4ca', t('web.goals.avg_daily', 'Daily Ø'), (data.avg_daily_kwh||0).nf(1) + '\u202fkWh', '');
    html += _glCard('\U0001f3af', t('web.goals.target', 'Daily target'), (data.daily_target_kwh||0).nf(1) + '\u202fkWh', t('web.goals.of_avg', '90% of average'));
    html += _glCard('\u2705', t('web.goals.days_under', 'Days under target'), (data.days_under_target||0) + ' / ' + (data.days_total||0), '');
    // Month as the figure, week and price below: "€/W • €/M" was cryptic and wrapped.
    html += _glCard('\U0001f4b0', t('web.goals.saved_month', 'Saved this month'), (sav.monthly||0).nf(2) + '\u202f\u20ac',
      t('web.goals.saved_week', '{{v}} € this week', {{v: (sav.weekly||0).nf(2)}}) + (sav.price_kwh ? ' \u00b7 ' + sav.price_kwh.nf(2) + '\u202f\u20ac/kWh' : ''));
    html += '</div>';

    // ── Daily chart (30 days) ────────────────────────────────
    if (data.daily_history && data.daily_history.length > 0) {{
      html += '<div class="card" style="margin-top:10px"><div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:6px;text-transform:uppercase;letter-spacing:.5px">' + t('web.goals.daily_chart', '30-day consumption') + '</div>';
      html += '<canvas id="gl-daily-chart" style="width:100%;height:200px"></canvas></div>';
    }}

    // ── Weekly trend chart ───────────────────────────────────
    if (data.weekly_history && data.weekly_history.length > 0) {{
      html += '<div class="card" style="margin-top:10px"><div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:6px;text-transform:uppercase;letter-spacing:.5px">' + t('web.goals.weekly_chart', 'Weekly trend') + '</div>';
      html += '<canvas id="gl-weekly-chart" style="width:100%;height:180px"></canvas></div>';
    }}

    // ── Best / Worst days ────────────────────────────────────
    if (data.best_days && data.best_days.length > 0) {{
      html += '<div class="nilm-two-col" style="margin-top:10px">';
      html += '<div class="card"><div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:6px;text-transform:uppercase;letter-spacing:.5px">\U0001f3c6 ' + t('web.goals.best_days', 'Top 10 best days') + '</div>';
      data.best_days.forEach(function(d, i) {{
        var medal = ['\U0001f947','\U0001f948','\U0001f949'][i] || '\U0001f539';
        var pct = data.daily_target_kwh > 0 ? Math.round(d.kwh / data.daily_target_kwh * 100) : 0;
        html += '<div style="display:flex;justify-content:space-between;align-items:center;padding:3px 0;border-bottom:1px solid var(--border);font-size:12px">';
        html += '<span>' + medal + ' ' + d.date.slice(5) + '</span>';
        html += '<span style="font-weight:600;color:#4caf50">' + d.kwh.nf(1) + '\u202fkWh <span style="color:var(--muted);font-weight:400">(' + pct + '%)</span></span></div>';
      }});
      html += '</div>';
      if (data.worst_days && data.worst_days.length > 0) {{
        html += '<div class="card"><div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:6px;text-transform:uppercase;letter-spacing:.5px">\U0001f4a5 ' + t('web.goals.worst_days', 'Top 5 worst days') + '</div>';
        data.worst_days.forEach(function(d) {{
          var pct = data.daily_target_kwh > 0 ? Math.round(d.kwh / data.daily_target_kwh * 100) : 0;
          html += '<div style="display:flex;justify-content:space-between;align-items:center;padding:3px 0;border-bottom:1px solid var(--border);font-size:12px">';
          html += '<span>' + d.date.slice(5) + '</span>';
          html += '<span style="font-weight:600;color:#e53935">' + d.kwh.nf(1) + '\u202fkWh <span style="color:var(--muted);font-weight:400">(' + pct + '%)</span></span></div>';
        }});
        html += '</div>';
      }}
      html += '</div>';
    }}

    // ── Badges ───────────────────────────────────────────────
    html += '<div class="card" style="margin-top:10px"><div style="font-size:12px;font-weight:650;color:var(--muted);margin-bottom:8px;text-transform:uppercase;letter-spacing:.5px">\U0001f3c6 ' + t('web.goals.badges', 'Abzeichen') + ' (' + (data.unlocked_count||0) + '/' + (data.total_badges||0) + ')</div>';
    html += '<div data-layout-ok="badge list, last row may be short" style="display:grid;grid-template-columns:repeat(auto-fill,minmax(140px,1fr));gap:8px">';
    (data.badges || []).forEach(function(b) {{
      var unlocked = b.unlocked;
      html += '<div style="background:var(--bg);border:1px solid var(--border);border-radius:8px;padding:8px;text-align:center">';
      html += '<div style="font-size:26px;opacity:' + (unlocked ? '1' : '0.45') + '">' + b.icon + '</div>';
      html += '<div style="font-size:11px;font-weight:600;margin-top:3px">' + (unlocked ? '' : '\U0001f512 ') + esc(t('web.goals.badge.' + b.badge_id + '.name', b.name)) + '</div>';
      html += '<div style="font-size:9px;color:var(--muted);margin-top:1px">' + esc(t('web.goals.badge.' + b.badge_id + '.desc', b.description)) + '</div>';
      html += _glBar(b.progress_pct || 0, 4);
      html += '<div style="font-size:9px;color:var(--muted);margin-top:2px">' + Math.round(b.progress_pct || 0) + '%</div>';
      html += '</div>';
    }});
    html += '</div></div>';

    el.innerHTML = html;

    // Draw charts
    _zoomReg('goals', function() {{
      if (data.daily_history && data.daily_history.length > 0) _glDrawDailyChart(data.daily_history, data.daily_target_kwh || 0);
      if (data.weekly_history && data.weekly_history.length > 0) _glDrawWeeklyChart(data.weekly_history);
    }});
  }}

  function _glInitCanvas(id) {{
    var el = document.getElementById(id);
    if (!el) return null;
    var dpr = window.devicePixelRatio || 1;
    var rect = el.getBoundingClientRect();
    el.width = rect.width * dpr; el.height = rect.height * dpr;
    var ctx = el.getContext('2d'); ctx.scale(dpr, dpr);
    return {{ctx: ctx, W: rect.width, H: rect.height}};
  }}

  function _glDrawDailyChart(daily, target) {{
    var c = _glInitCanvas('gl-daily-chart');
    if (!c) return;
    var ctx = c.ctx, W = c.W, H = c.H;
    var muted = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
    var border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';
    var pad = {{top: 10, right: 12, bottom: 28, left: 44}};
    var cW = W - pad.left - pad.right, cH = H - pad.top - pad.bottom;
    var n = daily.length;
    var maxK = Math.max(target * 1.3, Math.max.apply(null, daily.map(function(d){{ return d.kwh; }})) * 1.1) || 1;
    var barW = Math.max(2, (cW / n) - 2);

    // Grid
    ctx.strokeStyle = border; ctx.lineWidth = 0.5;
    ctx.fillStyle = muted; ctx.font = '10px sans-serif'; ctx.textAlign = 'right';
    for (var i = 0; i <= 4; i++) {{
      var gy = pad.top + cH - (cH * i / 4);
      ctx.beginPath(); ctx.moveTo(pad.left, gy); ctx.lineTo(pad.left + cW, gy); ctx.stroke();
      ctx.fillText((maxK * i / 4).nf(1), pad.left - 4, gy + 3);
    }}

    // Target line
    if (target > 0) {{
      var ty = pad.top + cH - cH * (target / maxK);
      ctx.strokeStyle = '#4caf50'; ctx.lineWidth = 1.5; ctx.setLineDash([6, 3]);
      ctx.beginPath(); ctx.moveTo(pad.left, ty); ctx.lineTo(pad.left + cW, ty); ctx.stroke();
      ctx.setLineDash([]);
    }}

    // Bars
    daily.forEach(function(d, i) {{
      var x = pad.left + (cW * i / n) + 1;
      var bh = cH * (d.kwh / maxK);
      ctx.fillStyle = d.under ? 'rgba(76,175,80,0.7)' : (d.kwh > 0 ? 'rgba(229,57,53,0.6)' : 'rgba(150,150,150,0.2)');
      ctx.fillRect(x, pad.top + cH - bh, barW, bh);
    }});
    // The name of the line stands on the bars, at its right end (beside the chart there is no room for it).
    if (target > 0) {{
      var txt = t('web.goals.target', 'Target') + ' ' + target.nf(1) + '\u202fkWh';
      ctx.font = '600 10px sans-serif'; ctx.textAlign = 'right';
      var tw = ctx.measureText(txt).width + 10, lx = pad.left + cW, ly = ty - 18 < pad.top ? ty + 3 : ty - 18;
      ctx.fillStyle = '#2e7d32'; ctx.fillRect(lx - tw, ly, tw, 15);
      ctx.fillStyle = '#fff'; ctx.fillText(txt, lx - 5, ly + 11);
    }}

    // X-axis
    ctx.fillStyle = muted; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
    var step = Math.max(1, Math.floor(n / (W < 400 ? 5 : 10)));
    for (var i = 0; i < n; i += step) {{
      ctx.fillText(daily[i].date.slice(5), pad.left + (cW * (i + 0.5) / n), pad.top + cH + 16);
    }}
  }}

  function _glDrawWeeklyChart(weekly) {{
    var c = _glInitCanvas('gl-weekly-chart');
    if (!c) return;
    var ctx = c.ctx, W = c.W, H = c.H;
    var muted = getComputedStyle(document.body).getPropertyValue('--muted') || '#999';
    var border = getComputedStyle(document.body).getPropertyValue('--border') || '#e0e0e0';
    var pad = {{top: 10, right: 12, bottom: 28, left: 44}};
    var cW = W - pad.left - pad.right, cH = H - pad.top - pad.bottom;
    var n = weekly.length;
    var maxK = Math.max.apply(null, weekly.map(function(w){{ return Math.max(w.kwh, w.target); }})) * 1.15 || 1;
    var barW = Math.max(8, (cW / n) * 0.6);

    // Grid
    ctx.strokeStyle = border; ctx.lineWidth = 0.5;
    ctx.fillStyle = muted; ctx.font = '10px sans-serif'; ctx.textAlign = 'right';
    for (var i = 0; i <= 4; i++) {{
      var gy = pad.top + cH - (cH * i / 4);
      ctx.beginPath(); ctx.moveTo(pad.left, gy); ctx.lineTo(pad.left + cW, gy); ctx.stroke();
      ctx.fillText((maxK * i / 4).nf(0), pad.left - 4, gy + 3);
    }}

    // Bars + target markers
    weekly.forEach(function(w, i) {{
      var x = pad.left + (cW * (i + 0.5) / n) - barW / 2;
      var bh = cH * (w.kwh / maxK);
      ctx.fillStyle = !w.target ? 'rgba(120,144,156,0.6)' : w.kwh <= w.target ? 'rgba(76,175,80,0.7)' : 'rgba(229,57,53,0.6)';
      ctx.fillRect(x, pad.top + cH - bh, barW, bh);
      // Target marker
      if (w.target > 0) {{
        var ty = pad.top + cH - cH * (w.target / maxK);
        ctx.strokeStyle = '#4caf50'; ctx.lineWidth = 2;
        ctx.beginPath(); ctx.moveTo(x - 2, ty); ctx.lineTo(x + barW + 2, ty); ctx.stroke();
      }}
      // Value on top
      ctx.fillStyle = muted; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
      ctx.fillText(w.kwh.nf(0), x + barW / 2, pad.top + cH - bh - 4);
    }});

    // X-axis (week labels)
    ctx.fillStyle = muted; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
    weekly.forEach(function(w, i) {{
      var lbl = w.week_start.slice(5);
      ctx.fillText(lbl, pad.left + (cW * (i + 0.5) / n), pad.top + cH + 16);
    }});
  }}

  /* ── Language selector ── */
  (function() {{
    const sel = document.getElementById('lang-select');
    if (sel) sel.value = '{lang}';
  }})();
  function setLanguage(lang) {{
    fetch(seaUrl('/api/run'), {{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{action:'set_language',params:{{language:lang}}}})}}
    ).then(()=>window.location.reload()).catch(()=>{{}});
  }}

  // Hide tabs for disabled features
  (function() {{
    fetch(seaUrl('/api/config')).then(function(r){{ return r.json(); }}).then(function(cfg) {{
      var ft = cfg.features || {{}};
      // Feature-to-pane mapping (feature key → pane id)
      var map = {{
        solar:'solar', weather:'weather', co2:'co2',
        anomalies:'anomalies', forecast:'forecast',
        ev:'ev', ev_log:'ev_log', smart_sched:'smart_sched',
        tariff:'tariff', battery:'battery', advisor:'advisor',
        goals:'goals', tenants:'tenants', device_control:'control'
      }};
      Object.keys(map).forEach(function(fk) {{
        if (ft[fk]) return; // enabled → keep visible
        var paneId = map[fk];
        // Hide nav button, drawer item, and pane
        document.querySelectorAll('[data-feature="' + fk + '"]').forEach(function(el) {{
          el.style.display = 'none';
        }});
        var pane = document.getElementById('pane-' + paneId);
        if (pane) pane.style.display = 'none';
      }});
      // If current pane got hidden, fall back to live
      if (currentPane && !ft[currentPane] && map[currentPane]) {{
        switchPane('live', document.querySelector('.nav-btn[onclick*="live"]'));
      }}
    }}).catch(function(){{}});
  }})();

  /* The hero is built by the skin, asynchronously — a delegated listener is
     bound before it exists and keeps working when it is rebuilt.  The pause
     button inside the hero must stay a button, so it is excluded. */
  document.addEventListener('click', function(ev) {{
    var t0 = ev.target;
    if (!t0 || !t0.closest) return;
    if (t0.closest('#au-anim') || t0.closest('.li-card') || t0.closest('#li-toggle')) return;
    if (!t0.closest('#au-hero')) return;
    toggleInsights();
  }});
  document.addEventListener('keydown', function(ev) {{
    if (ev.key !== 'Enter' && ev.key !== ' ') return;
    var h = document.activeElement;
    if (!h || h.id !== 'au-hero') return;
    ev.preventDefault(); toggleInsights();
  }});
  try {{ if (_insightsOpen) toggleInsights(true); }} catch(e) {{}}

  // Always start the persistent /api/state polling regardless of which pane
  // is initially active so cross-tab live updates work from page load.
  startLivePolling();
  // Start background polling for the update banner on the Live tab.
  startUpdateBannerPolling();

  // Restore last pane
  const last = localStorage.getItem('sea_pane');
  if (last && last !== 'live') {{
    const btn = document.querySelector('.nav-btn[onclick*="' + last + '"]');
    if (btn) switchPane(last, btn);
    else startLive();
  }} else {{
    startLive();
  }}

  // Warm the Heatmap cache in the background for every device so the tab is
  // instant even before it's first opened (a user's request — the heatmap was
  // slow to load and flickered). Deferred so it never competes with the
  // initial live render.
  setTimeout(function() {{ try {{ prefetchAllHeatmaps(); }} catch(e) {{}} }}, 2000);

  // Sequentially warm *every* visible tab in the background so the pane the
  // user clicks next is already loaded — and re-warm on focus after the page
  // has been sitting idle. Deferred a little further than the heatmap warm so
  // the first live render is never delayed.
  setTimeout(function() {{ try {{ prefetchAllTabs(); }} catch(e) {{}} }}, 2500);
  window.addEventListener('focus', function() {{ try {{ _onAnalyzerFocus(); }} catch(e) {{}} }});
  document.addEventListener('visibilitychange', function() {{
    if (!document.hidden) {{ try {{ _onAnalyzerFocus(); }} catch(e) {{}} }}
  }});

</script>
</body>
</html>
"""


_PLOTS_TEMPLATE = """<!doctype html>
<html lang="@@lang@@">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
  <title>@@plots_title@@</title>
  <link rel="icon" data-sea-href="/widget-icon.svg" type="image/svg+xml">
  <style>
    :root {
      --bg: #f6f7fb;
      --card: #ffffff;
      --fg: #111827;
      --muted: #4b5563;
      --border: rgba(17,24,39,0.12);
      --chipbg: rgba(17,24,39,0.03);
      --accent: #2563eb;
    }
    :root[data-theme="dark"] {
      --bg: #0b0f14;
      --card: #121821;
      --fg: #e8eef6;
      --muted: #9fb0c3;
      --border: rgba(255,255,255,0.08);
      --chipbg: rgba(255,255,255,0.02);
      --accent: #6aa7ff;
    }
    html, body { height: 100%; margin: 0; background: var(--bg); color: var(--fg);
      font-family: -apple-system, system-ui, Segoe UI, Roboto, Helvetica, Arial, sans-serif; }
    .wrap { padding: 10px; box-sizing: border-box; }
    /* Top bar: sticky for mobile convenience */
    .topbar {
      display:flex;
      align-items:center;
      justify-content:space-between;
      gap:10px;
      margin: 6px 2px 8px;
      position: sticky;
      top: 0;
      z-index: 5;
      background: color-mix(in srgb, var(--bg) 82%, transparent);
      backdrop-filter: blur(8px);
      padding: 6px 2px;
    }
    .title { font-size: 16px; font-weight: 650; margin: 0; }
    .nav { display:flex; gap:8px; align-items:center; }
    .nav a,
    .nav button {
      text-decoration:none;
      font-size: 13px;
      padding: 7px 10px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--card);
      color: var(--fg);
      font-weight: 650;
      cursor:pointer;
    }
    .nav .ico { font-size: 14px; line-height: 1; }
    .nav .lab { display:inline; }
    .nav a:active, .nav button:active { transform: translateY(1px); }

    /* Mobile: stack controls for better usability */
    @media (max-width: 520px) {
      .wrap { padding: 8px; }
      .topbar { flex-direction: column; align-items: flex-start; }
      .nav { width: 100%; flex-wrap: wrap; }
      .nav .lab { display:none; }
      .nav a, .nav button { min-width:44px; min-height:44px; display:inline-flex; align-items:center; justify-content:center; box-sizing:border-box; }
      .ctrl label:has(> input[type=checkbox]) { min-height:44px; display:flex; align-items:center; gap:8px; }
      input[type=checkbox] { width:auto; }
      .controls { gap: 8px; }
      .ctrl { min-width: 100%; }
      select, input { width: 100%; }
      .plot { height: 320px; }
    }
    .meta { font-size: 12px; color: var(--muted); margin: 0 2px 10px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 14px; padding: 10px; margin: 10px 0; }
    .plot { width: 100%; height: 360px; }
    @media (min-width: 900px) { .plot { height: 420px; } }
    @media (min-width: 1400px) { .plot { height: 520px; } }

    .controls { display:flex; flex-wrap:wrap; gap:10px; align-items:flex-end; }
    .ctrl { display:flex; flex-direction:column; gap:6px; min-width: 160px; }
    label { font-size: 12px; color: var(--muted); }
    select, input {
      font-size: 14px;
      padding: 8px 10px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--card);
      color: var(--fg);
      box-sizing: border-box;
    }

    .devs { display:flex; flex-wrap:wrap; gap:8px; }
    .devchip { display:inline-flex; align-items:center; gap:6px; padding: 6px 10px; border-radius: 999px; border: 1px solid var(--border); background: var(--chipbg); }
    .devchip { cursor:pointer; user-select:none; }
    .devchip input { position:absolute; opacity:0; width:1px; height:1px; pointer-events:none; }
    .devchip.selected { background: rgba(106,167,255,0.18); border-color: rgba(106,167,255,0.45); }
    .hint { font-size: 12px; color: var(--muted); margin-top: 4px; }
  </style>
  <!-- Plotly is served locally to avoid CDN/Firewall/Offline issues -->
  <script>document.write('<script defer src="'+seaUrl("/static/plotly.min.js")+'" onerror="window.__plotly_load_error=&quot;plotly.min.js load failed&quot;"></'+'script>');</script>
</head>
<body>
<script>
// Apply persisted theme (shared with Live/Control pages)
(function(){
  try {
    const ls = localStorage.getItem('sea_theme');
    if (ls) document.documentElement.dataset.theme = ls;
    else if (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches)
      document.documentElement.dataset.theme = 'dark';
  } catch (e) {}
})();
</script>

  <div class="wrap">
    <!-- Topbar (Live/Control links + theme toggle) is hidden when embedded as a Plots tab iframe -->
    <div class="topbar" id="topbar_std" style="display:none">
      <div class="title">@@plots_title@@</div>
      <div class="nav">
        <a id="nav_live" data-sea-href="/"><span class="ico">🏠</span> <span class="lab">@@web_nav_live@@</span></a>
        <button id="btn_theme" type="button" title="@@web_btn_theme@@">@@web_btn_theme@@</button>
      </div>
    </div>
    <script>
    (function(){
      try {
        // When NOT embedded (opened directly at /plots), show the topbar.
        if (window.top === window.self) {
          var tb = document.getElementById('topbar_std');
          if (tb) tb.style.display = '';
        }
      } catch(e){}
    })();
    </script>

    <div class="card">
      <div class="controls">
        <div class="ctrl">
          <label id="lblView">@@lbl_view@@</label>
          <select id="view">
            <option value="timeseries">W/V/A</option>
            <option value="kwh">kWh</option>
          </select>
        </div>

        <div class="ctrl" id="ctrlMetric">
          <label id="lblMetric">@@lbl_metric@@</label>
          <select id="metric">
            <option value="W">W</option>
            <option value="V">V</option>
            <option value="A">A</option>
            <option value="HZ">Hz</option>
            <option value="VAR">VAR</option>
            <option value="COSPHI">cos φ</option>
          </select>
        </div>

        <div class="ctrl" id="ctrlSeries">
          <label id="lblSeries">@@lbl_series@@</label>
          <select id="series">
            <option value="total">total</option>
            <option value="phases">phases</option>
          </select>
        </div>

        <div class="ctrl" id="ctrlRaw">
          <label id="lblRaw"></label>
          <label style="display:flex;align-items:center;gap:6px;cursor:pointer;font-weight:400">
            <input id="raw_toggle" type="checkbox" onchange="if(window.__scheduleApplyPlots)window.__scheduleApplyPlots(0)"> <span id="lblRawInline"></span>
          </label>
        </div>

<div class="ctrl" id="ctrlSmooth" style="display:none">
  <label id="lblSmooth">@@lbl_smooth@@</label>
  <input id="smooth_s" type="number" min="0" step="1" value="0" />
</div>

<div class="ctrl" id="ctrlDeadband" style="display:none">
  <label id="lblDeadband">@@lbl_deadband@@</label>
  <input id="deadband_var" type="number" min="0" step="1" value="0" />
</div>

<div class="ctrl" id="ctrlSignHold" style="display:none">
  <label id="lblSignHold">@@lbl_signhold@@</label>
  <input id="sign_hold_s" type="number" min="0" step="1" value="0" />
</div>

        <div class="ctrl" id="ctrlMode" style="display:none">
          <label id="lblMode">@@lbl_mode@@</label>
          <select id="mode">
            <option value="hours">hours</option>
            <option value="days">days</option>
            <option value="weeks">weeks</option>
            <option value="months">months</option>
          </select>
        </div>

        <div class="ctrl">
          <label id="lblRange">@@lbl_range@@</label>
          <select id="preset">
            <option value="1h">1h</option>
            <option value="6h">6h</option>
            <option value="24h">24h</option>
            <option value="7d">7d</option>
            <option value="30d">30d</option>
            <option value="custom">custom</option>
          </select>
        </div>

        <div class="ctrl" id="ctrlStart" style="display:none">
          <label id="lblFrom">@@lbl_from@@</label>
          <input id="start" placeholder="YYYY-MM-DD" />
        </div>
        <div class="ctrl" id="ctrlEnd" style="display:none">
          <label id="lblTo">@@lbl_to@@</label>
          <input id="end" placeholder="YYYY-MM-DD" />
        </div>

        <div class="ctrl" style="min-width: 120px;">
          <div class="hint" id="hintDevs">@@hint_max2@@</div>
        </div>
      </div>

      <div class="hint" style="margin-top:10px" id="lblDevices">@@lbl_devices@@</div>
      <div class="devs" id="devs">@@devices_html@@</div>
    </div>

    <div class="meta" id="meta"></div>
    <!-- Plot cards are generated dynamically (one block per configured device). -->
    <div id="plotCards"></div>
  </div>

<!-- JSON payloads are injected as inert text to avoid JS parse errors even if placeholders aren't replaced -->
<script type="application/json" id="i18n_json">@@i18n_json@@</script>
<script type="application/json" id="devices_json">@@devices_json@@</script>

<script>
function safeJsonParse(id, fallback){
  try {
    const el = document.getElementById(id);
    const txt = (el && el.textContent) ? el.textContent.trim() : '';
    if (!txt) return fallback;
    return JSON.parse(txt);
  } catch (e) {
    return fallback;
  }
}

// i18n + boot device list
const I18N = safeJsonParse('i18n_json', {});
const BOOT_DEVICES = safeJsonParse('devices_json', []);

function renderDevicesFromBoot(){
  const host = document.getElementById('devs');
  if (!host) return;
  // If server already rendered devices, keep them
  if (host.querySelectorAll('input[type=checkbox]').length > 0) return;
  if (!Array.isArray(BOOT_DEVICES) || BOOT_DEVICES.length === 0){
    host.innerHTML = "<div class='hint'>" + esc(t('web.plots.no_devices')) + "</div>";
    return;
  }
  host.innerHTML = "";
  BOOT_DEVICES.forEach(d=>{
    const k = (d && d.key) ? String(d.key) : "";
    if (!k) return;
    const n = (d && d.name) ? String(d.name) : k;
    const lab = document.createElement('label');
    lab.className = 'devchip';
    const cb = document.createElement('input');
    cb.type = 'checkbox';
    cb.value = k;
    const span = document.createElement('span');
    span.textContent = n;
    lab.appendChild(cb);
    lab.appendChild(span);
    host.appendChild(lab);
  });
}
function _friendlyErr(e) {
  var m = (e && e.message) ? String(e.message) : String(e == null ? '' : e), k = 'generic', h;
  var EN = {offline:'The server cannot be reached. Check the network connection and try again.',
    session:'Your session has expired. Reload the page and sign in again.',
    server:'The server could not answer this request. Please try again in a moment.',
    notfound:'This information is not available.',
    timeout:'This took too long. Choose a shorter time range or try again.',
    badreply:'The server sent an answer that could not be read. Please try again.',
    generic:'Something went wrong. Please try again.'};
  if ((typeof navigator !== 'undefined' && navigator.onLine === false) || /failed to fetch|networkerror|load failed|network request failed|network connection|fetch resource/i.test(m)) k = 'offline';
  else if ((h = /^HTTP (\d{3})/.exec(m))) { var c = +h[1]; k = (c === 401 || c === 403) ? 'session' : (c === 404 ? 'notfound' : ((c === 408 || c === 504) ? 'timeout' : 'server')); }
  else if (/^timeout/i.test(m)) k = 'timeout';
  else if (/json|unexpected (token|end|character)|not valid|<!doctype|<html/i.test(m)) k = 'badreply';
  else if (m && m.length < 140 && !/^\s*[\[{]|traceback|[\/\\][\w.-]+[\/\\]|[\/\\][\w.-]+\.\w{1,8}\b|https?:|\b[45]\d\d\b/i.test(m)) return m;
  try { console.warn('UI error:', m); } catch (_) {}
  return (typeof I18N !== 'undefined' && I18N && I18N['web.err.' + k]) || EN[k];
}
function t(k, vars){
  let s = (I18N && I18N[k]) ? I18N[k] : k;
  if (vars) {
    Object.keys(vars).forEach(function(kk){ s = s.split('{'+kk+'}').join(String(vars[kk])); });
  }
  return s;
}

// Theme (shared with Live/Control)
try {
  const LS_THEME = 'sea_theme';
  let theme = localStorage.getItem(LS_THEME);
  if (!theme) {
    theme = (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches) ? 'dark' : 'light';
  }
  document.documentElement.dataset.theme = theme;
} catch (e) {}

// Listen for theme changes made in the parent dashboard (when /plots is embedded
// as iframe in the Plots tab). The parent writes localStorage 'sea_theme' on toggle,
// which fires a storage event in this iframe since they share origin.
try {
  window.addEventListener('storage', function(ev){
    if (ev && ev.key === 'sea_theme' && ev.newValue) {
      document.documentElement.dataset.theme = ev.newValue;
      try { if (typeof updateThemeButton === 'function') updateThemeButton(); } catch(e){}
      // Re-render plots so line/grid/font colours match the new theme
      try { if (window.__scheduleApplyPlots) window.__scheduleApplyPlots(50); } catch(e){}
    }
  });
} catch (e) {}

function toggleTheme(){
  try {
    const LS_THEME = 'sea_theme';
    const cur = document.documentElement.dataset.theme || 'light';
    const nxt = (cur === 'dark') ? 'light' : 'dark';
    document.documentElement.dataset.theme = nxt;
    localStorage.setItem(LS_THEME, nxt);
    updateThemeButton();
    // re-render plots with matching colors
    try { if (window.__scheduleApplyPlots) window.__scheduleApplyPlots(50); } catch (e) {}
  } catch (e) {}
}

function updateThemeButton(){
  const btn = document.getElementById('btn_theme');
  if (!btn) return;
  // Show an icon; keep the translated text in title/aria label
  const cur = document.documentElement.dataset.theme || 'light';
  btn.setAttribute('aria-label', t('web.btn.theme'));
  btn.setAttribute('title', t('web.btn.theme'));
  btn.textContent = (cur === 'dark') ? '☀︎' : '☾';
}

function qp() {
  const u = new URL(window.location.href);
  const o = {};
  u.searchParams.forEach((v,k)=>{o[k]=v;});
  return o;
}
function setQP(newParams) {
  const u = new URL(window.location.href);
  Object.keys(newParams).forEach(k=>{
    const v = newParams[k];
    if (v === null || v === undefined || v === '') u.searchParams.delete(k);
    else u.searchParams.set(k, String(v));
  });
  history.replaceState(null, '', u.toString());
  // Persist params so user returns to the same view next session (localStorage
  // is shared between /plots standalone and the embedded iframe in the Plots tab).
  try {
    const obj = {};
    // 'raw' (net/gross) is a transient view toggle, not a saved preference — never
    // persist it, so the embedded plot always starts in the header pill's mode.
    u.searchParams.forEach((v,k)=>{ if (k !== 'raw') obj[k]=v; });
    localStorage.setItem('sea_plots_qp', JSON.stringify(obj));
  } catch(e){}
}
// First-visit default: kWh view for the last 24 hours.
// If the URL has no plots-relevant params AND localStorage has something saved
// from a previous session, restore those. Otherwise fall back to the default.
function restorePlotsDefaults() {
  const u = new URL(window.location.href);
  const has = u.searchParams.has('view') || u.searchParams.has('metric') || u.searchParams.has('preset') || u.searchParams.has('mode') || u.searchParams.has('start');
  if (has) return;
  // Try last-session params from localStorage
  try {
    const saved = JSON.parse(localStorage.getItem('sea_plots_qp') || 'null');
    if (saved && typeof saved === 'object' && Object.keys(saved).length > 0) {
      Object.keys(saved).forEach(k => { if (k !== 'raw') u.searchParams.set(k, String(saved[k])); });
      history.replaceState(null, '', u.toString());
      return;
    }
  } catch(e){}
  // First-ever visit: default to kWh · hourly buckets · last 24 h
  u.searchParams.set('view', 'kwh');
  u.searchParams.set('mode', 'hours');
  u.searchParams.set('len', '24');
  u.searchParams.set('unit', 'hours');
  history.replaceState(null, '', u.toString());
}
function esc(s){
  return String(s||"").replace(/[&<>"']/g, function(c){
    return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];
  });
}

function sleep(ms){ return new Promise(r=>setTimeout(r, ms)); }
async function waitPlotly(timeoutMs=12000){
  const t0 = Date.now();
  while (typeof window.Plotly === 'undefined') {
    if (typeof window.moduleName !== 'undefined') { window.Plotly = window.moduleName; break; }
    if (window.__plotly_load_error) throw new Error(t('web.err.plotly_timeout') + ' (' + window.__plotly_load_error + ')');
    if (Date.now()-t0 > timeoutMs) throw new Error(t('web.err.plotly_timeout'));
    await sleep(50);
  }
}

let __plots_fetch_ctrl = null;
async function fetchJsonWithTimeout(url, timeoutMs=60000){
  // Abort any previous in-flight plots fetch so that the newest selection wins
  try { if (__plots_fetch_ctrl) __plots_fetch_ctrl.abort('superseded'); } catch(e) {}
  const ctrl = new AbortController();
  __plots_fetch_ctrl = ctrl;
  const to = setTimeout(()=>ctrl.abort('timeout'), timeoutMs);
  try {
    const res = await fetch(url, {signal: ctrl.signal, cache: 'no-store'});
    if (!res.ok) throw new Error('HTTP ' + res.status);
    return await res.json();
  } catch(e) {
    // abort(reason) rejects with the REASON itself in Chromium (a plain
    // string, no .name) and with an AbortError in WebKit — so ask the signal,
    // not the error. A newer selection is not an error to show.
    if ((ctrl.signal && ctrl.signal.aborted) || (e && e.name === 'AbortError')) {
      // Distinguish user-triggered supersede from real timeout
      const reason = (ctrl.signal && ctrl.signal.reason) || '';
      if (reason === 'superseded') { const err = new Error('__superseded__'); err.superseded = true; throw err; }
      throw new Error('Timeout (' + Math.round(timeoutMs/1000) + 's) — reduce time range');
    }
    throw e;
  } finally {
    clearTimeout(to);
    if (__plots_fetch_ctrl === ctrl) __plots_fetch_ctrl = null;
  }
}

function cssVar(name){
  try { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); } catch (e) { return ''; }
}
// Plots tab always uses the simple static view (no zoom/pan) regardless of
// viewport – per user preference, identical to the mobile experience.
function isMobileView(){
  return true;
}
function plotlyBaseLayout(extra){
  const fg = cssVar('--fg') || '#111827';
  const border = cssVar('--border') || 'rgba(0,0,0,0.12)';
  const grid = border;
  const mobile = isMobileView();
  const base = {
    paper_bgcolor: 'rgba(0,0,0,0)',
    plot_bgcolor: 'rgba(0,0,0,0)',
    font: { color: fg },
    margin: { l:55, r:20, t:30, b:50 },
    xaxis: { gridcolor: grid, zerolinecolor: grid, fixedrange: mobile },
    yaxis: { gridcolor: grid, zerolinecolor: grid, fixedrange: mobile },
    legend: { orientation: 'h', font: { color: fg } },
    dragmode: mobile ? false : 'zoom',
  };
  const merged = Object.assign(base, extra || {});
  // Ensure fixedrange/dragmode propagate even when xaxis/yaxis are overridden by caller
  if (mobile) {
    if (merged.xaxis) merged.xaxis.fixedrange = true;
    if (merged.yaxis) merged.yaxis.fixedrange = true;
    merged.dragmode = false;
  }
  return merged;
}
// Unified config: no mode bar / no scroll zoom / no double-click on mobile.
// Month and weekday names for Plotly's date axes and hover text, from the
// browser's own calendar data in the UI language.
// The locale is registered under a private name ('sea-<lang>') and carries the
// COMPLETE d3 format set: registering it as plain 'en' replaced Plotly's
// built-in English locale, which is the fallback for every format key a locale
// leaves out (periods, dateTime, decimal, ...) — every date axis then died with
// "t.charAt is not a function" in the English UI.
function _plotlyLocaleFormat(lang){
  const base = String(lang || 'en').split('-')[0];
  const f = function(o){ return new Intl.DateTimeFormat(lang, o); };
  const mo = function(st){ return Array.from({length:12}, function(_, i){ return f({month:st}).format(new Date(2021, i, 1)); }); };
  const wd = function(st){ return Array.from({length:7}, function(_, i){ return f({weekday:st}).format(new Date(2021, 0, 3 + i)); }); };
  const en = base === 'en';
  const dotted = base === 'de' || base === 'cs';
  return {
    months: mo('long'), shortMonths: mo('short'), days: wd('long'), shortDays: wd('short'),
    periods: ['AM', 'PM'],
    dateTime: '%a %b %e %X %Y',
    date: en ? '%m/%d/%Y' : ((dotted || base === 'pl' || base === 'ru') ? '%d.%m.%Y' : '%d/%m/%Y'),
    time: '%H:%M:%S',
    decimal: seaFmt.separators().decimal, thousands: seaFmt.separators().thousands, grouping: [3], currency: ['', ''],
    year: '%Y', month: '%b %Y',
    dayMonth: en ? '%b %-d' : (dotted ? '%-d. %b' : '%-d %b'),
    dayMonthYear: en ? '%b %-d, %Y' : (dotted ? '%-d. %b %Y' : '%-d %b %Y'),
  };
}
function _registerPlotlyLocale(){
  try {
    const lang = document.documentElement.lang || 'en';
    const name = 'sea-' + lang;
    if (!window.Plotly || !Plotly.register) return null;
    if (window.__plotlyLocale === name) return name;
    Plotly.register({ moduleType:'locale', name:name, dictionary:{}, format:_plotlyLocaleFormat(lang) });
    window.__plotlyLocale = name;
    return name;
  } catch (e) { return null; }
}
function plotlyConfig(extra){
  const mobile = isMobileView();
  const loc = _registerPlotlyLocale();
  const base = {
    locale: loc || 'en-US',
    responsive: true,
    displaylogo: false,
    displayModeBar: mobile ? false : 'hover',
    scrollZoom: !mobile,
    doubleClick: mobile ? false : 'reset+autosize',
    staticPlot: false,  // keep hover on mobile
  };
  return Object.assign(base, extra || {});
}


function refreshDevChipStyles(){
  document.querySelectorAll('#devs .devchip').forEach(lab=>{
    const cb = lab.querySelector('input[type=checkbox]');
    if (!cb) return;
    lab.classList.toggle('selected', !!cb.checked);
  });
}

function getSelectedDevices(){
  const cbs = document.querySelectorAll('#devs input[type=checkbox]');
  const sel = [];
  cbs.forEach(cb=>{ if (cb.checked) sel.push(cb.value); });
  return sel;
}
function setHint(){
  const n = getSelectedDevices().length;
  const el = document.getElementById('hintDevs');
  if (el) el.textContent = t('web.plots.select_devices') + ' ('+n+')';
}

function bindDeviceEvents(){
  const cbs = document.querySelectorAll('#devs input[type=checkbox]');
  cbs.forEach(cb=>{
    cb.addEventListener('change', ()=>{
      refreshDevChipStyles();
      setHint();
      try {
        if (window.__scheduleApplyPlots) window.__scheduleApplyPlots(80);
      } catch (e) {}
    });
  });
  refreshDevChipStyles();
  setHint();
}

function setDevicesFromParams(params){
  const cbs = Array.from(document.querySelectorAll('#devs input[type=checkbox]'));
  const want = (params.devices ? String(params.devices).split(',').map(s=>s.trim()).filter(Boolean) : []);
  if (want.length){
    cbs.forEach(cb=>{ cb.checked = want.includes(cb.value); });
  } else {
    // Default: select every configured device so all of them are plotted.
    cbs.forEach(cb=>{ cb.checked = true; });
  }
  refreshDevChipStyles();
  setHint();
}


function syncViewControls(){
  const view = document.getElementById('view').value;
  document.getElementById('ctrlMetric').style.display = (view === 'timeseries') ? '' : 'none';
  document.getElementById('ctrlSeries').style.display = (view === 'timeseries') ? '' : 'none';
  document.getElementById('ctrlMode').style.display = (view === 'kwh') ? '' : 'none';
  syncFilterControls();
}
function syncPresetControls(){
  const p = document.getElementById('preset').value;
  const show = (p === 'custom');
  document.getElementById('ctrlStart').style.display = show ? '' : 'none';
  document.getElementById('ctrlEnd').style.display = show ? '' : 'none';
}


function syncFilterControls(){
  try {
    const view = document.getElementById('view').value;
    const metric = String(document.getElementById('metric').value || '').toUpperCase();
    const isTs = (view === 'timeseries');
    const isVar = (metric === 'VAR');
    const isPf = (metric === 'COSPHI');
    document.getElementById('ctrlSmooth').style.display = (isTs && (isVar || isPf)) ? '' : 'none';
    document.getElementById('ctrlSignHold').style.display = (isTs && (isVar || isPf)) ? '' : 'none';
    document.getElementById('ctrlDeadband').style.display = (isTs && isVar) ? '' : 'none';
  } catch (e) {}
}

document.getElementById('view').addEventListener('change', ()=>{ syncViewControls(); });
document.getElementById('preset').addEventListener('change', ()=>{ syncPresetControls(); });

function presetToLenUnit(p){
  if (p.endsWith('h')) return [parseFloat(p.replace('h','')), 'hours'];
  if (p.endsWith('d')) return [parseFloat(p.replace('d','')), 'days'];
  return [24, 'hours'];
}


function toMs(ts){
  try { const t = new Date(ts); const ms = t.getTime(); return isNaN(ms) ? null : ms; } catch (e) { return null; }
}
function isNum(v){ return typeof v === 'number' && isFinite(v); }
function median(arr){
  const a = arr.filter(isNum).slice().sort((x,y)=>x-y);
  if (!a.length) return null;
  const mid = Math.floor(a.length/2);
  return (a.length%2) ? a[mid] : (a[mid-1]+a[mid])/2;
}
function rollingMean(y, win){
  win = Math.max(1, parseInt(win||1,10));
  const out = new Array(y.length);
  let sum = 0.0, count = 0;
  const q = [];
  for (let i=0;i<y.length;i++){
    const v = y[i];
    q.push(v);
    if (isNum(v)) { sum += v; count += 1; }
    if (q.length > win){
      const old = q.shift();
      if (isNum(old)) { sum -= old; count -= 1; }
    }
    out[i] = (count>0) ? (sum / count) : null;
  }
  return out;
}
function applyDeadband(y, thr){
  thr = parseFloat(thr||0);
  if (!(thr>0)) return y;
  const out = y.slice();
  for (let i=0;i<out.length;i++){
    const v = out[i];
    if (isNum(v) && Math.abs(v) < thr) out[i] = 0;
  }
  return out;
}
function stabilizeSign(x, y, holdSeconds){
  const holdMs = Math.max(0, parseFloat(holdSeconds||0) * 1000.0);
  if (!(holdMs>0)) return y;

  const tms = x.map(toMs);
  // Fallback to point-based hold if timestamps are missing
  const diffs = [];
  for (let i=1;i<tms.length;i++){
    const a=tms[i-1], b=tms[i];
    if (isNum(a) && isNum(b) && b>a) diffs.push(b-a);
  }
  const dt = median(diffs); // ms
  const holdPts = (dt && dt>0) ? Math.max(1, Math.round(holdMs/dt)) : Math.max(3, Math.round(holdMs/1000.0)); // rough fallback

  function sgn(v){ if (!isNum(v) || v===0) return 0; return (v>0) ? 1 : -1; }

  const out = y.slice();
  let stable = 0;

  // init stable sign from first non-zero
  for (let i=0;i<out.length;i++){
    const s = sgn(out[i]);
    if (s!==0) { stable = s; break; }
  }

  let cand = 0;
  let candSince = null;
  let candCount = 0;

  for (let i=0;i<out.length;i++){
    const v = out[i];
    const s = sgn(v);

    if (s===0){
      // Keep zeros as-is; do not reset stable sign.
      continue;
    }

    if (stable===0){
      stable = s;
      cand = 0; candSince = null; candCount = 0;
      continue;
    }

    if (s === stable){
      cand = 0; candSince = null; candCount = 0;
      continue;
    }

    // new sign differs
    const ti = tms[i];
    if (cand !== s){
      cand = s;
      candSince = isNum(ti) ? ti : null;
      candCount = 1;
    } else {
      candCount += 1;
    }

    let ok = false;
    if (isNum(ti) && isNum(candSince)){
      ok = (ti - candSince) >= holdMs;
    } else {
      ok = candCount >= holdPts;
    }

    if (ok){
      stable = cand;
      cand = 0; candSince = null; candCount = 0;
    } else {
      // enforce stable sign
      out[i] = Math.abs(v) * stable;
    }
  }
  return out;
}
function applyVarCosphiFilters(x, y, metricKey, opts){
  const m = String(metricKey||'').toUpperCase();
  const isVar = (m==='VAR' || m==='Q');
  const isPf = (m==='COSPHI' || m==='PF' || m==='POWERFACTOR');
  if (!(isVar || isPf)) return y;

  const smoothS = Math.max(0, parseFloat(opts.smooth_s||0));
  const deadband = Math.max(0, parseFloat(opts.deadband_var||0));
  const signHoldS = Math.max(0, parseFloat(opts.sign_hold_s||0));

  // normalize y -> numbers/null
  let yy = (y||[]).map(v=>{
    const n = (v===null || v===undefined || v==='') ? null : Number(v);
    return isFinite(n) ? n : null;
  });

  // Convert smooth seconds -> points
  if (smoothS > 0){
    const tms = (x||[]).map(toMs);
    const diffs = [];
    for (let i=1;i<tms.length;i++){
      const a=tms[i-1], b=tms[i];
      if (isNum(a) && isNum(b) && b>a) diffs.push(b-a);
    }
    const dt = median(diffs); // ms
    const win = (dt && dt>0) ? Math.max(1, Math.round((smoothS*1000.0)/dt)) : Math.max(1, Math.round(smoothS));
    yy = rollingMean(yy, win);
  }

  if (isVar && deadband > 0){
    yy = applyDeadband(yy, deadband);
  }

  if (signHoldS > 0){
    yy = stabilizeSign(x||[], yy, signHoldS);
  }

  return yy;
}

// Build a plot card (title div + plot div) and append it to a container.
// Returns the created plot div element (its .id is `plotId`). The matching
// title div gets id `plotId + '_title'`. `titleShown` controls initial
// visibility of the title line.
function buildPlotCard(container, plotId, titleShown){
  const card = document.createElement('div');
  card.className = 'card';
  const titleEl = document.createElement('div');
  titleEl.id = plotId + '_title';
  titleEl.style.cssText = 'font-size:13px;font-weight:650;color:var(--fg);margin:2px 2px 6px;'
    + (titleShown ? '' : 'display:none');
  const plotEl = document.createElement('div');
  plotEl.id = plotId;
  plotEl.className = 'plot';
  card.appendChild(titleEl);
  card.appendChild(plotEl);
  container.appendChild(card);
  return plotEl;
}

// Subtle per-group background tints so plots that belong together (the kWh +
// CO₂ + price cards of one device, or one device's timeseries) read as a unit.
// Low-alpha hues work on both light and dark themes; a matching left border
// reinforces the grouping. Cycles when there are more groups than colours.
const _PLOT_GROUP_TINTS = [
  ['rgba(106,167,255,0.10)', 'rgba(106,167,255,0.55)'],  // blue
  ['rgba(76,175,80,0.10)',   'rgba(76,175,80,0.55)'],    // green
  ['rgba(255,152,0,0.10)',   'rgba(255,152,0,0.55)'],    // orange
  ['rgba(171,71,188,0.11)',  'rgba(171,71,188,0.55)'],   // purple
  ['rgba(0,188,212,0.10)',   'rgba(0,188,212,0.55)'],    // cyan
  ['rgba(233,30,99,0.10)',   'rgba(233,30,99,0.5)'],     // pink
];
// Tint index is a pure function of the device key (same hash + palette as the
// live dashboard cards), so each device keeps ONE background colour across both
// pages regardless of order. Legacy numeric arg still works as a fallback.
function _tintIdxForKey(key){
  const s = String(key == null ? '' : key);
  let h = 2166136261;  // FNV-1a: same hash as the live dashboard cards
  for (let i = 0; i < s.length; i++){ h ^= s.charCodeAt(i); h = Math.imul(h, 16777619); }
  return (h >>> 0) % _PLOT_GROUP_TINTS.length;
}
function plotGroup(container, key){
  const idx = (typeof key === 'number')
    ? (((key % _PLOT_GROUP_TINTS.length) + _PLOT_GROUP_TINTS.length) % _PLOT_GROUP_TINTS.length)
    : _tintIdxForKey(key);
  const pair = _PLOT_GROUP_TINTS[idx];
  const g = document.createElement('div');
  g.className = 'plot-group';
  g.style.cssText = 'background:' + pair[0] + ';border-left:3px solid ' + pair[1]
    + ';border-radius:10px;padding:6px 8px;margin-bottom:14px';
  container.appendChild(g);
  return g;
}
// Make the inner cards transparent so the group tint shows through as their
// shared background (each group gets a slightly different colour).
function stripGroupCards(grp){
  const cards = grp.querySelectorAll('.card');
  for (let i = 0; i < cards.length; i++){
    const c = cards[i];
    c.style.background = 'transparent';
    c.style.border = 'none';
    c.style.boxShadow = 'none';
    c.style.margin = '0';
    c.style.padding = '4px 2px';
  }
}

async function loadData() {
  document.getElementById('meta').textContent = t('web.loading');
  await waitPlotly();

  const params = qp();
  const view = params.view || 'timeseries';
  const qs = new URLSearchParams(params);
  const data = await fetchJsonWithTimeout(seaUrl('/api/plots_data?') + qs.toString());
  if (!data || !data.ok) {
    document.getElementById('meta').innerHTML = t('web.error') + ': ' + esc(data && data.error ? data.error : t('web.unknown'));
    return;
  }
  const title = (data && data.title) ? data.title : '';
  document.getElementById('meta').textContent = title;

  if ((data.view || view) === 'kwh') {
    const xsLab = data.labels || [];
    const kwhTraces = data.traces || [];
    // Nicer x-axis: no fixed 45°, let Plotly auto-rotate + reserve bottom margin
    // Date ticks in the UI language (Plotly would print "Nov 11, 2026"):
    // the hour/day labels are ISO strings, which Plotly reads as dates.
    const _l0 = String(xsLab[0] || '');
    const _dfmt = seaFmt.plotlyDate();
    const _tfmt = /^\\d{4}-\\d{2}-\\d{2}[ T]\\d{2}:/.test(_l0) ? ('%H:%M\\n' + _dfmt) : (/^\\d{4}-\\d{2}-\\d{2}$/.test(_l0) ? _dfmt : undefined);
    const kwhLayout = (yTitle, extra) => plotlyBaseLayout(Object.assign({
      margin:{l:60,r:20,t:30,b:95},
      legend:{ orientation:'h', y:-0.34, yanchor:'top', font:{ color: cssVar('--fg') || undefined } },
      // nticks only with something to tick: 0 on an empty axis is not a number Plotly can place
      xaxis:Object.assign({ automargin:true, tickangle:'auto', tickformat: _tfmt },
                          xsLab.length ? { nticks: Math.min(12, xsLab.length) } : {}),
      yaxis:{title: yTitle, automargin:true}
    }, extra || {}));

    function drawKwhForDevice(divId, titleDivId, tr) {
      try {
        const te = document.getElementById(titleDivId);
        if (te) { te.textContent = (tr && tr.name) ? tr.name : ''; te.style.display = (tr && tr.name) ? 'block' : 'none'; }
      } catch(e) {}
      // Tenant series: colour each bucket green (PV-covered) vs red (grid) by
      // the period's solar share, so the tenant's source is visible over time.
      let mcolor = '#6aa7ff';
      try {
        if (data.tenant_keys && data.tenant_keys.indexOf(tr.key) >= 0 && Array.isArray(data.solar_share)) {
          mcolor = data.solar_share.map(function(s){ return (s == null) ? '#6aa7ff' : (s >= 0.5 ? '#22c55e' : '#ef4444'); });
        }
      } catch(e) {}
      Plotly.newPlot(
        divId,
        [{type:'bar', name: tr.name, x: xsLab, y: tr.y, marker:{color: mcolor}}],
        kwhLayout('kWh'),
        plotlyConfig()
      );
    }

    // Traffic-light helper (green/yellow/red) by value with thresholds.
    // Used for the spot-price plot where the only meaningful reference is
    // the percentile-derived green/red boundaries.
    function tlColor(v, green_lt, red_ge) {
      if (v == null) return '#9ca3af';
      if (v < green_lt) return '#22c55e';   // green
      if (v >= red_ge) return '#ef4444';    // red
      return '#eab308';                       // yellow
    }
    // CO₂ intensity has a known absolute scale (g/kWh), so use a smooth
    // 9-stop gradient inspired by Electricity Maps instead of just 3 colors.
    // The stops are tuned to typical EU grid intensities: <50 g/kWh = nearly
    // carbon-free (hydro/nuclear), 800+ g/kWh = coal-dominated.
    const _CO2_STOPS = [
      [   0, [ 30, 110,  85]],   // teal-green (very clean)
      [  50, [ 60, 170,  80]],   // green
      [ 100, [120, 200,  90]],   // light green
      [ 200, [200, 220, 100]],   // yellow-green
      [ 300, [250, 220, 110]],   // pale yellow
      [ 400, [250, 180,  90]],   // orange
      [ 500, [240, 130,  70]],   // red-orange
      [ 650, [220,  60,  55]],   // red
      [ 850, [140,  20,  40]],   // dark red (coal-heavy)
    ];
    function co2Color(v) {
      if (v == null) return '#9ca3af';
      if (v <= _CO2_STOPS[0][0]) {
        const [_, c] = _CO2_STOPS[0];
        return 'rgb(' + c[0] + ',' + c[1] + ',' + c[2] + ')';
      }
      for (let i = 0; i < _CO2_STOPS.length - 1; i++) {
        const v0 = _CO2_STOPS[i][0], v1 = _CO2_STOPS[i+1][0];
        if (v <= v1) {
          const t = (v - v0) / (v1 - v0);
          const c0 = _CO2_STOPS[i][1], c1 = _CO2_STOPS[i+1][1];
          const r = Math.round(c0[0] + (c1[0] - c0[0]) * t);
          const g = Math.round(c0[1] + (c1[1] - c0[1]) * t);
          const b = Math.round(c0[2] + (c1[2] - c0[2]) * t);
          return 'rgb(' + r + ',' + g + ',' + b + ')';
        }
      }
      const last = _CO2_STOPS[_CO2_STOPS.length - 1][1];
      return 'rgb(' + last[0] + ',' + last[1] + ',' + last[2] + ')';
    }
    // Percentile-based thresholds for arrays with no absolute scale (prices)
    function autoThresholds(arr) {
      const nums = arr.filter(v => v != null && !isNaN(v)).slice().sort((a,b)=>a-b);
      if (nums.length < 2) return [null, null];
      const p33 = nums[Math.floor(nums.length * 0.33)];
      const p66 = nums[Math.floor(nums.length * 0.66)];
      return [p33, p66];
    }

    // Shared CO₂ colour scale / thresholds (used by every device card)
    const co2Int = data.co2_intensity_g_per_kwh || [];
    const gThr = (data.co2_green_thr != null) ? data.co2_green_thr : 150;
    const dThr = (data.co2_dirty_thr != null) ? data.co2_dirty_thr : 400;
    const co2Devs = data.co2_per_device || [];

    // Shared price thresholds / surcharge + fixed-tariff info
    const priceCt = data.price_ct_kwh || [];
    const [p33, p66] = autoThresholds(priceCt);
    const gThrP = (p33 != null) ? p33 : 10;
    const rThrP = (p66 != null) ? p66 : 25;
    const priceDevs = data.price_per_device || [];
    const surchInfo = data.price_surcharges_included
      ? t('web.plots.price.surcharges.on', {
          ct: (data.price_surcharge_ct || 0),
          vat: (data.price_vat_pct ? t('web.plots.price.surcharges.vat', {pct: data.price_vat_pct}) : '')
        })
      : t('web.plots.price.surcharges.off');
    const fixedCt = data.price_fixed_ct_kwh;

    // Draw one device's CO₂ card into `container` (skipped when no CO₂ data).
    // Colour bars by g/kWh intensity using the smooth 9-stop gradient.
    function renderCo2Card(container, uid, devData) {
      if (!devData || !(devData.g||[]).some(v => v != null)) return;
      const plotId = 'plot_co2_' + uid;
      const plotEl = buildPlotCard(container, plotId, true);
      const titleEl = document.getElementById(plotId + '_title');
      titleEl.textContent = t('web.plots.co2.title', {
        name: (devData.name || devData.key || ''),
        zone: (data.co2_zone ? ' (' + data.co2_zone + ')' : ''),
        green: gThr, dirty: dThr
      });
      const yArr = (devData.g || []).map(v => (v==null ? 0 : v));
      // Colour + hover by this device's own intensity when the backend supplies
      // it (the tenant's solar-blended g/kWh); otherwise the shared grid mix.
      const intArr = (devData.gi && devData.gi.length) ? devData.gi : co2Int;
      const colors = intArr.map(co2Color);
      const custom = intArr.map((v,i) => [v==null?'—':v, yArr[i]]);
      Plotly.newPlot(
        plotId,
        [{type:'bar', name:'CO₂', x: xsLab, y: yArr, marker:{color:colors},
          customdata: custom,
          hovertemplate:'%{x}<br>%{customdata[0]} g/kWh · Σ %{customdata[1]} g<extra></extra>'}],
        kwhLayout('g CO₂'),
        plotlyConfig()
      );
    }

    // Draw one device's Price card into `container` (skipped when no price data).
    // Colour bars by ct/kWh using percentile-derived green/red thresholds.
    function renderPriceCard(container, uid, devData) {
      if (!devData || !(devData.eur||[]).some(v => v != null)) return;
      const plotId = 'plot_price_' + uid;
      const plotEl = buildPlotCard(container, plotId, true);
      const titleEl = document.getElementById(plotId + '_title');
      const fixInfo = (fixedCt != null) ? t('web.plots.price.fixed.info', {ct: fixedCt.nf(2)}) : '';
      titleEl.textContent = t('web.plots.price.title', {
        name: (devData.name || devData.key || ''),
        zone: (data.price_zone ? ' (' + data.price_zone + ')' : ''),
        green: gThrP.nf(1), red: rThrP.nf(1)
      }) + surchInfo + fixInfo;
      const yArr = (devData.eur || []).map(v => (v==null ? 0 : v));
      const colorsP = priceCt.map(v => tlColor(v, gThrP, rThrP));
      const custom = priceCt.map((v,i) => [v==null?'—':v, yArr[i]]);
      const dynName = t('web.plots.trace.dynamic');
      const fixName = t('web.plots.trace.fixed');
      const traces = [
        {type:'bar', name: dynName, x: xsLab, y: yArr, marker:{color:colorsP},
          customdata: custom,
          hovertemplate:'%{x}<br>%{customdata[0]} ct/kWh · Σ %{customdata[1]} €<extra>' + dynName + '</extra>'}
      ];
      const fxArr = (devData.eur_fixed || []).map(v => (v==null ? 0 : v));
      // Include negative buckets too (feed-in revenue on the grid meter), else a
      // pure-export Netz card would hide the fixed feed-in trace entirely.
      const hasFixed = (devData.eur_fixed || []).some(v => v != null && v !== 0);
      if (hasFixed) {
        // Per-bucket rate: export (negative €) is the FIXED feed-in tariff, not
        // the consumer tariff — show the rate the € was actually computed with.
        const feedInCt = (data.feed_in_ct != null) ? data.feed_in_ct : null;
        const fxCustom = fxArr.map(function(v){
          var rate = (v < 0 && feedInCt != null) ? feedInCt : fixedCt;
          var lbl = (v < 0) ? t('web.costs.feed_in','Feed-in') : fixName;
          return [ (rate != null ? rate.nf(2) : '?'), v, lbl ];
        });
        traces.push({type:'bar', name: fixName, x: xsLab, y: fxArr, marker:{color:'#9ca3af'},
          customdata: fxCustom,
          hovertemplate:'%{x}<br>%{customdata[2]}: %{customdata[0]} ct/kWh · Σ %{customdata[1]} €<extra></extra>'});
      }
      Plotly.newPlot(
        plotId,
        traces,
        kwhLayout('EUR', {barmode:'group'}),
        plotlyConfig()
      );
    }

    // One block per configured device: kWh + CO₂ + Price (matched by index –
    // the backend emits traces / co2_per_device / price_per_device in the same
    // device order). Cards are generated dynamically so N devices all show.
    const kwhContainer = document.getElementById('plotCards');
    kwhContainer.innerHTML = '';
    if (!kwhTraces.length) {
      // Nothing to draw: say so. An empty trace list is no chart to hand Plotly
      // (its axis code works on the data and can throw "t.charAt is not a function").
      const emptyEl = buildPlotCard(kwhContainer, 'plot_kwh_empty', false);
      emptyEl.textContent = t('web.plots.no_data');
      emptyEl.style.cssText = 'height:auto;padding:28px 8px;text-align:center;color:var(--muted);';
    }
    for (let di = 0; di < kwhTraces.length; di++) {
      const uid = String(di);
      const grp = plotGroup(kwhContainer, (kwhTraces[di] && kwhTraces[di].key) || di);
      const kwhEl = buildPlotCard(grp, 'plot_kwh_' + uid, true);
      drawKwhForDevice(kwhEl.id, kwhEl.id + '_title', kwhTraces[di]);
      renderCo2Card(grp, uid, co2Devs[di]);
      renderPriceCard(grp, uid, priceDevs[di]);
      stripGroupCards(grp);
    }

    return;
  }

  // ---- timeseries view: one card per device (generated dynamically) --------
  const tsContainer = document.getElementById('plotCards');
  tsContainer.innerHTML = '';
  const devs = data.devices || [];
  if (!devs || devs.length === 0) {
    document.getElementById('meta').textContent = t('web.plots.no_data');
    return;
  }

  function plotInto(div, dev) {
    if (!dev) return;
    // Per-plot device title (show device name above each plot)
    try {
      const titleEl = document.getElementById(div + '_title');
      if (titleEl) {
        const devName = (dev && (dev.name || dev.key)) ? String(dev.name || dev.key) : '';
        titleEl.textContent = devName;
        titleEl.style.display = devName ? 'block' : 'none';
      }
    } catch(e) {}
    const metric = (data.metric_label || data.metric || 'W');
    const metricKey = String((data.metric || '') || metric || 'W').toUpperCase();
    const params = qp();
    const wantSeries = (params.series || data.series || 'total').toLowerCase();
    const xs = dev.x || [];
    const ys = dev.y || [];

    const opts = {
      smooth_s: parseFloat((params.smooth_s||params.smooth||0) || 0) || 0,
      deadband_var: parseFloat((params.deadband_var||params.deadband||0) || 0) || 0,
      sign_hold_s: parseFloat((params.sign_hold_s||params.signhold||0) || 0) || 0,
    };

    function hasPhases(){
      if (!dev.phases) return false;
      const keys = Object.keys(dev.phases);
      for (let i=0;i<keys.length;i++){
        const p = dev.phases[keys[i]];
        if (p && Array.isArray(p.y) && p.y.length) return true;
      }
      return false;
    }

    let traces = [];
    const phasesOk = hasPhases();

    if (wantSeries === 'phases' && phasesOk) {
      // Plot phases (L1/L2/L3, and N for neutral current in "A" metric).
      // Ensure stable order L1 → L2 → L3 → N so Plotly assigns matching colours.
      const order = ['L1','L2','L3','N'];
      const keys = Object.keys(dev.phases).sort((a,b)=>{
        const ia = order.indexOf(a), ib = order.indexOf(b);
        return (ia<0?99:ia) - (ib<0?99:ib);
      });
      keys.forEach(k=>{
        const p = dev.phases[k];
        if (!p) return;
        const isN = (String(k).toUpperCase() === 'N');
        const label = isN ? t('web.plots.phase.n') : k;
        const tr = {
          type:'scatter', mode:'lines',
          name: label,
          x: p.x || xs,
          y: applyVarCosphiFilters((p.x || xs), (p.y || []), metricKey, opts)
        };
        if (isN) {
          tr.line = { color: '#9ca3af', width: 1.5, dash: 'dash' };
        }
        traces.push(tr);
      });
    } else {
      // Total only (default). If phases selected but unavailable, fall back silently.
      traces = [{type:'scatter', mode:'lines', name: t('web.plots.series.total'), x: xs, y: applyVarCosphiFilters(xs, ys, metricKey, opts)}];
    }

    Plotly.newPlot(
      div,
      traces,
      plotlyBaseLayout({xaxis:{title:t('web.axis.time')}, yaxis:{title: metric}}),
      plotlyConfig()
    );
  }

  // One card per device – generated dynamically so all configured devices show.
  for (let di = 0; di < devs.length; di++) {
    const grp = plotGroup(tsContainer, (devs[di] && devs[di].key) || di);
    const tsEl = buildPlotCard(grp, 'plot_ts_' + di, true);
    plotInto(tsEl.id, devs[di]);
    stripGroupCards(grp);
  }
}

async function init() {
  // Restore last session's plots params (view/metric/range/etc.), or
  // default to kWh · hours · last 24 h on first-ever visit.
  try { restorePlotsDefaults(); } catch(e){}
  // Theme toggle
  try {
    const b = document.getElementById('btn_theme');
    if (b) b.addEventListener('click', ()=>{ toggleTheme(); });
    updateThemeButton();
  } catch (e) {}

  // Bind device pills (server-rendered) or render from BOOT_DEVICES fallback
  renderDevicesFromBoot();
  bindDeviceEvents();

  // Translate option labels (some <option> text is static in HTML)
  try {
    const opt = (sel, val) => document.querySelector(sel + " option[value='"+val+"']");
    const setTxt = (sel, val, key, fallback) => {
      const o = opt(sel, val);
      if (o) o.textContent = t(key) || fallback || o.textContent;
    };
    setTxt('#view', 'timeseries', 'plots.view.timeseries', 'W/V/A');
    setTxt('#view', 'kwh', 'plots.view.energy', 'kWh');
    setTxt('#preset', 'custom', 'common.custom', 'custom');

    setTxt('#mode', 'hours', 'plots.mode.hours', 'hours');
    setTxt('#mode', 'days', 'plots.mode.days', 'days');
    setTxt('#mode', 'weeks', 'plots.mode.weeks', 'weeks');
    setTxt('#mode', 'months', 'plots.mode.months', 'months');

    setTxt('#series', 'total', 'web.plots.series.total', 'total');
    setTxt('#series', 'phases', 'web.plots.series.phases', 'phases');
    var _lr = document.getElementById('lblRaw'); if (_lr) _lr.textContent = t('plots.raw_label', 'Ansicht');
    var _lri = document.getElementById('lblRawInline'); if (_lri) _lri.textContent = t('plots.raw_gross', 'Rohdaten (brutto)');
  } catch (e) {}

  const params = qp();
  // defaults
  const view = (params.view || 'timeseries');
  document.getElementById('view').value = view;
  syncViewControls();

  // preset/custom
  let preset = params.preset || '';
  if (!preset) preset = (params.start || params.end) ? 'custom' : '1h';
  document.getElementById('preset').value = preset;
  syncPresetControls();

  if (params.start) document.getElementById('start').value = params.start;
  if (params.end) document.getElementById('end').value = params.end;

  // metric/mode/series
  if (params.metric) document.getElementById('metric').value = String(params.metric).toUpperCase();
  if (params.mode) document.getElementById('mode').value = String(params.mode);
  if (params.series) document.getElementById('series').value = String(params.series);
  // filters (VAR/cosφ smoothing/deadband/sign-hold)
  if (params.smooth_s || params.smooth) document.getElementById('smooth_s').value = String(params.smooth_s || params.smooth);
  if (params.deadband_var || params.deadband) document.getElementById('deadband_var').value = String(params.deadband_var || params.deadband);
  if (params.sign_hold_s || params.signhold) document.getElementById('sign_hold_s').value = String(params.sign_hold_s || params.signhold);
  try { var _rt0 = document.getElementById('raw_toggle'); if (_rt0) _rt0.checked = (String(params.raw || '') === '1'); } catch(e){}
  // Embedded in the dashboard's Plots tab → the parent's header Net/Gross pill is
  // the single control; hide this checkbox to avoid two switches for one thing.
  try { if (window.top !== window.self) { var _cr = document.getElementById('ctrlRaw'); if (_cr) _cr.style.display = 'none'; } } catch(e){}
  syncFilterControls();

  // devices (from query or default first two)
  setDevicesFromParams(params);

  // Build params from controls and (re)load the plot.
  let __apply_timer = null;
  async function applyNow(){
    const view = document.getElementById('view').value;
    const metric = document.getElementById('metric').value;
    const series = document.getElementById('series').value;
    const mode = document.getElementById('mode').value;
    const preset = document.getElementById('preset').value;
    const devs = getSelectedDevices();

    const smooth_s = parseFloat(document.getElementById('smooth_s') ? document.getElementById('smooth_s').value : '0') || 0;
    const deadband_var = parseFloat(document.getElementById('deadband_var') ? document.getElementById('deadband_var').value : '0') || 0;
    const sign_hold_s = parseFloat(document.getElementById('sign_hold_s') ? document.getElementById('sign_hold_s').value : '0') || 0;

    const out = {
      view,
      devices: devs.join(','),
      lang: '@@lang@@',
      preset,
      smooth_s: (smooth_s>0) ? smooth_s : '',
      deadband_var: (deadband_var>0) ? deadband_var : '',
      sign_hold_s: (sign_hold_s>0) ? sign_hold_s : '',
      raw: (document.getElementById('raw_toggle') && document.getElementById('raw_toggle').checked) ? '1' : '',
    };

    if (view === 'timeseries') {
      out.metric = metric;
      out.series = series;
      if (preset !== 'custom') {
        const [ln, unit] = presetToLenUnit(preset);
        out.len = ln;
        out.unit = unit;
        out.start = '';
        out.end = '';
      } else {
        out.start = document.getElementById('start').value;
        out.end = document.getElementById('end').value;
        out.len = '';
        out.unit = '';
      }
      out.mode = '';
    } else {
      // kwh
      out.mode = mode;
      out.metric = '';
      out.series = '';
      out.len = '';
      out.unit = '';
      if (preset !== 'custom') {
        const [ln, unit] = presetToLenUnit(preset);
        // for kwh we use start/end to define window (last ln unit)
        out.len = ln;
        out.unit = unit;
        out.start = '';
        out.end = '';
      } else {
        out.start = document.getElementById('start').value;
        out.end = document.getElementById('end').value;
      }
    }

    setQP(out);
    // Keep navigation links in sync (Live / Control should keep lang + token if present)
    try {
      const p = qp();
      const navQs = new URLSearchParams();
      navQs.set('lang', out.lang || '@@lang@@');
      if (p.t) navQs.set('t', p.t);
      const qs = navQs.toString();
      const suf = qs ? ('?' + qs) : '';
      const nl = document.getElementById('nav_live');
      const nc = document.getElementById('nav_control');
      if (nl) nl.setAttribute('href', seaUrl('/') + suf);
      if (nc) nc.setAttribute('href', seaUrl('/control') + suf);
    } catch (e) {}
    await loadData();

  }

  function scheduleApply(delayMs=180){
    try { if (__apply_timer) clearTimeout(__apply_timer); } catch (e) {}
    __apply_timer = setTimeout(()=>{ applyNow().catch(e=>{
      if (e && e.superseded) return;
      document.getElementById('meta').innerHTML = t('web.error') + ': ' + esc(_friendlyErr(e));
    }); }, delayMs);
  }

  // Expose scheduleApply for device pill change handler
  window.__scheduleApplyPlots = scheduleApply;
  // Let the embedding dashboard's Net/Gross pill drive this plot (single control).
  window.__setPlotsRaw = function(on) {
    var cb = document.getElementById('raw_toggle');
    if (cb) cb.checked = !!on;
    scheduleApply(0);
  };

  // Auto-apply on any change
  document.getElementById('view').addEventListener('change', ()=>{ syncViewControls(); scheduleApply(50); });
  document.getElementById('metric').addEventListener('change', ()=>{ syncFilterControls(); scheduleApply(50); });
  document.getElementById('series').addEventListener('change', ()=>{ scheduleApply(50); });
  document.getElementById('mode').addEventListener('change', ()=>{ scheduleApply(50); });
  document.getElementById('preset').addEventListener('change', ()=>{ syncPresetControls(); scheduleApply(50); });
  document.getElementById('start').addEventListener('input', ()=>{ if (document.getElementById('preset').value==='custom') scheduleApply(420); });
  document.getElementById('end').addEventListener('input', ()=>{ if (document.getElementById('preset').value==='custom') scheduleApply(420); });
  try {
    const s1 = document.getElementById('smooth_s');
    const s2 = document.getElementById('deadband_var');
    const s3 = document.getElementById('sign_hold_s');
    if (s1) s1.addEventListener('input', ()=>{ scheduleApply(250); });
    if (s2) s2.addEventListener('input', ()=>{ scheduleApply(250); });
    if (s3) s3.addEventListener('input', ()=>{ scheduleApply(250); });
  } catch (e) {}

  // Initial load (writes explicit params into the URL)
  await applyNow();
}

init().catch(e=>{
  if (e && e.superseded) return;
  document.getElementById('meta').innerHTML = t('web.error') + ': ' + esc(_friendlyErr(e));
});
</script>
</body>
</html>
"""


_CONTROL_TEMPLATE = """<!doctype html>
<html lang="{lang}">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
  <title>{web_control_title}</title>
  <style>
    :root {{
      /* Light theme (default) */
      --bg: #f6f7fb;
      --card: #ffffff;
      --fg: #111827;
      --muted: #4b5563;
      --accent: #2563eb;
      --border: rgba(17,24,39,0.12);
      --chipbg: rgba(17,24,39,0.04);
    }}
    :root[data-theme="dark"] {{
      --bg: #0b0f14;
      --card: #121821;
      --fg: #e8eef6;
      --muted: #9fb0c3;
      --accent: #6aa7ff;
      --border: rgba(255,255,255,0.08);
      --chipbg: rgba(255,255,255,0.02);
    }}
    html, body {{
      height: 100%;
      margin: 0;
      background: var(--bg);
      color: var(--fg);
      font-family: -apple-system, system-ui, Segoe UI, Roboto, Helvetica, Arial, sans-serif;
    }}
    .wrap {{ padding: 10px; box-sizing: border-box; }}
    .topbar {{
      display:flex;
      align-items:flex-start;
      justify-content:flex-start;
      gap:10px;
      margin: 6px 2px 10px;
      flex-wrap: wrap;
    }}
    .toptext {{ flex: 1 1 100%; min-width: 0; }}
    .navrow {{
      display:flex;
      flex-wrap: wrap;
      gap:10px;
      align-items:center;
    }}
    .title {{ font-size: 16px; font-weight: 650; }}
    .meta {{ font-size: 12px; color: var(--muted); }}
    a.navlink {{
      color: var(--muted);
      text-decoration: none;
      font-size: 12px;
      padding: 6px 10px;
      border-radius: 999px;
      border: 1px solid var(--border);
      background: var(--chipbg);
    }}
    a.navlink.active {{ color: var(--fg); border-color: rgba(106,167,255,0.35); }}
    @media (pointer: coarse), (max-width: 520px) {{ a.navlink {{ min-height:44px; min-width:44px; box-sizing:border-box; justify-content:center; display:inline-flex; align-items:center; }} }}
    .grid {{ display:grid; grid-template-columns: 1fr; gap: 10px; }}
    @media (min-width: 900px) {{ .grid {{ grid-template-columns: 1fr 1fr; }} }}
    .card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 10px;
      box-sizing: border-box;
      min-width: 0;
    }}
    .card h2 {{ margin:0 0 8px; font-size:14px; font-weight:650; }}
    label {{ font-size: 12px; color: var(--muted); }}
    input, select {{
      font-size: 13px;
      padding: 6px 8px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--chipbg);
      color: var(--fg);
    }}
    button {{
      font-size: 13px;
      padding: 8px 10px;
      border-radius: 12px;
      border: 1px solid rgba(106,167,255,0.35);
      background: rgba(106,167,255,0.12);
      color: var(--fg);
      cursor: pointer;
    }}
    button:disabled {{ opacity: 0.5; cursor: default; }}
    .row {{ display:flex; flex-wrap:wrap; gap:8px; align-items:center; }}
    .row > * {{ flex: 0 0 auto; }}
    /* Button rows: keep buttons aligned on mobile + desktop.
       Mobile: 2 per row (last one spans full width if odd).
       Desktop/tablet: 3 per row. */
    .btnrow {{
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 8px;
      align-items: stretch;
    }}
    .btnrow button {{ width: 100%; }}
    .btnrow button:last-child:nth-child(odd) {{ grid-column: 1 / -1; }}
    @media (min-width: 700px) {{
      .btnrow {{ grid-template-columns: repeat(3, minmax(0, 1fr)); }}
      .btnrow button:last-child:nth-child(odd) {{ grid-column: auto; }}
    }}
    .log {{
      margin-top: 8px;
      font-size: 12px;
      color: var(--muted);
      white-space: pre-wrap;
      max-height: 240px;
      overflow:auto;
      -webkit-overflow-scrolling: touch;
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 8px;
      background: var(--chipbg);
    }}
    .files a {{ color: var(--accent); text-decoration: none; }}
    .jobslist {{ display: grid; gap: 8px; margin-top: 8px; }}
    .jobcard {{
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 8px;
      background: var(--chipbg);
    }}
    .jobhead {{ display:flex; justify-content:space-between; gap:10px; align-items:baseline; }}
    .jobtitle {{ font-size: 13px; color: var(--fg); font-weight: 650; }}
    .jobmeta {{ font-size: 12px; color: var(--muted); }}
    .progrow {{ display:flex; gap:8px; align-items:center; margin-top: 6px; }}
    progress {{ width: 100%; height: 12px; }}
    .jobfiles {{ margin-top: 6px; display:flex; flex-wrap:wrap; gap:8px; }}
    .jobfiles a {{ color: var(--accent); text-decoration: none; font-size: 12px; }}
    .thumbs {{ display:grid; grid-template-columns: 1fr; gap: 8px; margin-top: 8px; }}
    @media (min-width: 700px) {{ .thumbs {{ grid-template-columns: 1fr 1fr; }} }}
    img.thumb {{ width: 100%; border-radius: 12px; border: 1px solid var(--border); }}
    /* Export card redesign */
    .export-card {{ grid-column: 1 / -1; }}
    .export-sections {{ display: grid; grid-template-columns: 1fr; gap: 10px; }}
    @media (min-width: 700px) {{ .export-sections {{ grid-template-columns: 1fr 1fr; }} }}
    .export-section {{ border: 1px solid var(--border); border-radius: 12px; padding: 10px; background: var(--chipbg); }}
    .export-section h3 {{ margin: 0 0 8px; font-size: 12px; font-weight: 650; color: var(--muted); text-transform: uppercase; letter-spacing: 0.5px; }}
    .quick-dates {{ display: flex; flex-wrap: wrap; gap: 4px; margin-bottom: 8px; }}
    .quick-dates button {{ font-size: 11px; padding: 4px 10px; border-radius: 999px; border: 1px solid var(--border); background: var(--chipbg); color: var(--muted); cursor: pointer; }}
    .quick-dates button:hover {{ color: var(--fg); border-color: rgba(106,167,255,0.35); }}
    .export-actions {{ display: grid; grid-template-columns: repeat(2, 1fr); gap: 6px; }}
    @media (min-width: 700px) {{ .export-actions {{ grid-template-columns: repeat(3, 1fr); }} }}
    .export-actions button {{ display: flex; flex-direction: column; align-items: center; gap: 2px; padding: 10px 6px; font-size: 12px; text-align: center; min-height: 54px; justify-content: center; }}
    .export-actions button .btn-icon {{ font-size: 18px; line-height: 1; }}
    .export-actions button .btn-label {{ font-size: 11px; line-height: 1.2; }}
    .export-actions button:disabled {{ opacity: 0.5; cursor: default; }}
    .export-actions button.loading {{ position: relative; color: transparent; }}
    .export-actions button.loading::after {{ content: ""; position: absolute; width: 16px; height: 16px; border: 2px solid var(--border); border-top-color: var(--accent); border-radius: 50%; animation: btn-spin 0.6s linear infinite; }}
    @keyframes btn-spin {{ to {{ transform: rotate(360deg); }} }}
    .inline-field {{ display: flex; align-items: center; gap: 6px; margin-bottom: 6px; }}
    .inline-field label {{ min-width: 30px; }}
    .inline-field input, .inline-field select {{ flex: 1; min-width: 0; }}
    /* Narrow screens (phone): touch targets >= 44 px, inputs >= 16 px so iOS does not zoom (H1) */
    @media (max-width: 640px) {{
      button, .btn, .btn-sm, .icon-btn, .filter-btn, .switch-btn, .au-anim-btn, summary,
      select, input:not([type=checkbox]):not([type=radio]):not([type=range]):not([type=hidden]):not([type=color]) {{
        min-height: 44px !important;
      }}
      button, .btn, .btn-sm, .icon-btn, .filter-btn, .switch-btn, .au-anim-btn {{ min-width: 44px; }}
      select, textarea, input:not([type=checkbox]):not([type=radio]):not([type=range]):not([type=hidden]):not([type=color]) {{
        font-size: 16px !important;
      }}
      button, select, input:not([type=checkbox]):not([type=radio]):not([type=range]):not([type=hidden]):not([type=color]) {{ box-sizing: border-box; }}
      a.navlink {{ padding: 6px 16px; }}
      input[type=checkbox], input[type=radio] {{ width: 22px; height: 22px; }}
      label:has(> input[type=checkbox]), label:has(> input[type=radio]) {{ min-height: 44px; display: inline-flex; align-items: center; gap: 8px; }}
    }}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="topbar">
      <div class="toptext">
        <div class="title">{web_control_title}</div>
        <div class="meta">{web_control_meta}</div>
      </div>
      <div class="navrow">
        <a class="navlink active" id="nav_control" data-sea-href="/control">{web_nav_control}</a>
        <a class="navlink" id="btn_theme" href="#">🌓</a>
        <a class="navlink" id="nav_live" data-sea-href="/">{web_nav_live}</a>
      </div>
    </div>

    <div class="grid">
      <div class="card">
        <h2>{web_control_sync}</h2>
        <div class="row">
          <label for="sync_mode">{web_control_mode}</label>
          <select id="sync_mode">
            <option value="incremental">{opt_incremental}</option>
            <option value="day">{opt_day}</option>
            <option value="week">{opt_week}</option>
            <option value="month">{opt_month}</option>
            <option value="custom">{opt_custom}</option>
          </select>
          <label for="sync_start">{web_control_start}</label>
          <input id="sync_start" placeholder="01.10.2025" />
          <button id="btn_sync">{web_control_btn_sync}</button>
        </div>
        <div class="log" id="sync_log">–</div>
      </div>

      <div class="card">
        <h2>📊 {t_traffic_title}</h2>
        <div id="traffic-rate" style="font-size:16px;font-weight:bold;margin-bottom:8px">↓ 0 B/s  ↑ 0 B/s</div>
        <div id="traffic-total" style="font-size:12px;color:var(--muted);margin-bottom:8px"></div>
        <div style="max-height:220px;overflow-y:auto;margin-bottom:8px">
        <table style="width:100%;font-size:13px;border-collapse:collapse" id="traffic-table">
          <thead><tr style="border-bottom:1px solid var(--border);text-align:left">
            <th style="padding:4px 8px">{t_traffic_category}</th>
            <th style="padding:4px 8px;text-align:center">{t_traffic_requests}</th>
            <th style="padding:4px 8px;text-align:right">↓ {t_traffic_received}</th>
            <th style="padding:4px 8px;text-align:right">↑ {t_traffic_sent}</th>
          </tr></thead>
          <tbody id="traffic-tbody"></tbody>
        </table>
        </div>
        <canvas id="traffic-chart" style="width:100%;height:120px"></canvas>
      </div>

      <div class="card">
        <h2>{web_control_plots}</h2>
        <div class="row" style="margin-bottom:8px">
          <a class="navlink" id="open_plotly" data-sea-href="/plots">{web_control_open_plotly}</a>
        </div>
        <div class="row">
          <label for="plot_mode">{web_control_mode}</label>
          <select id="plot_mode">
            <option value="days">{opt_days}</option>
            <option value="weeks">{opt_weeks}</option>
            <option value="months">{opt_months}</option>
            <option value="all">{opt_all}</option>
          </select>
          <label for="plot_start">{web_control_plots_from}</label>
          <input id="plot_start" placeholder="YYYY-MM-DD" />
          <label for="plot_end">{web_control_plots_to}</label>
          <input id="plot_end" placeholder="YYYY-MM-DD" />
          <button id="btn_plots">{web_control_btn_plots}</button>
        </div>
        <div class="thumbs" id="plot_thumbs"></div>
      </div>

      <div class="card">
        <h2>{web_control_jobs}</h2>
        <div class="meta">{web_control_jobs_meta}</div>
        <div class="jobslist" id="jobs"></div>
      </div>

      <div class="card export-card">
        <h2>{web_control_export}</h2>
        <div class="export-sections">
          <div class="export-section">
            <h3>{web_control_export_daterange}</h3>
            <div class="quick-dates">
              <button data-quick="today">{web_control_export_today}</button>
              <button data-quick="week">{web_control_export_this_week}</button>
              <button data-quick="month">{web_control_export_this_month}</button>
              <button data-quick="year">{web_control_export_this_year}</button>
              <button data-quick="all">{web_control_export_all}</button>
            </div>
            <div class="inline-field">
              <label for="exp_start">{web_control_plots_from}</label>
              <input id="exp_start" type="date" />
            </div>
            <div class="inline-field">
              <label for="exp_end">{web_control_plots_to}</label>
              <input id="exp_end" type="date" />
            </div>
          </div>
          <div class="export-section">
            <h3>{web_control_export_invoice_settings}</h3>
            <div class="inline-field">
              <label for="inv_period">{web_control_invoice}</label>
              <select id="inv_period">
                <option value="custom">{opt_custom}</option>
                <option value="day">{opt_day}</option>
                <option value="week">{opt_week}</option>
                <option value="month" selected>{opt_month}</option>
                <option value="year">{opt_year}</option>
              </select>
            </div>
            <div class="inline-field">
              <label for="inv_anchor">{web_control_anchor}</label>
              <input id="inv_anchor" type="date" />
            </div>
            <span class="meta">{web_control_custom_note}</span>
            <div class="inline-field" style="margin-top:6px">
              <label for="bundle_hours">{web_control_export_bundle_hours}</label>
              <input id="bundle_hours" type="number" value="48" min="1" max="8760" style="width:80px;flex:0 0 80px;" />
            </div>
          </div>
        </div>

        <div class="export-section" style="margin-top:10px">
          <h3>{web_control_export_actions}</h3>
          <div class="export-actions">
            <button id="btn_summary"><span class="btn-icon">📄</span><span class="btn-label">{web_control_btn_summary}</span></button>
            <button id="btn_invoices"><span class="btn-icon">🧾</span><span class="btn-label">{web_control_btn_invoices}</span></button>
            <button id="btn_excel"><span class="btn-icon">📊</span><span class="btn-label">{web_control_btn_excel}</span></button>
            <button id="btn_report_day"><span class="btn-icon">📅</span><span class="btn-label">{web_control_btn_report_day}</span></button>
            <button id="btn_report_month"><span class="btn-icon">📆</span><span class="btn-label">{web_control_btn_report_month}</span></button>
            <button id="btn_bundle"><span class="btn-icon">📦</span><span class="btn-label">{web_control_btn_bundle}</span></button>
          </div>
        </div>

        <div class="export-section" style="margin-top:10px">
          <h3>{web_control_export_preview}</h3>
          <div id="ctrl_export_results">
            <div class="ctrl-exp-ph" id="ctrl_export_ph" style="color:var(--muted);font-size:12px;text-align:center;padding:12px 0">{web_control_export_no_preview}</div>
          </div>
        </div>
      </div>
    </div>
  </div>

<script>const I18N = {tj_unit_map};
function _friendlyErr(e) {{
  var m = (e && e.message) ? String(e.message) : String(e == null ? '' : e), k = 'generic', h;
  var EN = {{offline:'The server cannot be reached. Check the network connection and try again.',
    session:'Your session has expired. Reload the page and sign in again.',
    server:'The server could not answer this request. Please try again in a moment.',
    notfound:'This information is not available.',
    timeout:'This took too long. Choose a shorter time range or try again.',
    badreply:'The server sent an answer that could not be read. Please try again.',
    generic:'Something went wrong. Please try again.'}};
  if ((typeof navigator !== 'undefined' && navigator.onLine === false) || /failed to fetch|networkerror|load failed|network request failed|network connection|fetch resource/i.test(m)) k = 'offline';
  else if ((h = /^HTTP (\d{{3}})/.exec(m))) {{ var c = +h[1]; k = (c === 401 || c === 403) ? 'session' : (c === 404 ? 'notfound' : ((c === 408 || c === 504) ? 'timeout' : 'server')); }}
  else if (/^timeout/i.test(m)) k = 'timeout';
  else if (/json|unexpected (token|end|character)|not valid|<!doctype|<html/i.test(m)) k = 'badreply';
  else if (m && m.length < 140 && !/^\s*[\[{{]|traceback|[\/\\][\w.-]+[\/\\]|[\/\\][\w.-]+\.\w{{1,8}}\b|https?:|\b[45]\d\d\b/i.test(m)) return m;
  try {{ console.warn('UI error:', m); }} catch (_) {{}}
  return (typeof I18N !== 'undefined' && I18N && I18N['web.err.' + k]) || EN[k];
}}
</script>
<script>
// Theme (shared with Live page)
const LS_THEME = "sea_theme";
function setTheme(theme){
  const v = (theme==='dark')?'dark':'light';
  document.documentElement.dataset.theme = v;
  localStorage.setItem(LS_THEME, v);
  updateThemeBtn();
}
function updateThemeBtn(){
  const el = document.getElementById('btn_theme');
  if(!el) return;
  const cur = document.documentElement.dataset.theme || 'dark';
  el.textContent = (cur==='dark') ? '🌙' : '☀️';
  el.title = (cur==='dark') ? {tj_theme_dark} : {tj_theme_light};
}
(function initTheme(){
  let theme = localStorage.getItem(LS_THEME);
  if(!theme){ theme = (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches) ? 'dark' : 'light'; }
  document.documentElement.dataset.theme = theme;
  updateThemeBtn();
})();
(function bindTheme(){
  const el = document.getElementById('btn_theme');
  if(el) el.addEventListener('click', (ev)=>{ ev.preventDefault(); const cur=document.documentElement.dataset.theme||'dark'; setTheme(cur==='dark'?'light':'dark'); });
})();

// keep token across navigation links
try {
  const qs = window.location.search || "";
  if (qs) {
    document.getElementById("nav_live").setAttribute("href", seaUrl("/") + qs);
    document.getElementById("nav_control").setAttribute("href", seaUrl("/control") + qs);
    const op = document.getElementById("open_plotly");
    if (op) op.setAttribute("href", seaUrl("/plots") + qs);
  }
} catch (e) {}

function qs() { return window.location.search || ""; }

async function api(path, opts) {
  const u = path + qs();
  const r = await fetch(u, opts || {cache:"no-store"});
  if (!r.ok) {
    let t = "";
    try { t = await r.text(); } catch(e) {}
    throw new Error(`HTTP ${r.status}: ${t || r.statusText}`);
  }
  return r;
}

async function run(action, params) {
  const r = await api(seaUrl("/api/run"), {
    method: "POST",
    headers: {"Content-Type":"application/json"},
    body: JSON.stringify({action, params: params || {} })
  });
  try {
    return await r.json();
  } catch (e) {
    const t = await r.text();
    throw new Error(t || {tj_not_json});
  }
}

function esc(s) {
  return String(s||"").replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;");
}

function renderJob(j) {
  const t = j.started_at ? seaFmt.dateTime(new Date(j.started_at*1000)) : "";
  const st = j.status || "";
  const a = j.action || "";
  const pct = (j.progress_overall !== undefined && j.progress_overall !== null) ? parseInt(j.progress_overall,10) : 0;
  const err = j.error ? `<div class="jobmeta"><b>{t_error_label}:</b> ${{esc(j.error)}}</div>` : "";
  let progLines = "";
  const prog = j.progress || {};
  const keys = Object.keys(prog);
  if (keys.length) {
    progLines = keys.map(k => {
      const p = prog[k] || {};
      const pd = parseInt(p.done||0,10);
      const pt = parseInt(p.total||1,10);
      const pp = parseInt(p.percent||0,10);
      const pm = esc(p.message||"");
      return `<div class="jobmeta">${esc(k)}: ${pp}% (${pd}/${pt}) ${pm?"• "+pm:""}</div>`;
    }).join("");
  }
  let files = "";
  const r = j.result || {};
  if (r && r.files && Array.isArray(r.files)) {
    files = `<div class="jobfiles">` + r.files.map(f => {
      const url = seaUrl(f.url||"") + qs();
      const name = esc(f.name||"file");
      return `<a href="${url}" target="_blank">${name}</a>`;
    }).join("") + `</div>`;
  }
  return `
    <div class="jobcard">
      <div class="jobhead">
        <div class="jobtitle">#${esc(j.id)} • ${esc(a)}</div>
        <div class="jobmeta">${esc(st)} • ${esc(t)}</div>
      </div>
      <div class="progrow">
        <progress max="100" value="${isNaN(pct)?0:pct}"></progress>
        <div class="jobmeta">${isNaN(pct)?0:pct}%</div>
      </div>
      ${progLines}
      ${err}
      ${files}
    </div>
  `;
}

async function refreshJobs() {
  try {
    const r = await api(seaUrl("/api/jobs"), {cache:"no-store"});
    const j = await r.json();
    const arr = (j && j.jobs) ? j.jobs : [];
    const el = document.getElementById("jobs");
    if (!el) return;
    if (!arr.length) { el.innerHTML = `<div class="jobmeta">–</div>`; return; }
    el.innerHTML = arr.map(renderJob).join("");
  } catch (e) {}
}

setInterval(refreshJobs, 1500);
refreshJobs();

document.getElementById("btn_sync").addEventListener("click", async ()=>{
  const mode = document.getElementById("sync_mode").value;
  const start = document.getElementById("sync_start").value;
  document.getElementById("sync_log").textContent = "{t_starting}";
  try {
    const res = await run("sync", {mode, start_date: start});
    document.getElementById("sync_log").textContent = JSON.stringify(res, null, 2);
  } catch (e) {
    document.getElementById("sync_log").textContent = "{t_error_label}: " + _friendlyErr(e);
  }
});

// --- Network Traffic ---
const _trafficCatIcons = {shelly:'🔌',entsoe:'🌿',spot_price:'⚡',weather:'🌡️',telegram:'💬',github:'🔄',local:'🏠',other:'📡'};
const _trafficCatLabels = {tj_traffic_cats};
const _T_NOW = {tj_now}, _T_UH = {tj_unit_h}, _T_UMIN = {tj_unit_min};
const _T_TOTAL_LINE = {tj_traffic_total_line}, _T_DOWN = {tj_traffic_received}, _T_UP = {tj_traffic_sent};
const _T_JOB_STARTED_ID = {tj_job_started_id};
function _fmtBytes(n) {{
  if (n < 1024) return n + ' B';
  if (n < 1048576) return (n/1024).nf(1) + '\u202fKB';
  if (n < 1073741824) return (n/1048576).nf(1) + '\u202fMB';
  return (n/1073741824).nf(2) + '\u202fGB';
}}
function _fmtRate(bps) {{
  if (bps < 1024) return bps.nf(0) + '\u202fB/s';
  if (bps < 1048576) return (bps/1024).nf(1) + '\u202fKB/s';
  return (bps/1048576).nf(1) + '\u202fMB/s';
}}
async function _refreshTraffic() {{
  try {{
    const r = await fetch(seaUrl('/api/traffic'));
    const d = await r.json();
    const rateEl = document.getElementById('traffic-rate');
    const totalEl = document.getElementById('traffic-total');
    const tbody = document.getElementById('traffic-tbody');
    if (!rateEl) return;
    rateEl.textContent = '\u2193 ' + _fmtRate(d.rate_recv_bps||0) + '  \u2191 ' + _fmtRate(d.rate_sent_bps||0);
    const hrs = Math.floor((d.uptime_s||0)/3600);
    const mins = Math.floor(((d.uptime_s||0)%3600)/60);
    const uptime = hrs ? hrs+' '+_T_UH+' '+mins+' '+_T_UMIN : mins+' '+_T_UMIN;
    totalEl.textContent = _T_TOTAL_LINE.split('{{recv}}').join(_fmtBytes(d.total_received||0)).split('{{sent}}').join(_fmtBytes(d.total_sent||0)).split('{{n}}').join(String(d.total_requests||0)).split('{{up}}').join(uptime);
    tbody.innerHTML = '';
    const cats = Object.entries(d.categories||{{}}).sort((a,b) => (b[1].received||0)-(a[1].received||0));
    for (const [cat, data] of cats) {{
      const icon = _trafficCatIcons[cat] || '📡';
      const label = _trafficCatLabels[cat] || cat;
      const tr = document.createElement('tr');
      tr.style.borderBottom = '1px solid var(--border)';
      tr.innerHTML = '<td style="padding:4px 8px">' + icon + ' ' + label + '</td>'
        + '<td style="padding:4px 8px;text-align:center">' + (data.requests||0) + '</td>'
        + '<td style="padding:4px 8px;text-align:right">' + _fmtBytes(data.received||0) + '</td>'
        + '<td style="padding:4px 8px;text-align:right">' + _fmtBytes(data.sent||0) + '</td>';
      tbody.appendChild(tr);
    }}
    // Draw live traffic rate chart
    _drawTrafficRateChart(d.rate_history);
  }} catch(e) {{}}
}}
function _drawTrafficRateChart(hist) {{
  const cv = document.getElementById('traffic-chart');
  if (!cv || !hist || !hist.ts || !hist.ts.length) return;
  const dpr = window.devicePixelRatio || 1;
  const W = cv.offsetWidth;
  const H = cv.offsetHeight || 120;
  cv.width = W * dpr;
  cv.height = H * dpr;
  const ctx = cv.getContext('2d');
  ctx.scale(dpr, dpr);
  const isDark = document.documentElement.dataset.theme === 'dark';
  const fg = isDark ? '#bbb' : '#555';
  const gridC = isDark ? 'rgba(255,255,255,0.08)' : 'rgba(0,0,0,0.08)';

  const ts = hist.ts;   // seconds ago (negative)
  const recv = hist.recv;
  const sent = hist.sent;
  const maxVal = Math.max(1, Math.max(...recv), Math.max(...sent));

  const padL = 50, padR = 10, padT = 10, padB = 22;
  const cW = W - padL - padR;
  const cH = H - padT - padB;
  const minT = ts[0] || -3600;
  const maxT = ts[ts.length - 1] || 0;
  const rangeT = Math.max(1, maxT - minT);

  function xOf(t) {{ return padL + ((t - minT) / rangeT) * cW; }}
  function yOf(v) {{ return padT + cH - (v / maxVal) * cH; }}

  // Grid lines
  ctx.strokeStyle = gridC;
  ctx.lineWidth = 0.5;
  for (let i = 0; i <= 4; i++) {{
    const y = padT + (cH * i / 4);
    ctx.beginPath(); ctx.moveTo(padL, y); ctx.lineTo(padL + cW, y); ctx.stroke();
  }}

  // Draw filled area + line for recv
  function drawSeries(vals, lineColor, fillColor) {{
    ctx.globalAlpha = 0.25;
    ctx.fillStyle = fillColor;
    ctx.beginPath();
    ctx.moveTo(xOf(ts[0]), yOf(0));
    for (let i = 0; i < vals.length; i++) ctx.lineTo(xOf(ts[i]), yOf(vals[i]));
    ctx.lineTo(xOf(ts[vals.length - 1]), yOf(0));
    ctx.closePath();
    ctx.fill();
    ctx.globalAlpha = 1;
    ctx.strokeStyle = lineColor;
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    for (let i = 0; i < vals.length; i++) {{
      if (i === 0) ctx.moveTo(xOf(ts[i]), yOf(vals[i]));
      else ctx.lineTo(xOf(ts[i]), yOf(vals[i]));
    }}
    ctx.stroke();
  }}
  drawSeries(recv, '#2196F3', '#2196F3');
  drawSeries(sent, '#FF9800', '#FF9800');

  // Y-axis labels
  ctx.fillStyle = fg;
  ctx.font = '9px sans-serif';
  ctx.textAlign = 'right';
  ctx.textBaseline = 'middle';
  for (let i = 0; i <= 4; i++) {{
    const v = maxVal * (4 - i) / 4;
    ctx.fillText(_fmtRate(v), padL - 4, padT + (cH * i / 4));
  }}

  // X-axis labels (minutes ago)
  ctx.textAlign = 'center';
  ctx.textBaseline = 'top';
  const steps = [0, -1, -2, -3, -4, -5];
  for (const m of steps) {{
    const t = m * 60;
    if (t >= minT && t <= maxT) {{
      ctx.fillText(m === 0 ? _T_NOW : m + ' ' + _T_UMIN, xOf(t), padT + cH + 4);
    }}
  }}

  // Legend
  ctx.font = '9px sans-serif';
  ctx.textAlign = 'left';
  ctx.fillStyle = '#2196F3';
  ctx.fillRect(padL + 4, padT + 2, 12, 3);
  ctx.fillStyle = fg;
  const _dn = '\u2193 ' + _T_DOWN;
  ctx.fillText(_dn, padL + 20, padT + 1);
  const _x2 = padL + 20 + ctx.measureText(_dn).width + 14;
  ctx.fillStyle = '#FF9800';
  ctx.fillRect(_x2, padT + 2, 12, 3);
  ctx.fillStyle = fg;
  ctx.fillText('\u2191 ' + _T_UP, _x2 + 16, padT + 1);
}}
setInterval(_refreshTraffic, 500);
_refreshTraffic();

document.getElementById("btn_plots").addEventListener("click", async ()=>{
  const mode = document.getElementById("plot_mode").value;
  const start = document.getElementById("plot_start").value;
  const end = document.getElementById("plot_end").value;
  const thumbs = document.getElementById("plot_thumbs");
  thumbs.innerHTML = "";
  try {
    const res = await run("plots", {mode, start, end});
    if (res && res.files) {
      res.files.forEach(f => {
        const img = document.createElement("img");
        img.className = "thumb";
        img.src = seaUrl(f.url) + qs();
        img.alt = f.name;
        thumbs.appendChild(img);
      });
    } else {
      thumbs.innerHTML = `<div class="jobmeta">${esc(JSON.stringify(res||{}, null, 2))}</div>`;
    }
  } catch (e) {
    thumbs.innerHTML = `<div class="jobmeta">{t_error_label}: ${{esc(_friendlyErr(e))}}</div>`;
  }
});

// --- Quick date presets ---
document.querySelectorAll(".quick-dates button[data-quick]").forEach(btn => {
  btn.addEventListener("click", () => {
    const q = btn.dataset.quick;
    const now = new Date();
    const fmt = d => d.toISOString().slice(0,10);
    const elS = document.getElementById("exp_start");
    const elE = document.getElementById("exp_end");
    if (q === "today") {
      elS.value = fmt(now); elE.value = fmt(now);
    } else if (q === "week") {
      const mon = new Date(now); mon.setDate(now.getDate() - now.getDay() + (now.getDay()===0?-6:1));
      elS.value = fmt(mon); elE.value = fmt(now);
    } else if (q === "month") {
      const ms = new Date(now.getFullYear(), now.getMonth(), 1);
      elS.value = fmt(ms); elE.value = fmt(now);
    } else if (q === "year") {
      const ys = new Date(now.getFullYear(), 0, 1);
      elS.value = fmt(ys); elE.value = fmt(now);
    } else if (q === "all") {
      elS.value = ""; elE.value = "";
    }
  });
});

// --- Export helpers ---
function setButtonLoading(btn, loading) {
  if (loading) { btn.disabled = true; btn.classList.add("loading"); }
  else { btn.disabled = false; btn.classList.remove("loading"); }
}
function _ctrlFileIcon(name) {
  const n = (name||"").toLowerCase();
  if (n.endsWith(".pdf")) return "📄";
  if (n.endsWith(".xlsx") || n.endsWith(".xls")) return "📊";
  if (n.endsWith(".zip")) return "📦";
  if (n.endsWith(".png") || n.endsWith(".jpg") || n.endsWith(".jpeg")) return "🖼️";
  return "📎";
}
function _ctrlFileCard(f) {
  const icon = _ctrlFileIcon(f.name);
  const url = seaUrl(f.url||"") + qs();
  const name = esc(f.name || "file");
  const ext = (f.name||"").split(".").pop().toUpperCase();
  return `<div style="display:flex;align-items:center;gap:10px;padding:10px;border:1px solid var(--border);border-radius:12px;background:var(--card);margin-bottom:6px">
    <div style="font-size:28px">${icon}</div>
    <div style="flex:1;min-width:0">
      <div style="font-size:13px;font-weight:600;word-break:break-all">${name}</div>
      <div style="font-size:11px;color:var(--muted)">${ext}</div>
    </div>
    <a href="${url}" target="_blank" style="display:inline-flex;align-items:center;gap:4px;font-size:12px;padding:8px 16px;border-radius:10px;border:1px solid rgba(106,167,255,0.35);background:rgba(106,167,255,0.12);color:var(--accent);text-decoration:none;font-weight:600;white-space:nowrap;min-height:40px">Open</a>
  </div>`;
}
function showResults(files) {
  const el = document.getElementById("ctrl_export_results");
  const ph = document.getElementById("ctrl_export_ph");
  if (!files || !files.length) return;
  if (ph) ph.style.display = "none";
  el.insertAdjacentHTML("afterbegin", files.map(f => _ctrlFileCard(f)).join(""));
}
function showJobAccepted(jobId) {
  const el = document.getElementById("ctrl_export_results");
  const ph = document.getElementById("ctrl_export_ph");
  if (ph) ph.style.display = "none";
  el.insertAdjacentHTML("afterbegin", `<div style="display:flex;align-items:center;gap:10px;padding:10px;border:1px solid rgba(106,167,255,0.25);border-radius:12px;background:rgba(106,167,255,0.06);margin-bottom:6px;color:var(--accent);font-size:12px">${esc(_T_JOB_STARTED_ID.split('{{id}}').join(String(jobId)))}</div>`);
}
function showError(msg) {
  const el = document.getElementById("ctrl_export_results");
  const ph = document.getElementById("ctrl_export_ph");
  if (ph) ph.style.display = "none";
  el.insertAdjacentHTML("afterbegin", `<div style="display:flex;align-items:center;gap:10px;padding:10px;border:1px solid var(--border);border-radius:12px;background:var(--card);margin-bottom:6px">
    <div style="font-size:24px">⚠️</div>
    <div style="flex:1;min-width:0">
      <div style="font-size:13px;font-weight:600;color:#ef4444">{t_error_label}</div>
      <div style="font-size:11px;color:var(--muted)">${esc(msg)}</div>
    </div>
  </div>`);
}
function handleResult(res) {
  if (res && res.files && res.files.length) showResults(res.files);
  else if (res && res.job && res.job.id) showJobAccepted(res.job.id);
  else if (res && res.ok) showJobAccepted(res.job ? res.job.id : "?");
  else if (res && res.error) showError(res.error);
  else showError(JSON.stringify(res));
}

// --- Export button handlers ---
async function ctrlExport(btn, action, params) {
  setButtonLoading(btn, true);
  try { handleResult(await run(action, params)); }
  catch (e) { showError(_friendlyErr(e)); }
  setButtonLoading(btn, false);
}

document.getElementById("btn_summary").addEventListener("click", function(){
  ctrlExport(this, "export_summary", {start: document.getElementById("exp_start").value, end: document.getElementById("exp_end").value});
});
document.getElementById("btn_invoices").addEventListener("click", function(){
  ctrlExport(this, "export_invoices", {start: document.getElementById("exp_start").value, end: document.getElementById("exp_end").value, period: document.getElementById("inv_period").value, anchor: document.getElementById("inv_anchor").value});
});
document.getElementById("btn_excel").addEventListener("click", function(){
  ctrlExport(this, "export_excel", {start: document.getElementById("exp_start").value, end: document.getElementById("exp_end").value});
});
document.getElementById("btn_bundle").addEventListener("click", function(){
  ctrlExport(this, "bundle", {hours: parseInt(document.getElementById("bundle_hours").value) || 48});
});
document.getElementById("btn_report_day").addEventListener("click", function(){
  ctrlExport(this, "report", {period: "day", anchor: document.getElementById("inv_anchor").value});
});
document.getElementById("btn_report_month").addEventListener("click", function(){
  ctrlExport(this, "report", {period: "month", anchor: document.getElementById("inv_anchor").value});
});
</script>
</body>
</html>
"""


class _Handler(BaseHTTPRequestHandler):
    # set by server factory
    store: LiveStateStore
    html_bytes: bytes
    dashboard: "LiveWebDashboard"

    def end_headers(self) -> None:
        # Baseline security headers on every answer (no duplicates).
        sent: set = set()
        for line in getattr(self, "_headers_buffer", []):
            try:
                sent.add(line.split(b":", 1)[0].strip().lower().decode("latin-1"))
            except Exception:
                pass
        for k, v in (
            ("X-Content-Type-Options", "nosniff"),
            ("X-Frame-Options", "SAMEORIGIN"),
            ("Referrer-Policy", "same-origin"),
            ("Content-Security-Policy",
             "frame-ancestors 'self'; base-uri 'self'; object-src 'none'; form-action 'self'"),
        ):
            if k.lower() not in sent:
                self.send_header(k, v)
        super().end_headers()

    def _send_forbidden(self) -> None:
        """Return a helpful HTML page instead of an empty 403.

        Users often open the base URL without the token; this page explains how
        to access the dashboard safely and lets them paste the token.
        """
        lang = normalize_lang(getattr(self.dashboard, 'lang', 'de'))
        title = _t(lang, 'web.token.denied_title')
        protected = _t(lang, 'web.token.protected')
        placeholder = _t(lang, 'web.token.placeholder')
        btn_open = _t(lang, 'web.token.open')
        tip = _t(lang, 'web.token.tip')

        body = """<!doctype html>
<html lang="__LANG__">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>__TITLE__</title>
  <style>
    body{font-family:-apple-system,system-ui,Segoe UI,Roboto,Helvetica,Arial,sans-serif;padding:18px;background:#0b0f14;color:#e8eef6}
    .card{background:#121821;border:1px solid rgba(255,255,255,.08);border-radius:14px;padding:14px;max-width:720px}
    .muted{color:#9fb0c3;font-size:13px;line-height:1.35}
    code{background:rgba(255,255,255,.06);padding:2px 6px;border-radius:8px}
    input{width:100%;box-sizing:border-box;padding:10px;border-radius:10px;border:1px solid rgba(255,255,255,.15);background:rgba(255,255,255,.04);color:#e8eef6;font-size:16px;margin-top:10px}
    button{margin-top:10px;padding:10px 12px;border-radius:12px;border:1px solid rgba(106,167,255,.35);background:rgba(106,167,255,.12);color:#e8eef6;font-size:16px;cursor:pointer}
  </style>
</head>
<body>
  <div class="card">
    <h2 style="margin:0 0 8px">__TITLE__</h2>
    <div class="muted">__PROTECTED__</div>
    <input id="tok" placeholder="__PLACEHOLDER__" />
    <button onclick="go()">__BTN_OPEN__</button>
    <div class="muted" style="margin-top:10px">__TIP__</div>
  </div>
  <script>
    function go(){
      const t = (document.getElementById('tok').value||'').trim();
      if(!t) return;
      location.href = seaUrl('/') + '?t=' + encodeURIComponent(t);
    }
  </script>
</body>
</html>"""

        # Safe token replacement (avoid f-string / format braces in CSS/JS)
        body = (body
                .replace("__LANG__", str(lang))
                .replace("__TITLE__", str(title))
                .replace("__PROTECTED__", str(protected))
                .replace("__PLACEHOLDER__", str(placeholder))
                .replace("__BTN_OPEN__", str(btn_open))
                .replace("__TIP__", str(tip)))
        b = _with_base_path(body, "/").encode('utf-8')
        self.send_response(403)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(b)))
        self.end_headers()
        try:
            self.wfile.write(b)
        except Exception:
            pass

    def do_GET(self) -> None:
        try:
            parsed0 = urlparse(self.path)
            path_only = parsed0.path or "/"

            # Serve Plotly JS locally (offline-safe). Requires python `plotly` package.
            if path_only == "/static/plotly.min.js":
                body = _plotly_min_js_bytes()
                if not body:
                    msg = (
                        "/* plotly.min.js not available. Install the python package 'plotly' via start.command */"
                    ).encode("utf-8")
                    self.send_response(404)
                    self.send_header("Content-Type", "application/javascript; charset=utf-8")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    self.wfile.write(msg)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/javascript; charset=utf-8")
                self.send_header("Cache-Control", "public, max-age=3600")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # Serve generated files (plots/pdfs/zip) from the project's export directory.
            if path_only.startswith("/files/"):
                try:
                    parsed = urlparse(self.path)
                    rel = parsed.path[len("/files/") :]
                    body, ctype = self.dashboard.read_file_bytes(rel)
                    self.send_response(200)
                    self.send_header("Content-Type", ctype)
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                except FileNotFoundError:
                    self.send_response(404)
                    self.end_headers()
                    return
                except Exception:
                    self.send_response(500)
                    self.end_headers()
                    return

            if path_only.startswith("/api/jobs"):
                payload = self.dashboard.get_jobs()
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/job"):
                # /api/job?id=<n>
                try:
                    parsed = urlparse(self.path)
                    qs = parse_qs(parsed.query or "")
                    jid = int((qs.get("id") or [""])[0])
                except Exception:
                    jid = -1
                payload = self.dashboard.get_job(jid)
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/state"):
                raw_snap = self.store.snapshot()
                # Build devices array expected by the v9 JS frontend.
                # raw_snap format: {"device_key": [...points], "_appliances": {key: [...]}}
                appliances_map: Dict[str, List[Any]] = raw_snap.get("_appliances", {})  # type: ignore[assignment]
                switch_states_map: Dict[str, Any] = raw_snap.get("_switch_states", {})  # type: ignore[assignment]
                dev_meta_by_key: Dict[str, Dict[str, Any]] = {
                    d.get("key", ""): d
                    for d in (self.dashboard.devices_meta or [])
                    if isinstance(d, dict) and d.get("key")
                }
                devices_list: List[Dict[str, Any]] = []
                for dkey, points in raw_snap.items():
                    if dkey.startswith("_") or not isinstance(points, list) or not points:
                        continue
                    latest: Dict[str, Any] = points[-1]
                    meta = dev_meta_by_key.get(dkey, {})
                    name = str(meta.get("name") or dkey)
                    # Friendly default labels for the reserved synthetic devices
                    # fed by the external PV/battery source (else they'd show the
                    # raw key "pv"/"battery"/"grid_ext"). A user-set meta name wins.
                    if not meta.get("name") and dkey in ("pv", "battery", "grid_ext"):
                        name = _t(getattr(self.dashboard, "lang", "en"), "live.synth." + dkey)
                    va = float(latest.get("va") or 0)
                    vb = float(latest.get("vb") or 0)
                    vc = float(latest.get("vc") or 0)
                    ia = float(latest.get("ia") or 0)
                    ib = float(latest.get("ib") or 0)
                    ic = float(latest.get("ic") or 0)
                    pa = float(latest.get("pa") or 0)
                    pb = float(latest.get("pb") or 0)
                    pc = float(latest.get("pc") or 0)
                    non_zero_v = [v for v in [va, vb, vc] if v > 0]
                    voltage_v = sum(non_zero_v) / len(non_zero_v) if non_zero_v else 0.0
                    current_a = ia + ib + ic if (ib > 0 or ic > 0) else ia
                    phases: List[Dict[str, float]] = []
                    if vb > 0 or vc > 0:
                        if va > 0:
                            phases.append({"voltage_v": va, "current_a": ia, "power_w": pa})
                        if vb > 0:
                            phases.append({"voltage_v": vb, "current_a": ib, "power_w": pb})
                        if vc > 0:
                            phases.append({"voltage_v": vc, "current_a": ic, "power_w": pc})
                    raw_appl = appliances_map.get(dkey, [])
                    appl_objs: List[Dict[str, str]] = [
                        {"icon": a.get("icon", ""), "id": a.get("id", "")}
                        for a in raw_appl
                        if isinstance(a, dict)
                    ]
                    qa_val = float(latest.get("qa") or 0)
                    qb_val = float(latest.get("qb") or 0)
                    qc_val = float(latest.get("qc") or 0)
                    q_phases: List[Dict[str, float]] = []
                    if vb > 0 or vc > 0:
                        if va > 0:
                            q_phases.append({"var": qa_val})
                        if vb > 0:
                            q_phases.append({"var": qb_val})
                        if vc > 0:
                            q_phases.append({"var": qc_val})
                    dev_kind = str(meta.get("kind") or "em")
                    switch_on = switch_states_map.get(dkey) if dev_kind == "switch" else None

                    devices_list.append({
                        "key": dkey,
                        "name": name,
                        "kind": dev_kind,
                        "power_w": float(latest.get("power_total_w") or 0),
                        "today_kwh": float(latest.get("kwh_today") or 0),
                        "cost_today": float(latest.get("cost_today") or 0),
                        "soc_pct": float(latest.get("soc_pct") or 0),
                        "voltage_v": voltage_v,
                        "current_a": current_a,
                        "pf": float(latest.get("cosphi_total") or 0),
                        "freq_hz": float(latest.get("freq_hz") or 50),
                        "phases": phases,
                        "q_phases": q_phases,
                        "appliances": appl_objs,
                        "i_n": _compute_i_n(float(latest.get("i_n") or 0), ia, ib, ic, va, vb, vc),
                        "q_total_var": float(latest.get("q_total_var") or 0),
                        "switch_on": switch_on,
                    })
                payload = {"devices": devices_list}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return


            if path_only.startswith("/api/history"):
                # Return all stored sparkline history so the browser can pre-populate
                # sparklines on first page load instead of starting from empty buffers.
                raw_snap = self.store.snapshot()
                hist: Dict[str, List[Dict[str, Any]]] = {}
                for dkey, points in raw_snap.items():
                    if dkey.startswith("_") or not isinstance(points, list) or not points:
                        continue
                    pts_out = []
                    for p in points:
                        va = float(p.get("va") or 0)
                        vb = float(p.get("vb") or 0)
                        vc = float(p.get("vc") or 0)
                        ia = float(p.get("ia") or 0)
                        ib = float(p.get("ib") or 0)
                        ic = float(p.get("ic") or 0)
                        pa = float(p.get("pa") or 0)
                        pb = float(p.get("pb") or 0)
                        pc = float(p.get("pc") or 0)
                        non_zero_v = [v for v in [va, vb, vc] if v > 0]
                        voltage_v = sum(non_zero_v) / len(non_zero_v) if non_zero_v else 0.0
                        current_a = ia + ib + ic if (ib > 0 or ic > 0) else ia
                        phases: List[Dict[str, float]] = []
                        if vb > 0 or vc > 0:
                            if va > 0:
                                phases.append({"voltage_v": va, "current_a": ia, "power_w": pa})
                            if vb > 0:
                                phases.append({"voltage_v": vb, "current_a": ib, "power_w": pb})
                            if vc > 0:
                                phases.append({"voltage_v": vc, "current_a": ic, "power_w": pc})
                        h_qa = float(p.get("qa") or 0)
                        h_qb = float(p.get("qb") or 0)
                        h_qc = float(p.get("qc") or 0)
                        h_q_phases: List[Dict[str, float]] = []
                        if vb > 0 or vc > 0:
                            if va > 0:
                                h_q_phases.append({"var": h_qa})
                            if vb > 0:
                                h_q_phases.append({"var": h_qb})
                            if vc > 0:
                                h_q_phases.append({"var": h_qc})
                        pts_out.append({
                            # ts from LivePoint is UNIX seconds; JS expects milliseconds
                            "ts": int(p.get("ts") or 0) * 1000,
                            "w": float(p.get("power_total_w") or 0),
                            "v": voltage_v,
                            "a": current_a,
                            "phases": phases,
                            "i_n": _compute_i_n(float(p.get("i_n") or 0), ia, ib, ic, va, vb, vc),
                            "q": float(p.get("q_total_var") or 0),
                            "q_phases": h_q_phases,
                        })
                    hist[dkey] = pts_out
                body = json.dumps({"history": hist}, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/costs"):
                try:
                    payload = self.dashboard.on_action("costs", {})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/config"):
                payload = self.dashboard.get_config()
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/plots_data"):
                # /api/plots_data?... -> delegated to app callback (no Tk)
                try:
                    parsed = urlparse(self.path)
                    qs = parse_qs(parsed.query or "")
                    params: Dict[str, Any] = {k: (v[0] if isinstance(v, list) and v else v) for k, v in qs.items()}
                    payload = self.dashboard.on_action("plots_data", params)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # ── New v9.0.0 API endpoints ──────────────────────────────────────
            if path_only.startswith("/api/heatmap"):
                try:
                    parsed = urlparse(self.path)
                    qs = parse_qs(parsed.query or "")
                    params_hm: Dict[str, Any] = {k: (v[0] if isinstance(v, list) and v else v) for k, v in qs.items()}
                    payload = self.dashboard.on_action("heatmap", params_hm)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/solar"):
                try:
                    parsed = urlparse(self.path)
                    qs = parse_qs(parsed.query or "")
                    params_sol: Dict[str, Any] = {k: (v[0] if isinstance(v, list) and v else v) for k, v in qs.items()}
                    payload = self.dashboard.on_action("solar", params_sol)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/weather_correlation"):
                try:
                    parsed = urlparse(self.path)
                    qs = parse_qs(parsed.query or "")
                    params_wc: Dict[str, Any] = {k: (v[0] if isinstance(v, list) and v else v) for k, v in qs.items()}
                    payload = self.dashboard.on_action("weather_correlation", params_wc)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only == "/api/co2_live":
                try:
                    payload = self.dashboard.on_action("co2_live", {})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/co2"):
                try:
                    _co2_qs = parse_qs(urlparse(self.path).query or "")
                    _co2_params = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _co2_qs.items()}
                    payload = self.dashboard.on_action("co2", _co2_params)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/compare"):
                try:
                    parsed = urlparse(self.path)
                    qs = parse_qs(parsed.query or "")
                    params_cmp: Dict[str, Any] = {k: (v[0] if isinstance(v, list) and v else v) for k, v in qs.items()}
                    payload = self.dashboard.on_action("compare", params_cmp)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/month_compare"):
                try:
                    payload = self.dashboard.on_action("month_compare", {})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/year_review"):
                try:
                    _yq = parse_qs(urlparse(self.path).query).get("year", [""])[0]
                    payload = self.dashboard.on_action("year_review", {"year": _yq})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/year_export"):
                try:
                    _yq = parse_qs(urlparse(self.path).query)
                    _res = self.dashboard.on_action("year_export", {
                        "year": _yq.get("year", [""])[0], "fmt": _yq.get("fmt", [""])[0]})
                except Exception as e:
                    _res = {"ok": False, "error": str(e)}
                if isinstance(_res, dict) and _res.get("ok"):
                    _d = _res["data"]
                    if _d.get("xlsx"):
                        body = _d["bytes"]
                        _ct = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                    else:
                        body = _d["csv"].encode("utf-8")
                        _ct = "text/csv; charset=utf-8"
                    self.send_response(200)
                    self.send_header("Content-Type", _ct)
                    self.send_header("Content-Disposition", 'attachment; filename="%s"' % _d["filename"])
                else:
                    body = json.dumps({"ok": False, "error": (_res or {}).get("error", "error")}).encode("utf-8")
                    self.send_response(400)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/anomalies"):
                try:
                    payload = self.dashboard.on_action("anomalies", {})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/nilm_detail"):
                try:
                    store = self.dashboard.store
                    clusters = list(getattr(store, "_nilm_clusters", []))
                    trans_count = int(getattr(store, "_nilm_transition_count", 0))
                    transitions = list(getattr(store, "_nilm_transitions", []))
                    device_count = int(getattr(store, "_nilm_device_count", 0))
                    hourly = [0] * 24
                    import datetime as _dt
                    for tr in transitions:
                        try:
                            hourly[_dt.datetime.fromtimestamp(tr["ts"]).hour] += 1
                        except Exception:
                            pass
                    from shelly_analyzer.services.appliance_detector import APPLIANCES as _APPL
                    _cat_map = {a.id: a.category for a in _APPL}
                    categories = {}
                    for c in clusters:
                        cat = _cat_map.get(c.get("matched_appliance", ""), "unknown")
                        categories[cat] = categories.get(cat, 0) + c.get("count", 0)
                    device_stats = {}
                    for c in clusters:
                        dk = c.get("device_key", "")
                        if dk not in device_stats:
                            device_stats[dk] = {"cluster_count": 0, "total_events": 0, "top_appliances": []}
                        device_stats[dk]["cluster_count"] += 1
                        device_stats[dk]["total_events"] += c.get("count", 0)
                        if c.get("matched_appliance"):
                            device_stats[dk]["top_appliances"].append({
                                "appliance": c["matched_appliance"], "icon": c.get("icon", ""),
                                "centroid_w": c.get("centroid_w", 0), "count": c.get("count", 0),
                            })
                    sigs = [{"id": a.id, "icon": a.icon, "category": a.category,
                             "power_min": a.power_min, "power_max": a.power_max,
                             "pattern_type": a.pattern_type, "typical_duration_min": a.typical_duration_min}
                            for a in _APPL]
                    payload = {
                        "ok": True, "cluster_count": len(clusters), "transition_count": trans_count,
                        "device_count": device_count, "clusters": clusters, "transitions": transitions[:200],
                        "hourly_distribution": hourly, "device_stats": device_stats, "device_names": {},
                        "categories": categories, "signatures": sigs,
                    }
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/nilm_status"):
                try:
                    store = self.dashboard.store
                    clusters = getattr(store, "_nilm_clusters", [])
                    trans_count = getattr(store, "_nilm_transition_count", 0)
                    payload = {
                        "ok": True,
                        "cluster_count": len(clusters),
                        "transition_count": trans_count,
                        "clusters": clusters[:10],
                    }
                except Exception as e:
                    payload = {"ok": False, "error": str(e), "cluster_count": 0, "transition_count": 0, "clusters": []}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/forecast"):
                try:
                    _fp = urlparse(self.path)
                    _fqs = parse_qs(_fp.query or "")
                    _fparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _fqs.items()}
                    payload = self.dashboard.on_action("forecast", _fparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/device_sheet"):
                try:
                    _dq = parse_qs(urlparse(self.path).query)
                    payload = self.dashboard.on_action("device_sheet", {"key": _dq.get("key", [""])[0]})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/baseload"):
                try:
                    payload = self.dashboard.on_action("baseload", {})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/standby"):
                try:
                    payload = self.dashboard.on_action("standby", {})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/sankey"):
                try:
                    _sp = urlparse(self.path)
                    _sqs = parse_qs(_sp.query or "")
                    _sparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _sqs.items()}
                    payload = self.dashboard.on_action("sankey", _sparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/ev_chargers"):
                try:
                    _ep = urlparse(self.path)
                    _eqs = parse_qs(_ep.query or "")
                    _eparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _eqs.items()}
                    lat = float(_eparams.get("lat", 0))
                    lon = float(_eparams.get("lon", 0))
                    radius = max(100, min(10000, int(_eparams.get("radius", 500))))
                    api_key = str(_eparams.get("key", "") or "")
                    min_kw = float(_eparams.get("min_kw", 0) or 0)
                    plug = str(_eparams.get("plug", "") or "")
                    from shelly_analyzer.services.ev_charger import fetch_ev_chargers
                    payload = fetch_ev_chargers(lat, lon, radius_m=radius, api_key=api_key, min_kw=min_kw, plug_filter=plug)
                except Exception as e:
                    payload = {"ok": False, "error": str(e), "stations": []}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/api/traffic"):
                try:
                    from shelly_analyzer.services.traffic import TrafficMonitor
                    payload = TrafficMonitor.get().snapshot()
                except Exception as e:
                    payload = {"error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- Smart Schedule API ---
            if path_only.startswith("/api/smart_schedule"):
                try:
                    _sp = urlparse(self.path)
                    _sqs = parse_qs(_sp.query or "")
                    _sparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _sqs.items()}
                    payload = self.dashboard.on_action("smart_schedule", _sparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- EV Sessions API ---
            if path_only.startswith("/api/ev_sessions"):
                try:
                    _sp = urlparse(self.path)
                    _sqs = parse_qs(_sp.query or "")
                    _sparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _sqs.items()}
                    payload = self.dashboard.on_action("ev_sessions", _sparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- EV Session delete (manual ignore-list) ---
            if path_only.startswith("/api/ev_session_delete"):
                try:
                    _sp = urlparse(self.path)
                    _sqs = parse_qs(_sp.query or "")
                    _sparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _sqs.items()}
                    payload = self.dashboard.on_action("ev_session_delete", _sparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- Tariff Compare API ---
            if path_only.startswith("/api/tariff_compare"):
                try:
                    _sp = urlparse(self.path)
                    _sqs = parse_qs(_sp.query or "")
                    _sparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _sqs.items()}
                    payload = self.dashboard.on_action("tariff_compare", _sparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- Battery API ---
            if path_only.startswith("/api/battery"):
                try:
                    _sp = urlparse(self.path)
                    _sqs = parse_qs(_sp.query or "")
                    _sparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _sqs.items()}
                    payload = self.dashboard.on_action("battery", _sparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- Advisor API ---
            if path_only.startswith("/api/advisor"):
                try:
                    _sp = urlparse(self.path)
                    _sqs = parse_qs(_sp.query or "")
                    _sparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _sqs.items()}
                    payload = self.dashboard.on_action("advisor", _sparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- Goals API ---
            if path_only.startswith("/api/goals"):
                try:
                    _sp = urlparse(self.path)
                    _sqs = parse_qs(_sp.query or "")
                    _sparams = {k: (v[0] if isinstance(v, list) and v else v) for k, v in _sqs.items()}
                    payload = self.dashboard.on_action("goals", _sparams)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- API v1 ---
            if path_only.startswith("/api/v1/"):
                try:
                    from shelly_analyzer.services import api_v1
                    payload = api_v1.handle_v1_request(self.path, self.dashboard)
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- Prometheus Metrics ---
            if path_only == "/metrics":
                try:
                    from shelly_analyzer.services.prometheus_export import generate_metrics
                    _dash = self.dashboard
                    body = generate_metrics(
                        getattr(_dash, 'live_state_store', {}),
                        getattr(getattr(_dash, 'cfg', None), 'devices', []),
                        getattr(_dash, 'cfg', None),
                    ).encode("utf-8")
                except Exception as e:
                    body = f"# error: {e}\n".encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- Widget API (compact JSON for iOS Scriptable) ---
            if path_only.startswith("/api/widget"):
                try:
                    payload = self.dashboard.on_action("widget", {})
                except Exception as e:
                    payload = {"ok": False, "error": str(e)}
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            # --- Scriptable widget script (JS download) ---
            if path_only == "/widget.js":
                body = self.dashboard.get_widget_script().encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/javascript; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only == "/plots" or path_only.startswith("/plots/"):
                _ae = self.headers.get("Accept-Encoding", "")
                _gz = self.dashboard.plots_html_bytes_gz
                _use_gz = "gzip" in _ae and bool(_gz)
                body = _gz if _use_gz else self.dashboard.plots_html_bytes
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                if _use_gz:
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only.startswith("/control"):
                _ae = self.headers.get("Accept-Encoding", "")
                _gz = self.dashboard.control_html_bytes_gz
                _use_gz = "gzip" in _ae and bool(_gz)
                body = _gz if _use_gz else self.dashboard.control_html_bytes
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                if _use_gz:
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path_only == "/" or path_only.startswith("/index.html"):
                _ae = self.headers.get("Accept-Encoding", "")
                _gz = getattr(self, "html_bytes_gz", None)
                _use_gz = "gzip" in _ae and bool(_gz)
                body = _gz if _use_gz else self.html_bytes
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                if _use_gz:
                    self.send_header("Content-Encoding", "gzip")
                self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
                self.send_header("Pragma", "no-cache")
                self.send_header("Expires", "0")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()
            return
        except Exception as e:
            msg = str(e)
            body = ("<!doctype html><html><body style='font-family:system-ui;padding:16px'>"                    "<h3>Web-Dashboard Error</h3>"                    "<pre style='white-space:pre-wrap'>" + msg + "</pre></body></html>").encode("utf-8")
            try:
                self.send_response(500)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except Exception:
                pass
            return

    def do_POST(self) -> None:
        try:
            parsed0 = urlparse(self.path)
            path_only = parsed0.path or "/"

            def _read_body_text() -> str:
                """Read request body as text.

                Some clients (notably mobile Safari in certain cases) may send
                `Transfer-Encoding: chunked` instead of a Content-Length.
                BaseHTTPRequestHandler does not decode chunked bodies for us,
                so we handle both.
                """
                te = (self.headers.get("Transfer-Encoding", "") or "").lower()
                if "chunked" in te:
                    chunks: List[bytes] = []
                    while True:
                        line = self.rfile.readline().strip()
                        if not line:
                            break
                        try:
                            size = int(line.split(b";", 1)[0], 16)
                        except Exception:
                            size = 0
                        if size <= 0:
                            # consume trailer / final CRLF
                            try:
                                self.rfile.readline()
                            except Exception:
                                pass
                            break
                        chunks.append(self.rfile.read(size))
                        # consume CRLF
                        try:
                            self.rfile.read(2)
                        except Exception:
                            pass
                    return b"".join(chunks).decode("utf-8", errors="replace")

                try:
                    length = int(self.headers.get("Content-Length", "0") or "0")
                except Exception:
                    length = 0
                if length <= 0:
                    return ""
                try:
                    return self.rfile.read(length).decode("utf-8", errors="replace")
                except Exception:
                    return ""

            if path_only.startswith("/api/run"):
                raw = _read_body_text() or "{}"
                try:
                    obj = json.loads(raw)
                except Exception:
                    obj = {}
                action = str(obj.get("action", "") or "")
                params = obj.get("params") if isinstance(obj.get("params"), dict) else {}
                try:
                    # Most actions are executed asynchronously (jobs) so the
                    # browser UI can track progress. However, switch status
                    # reads/toggles are lightweight and the Live Dashboard
                    # expects an immediate result to update the "Schalter" pill.
                    if action == "set_language":
                        lang = str(params.get("language", "de") or "de")
                        try:
                            if hasattr(self.dashboard, "config") and self.dashboard.config:
                                self.dashboard.config["language"] = lang
                            payload = {"ok": True, "language": lang}
                        except Exception as e:
                            payload = {"ok": False, "error": str(e)}
                        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json; charset=utf-8")
                        self.send_header("Cache-Control", "no-store")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    elif action in {"get_switch", "set_switch", "toggle_switch", "get_freeze", "set_freeze", "toggle_freeze"}:
                        if not self.dashboard.on_action:
                            payload = {"ok": False, "error": "Remote actions not available"}
                        else:
                            payload = self.dashboard.on_action(action, params)  # type: ignore[misc]
                    else:
                        payload = self.dashboard.submit_action(action, params)
                    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                except Exception as e:
                    body = json.dumps({"ok": False, "error": str(e)}).encode("utf-8")
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

            if path_only.startswith("/api/set_window"):
                minutes: Optional[int] = None
                try:
                    parsed = urlparse(self.path)
                    qs = parse_qs(parsed.query or "")
                    if "minutes" in qs:
                        minutes = int(qs["minutes"][0])
                except Exception:
                    minutes = None

                if minutes is None:
                    try:
                        raw = _read_body_text() or "{}"
                        obj = json.loads(raw)
                        if isinstance(obj, dict) and "minutes" in obj:
                            minutes = int(obj["minutes"])
                    except Exception:
                        minutes = None

                if minutes is None:
                    body = json.dumps({"ok": False, "error": "missing minutes"}).encode("utf-8")
                    self.send_response(400)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                try:
                    minutes = self.dashboard.set_window_minutes(minutes)
                    payload = {"ok": True, "window_minutes": minutes}
                    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                except Exception as e:
                    body = json.dumps({"ok": False, "error": str(e)}).encode("utf-8")
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

            self.send_response(404)
            self.end_headers()
        except Exception as e:
            msg = str(e)
            body = ("<!doctype html><html><body style='font-family:system-ui;padding:16px'>"                    "<h3>Web-Dashboard Error</h3>"                    "<pre style='white-space:pre-wrap'>" + msg + "</pre></body></html>").encode("utf-8")
            try:
                self.send_response(500)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except Exception:
                pass
            return

    def log_message(self, format: str, *args: Any) -> None:
        # Silence noisy default logging.
        return


class LiveWebDashboard:
    """Simple local HTTP server exposing a responsive live dashboard.

    - Starts on 0.0.0.0:<port> so phones on the same Wi‑Fi can access it.
    - Writes a copy of the HTML to `live_dashboard.html` in the working directory.
    """

    def __init__(
        self,
        store: LiveStateStore,
        *,
        port: int = 8765,
        refresh_seconds: float = 1.0,
        window_minutes: int = 10,
        devices: List[Tuple[str, str]],
        devices_meta: Optional[List[Dict[str, Any]]] = None,
        out_dir: Optional[Path] = None,
        available_windows: Optional[List[int]] = None,
        on_window_change: Optional[Callable[[int], None]] = None,
        on_action: Optional[Callable[[str, Dict[str, Any]], Dict[str, Any]]] = None,
        lang: str = "de",
        ssl_mode: str = "auto",
        ssl_cert: str = "",
        ssl_key: str = "",
        widget_domain: str = "",
        widget_devices: str = "",
    ) -> None:
        self.store = store
        self.port = int(port)
        self.ssl_mode = str(ssl_mode or "auto").strip().lower()
        self.ssl_cert = str(ssl_cert or "").strip()
        self.ssl_key = str(ssl_key or "").strip()
        self.widget_domain = str(widget_domain or "").strip()
        self.widget_devices = str(widget_devices or "").strip()
        self.refresh_seconds = float(refresh_seconds)
        self.window_minutes = int(window_minutes)
        self.token = ""  # auth disabled
        self.devices = list(devices or [])
        # Optional richer device metadata for the browser UI (e.g. kind="switch")
        self.devices_meta = list(devices_meta or [])
        self.out_dir = Path(out_dir) if out_dir else Path.cwd()

        # Recover device metadata (needed by /plots) from multiple possible roots.
        # The desktop app may be launched with an unexpected CWD (macOS Finder),
        # so we try both the provided out_dir, the current working directory,
        # and the project root inferred from this source file.
        self._devices_debug: List[str] = []

        def _candidate_roots() -> List[Path]:
            roots: List[Path] = []
            for r in [self.out_dir, Path.cwd(), _CODE_PROJECT_ROOT]:
                try:
                    rp = Path(r).resolve()
                    if rp not in roots:
                        roots.append(rp)
                except Exception:
                    continue
            return roots

        def _recover_meta() -> List[Dict[str, Any]]:
            roots = _candidate_roots()

            # 1) runtime devices file (written by the desktop app)
            for root in roots:
                p = (root / "data" / "runtime" / "devices_meta.json")
                try:
                    self._devices_debug.append(f"rt:{p}={'OK' if p.exists() else 'MISS'}")
                except Exception:
                    pass
                if p.exists():
                    meta = _load_devices_meta_file(p)
                    if meta:
                        return meta

            # 2) config.json (legacy fallback)
            for root in roots:
                p = (root / "config.json")
                try:
                    self._devices_debug.append(f"cfg:{p}={'OK' if p.exists() else 'MISS'}")
                except Exception:
                    pass
                if not p.exists():
                    continue
                try:
                    raw = p.read_text(encoding="utf-8")
                    obj = json.loads(raw) if raw else {}
                except Exception:
                    continue
                devs = obj.get("devices") if isinstance(obj, dict) else None
                if not isinstance(devs, list):
                    continue
                meta: List[Dict[str, Any]] = []
                for d in devs:
                    if not isinstance(d, dict):
                        continue
                    k = str(d.get("key") or "").strip()
                    if not k:
                        continue
                    n = str(d.get("name") or k).strip() or k
                    kind = str(d.get("kind") or "").strip()
                    try:
                        phases = int(d.get("phases") or 3)
                    except Exception:
                        phases = 3
                    meta.append({"key": k, "name": n, "kind": kind, "phases": phases})
                if meta:
                    return meta

            return []

        # If the caller passed only (key,name) pairs (or nothing), try to enrich/recover metadata.
        if not self.devices_meta:
            meta = _recover_meta()
            if meta:
                self.devices_meta = meta
        if (not self.devices) and self.devices_meta:
            self.devices = [(m["key"], m["name"]) for m in self.devices_meta]

        self.available_windows = (
            [int(x) for x in (available_windows or [5, 10, 15, 30, 60, 120]) if int(x) > 0]
        )
        if int(self.window_minutes) not in self.available_windows:
            self.available_windows.append(int(self.window_minutes))
            self.available_windows = sorted(set(self.available_windows))
        self.on_window_change = on_window_change
        self.on_action = on_action
        # In-memory job store for remote actions (progress + results)
        self._jobs_lock = threading.Lock()
        self._jobs_by_id: Dict[int, Dict[str, Any]] = {}
        self._jobs_order: List[int] = []  # newest last
        self._job_seq = 0

        self._thread: Optional[threading.Thread] = None
        self._httpd: Optional[HTTPServer] = None

        self.lang = normalize_lang(lang)
        # Use the full i18n map (de -> en -> lang). The /plots page needs
        # common.* and btn.* keys as well, not only web.*.
        web_i18n = get_lang_map(self.lang)

        _rendered_html = _render_template(
            _HTML_TEMPLATE,
            {
                "lang": self.lang,
                "web_live_title": _t(self.lang, "web.live.title"),
                "web_live_meta": _t(self.lang, "web.live.meta"),
                "web_nav_live": _t(self.lang, "web.nav.live"),
                "web_nav_control": _t(self.lang, "web.nav.control"),
                "web_pill_window": _t(self.lang, "web.pill.window"),
                "web_pill_url": _t(self.lang, "web.pill.url"),
                # Tab nav labels
                "web_tab_live": _t(self.lang, "web.tab.live"),
                "web_tab_costs": _t(self.lang, "web.tab.costs"),
                "web_tab_heatmap": _t(self.lang, "web.tab.heatmap"),
                "web_tab_solar": _t(self.lang, "web.tab.solar"),
                "web_tab_weather": _t(self.lang, "web.tab.weather"),
                "web_tab_compare": _t(self.lang, "web.tab.compare"),
                "web_tab_co2": _t(self.lang, "web.tab.co2"),
                "web_tab_anomalies": _t(self.lang, "web.tab.anomalies"),
                "web_tab_forecast": _t(self.lang, "web.tab.forecast"),
                "web_tab_standby": _t(self.lang, "web.tab.standby"),
                "web_tab_sankey": _t(self.lang, "web.tab.sankey"),
                "web_tab_ev": _t(self.lang, "web.tab.ev"),
                "web_ev_radius": _t(self.lang, "web.ev.radius"),
                "web_ev_city_placeholder": _t(self.lang, "web.ev.city_placeholder"),
                "web_ev_all_power": _t(self.lang, "web.ev.all_power"),
                "web_ev_all_plugs": _t(self.lang, "web.ev.all_plugs"),
                "web_ev_apikey_hint": _t(self.lang, "web.ev.apikey_hint"),
                "web_ev_save": _t(self.lang, "web.ev.save"),
                "web_tab_export": _t(self.lang, "web.tab.export"),
                "web_tab_calibration": _t(self.lang, "web.tab.calibration"),
                "web_insights_title": _t(self.lang, "web.insights.title"),
                "web_tab_plots": _t(self.lang, "web.tab.plots"),
                "web_tab_schedule": _t(self.lang, "web.tab.schedule"),
                "web_tab_ev_log": _t(self.lang, "web.tab.ev_log"),
                "web_tab_tariff": _t(self.lang, "web.tab.tariff"),
                "web_tab_battery": _t(self.lang, "web.tab.battery"),
                "web_tab_advisor": _t(self.lang, "web.tab.advisor"),
                "web_tab_goals": _t(self.lang, "web.tab.goals"),
                "web_tab_nilm": _t(self.lang, "web.tab.nilm"),
                "web_tab_control": _t(self.lang, "web.tab.control"),
                "web_tab_sync": _t(self.lang, "web.tab.sync"),
                # New feature pane titles
                "smart_sched_title": _t(self.lang, "smart_sched.title") if _t(self.lang, "smart_sched.title") != "smart_sched.title" else "Smart scheduling",
                "ev_log_title": _t(self.lang, "ev_log.title") if _t(self.lang, "ev_log.title") != "ev_log.title" else "EV charge log",
                "tariff_title": _t(self.lang, "tariff.title") if _t(self.lang, "tariff.title") != "tariff.title" else "Tariff comparison",
                "battery_title": _t(self.lang, "battery.title") if _t(self.lang, "battery.title") != "battery.title" else "Battery storage",
                "advisor_title": _t(self.lang, "advisor.title") if _t(self.lang, "advisor.title") != "advisor.title" else "AI energy advisor",
                "goals_title": _t(self.lang, "goals.title") if _t(self.lang, "goals.title") != "goals.title" else "Goals & achievements",
                # Export pane
                "exp_daterange": _t(self.lang, "web.control.export.daterange"),
                "exp_from": _t(self.lang, "web.control.plots.from"),
                "exp_to": _t(self.lang, "web.control.plots.to"),
                "exp_invoice_settings": _t(self.lang, "web.control.export.invoice_settings"),
                "exp_invoice": _t(self.lang, "web.control.invoice"),
                "exp_anchor": _t(self.lang, "web.control.anchor"),
                "exp_custom_note": _t(self.lang, "web.control.custom_note"),
                "exp_bundle_hours": _t(self.lang, "web.control.export.bundle_hours"),
                "exp_actions": _t(self.lang, "web.control.export.actions"),
                "exp_btn_pdf": _t(self.lang, "web.control.btn.pdf"),
                "exp_btn_invoices": _t(self.lang, "web.control.btn.invoices"),
                "exp_btn_excel": _t(self.lang, "web.control.btn.excel"),
                "exp_btn_bundle": _t(self.lang, "web.control.btn.bundle"),
                "exp_btn_report_day": _t(self.lang, "web.control.btn.report_day"),
                "exp_btn_report_month": _t(self.lang, "web.control.btn.report_month"),
                "exp_preview": _t(self.lang, "web.control.export.preview"),
                "exp_no_preview": _t(self.lang, "web.control.export.no_preview"),
                "exp_today": _t(self.lang, "web.control.export.today"),
                "exp_this_week": _t(self.lang, "web.control.export.this_week"),
                "exp_this_month": _t(self.lang, "web.control.export.this_month"),
                "exp_this_year": _t(self.lang, "web.control.export.this_year"),
                "exp_all": _t(self.lang, "web.control.export.all"),
                "exp_results": _t(self.lang, "web.control.export.results"),
                "exp_jobs": _t(self.lang, "web.control.export.jobs"),
                "exp_open_file": _t(self.lang, "web.control.export.open_file"),
                "exp_no_results": _t(self.lang, "web.control.export.no_results"),
                "exp_job_running": _t(self.lang, "web.control.export.job_running"),
                "exp_job_done": _t(self.lang, "web.control.export.job_done"),
                "exp_job_error": _t(self.lang, "web.control.export.job_error"),
                # Button titles
                "web_btn_freeze_title": _t(self.lang, "web.dash.freeze_resume"),
                "web_btn_settings_title": _t(self.lang, "web.dash.device_settings"),
                "web_btn_theme_title": _t(self.lang, "web.btn.theme"),
                "web_chart_zoom_close": _t(self.lang, "web.chart.zoom_close"),
                # Loading placeholder (server-rendered initial HTML)
                "web_loading": _t(self.lang, "web.loading"),
                # Modal
                "web_dash_device_order": _t(self.lang, "web.dash.device_order"),
                "web_dash_done": _t(self.lang, "web.dash.done"),
                # Generic translated strings for JS
                "t_error_label": _t(self.lang, "web.error_label"),
                "t_starting": _t(self.lang, "web.starting"),
                "t_job_started": _t(self.lang, "web.job_started"),
                **chrome_i18n_values(self.lang),
                "refresh_ms": str(int(max(250, self.refresh_seconds * 1000))),
                "window_min": str(int(max(1, self.window_minutes))),
                "window_options_json": json.dumps(self.available_windows, ensure_ascii=False),
                "devices_json": json.dumps(
                    (self.devices_meta or [{"key": k, "name": n} for (k, n) in (self.devices or [])]),
                    ensure_ascii=False,
                ),
                "i18n_json": json.dumps(web_i18n, ensure_ascii=False),
            },
        )
        self._html_bytes = _with_base_path(_rendered_html, "/").encode("utf-8")
        self._html_bytes_gz = gzip.compress(self._html_bytes, compresslevel=6)

        self._control_bytes = _with_base_path(_render_template(
            _CONTROL_TEMPLATE,
            {
                "lang": self.lang,
                "web_nav_live": _t(self.lang, "web.nav.live"),
                "web_nav_control": _t(self.lang, "web.nav.control"),
                "web_control_title": _t(self.lang, "web.control.title"),
                "web_control_meta": _t(self.lang, "web.control.meta"),
                "web_control_sync": _t(self.lang, "web.control.sync"),
                "web_control_plots": _t(self.lang, "web.control.plots"),
                "web_control_open_plotly": _t(self.lang, "web.control.open_plotly"),
                "web_control_export": _t(self.lang, "web.control.export"),
                "web_control_jobs": _t(self.lang, "web.control.jobs"),
                "web_control_mode": _t(self.lang, "web.control.mode"),
                "web_control_start": _t(self.lang, "web.control.start"),
                "web_control_btn_sync": _t(self.lang, "web.control.btn.sync"),
                "web_control_plots_from": _t(self.lang, "web.control.plots.from"),
                "web_control_plots_to": _t(self.lang, "web.control.plots.to"),
                "web_control_btn_plots": _t(self.lang, "web.control.btn.plots"),
                "web_control_invoice": _t(self.lang, "web.control.invoice"),
                "web_control_anchor": _t(self.lang, "web.control.anchor"),
                "web_control_custom_note": _t(self.lang, "web.control.custom_note"),
                # Backwards compat: the UI button id is "btn_summary", but the translation key is "web.control.btn.pdf".
                "web_control_btn_summary": _t(self.lang, "web.control.btn.pdf"),
                "web_control_btn_invoices": _t(self.lang, "web.control.btn.invoices"),
                "web_control_btn_excel": _t(self.lang, "web.control.btn.excel"),
                "web_control_btn_bundle": _t(self.lang, "web.control.btn.bundle"),
                "web_control_btn_report_day": _t(self.lang, "web.control.btn.report_day"),
                "web_control_btn_report_month": _t(self.lang, "web.control.btn.report_month"),
                "web_control_export_daterange": _t(self.lang, "web.control.export.daterange"),
                "web_control_export_invoice_settings": _t(self.lang, "web.control.export.invoice_settings"),
                "web_control_export_actions": _t(self.lang, "web.control.export.actions"),
                "web_control_export_preview": _t(self.lang, "web.control.export.preview"),
                "web_control_export_no_preview": _t(self.lang, "web.control.export.no_preview"),
                "web_control_export_today": _t(self.lang, "web.control.export.today"),
                "web_control_export_this_week": _t(self.lang, "web.control.export.this_week"),
                "web_control_export_this_month": _t(self.lang, "web.control.export.this_month"),
                "web_control_export_this_year": _t(self.lang, "web.control.export.this_year"),
                "web_control_export_all": _t(self.lang, "web.control.export.all"),
                "web_control_export_bundle_hours": _t(self.lang, "web.control.export.bundle_hours"),
                "web_control_jobs_meta": _t(self.lang, "web.control.jobs.meta"),
                # Generic translated strings for JS
                "t_error_label": _t(self.lang, "web.error_label"),
                "t_starting": _t(self.lang, "web.starting"),
                "t_job_started": _t(self.lang, "web.job_started"),
                **control_i18n_values(self.lang),
            },
        ), "/control").encode("utf-8")
        self._control_bytes_gz = gzip.compress(self._control_bytes, compresslevel=6)

        # Plotly plots page (used by desktop Plots tab)
        # Build device pills as server-rendered HTML so the page stays usable even if JS fails.
        _devs = (self.devices_meta or [{"key": k, "name": n} for (k, n) in (self.devices or [])])
        _parts = []
        for d in _devs:
            try:
                k = html.escape(str(d.get("key", "") or ""))
                n = html.escape(str(d.get("name", "") or k))
            except Exception:
                continue
            if not k:
                continue
            _parts.append(f'<label class="devchip"><input type="checkbox" value="{k}"/><span>{n}</span></label>')
        devices_html = '\n'.join(_parts)
        if not devices_html.strip():
            dbg = ''
            try:
                dbg = ' | '.join([str(x) for x in (getattr(self, '_devices_debug', []) or [])][-12:])
            except Exception:
                dbg = ''
            devices_html = f"<div class='hint'>{_t(self.lang, 'web.plots.no_devices')}</div>" + (f"<!-- {html.escape(dbg)} -->" if dbg else '')


        # Plotly page uses @@tokens@@ to avoid brace-unescape issues.
        self._plots_bytes = _with_base_path(_render_template_tokens(
            _PLOTS_TEMPLATE,
            {
                "lang": self.lang,
                "plots_title": _t(self.lang, "web.plots.title"),
                "web_nav_live": _t(self.lang, "web.nav.live"),
                "web_nav_control": _t(self.lang, "web.nav.control"),
                "web_btn_theme": _t(self.lang, "web.btn.theme"),
                # Server-render control labels so the page stays usable even if JS fails.
                "lbl_view": _t(self.lang, "web.plots.view"),
                "lbl_metric": _t(self.lang, "web.plots.metric"),
                "lbl_series": _t(self.lang, "web.plots.series"),
                "lbl_smooth": _t(self.lang, "web.plots.filter.smooth"),
                "lbl_deadband": _t(self.lang, "web.plots.filter.deadband"),
                "lbl_signhold": _t(self.lang, "web.plots.filter.signhold"),
                "lbl_mode": _t(self.lang, "web.plots.kwh_mode"),
                "lbl_range": _t(self.lang, "web.plots.range"),
                "lbl_from": _t(self.lang, "common.from"),
                "lbl_to": _t(self.lang, "common.to"),
                "lbl_devices": _t(self.lang, "web.plots.devices"),
                "hint_max2": _t(self.lang, "web.plots.select_devices"),
                "btn_apply": _t(self.lang, "btn.apply"),
                "devices_html": devices_html,
                "i18n_json": json.dumps(web_i18n, ensure_ascii=False),
                "devices_json": json.dumps(
                    (self.devices_meta or [{"key": k, "name": n} for (k, n) in (self.devices or [])]),
                    ensure_ascii=False,
                ),
            },
        ), "/plots").encode("utf-8")
        self._plots_bytes_gz = gzip.compress(self._plots_bytes, compresslevel=6)

    @property
    def control_html_bytes(self) -> bytes:
        return self._control_bytes

    @property
    def control_html_bytes_gz(self) -> bytes:
        return getattr(self, "_control_bytes_gz", b"")

    @property
    def plots_html_bytes(self) -> bytes:
        return getattr(self, "_plots_bytes", b"")

    @property
    def plots_html_bytes_gz(self) -> bytes:
        return getattr(self, "_plots_bytes_gz", b"")

    def get_jobs(self) -> Dict[str, Any]:
        return {"jobs": self.list_jobs()}

    def get_job(self, job_id: int) -> Dict[str, Any]:
        with self._jobs_lock:
            j = self._jobs_by_id.get(int(job_id))
            return {"job": j} if j else {"job": None}

    def read_file_bytes(self, rel_path: str) -> Tuple[bytes, str]:
        """Read a file below out_dir/exports and return (bytes, content_type)."""
        rel = str(rel_path).lstrip("/")
        # Only allow files under exports/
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
        return data, ctype

    
    def _read_analyzer_heartbeat(self) -> tuple[bool, int | None]:
        """Return (running, ts) based on a heartbeat file written by the desktop app.

        If the heartbeat is older than ~20s we consider the analyzer OFF.
        """
        hb = (self.out_dir / 'data' / 'runtime' / 'analyzer_heartbeat.json')
        try:
            raw = hb.read_text(encoding='utf-8')
            obj = json.loads(raw) if raw else {}
            ts = int(obj.get('ts') or 0)
            if ts <= 0:
                return (False, None)
            running = (int(time.time()) - ts) <= 20
            return (bool(running), ts)
        except Exception:
            return (False, None)

    def get_config(self) -> Dict[str, Any]:
        running, hb_ts = self._read_analyzer_heartbeat()
        # NOTE: This endpoint is used by multiple pages (Live + Plots).
        # Keep existing fields stable and add optional metadata.
        devices_meta = self.devices_meta or [{"key": k, "name": n} for (k, n) in (self.devices or [])]
        return {
            "window_minutes": int(self.window_minutes),
            "refresh_seconds": float(self.refresh_seconds),
            "available_windows": list(self.available_windows),
            "analyzer_running": bool(running),
            "analyzer_heartbeat_ts": hb_ts,
            # For /plots device picker
            "devices_meta": devices_meta,
            "lang": self.lang,
        }

    def get_widget_script(self, profile_id: str = "") -> str:
        """Return the Scriptable JS widget script with the server URL baked in."""
        script = _SCRIPTABLE_WIDGET_JS
        if self.widget_domain:
            default_addr = f"{self.widget_domain}:{self.port}"
            script = script.replace(
                '192.0.2.50:8765',
                default_addr,
            )
        if profile_id:
            script = script.replace(
                'const PROFILE = "";',
                f'const PROFILE = "{profile_id}";',
            )
        return script

    def set_window_minutes(self, minutes: int) -> int:
        minutes = int(minutes)
        if minutes <= 0:
            raise ValueError("minutes must be > 0")
        # accept values not in the preset list (but keep the list for the UI)
        if minutes not in self.available_windows:
            self.available_windows.append(minutes)
            self.available_windows = sorted(set(self.available_windows))

        self.window_minutes = minutes

        # Make sure the store keeps enough points even for fast polling (down to ~0.5s).
        # This is conservative; the browser will still filter to the selected time window.
        approx_points = int(minutes * 60 * 2) + 100
        try:
            self.store.set_max_points(max(self.store.max_points, approx_points))
        except Exception:
            pass

        if self.on_window_change:
            try:
                self.on_window_change(minutes)
            except Exception:
                pass
        return minutes

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return

        # Write a copy for convenience.
        try:
            p = self.out_dir / "live_dashboard.html"
            p.write_bytes(self._html_bytes)
        except Exception:
            pass

        handler = type("LiveDashHandler", (_Handler,), {})
        handler.store = self.store
        handler.html_bytes = self._html_bytes
        handler.html_bytes_gz = self._html_bytes_gz
        handler.control_bytes = self._control_bytes
        handler.dashboard = self

        # Bind server. If the configured port is already in use, try the next ones.
        last_err: Optional[Exception] = None
        for p in range(int(self.port), int(self.port) + 20):
            try:
                self._httpd = QuietHTTPServer(("0.0.0.0", int(p)), handler)
                self.port = int(p)
                last_err = None
                break
            except OSError as e:
                last_err = e
                continue
        if self._httpd is None:
            raise last_err or OSError("could not bind web dashboard")

        # Wrap with SSL (unless ssl_mode == "off")
        self._is_https = False
        _log = logging.getLogger(__name__)
        if self.ssl_mode != "off":
            try:
                import ssl as _ssl
                ctx = _ssl.SSLContext(_ssl.PROTOCOL_TLS_SERVER)
                if self.ssl_mode == "custom" and self.ssl_cert and self.ssl_key:
                    # User-provided certificate (e.g. Let's Encrypt)
                    ctx.load_cert_chain(self.ssl_cert, self.ssl_key)
                    _log.info("Web dashboard HTTPS enabled (custom certificate: %s)", self.ssl_cert)
                else:
                    # Auto: self-signed certificate (expiry-aware)
                    from shelly_analyzer.web.ssl_utils import ensure_ssl_cert
                    _cert_dir = (self.out_dir or Path(".")) / "data" / "runtime" / "ssl"
                    _cert, _key, _info = ensure_ssl_cert(_cert_dir)
                    ctx.load_cert_chain(str(_cert), str(_key))
                    _log.info(
                        "Web dashboard HTTPS enabled (self-signed cert, %s days remaining)",
                        _info.days_remaining if _info.days_remaining is not None else "?",
                    )
                self._httpd.socket = ctx.wrap_socket(self._httpd.socket, server_side=True)
                self._is_https = True
            except Exception as e:
                _log.warning(
                    "HTTPS not available (GPS may not work): %s – falling back to HTTP", e
                )
        else:
            _log.info("Web dashboard running in HTTP mode (SSL disabled)")

        # Auto-detect widget domain from SSL cert CN if not set
        if not self.widget_domain and self.ssl_cert and self._is_https:
            try:
                # Try cryptography library first (cross-platform)
                from cryptography import x509 as _x509
                _cert_pem = Path(self.ssl_cert).read_bytes()
                _cert_obj = _x509.load_pem_x509_certificate(_cert_pem)
                _cn_attrs = _cert_obj.subject.get_attributes_for_oid(_x509.oid.NameOID.COMMON_NAME)
                if _cn_attrs:
                    self.widget_domain = str(_cn_attrs[0].value)
                    _log.info("Widget domain auto-detected from cert: %s", self.widget_domain)
            except ImportError:
                # Fallback: openssl CLI
                try:
                    import subprocess as _sp, shutil as _sh
                    if _sh.which("openssl"):
                        _cn = _sp.check_output(
                            ["openssl", "x509", "-in", self.ssl_cert, "-noout", "-subject"],
                            timeout=5, text=True
                        ).strip()
                        if "CN=" in _cn:
                            self.widget_domain = _cn.split("CN=")[-1].strip()
                            _log.info("Widget domain auto-detected from cert: %s", self.widget_domain)
                except Exception:
                    pass
            except Exception:
                pass

        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        try:
            if self._httpd:
                self._httpd.shutdown()
        except Exception:
            pass
        self._httpd = None
        self._thread = None

    def url(self) -> str:
        ip = _local_ip_guess()
        scheme = "https" if self._is_https else "http"
        return f"{scheme}://{ip}:{self.port}/"

    def _check_token(self, handler: BaseHTTPRequestHandler) -> bool:
        """Authorization disabled (LAN-only)."""
        return True

    def _upsert_job(self, job: Dict[str, Any]) -> None:
        jid = int(job.get("id") or 0)
        if jid <= 0:
            return
        with self._jobs_lock:
            if jid not in self._jobs_by_id:
                self._jobs_order.append(jid)
            self._jobs_by_id[jid] = job
            # keep last 200 jobs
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
            j2 = {**j, **fields}
            self._jobs_by_id[int(job_id)] = j2

    def update_progress(self, job_id: int, device_key: str, done: int, total: int, message: str = "") -> None:
        device_key = str(device_key or "")
        done = int(max(0, done))
        total = int(max(1, total))
        pct = int(round(100 * (done / total)))
        with self._jobs_lock:
            j = self._jobs_by_id.get(int(job_id))
            if not j:
                return
            prog = dict(j.get("progress") or {})
            prog[device_key] = {"done": done, "total": total, "percent": pct, "message": str(message or "")}
            # compute overall percent as average over devices that have progress
            vals = [int(v.get("percent") or 0) for v in prog.values() if isinstance(v, dict)]
            overall = int(round(sum(vals) / len(vals))) if vals else 0
            self._jobs_by_id[int(job_id)] = {**j, "progress": prog, "progress_overall": overall}

    def list_jobs(self) -> List[Dict[str, Any]]:
        with self._jobs_lock:
            arr = [self._jobs_by_id[jid] for jid in self._jobs_order if jid in self._jobs_by_id]
            return list(reversed(arr))

    def submit_action(self, action: str, params: Dict[str, Any]) -> Dict[str, Any]:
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

        def progress_cb(device_key: str, done: int, total: int, message: str = "") -> None:
            self.update_progress(job_id, device_key=device_key, done=done, total=total, message=message)

        def runner() -> None:
            try:
                # Allow optional progress callback if the action handler supports it.
                res: Dict[str, Any]
                if self.on_action is None:
                    raise RuntimeError("Remote actions not available")
                try:
                    sig = inspect.signature(self.on_action)
                    if len(sig.parameters) >= 3:
                        res = self.on_action(action, params, progress_cb)  # type: ignore[misc]
                    else:
                        res = self.on_action(action, params)
                except (ValueError, TypeError):
                    res = self.on_action(action, params)  # type: ignore[misc]

                job2 = {**job, "status": "done", "ended_at": int(time.time()), "result": res, "progress_overall": 100}
                self._upsert_job(job2)
            except Exception as e:
                job2 = {**job, "status": "error", "ended_at": int(time.time()), "error": str(e)}
                self._upsert_job(job2)

        threading.Thread(target=runner, daemon=True).start()
        return {"ok": True, "job": job}


def _escape(s: str) -> str:
    return (
        str(s)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
        .replace("'", "&#39;")
    )
