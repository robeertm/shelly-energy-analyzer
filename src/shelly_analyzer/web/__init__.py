"""Flask web application for the Shelly Energy Analyzer."""
from __future__ import annotations

import gzip
import json
import logging
import re
from pathlib import Path
from typing import Any, Dict, Optional

from flask import Flask

from shelly_analyzer.io.config import AppConfig, load_config
from shelly_analyzer.web.base_path import (
    IngressPathMiddleware, inject_base_path, prefixed, script_tag, stylesheet_tag,
)
from shelly_analyzer.io.storage import Storage
from shelly_analyzer.i18n import get_lang_map, normalize_lang, t as _t
from shelly_analyzer.services.webdash import (
    LiveStateStore,
    _render_template,
    chrome_i18n_values,
    control_i18n_values,
    _render_template_tokens,
    _plotly_min_js_bytes,
    _HTML_TEMPLATE,
    _PLOTS_TEMPLATE,
    _CONTROL_TEMPLATE,
)

logger = logging.getLogger(__name__)


# ── In-memory log ring buffer (for the web Sync/Log tab) ──
from collections import deque
import threading

_LOG_BUFFER: "deque" = deque(maxlen=2000)
_LOG_LOCK = threading.Lock()
# Whether to capture werkzeug HTTP access logs in the ring buffer.
# Off by default to keep the Sync/Log tab focused on app events.
_LOG_INCLUDE_HTTP: bool = False


def set_log_include_http(flag: bool) -> None:
    global _LOG_INCLUDE_HTTP
    _LOG_INCLUDE_HTTP = bool(flag)


def get_log_include_http() -> bool:
    return _LOG_INCLUDE_HTTP


class _WebLogHandler(logging.Handler):
    """Capture log records into an in-memory ring buffer for the web UI."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            # Skip werkzeug/http access logs unless explicitly enabled
            if not _LOG_INCLUDE_HTTP:
                name = record.name or ""
                if name.startswith("werkzeug") or name == "waitress.queue":
                    return
            msg = self.format(record)
            with _LOG_LOCK:
                _LOG_BUFFER.append({
                    "ts": int(record.created),
                    "level": record.levelname,
                    "name": record.name,
                    "msg": msg,
                })
        except Exception:
            pass


def get_log_entries(since_ts: int = 0, limit: int = 500) -> list:
    """Return log entries newer than since_ts (up to limit most recent)."""
    with _LOG_LOCK:
        arr = [e for e in _LOG_BUFFER if e["ts"] > int(since_ts)]
    return arr[-int(limit):]


def _install_web_log_handler() -> None:
    root = logging.getLogger()
    # Install only once
    for h in root.handlers:
        if isinstance(h, _WebLogHandler):
            return
    h = _WebLogHandler()
    h.setFormatter(logging.Formatter("%(message)s"))
    h.setLevel(logging.INFO)
    root.addHandler(h)


class _QuietAccessLog(logging.Filter):
    """Keep successful requests out of the console log.

    Werkzeug logs every request at INFO. The Live tab asks ``/api/state`` once a
    second, so one open tab alone is ~86,000 lines (~10 MB) a day in the
    journal or the container log — disk writes that say nothing. Requests that
    failed (status 400 and up) are still logged, and so is everything while
    debug logging or the "HTTP" switch of the log tab is on."""

    _STATUS = re.compile(r'"\s+(?:\x1b\[[0-9;]*m)?(\d{3})\b')

    def filter(self, record: logging.LogRecord) -> bool:
        if _LOG_INCLUDE_HTTP or record.levelno != logging.INFO:
            return True
        if logging.getLogger().isEnabledFor(logging.DEBUG):
            return True
        try:
            m = self._STATUS.search(record.getMessage())
        except Exception:
            return True
        return not (m and int(m.group(1)) < 400)


def _install_quiet_access_log() -> None:
    wz = logging.getLogger("werkzeug")
    if not any(isinstance(f, _QuietAccessLog) for f in wz.filters):
        wz.addFilter(_QuietAccessLog())


def _inject_version_badge(html: str) -> str:
    """Inject a small fixed version badge into the bottom-right of any page."""
    from shelly_analyzer import __version__
    badge = (
        '<div id="app-version-badge" style="position:fixed;'
        'top:2px;left:4px;z-index:9999;font-size:9px;'
        'color:rgba(128,128,128,0.6);font-family:ui-monospace,SFMono-Regular,Menlo,monospace;'
        'pointer-events:none;user-select:none;padding:0 3px">'
        f'v{__version__} \u00a9 Robert Manuwald</div>'
    )
    if "</body>" in html:
        return html.replace("</body>", badge + "</body>", 1)
    return html + badge


_PWA_HEAD = (
    '<link rel="manifest" data-sea-href="/manifest.webmanifest">'
    '<link rel="icon" type="image/png" sizes="32x32" data-sea-href="/app-icons/favicon-32.png">'
    '<link rel="icon" type="image/png" sizes="16x16" data-sea-href="/app-icons/favicon-16.png">'
    '<link rel="shortcut icon" data-sea-href="/app-icons/favicon.ico">'
    '<link rel="apple-touch-icon" sizes="180x180" data-sea-href="/app-icons/apple-touch-icon.png">'
    '<meta name="mobile-web-app-capable" content="yes">'
    '<meta name="apple-mobile-web-app-capable" content="yes">'
    '<meta name="apple-mobile-web-app-title" content="Energy">'
    '<meta name="apple-mobile-web-app-status-bar-style" content="black">'
    '<meta name="theme-color" content="#0b1f3a">'
)
_OLD_ICON_LINK = '<link rel="icon" data-sea-href="/widget-icon.svg" type="image/svg+xml">'


def _inject_pwa(html: str, lang: Optional[str] = None, widget: bool = False, banner: bool = True) -> str:
    """Make a page installable: manifest, home-screen icons, iOS/Android meta tags,
    and the small install helper (``static/pwa.js``) with its texts.

    *widget*: the widget page keeps its own manifest and theme colour; it only gets
    the icons.  *banner*: ``False`` for pages that must not show the install link
    (the plots tab lives in an iframe of the dashboard)."""
    if "apple-touch-icon" in html:
        return html
    from shelly_analyzer import __version__

    head = _PWA_HEAD
    if widget:
        head = "".join(t for t in re.findall(r"<[^>]+>", _PWA_HEAD)
                       if ('rel="manifest"' not in t and "theme-color" not in t
                           and "status-bar-style" not in t and "-title" not in t))
    if _OLD_ICON_LINK in html:
        html = html.replace(_OLD_ICON_LINK, head, 1)
    elif "</head>" in html:
        html = html.replace("</head>", head + "</head>", 1)
    if widget or not banner:
        return html
    if not lang:
        m = re.search(r'<html[^>]*\blang="([a-zA-Z-]+)"', html)
        lang = m.group(1) if m else "en"
    pwa = {"lang": lang, "i18n": get_lang_map(lang, "web.pwa.")}
    tail = ("<script>window.SEA_PWA=" + json.dumps(pwa, ensure_ascii=False).replace("</", "<\\/") + ";</script>"
            + script_tag("/static/pwa.js?v=%s" % __version__, defer=True))
    if "</body>" in html:
        return html.replace("</body>", tail + "</body>", 1)
    return html + tail


# ── Aurora skin ───────────────────────────────────────────────────────────
# The skin is a stylesheet plus a small enhancement script, injected into the
# already-rendered page.  Nothing in the page templates knows about it, so the
# classic skin renders byte-for-byte the way it always has.

_SKIN_DIR = Path(__file__).parent / "static"


def skin_asset(name: str) -> bytes:
    """Read one skin asset (``aurora.css`` / ``aurora.js``) from disk."""
    if name not in ("aurora.css", "aurora.js", "units.js", "numfmt.js", "pwa.js"):
        raise FileNotFoundError(name)
    return (_SKIN_DIR / name).read_bytes()


def active_skin(state: Any) -> str:
    """The configured skin, normalised.  Anything unknown means classic —
    an unreadable config must never leave the user without a usable page."""
    try:
        val = str(getattr(state.cfg.ui, "skin", "aurora") or "").strip().lower()
    except Exception:
        return "classic"
    return "aurora" if val == "aurora" else "classic"


_NUMFMT_JS: Optional[str] = None


def _inject_numfmt(html: str) -> str:
    """Put ``static/numfmt.js`` inline at the very top of <head>.

    It defines ``window.seaFmt`` (and ``Number#nf``): numbers, dates and times in
    the language of ``<html lang>``.  Inline and first, so every script of the
    page, including the ones in the body, can call it while the page is built."""
    global _NUMFMT_JS
    if "window.seaFmt" in html:
        return html
    if _NUMFMT_JS is None:
        _NUMFMT_JS = (_SKIN_DIR / "numfmt.js").read_text(encoding="utf-8")
    tag = "<script>" + _NUMFMT_JS.replace("</", "<\\/") + "</script>"
    m = re.search(r"<head[^>]*>", html)
    if m:
        return html[:m.end()] + tag + html[m.end():]
    return tag + html


def _inject_units(html: str) -> str:
    """Pull in the unit-localisation script (``static/units.js``).

    It reads ``web.unit.*`` from the page's own ``I18N`` and does nothing when
    the language writes its units the Latin way.  Placed last in <body>, so the
    page's own scripts have defined ``I18N`` before it looks."""
    from shelly_analyzer import __version__

    script = script_tag("/static/units.js?v=%s" % __version__)
    if script in html:
        return html
    if "</body>" in html:
        return html.replace("</body>", script + "\n</body>", 1)
    return html + script


def _inject_skin(html: str, skin: str) -> str:
    """Stamp the skin on <html> and pull in its stylesheet and script.

    Returns *html* unchanged for the classic skin, so there is exactly one
    code path difference between the two and it is this function.
    """
    if skin != "aurora":
        return html
    from shelly_analyzer import __version__

    if 'data-skin=' not in html:
        idx = html.find("<html")
        if idx >= 0:
            end = html.find(">", idx)
            if end > idx:
                html = html[:end] + ' data-skin="aurora"' + html[end:]

    v = str(__version__)
    link = stylesheet_tag("/static/aurora.css?v=%s" % v)
    script = script_tag("/static/aurora.js?v=%s" % v)

    if link not in html:
        if "</head>" in html:
            html = html.replace("</head>", link + "\n</head>", 1)
        else:
            html = link + html
    if script not in html:
        if "</body>" in html:
            html = html.replace("</body>", script + "\n</body>", 1)
        else:
            html = html + script
    return html


def _render_dashboard_html(state: "AppState") -> bytes:
    """Render the main dashboard HTML using the existing template engine."""
    from shelly_analyzer.web.app_context import AppState  # noqa: F811

    tpl = _HTML_TEMPLATE
    lang = state.lang
    web_i18n = get_lang_map(lang)

    _chrome = chrome_i18n_values(lang)
    values: Dict[str, str] = {
        "lang": lang,
        "web_live_title": _t(lang, "web.live.title"),
        "web_live_meta": _t(lang, "web.live.meta"),
        "web_nav_live": _t(lang, "web.nav.live"),
        "web_nav_control": _t(lang, "web.nav.control"),
        "web_pill_window": _t(lang, "web.pill.window"),
        "web_pill_url": _t(lang, "web.pill.url"),
        "web_tab_live": _t(lang, "web.tab.live"),
        "sync_btn_incremental": _t(lang, "web.sync.btn.incremental"),
        "sync_btn_full": _t(lang, "web.sync.btn.full"),
        "sync_btn_day": _t(lang, "web.sync.btn.day"),
        "sync_btn_week": _t(lang, "web.sync.btn.week"),
        "sync_btn_month": _t(lang, "web.sync.btn.month"),
        "sync_btn_status": _t(lang, "web.sync.btn.status"),
        "sync_opt_autoscroll": _t(lang, "web.sync.opt.autoscroll"),
        "sync_opt_http_logs": _t(lang, "web.sync.opt.http_logs"),
        "sync_status_loading": _t(lang, "web.sync.status.loading"),
        "sync_log": _t(lang, "web.sync.log"),
        "web_tab_costs": _t(lang, "web.tab.costs"),
        "web_tab_heatmap": _t(lang, "web.tab.heatmap"),
        "web_tab_solar": _t(lang, "web.tab.solar"),
        "web_tab_weather": _t(lang, "web.tab.weather"),
        "web_tab_compare": _t(lang, "web.tab.compare"),
        "web_tab_co2": _t(lang, "web.tab.co2"),
        "web_tab_anomalies": _t(lang, "web.tab.anomalies"),
        "web_tab_forecast": _t(lang, "web.tab.forecast"),
        "web_tab_standby": _t(lang, "web.tab.standby"),
        "web_tab_sankey": _t(lang, "web.tab.sankey"),
        "t_patterns": _t(lang, "web.nilm.patterns"),
        "t_learning": _t(lang, "web.nilm.learning"),
        "t_transitions": _t(lang, "web.nilm.transitions"),
        "t_waiting": _t(lang, "web.nilm.waiting"),
        "web_tab_export": _t(lang, "web.tab.export"),
        "web_tab_tenants": _t(lang, "web.tab.tenants"),
        "web_tab_calibration": _t(lang, "web.tab.calibration"),
        "web_insights_title": _t(lang, "web.insights.title"),
        "web_tab_plots": _t(lang, "web.tab.plots"),
        "web_tab_schedule": _t(lang, "web.tab.schedule"),
        "web_tab_ev_log": _t(lang, "web.tab.ev_log"),
        "web_tab_tariff": _t(lang, "web.tab.tariff"),
        "web_tab_battery": _t(lang, "web.tab.battery"),
        "web_tab_advisor": _t(lang, "web.tab.advisor"),
        "web_tab_goals": _t(lang, "web.tab.goals"),
        "web_tab_nilm": _t(lang, "web.tab.nilm"),
        "web_tab_control": _t(lang, "web.tab.control"),
        "web_tab_sync": _t(lang, "web.tab.sync"),
        "smart_sched_title": _t(lang, "smart_sched.title") if _t(lang, "smart_sched.title") != "smart_sched.title" else "Smart Schedule",
        "ev_log_title": _t(lang, "ev_log.title") if _t(lang, "ev_log.title") != "ev_log.title" else "EV Charging Log",
        "tariff_title": _t(lang, "tariff.title") if _t(lang, "tariff.title") != "tariff.title" else "Tariff Comparison",
        "battery_title": _t(lang, "battery.title") if _t(lang, "battery.title") != "battery.title" else "Battery",
        "advisor_title": _t(lang, "advisor.title") if _t(lang, "advisor.title") != "advisor.title" else "AI Advisor",
        "goals_title": _t(lang, "goals.title") if _t(lang, "goals.title") != "goals.title" else "Goals & Badges",
        "exp_daterange": _t(lang, "web.control.export.daterange"),
        "exp_from": _t(lang, "web.control.plots.from"),
        "exp_to": _t(lang, "web.control.plots.to"),
        "exp_invoice_settings": _t(lang, "web.control.export.invoice_settings"),
        "exp_invoice": _t(lang, "web.control.invoice"),
        "exp_anchor": _t(lang, "web.control.anchor"),
        "exp_custom_note": _t(lang, "web.control.custom_note"),
        "exp_bundle_hours": _t(lang, "web.control.export.bundle_hours"),
        "exp_actions": _t(lang, "web.control.export.actions"),
        "exp_btn_pdf": _t(lang, "web.control.btn.pdf"),
        "exp_btn_invoices": _t(lang, "web.control.btn.invoices"),
        "exp_btn_excel": _t(lang, "web.control.btn.excel"),
        "exp_btn_bundle": _t(lang, "web.control.btn.bundle"),
        "exp_btn_report_day": _t(lang, "web.control.btn.report_day"),
        "exp_btn_report_month": _t(lang, "web.control.btn.report_month"),
        "exp_preview": _t(lang, "web.control.export.preview"),
        "exp_no_preview": _t(lang, "web.control.export.no_preview"),
        "exp_today": _t(lang, "web.control.export.today"),
        "exp_this_week": _t(lang, "web.control.export.this_week"),
        "exp_this_month": _t(lang, "web.control.export.this_month"),
        "exp_this_year": _t(lang, "web.control.export.this_year"),
        "exp_all": _t(lang, "web.control.export.all"),
        "exp_results": _t(lang, "web.control.export.results"),
        "exp_jobs": _t(lang, "web.control.export.jobs"),
        "exp_open_file": _t(lang, "web.control.export.open_file"),
        "exp_no_results": _t(lang, "web.control.export.no_results"),
        "exp_job_running": _t(lang, "web.control.export.job_running"),
        "exp_job_done": _t(lang, "web.control.export.job_done"),
        "exp_job_error": _t(lang, "web.control.export.job_error"),
        "web_btn_freeze_title": _t(lang, "web.dash.freeze_resume"),
        "web_btn_settings_title": _t(lang, "web.dash.device_settings"),
        "web_btn_theme_title": _t(lang, "web.btn.theme"),
        "web_chart_zoom_close": _t(lang, "web.chart.zoom_close"),
        "web_loading": _t(lang, "web.loading"),
        "web_update_banner_title": _t(lang, "web.update_banner.title"),
        "web_update_banner_open": _t(lang, "web.update_banner.open"),
        "web_widget_title": _t(lang, "web.widget.title"),
        "web_widget_step1": _t(lang, "web.widget.step1"),
        "web_widget_step2": _t(lang, "web.widget.step2"),
        "web_widget_step3": _t(lang, "web.widget.step3"),
        "web_widget_step4": _t(lang, "web.widget.step4"),
        "web_widget_step5": _t(lang, "web.widget.step5"),
        "web_widget_btn_copy": _t(lang, "web.widget.btn.copy"),
        "web_widget_btn_download": _t(lang, "web.widget.btn.download"),
        "web_widget_copied": _t(lang, "web.widget.copied"),
        "web_dash_device_order": _t(lang, "web.dash.device_order"),
        "web_dash_done": _t(lang, "web.dash.done"),
        "t_error_label": _t(lang, "web.error_label"),
        "t_starting": _t(lang, "web.starting"),
        "t_job_started": _t(lang, "web.job_started"),
        "web_chrome_palette_btn": _chrome["web_chrome_palette_btn"],
        "web_chrome_menu": _chrome["web_chrome_menu"],
        "web_chrome_palette": _chrome["web_chrome_palette"],
        "web_chrome_fullscreen": _chrome["web_chrome_fullscreen"],
        "web_chrome_language": _chrome["web_chrome_language"],
        "web_chrome_unit_kwh": _chrome["web_chrome_unit_kwh"],
        "web_chrome_eur": _chrome["web_chrome_eur"],
        "refresh_ms": str(int(max(250, state.refresh_seconds * 1000))),
        "window_min": str(int(max(1, state.window_minutes))),
        "window_options_json": json.dumps(state.available_windows, ensure_ascii=False),
        "devices_json": json.dumps(state.devices_meta, ensure_ascii=False),
        "i18n_json": json.dumps(web_i18n, ensure_ascii=False),
    }
    rendered = _render_template(tpl, values)
    # Note: the dashboard's gear icon (btn-live-settings, defined in the
    # template itself) already redirects to /settings#sec-devices, so no
    # extra icon injection is needed here — there was previously a 🔧
    # button alongside ⚙ which doubled up after v16.17.0.
    return inject_base_path(
        _inject_pwa(_inject_version_badge(_inject_units(_inject_numfmt(_inject_skin(rendered, active_skin(state))))), lang), "/"
    ).encode("utf-8")


def _render_control_html(state: "AppState") -> bytes:
    """Render the control page HTML."""
    from shelly_analyzer.web.app_context import AppState  # noqa: F811

    tpl = _CONTROL_TEMPLATE
    lang = state.lang

    values: Dict[str, str] = {
        "lang": lang,
        "web_nav_live": _t(lang, "web.nav.live"),
        "web_nav_control": _t(lang, "web.nav.control"),
        "web_control_title": _t(lang, "web.control.title"),
        "web_control_meta": _t(lang, "web.control.meta"),
        "web_control_sync": _t(lang, "web.control.sync"),
        "web_control_plots": _t(lang, "web.control.plots"),
        "web_control_open_plotly": _t(lang, "web.control.open_plotly"),
        "web_control_export": _t(lang, "web.control.export"),
        "web_control_jobs": _t(lang, "web.control.jobs"),
        "web_control_mode": _t(lang, "web.control.mode"),
        "web_control_start": _t(lang, "web.control.start"),
        "web_control_btn_sync": _t(lang, "web.control.btn.sync"),
        "web_control_plots_from": _t(lang, "web.control.plots.from"),
        "web_control_plots_to": _t(lang, "web.control.plots.to"),
        "web_control_btn_plots": _t(lang, "web.control.btn.plots"),
        "web_control_invoice": _t(lang, "web.control.invoice"),
        "web_control_anchor": _t(lang, "web.control.anchor"),
        "web_control_custom_note": _t(lang, "web.control.custom_note"),
        "web_control_btn_summary": _t(lang, "web.control.btn.pdf"),
        "web_control_btn_invoices": _t(lang, "web.control.btn.invoices"),
        "web_control_btn_excel": _t(lang, "web.control.btn.excel"),
        "web_control_btn_bundle": _t(lang, "web.control.btn.bundle"),
        "web_control_btn_report_day": _t(lang, "web.control.btn.report_day"),
        "web_control_btn_report_month": _t(lang, "web.control.btn.report_month"),
        "web_control_export_daterange": _t(lang, "web.control.export.daterange"),
        "web_control_export_invoice_settings": _t(lang, "web.control.export.invoice_settings"),
        "web_control_export_actions": _t(lang, "web.control.export.actions"),
        "web_control_export_preview": _t(lang, "web.control.export.preview"),
        "web_control_export_no_preview": _t(lang, "web.control.export.no_preview"),
        "web_control_export_today": _t(lang, "web.control.export.today"),
        "web_control_export_this_week": _t(lang, "web.control.export.this_week"),
        "web_control_export_this_month": _t(lang, "web.control.export.this_month"),
        "web_control_export_this_year": _t(lang, "web.control.export.this_year"),
        "web_control_export_all": _t(lang, "web.control.export.all"),
        "web_control_export_bundle_hours": _t(lang, "web.control.export.bundle_hours"),
        "web_control_jobs_meta": _t(lang, "web.control.jobs.meta"),
        "t_error_label": _t(lang, "web.error_label"),
        "t_starting": _t(lang, "web.starting"),
        "t_job_started": _t(lang, "web.job_started"),
        **control_i18n_values(lang),
    }
    rendered = _render_template(tpl, values)
    return inject_base_path(
        _inject_pwa(_inject_version_badge(_inject_units(_inject_numfmt(_inject_skin(rendered, active_skin(state))))), lang), "/control"
    ).encode("utf-8")


def _render_plots_html(state: "AppState") -> bytes:
    """Render the Plotly plots page HTML."""
    from shelly_analyzer.web.app_context import AppState  # noqa: F811
    import html as html_mod

    tpl = _PLOTS_TEMPLATE
    lang = state.lang
    web_i18n = get_lang_map(lang)

    devs = state.devices_meta
    parts = []
    for d in devs:
        try:
            k = html_mod.escape(str(d.get("key", "") or ""))
            n = html_mod.escape(str(d.get("name", "") or k))
        except Exception:
            continue
        if not k:
            continue
        parts.append(f'<label class="devchip"><input type="checkbox" value="{k}"/><span>{n}</span></label>')
    devices_html = "\n".join(parts)
    if not devices_html.strip():
        devices_html = f"<div class='hint'>{_t(lang, 'web.plots.no_devices')}</div>"

    values: Dict[str, str] = {
        "lang": lang,
        "plots_title": _t(lang, "web.plots.title"),
        "web_nav_live": _t(lang, "web.nav.live"),
        "web_nav_control": _t(lang, "web.nav.control"),
        "web_btn_theme": _t(lang, "web.btn.theme"),
        "lbl_view": _t(lang, "web.plots.view"),
        "lbl_metric": _t(lang, "web.plots.metric"),
        "lbl_series": _t(lang, "web.plots.series"),
        "lbl_smooth": _t(lang, "web.plots.filter.smooth"),
        "lbl_deadband": _t(lang, "web.plots.filter.deadband"),
        "lbl_signhold": _t(lang, "web.plots.filter.signhold"),
        "lbl_mode": _t(lang, "web.plots.kwh_mode"),
        "lbl_range": _t(lang, "web.plots.range"),
        "lbl_from": _t(lang, "common.from"),
        "lbl_to": _t(lang, "common.to"),
        "lbl_devices": _t(lang, "web.plots.devices"),
        "hint_max2": _t(lang, "web.plots.max2"),
        "btn_apply": _t(lang, "btn.apply"),
        "devices_html": devices_html,
        "i18n_json": json.dumps(web_i18n, ensure_ascii=False),
        "devices_json": json.dumps(devs, ensure_ascii=False),
    }
    rendered = _render_template_tokens(tpl, values)
    # No version badge in plots — it's embedded as an iframe in the dashboard
    # which already has its own badge, resulting in a duplicate.
    return inject_base_path(
        _inject_pwa(_inject_units(_inject_numfmt(_inject_skin(rendered, active_skin(state)))), lang, banner=False), "/plots"
    ).encode("utf-8")


def flask_request_ae() -> str:
    from flask import request as _rq
    return _rq.headers.get("Accept-Encoding", "")


def create_app(config_path: Optional[str] = None) -> Flask:
    """Flask application factory."""
    from shelly_analyzer.web.app_context import AppState

    # Capture logs into ring buffer so the web Sync/Log tab can display them
    _install_web_log_handler()
    _install_quiet_access_log()

    # Determine config path
    if config_path is None:
        config_path = "config.json"
    cfg_path = Path(config_path).resolve()
    out_dir = cfg_path.parent

    # Load config
    cfg = load_config(str(cfg_path))

    # Initialize storage
    storage = Storage(base_dir=out_dir / "data")

    # Create app state
    state = AppState(cfg=cfg, storage=storage, out_dir=out_dir)
    state._cfg_path = cfg_path  # type: ignore[attr-defined]

    # AppState.__init__ heals any stale main-meter-child compensation scalar in
    # memory. Persist that heal once so the fix sticks in the config file (an old
    # build could have saved e.g. a user's −67 % 'Netz' factor with empty history).
    try:
        from shelly_analyzer.io.config import reconcile_meter_child_scalars, save_config
        _, _healed = reconcile_meter_child_scalars(cfg)
        if _healed:
            save_config(state.cfg, cfg_path)
    except Exception:
        logging.getLogger(__name__).debug("persist meter-child heal failed", exc_info=True)

    # Create Flask app
    app = Flask(
        __name__,
        template_folder=str(Path(__file__).parent / "templates"),
        static_folder=str(Path(__file__).parent / "static"),
    )
    app.config["SECRET_KEY"] = "shelly-energy-analyzer"
    # Behind Home Assistant ingress (or any prefixing proxy): X-Ingress-Path
    # becomes SCRIPT_NAME so Flask's own redirects carry the prefix.
    app.wsgi_app = IngressPathMiddleware(app.wsgi_app)  # type: ignore[method-assign]

    # Store state in app extensions
    app.extensions["state"] = state

    # ── Authentication ─────────────────────────────────────────────────
    token = str(getattr(cfg.ui, "live_web_token", "") or "").strip()
    if token:
        from functools import wraps
        from urllib.parse import quote
        from flask import request as flask_request, abort, session, redirect, url_for

        @app.before_request
        def _check_auth():
            # Public endpoints (no auth required)
            public = {"/api/widget", "/widget.js", "/metrics", "/static/plotly.min.js",
                      "/w", "/widget-manifest.json", "/widget-icon.svg",
                      "/manifest.webmanifest", "/sw.js", "/favicon.ico", "/apple-touch-icon.png"}
            path = flask_request.path
            if path in public or path.startswith("/static/") or path.startswith("/app-icons/"):
                return None
            # Login page
            if path == "/login":
                return None
            # The charge-log link has a key of its own. It opens /api/v1/ev/*
            # and nothing else, and — deliberately — no session cookie is set
            # from it: a program that may read the charge log must not end up
            # holding a logged-in browser session for the whole installation.
            if path.startswith("/api/v1/ev"):
                from shelly_analyzer.services.ev_link import token_ok
                link = (flask_request.headers.get("X-EV-Link-Token")
                        or flask_request.headers.get("X-API-Key")
                        or flask_request.args.get("link_token") or "")
                if token_ok(state.cfg, link):
                    return None
            # Check token in query param, header, or session
            t = (flask_request.args.get("t")
                 or flask_request.headers.get("X-API-Key")
                 or session.get("auth_token"))
            if t == token:
                session["auth_token"] = token
                return None
            # Not authenticated — show login for pages, 401 for API
            if path.startswith("/api/"):
                abort(401)
            return redirect(prefixed(f"/login?next={quote(path, safe='/')}"))

        @app.route("/login", methods=["GET", "POST"])
        def login():
            from flask import request as req
            if req.method == "POST":
                t = req.form.get("token", "").strip()
                if t == token:
                    session["auth_token"] = token
                    next_url = req.args.get("next", "/")
                    # ``next`` is an app path (prefix already stripped): put the
                    # prefix back; anything that is not a plain path goes home.
                    if not next_url.startswith("/") or next_url.startswith("//"):
                        next_url = "/"
                    return redirect(prefixed(next_url))
                return _login_html(error="Invalid token"), 403
            return _login_html()

        def _login_html(error: str = "") -> str:
            err_div = f'<div style="color:#ff6b6b;margin:8px 0">{error}</div>' if error else ""
            return inject_base_path(_inject_pwa(f"""<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>Login – Shelly Energy Analyzer</title>
<link rel="icon" data-sea-href="/widget-icon.svg" type="image/svg+xml">
<style>body{{font-family:-apple-system,system-ui,sans-serif;background:#0b0f14;color:#e8eef6;display:flex;justify-content:center;align-items:center;min-height:100vh;margin:0}}
.card{{background:#121821;border:1px solid rgba(255,255,255,.08);border-radius:14px;padding:24px;max-width:400px;width:90%}}
input{{width:100%;box-sizing:border-box;padding:10px;border-radius:10px;border:1px solid rgba(255,255,255,.15);background:rgba(255,255,255,.04);color:#e8eef6;font-size:16px;margin:8px 0}}
button{{width:100%;padding:10px;border-radius:12px;border:none;background:#6aa7ff;color:#fff;font-size:16px;cursor:pointer;margin-top:8px}}</style></head>
<body><div class="card"><h2 style="margin:0 0 12px">Shelly Energy Analyzer</h2>
{err_div}<form method="post"><input name="token" type="password" placeholder="Token" autofocus>
<button type="submit">Login</button></form></div></body></html>""", banner=False), "/login")

        logger.info("Authentication enabled (token required)")
    else:
        logger.info("Authentication disabled (no token configured)")

    # Pre-render HTML pages (same approach as webdash.py — render once at startup)
    state._dashboard_html = _render_dashboard_html(state)
    state._dashboard_html_gz = gzip.compress(state._dashboard_html, compresslevel=6)
    state._control_html = _render_control_html(state)
    state._control_html_gz = gzip.compress(state._control_html, compresslevel=6)
    state._plots_html = _render_plots_html(state)
    state._plots_html_gz = gzip.compress(state._plots_html, compresslevel=6)

    # Text answers of 1.4 kB and more go out gzipped when the browser accepts it.  The
    # decoded bytes are identical, so every number stays the same; on a phone the
    # Sankey/CO2/Solar/Plots answers shrink to a third.
    @app.after_request
    def _security_headers(resp):
        # Baseline hardening; setdefault so a route may still choose its own value.
        # The Plots tab is a same-origin iframe, so frames of our own origin stay
        # allowed; behind Home Assistant ingress the panel itself is framed by the
        # proxy, so no frame restriction is sent there.
        from flask import request as _rq
        h = resp.headers
        h.setdefault("X-Content-Type-Options", "nosniff")
        h.setdefault("Referrer-Policy", "same-origin")
        csp = "base-uri 'self'; object-src 'none'; form-action 'self'"
        if not _rq.headers.get("X-Ingress-Path"):
            h.setdefault("X-Frame-Options", "SAMEORIGIN")
            csp = "frame-ancestors 'self'; " + csp
        h.setdefault("Content-Security-Policy", csp)
        return resp

    @app.after_request
    def _gzip_text(resp):
        try:
            if (resp.direct_passthrough or resp.status_code < 200 or resp.status_code in (204, 304)
                    or "Content-Encoding" in resp.headers
                    or "gzip" not in flask_request_ae().lower()):
                return resp
            ct = (resp.headers.get("Content-Type") or "").lower()
            if not any(k in ct for k in ("json", "html", "javascript", "css", "text/", "svg", "xml")):
                return resp
            data = resp.get_data()
            if len(data) < 1400:
                return resp
            resp.set_data(gzip.compress(data, compresslevel=5, mtime=0))
            resp.headers["Content-Encoding"] = "gzip"
            resp.headers["Vary"] = "Accept-Encoding"
        except Exception:
            pass
        return resp

    # Register blueprints
    from shelly_analyzer.web.blueprints.dashboard import bp as dashboard_bp
    from shelly_analyzer.web.blueprints.api_state import bp as api_state_bp
    from shelly_analyzer.web.blueprints.api_data import bp as api_data_bp
    from shelly_analyzer.web.blueprints.api_actions import bp as api_actions_bp
    from shelly_analyzer.web.blueprints.static_assets import bp as static_assets_bp
    from shelly_analyzer.web.blueprints.metrics import bp as metrics_bp
    from shelly_analyzer.web.blueprints.settings import bp as settings_bp
    from shelly_analyzer.web.blueprints.devices import bp as devices_bp
    from shelly_analyzer.web.blueprints.sync import bp as sync_bp
    from shelly_analyzer.web.blueprints.health import bp as health_bp
    from shelly_analyzer.web.blueprints.alerts import bp as alerts_bp
    from shelly_analyzer.web.blueprints.tenants import bp as tenants_bp
    from shelly_analyzer.web.blueprints.updates import bp as updates_bp
    from shelly_analyzer.web.blueprints.ssl import bp as ssl_bp

    app.register_blueprint(dashboard_bp)
    app.register_blueprint(api_state_bp)
    app.register_blueprint(api_data_bp)
    app.register_blueprint(api_actions_bp)
    app.register_blueprint(static_assets_bp)
    app.register_blueprint(metrics_bp)
    app.register_blueprint(settings_bp)
    app.register_blueprint(devices_bp)
    app.register_blueprint(sync_bp)
    app.register_blueprint(health_bp)
    app.register_blueprint(alerts_bp)
    app.register_blueprint(tenants_bp)
    app.register_blueprint(updates_bp)
    app.register_blueprint(ssl_bp)

    logger.info("Flask app created, %d devices configured", len(cfg.devices))
    return app
