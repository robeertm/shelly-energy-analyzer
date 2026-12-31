from __future__ import annotations

import json
import os
import stat
import threading
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from shelly_analyzer import __version__
from shelly_analyzer.io import log_redact
from shelly_analyzer.io.secret_value import owner_only


def is_addon() -> bool:
    """True when running as a Home-Assistant add-on.

    The Supervisor injects ``SUPERVISOR_TOKEN`` into every add-on container;
    its presence is the canonical add-on signal (the same variable already
    drives the HA/PV auto-connection, see ``services/pv_source.py``). On a
    normal install (VM, standalone) the variable is absent, so this returns
    False and add-on-specific behaviour (e.g. disabling the in-app updater)
    stays off. ``HASSIO_TOKEN`` is the legacy name of the same token."""
    return bool(os.environ.get("SUPERVISOR_TOKEN") or os.environ.get("HASSIO_TOKEN"))


def is_container() -> bool:
    """True inside the published Docker image.

    The image sets ``SEA_CONTAINER=1`` explicitly (see ``Dockerfile``) instead
    of this function guessing from ``/.dockerenv`` or cgroups: a guess would
    also fire for a Home-Assistant add-on or for somebody running the ZIP
    inside a container of their own, and both of those keep their own update
    path. In the image the code lives in ``site-packages`` and the container
    is replaced on every update, so the in-app updater must stay off — a file
    swap inside a container is gone with the next ``docker compose up``."""
    return os.environ.get("SEA_CONTAINER", "").strip().lower() in ("1", "true", "yes", "on")


def update_channel() -> str:
    """How this installation receives new versions — exactly one of:

    * ``"addon"``  — Home-Assistant add-on: the add-on is rebuilt.
    * ``"docker"`` — the published container image: pull the new image
      (``docker compose pull && docker compose up -d``, or Watchtower).
    * ``"app"``    — ZIP / start script / service: the in-app updater.

    The add-on wins over Docker: an add-on is a container too, and its own
    path (rebuild) is the one that sticks there."""
    if is_addon():
        return "addon"
    if is_container():
        return "docker"
    return "app"


@dataclass(frozen=True)
class TariffPeriod:
    """A future tariff period with a start date.

    When the current date >= start_date, the prices in this period override
    the base PricingConfig values.
    """
    start_date: str = ""  # ISO "YYYY-MM-DD"
    electricity_price_eur_per_kwh: float = 0.3265
    base_fee_eur_per_year: float = 127.51


@dataclass(frozen=True)
class FeedInPeriod:
    """A feed-in (export) tariff period with a start date.

    When the current date >= start_date, this feed-in tariff overrides the base
    SolarConfig.feed_in_tariff_eur_per_kwh from its start_date onward. Mirrors
    TariffPeriod, but for the money you EARN exporting to the grid rather than
    the money you pay importing.
    """
    start_date: str = ""  # ISO "YYYY-MM-DD"
    feed_in_tariff_eur_per_kwh: float = 0.082


@dataclass(frozen=True)
class TouRate:
    """A single Time-of-Use tariff window."""
    name: str = "HT"
    price_eur_per_kwh: float = 0.35
    # Start hour (inclusive, 0-23 local time)
    start_hour: int = 6
    # End hour (exclusive, 0-23 local time; if end_hour < start_hour the window wraps overnight;
    # end_hour == start_hour covers the whole day)
    end_hour: int = 22
    # If True, this rate only applies Monday–Friday (weekdays 0–4)
    weekdays_only: bool = False


@dataclass(frozen=True)
class TouConfig:
    """Time-of-Use multi-tariff configuration."""
    enabled: bool = False
    rates: List[TouRate] = field(default_factory=lambda: [
        TouRate(name="HT", price_eur_per_kwh=0.35, start_hour=6, end_hour=22, weekdays_only=False),
        TouRate(name="NT", price_eur_per_kwh=0.22, start_hour=22, end_hour=6, weekdays_only=False),
    ])
    # Optional OpenEI Utility Rate Database (URDB) rate: its label or its rate
    # page URL. When set, `rates` is rebuilt from that rate's schedule for the
    # current month (services/urdb.py), on import and about once a day.
    urdb_rate: str = ""
    # OpenEI API key (free at openei.org/services/api/signup). Empty = DEMO_KEY.
    urdb_api_key: str = ""
    # Address or ZIP code for the URDB rate search. Empty = weather lat/lon.
    urdb_location: str = ""

    def price_at(self, dt) -> Optional[float]:
        """Price of the first rate window that matches local time `dt`, or None."""
        h = int(dt.hour)
        for r in self.rates or []:
            if r.weekdays_only and dt.weekday() >= 5:
                continue
            s, e = int(r.start_hour), int(r.end_hour)
            if s == e or (s < e and s <= h < e) or (s > e and (h >= s or h < e)):
                return float(r.price_eur_per_kwh)
        return None


@dataclass(frozen=True)
class CompensationEntry:
    """One time-stamped calibration entry. The given percent becomes the
    compensation factor for every sample with timestamp >= effective_from_ts,
    until a later entry overrides it (step function, forward-looking)."""
    effective_from_ts: int  # epoch seconds (UTC)
    percent: float
    note: str = ""
    # Optional bookkeeping fields filled in when the entry was computed from
    # a real meter reading; purely informational, not used in lookup.
    meter_kwh: float = 0.0
    raw_kwh: float = 0.0


@dataclass(frozen=True)
class MeterReading:
    """One hand-read absolute meter value at a point in time (kWh @ ts). The app
    derives calibration factors from the consumption BETWEEN consecutive readings,
    so the user just logs readings over time (a fresh start = a single reading =
    baseline, no factor yet). Older readings can be inserted at any time.

    ``kwh`` is the import register (OBIS 1.8.0 / Bezug). For a bidirectional grid
    connection meter the user may also record the feed-in register (OBIS 2.8.0 /
    Einspeisung) in ``export_kwh``; when any reading carries an export value the
    meter is calibrated on total throughput (import + export) so it stays accurate
    even when the owner barely imports (PV covers the house, most energy flows the
    other way). ``export_kwh`` = 0 → a plain consumption meter (legacy behaviour)."""
    ts: int
    kwh: float
    export_kwh: float = 0.0


@dataclass(frozen=True)
class MainMeter:
    """A physical reference meter the user reads by hand — the grid main meter
    (``Hauptzähler``) or an intermediate meter (``Zwischenzähler``). It measures
    nothing itself; Shelly devices are attached to it via ``DeviceConfig.parent``.

    Calibration compares this meter's manual reading against the SUM of its direct
    measured children — so with several sub-meters on one main meter you enter the
    reading once and the app sums the children instead of comparing against a
    single sub-meter (which is meaningless). Fully generic: any number of main
    meters, any number of sub-meters, arbitrary cascade depth."""
    id: str
    name: str = ""
    serial: str = ""
    # Hand-read meter values over time (ascending by ts). Calibration factors are
    # derived from the deltas between consecutive readings. Empty = none yet.
    readings: tuple = ()


@dataclass(frozen=True)
class DeviceConfig:
    key: str
    name: str
    host: str
    em_id: int = 0
    # Auto-detected metadata (optional, but enables auto-add by IP)
    kind: str = "em"  # em | switch | unknown
    gen: int = 0
    model: str = ""
    phases: int = 3
    supports_emdata: bool = True
    # HTTP auth for password-protected devices.
    # Gen2+ uses Digest auth (admin user), Gen1 uses Basic. Empty password = no auth.
    username: str = "admin"
    password: str = ""
    # Legacy single compensation value. Used as the *pre-history* baseline:
    # samples whose timestamp is older than the first compensation_history
    # entry are scaled by (1 + compensation_percent/100). 0 = off (no-op).
    compensation_percent: float = 0.0
    # Time-stamped calibration history. Tuple (frozen-dataclass friendly).
    # Each entry's percent applies from its effective_from_ts forward until
    # the next entry. Order must be ascending by effective_from_ts.
    compensation_history: tuple = ()
    # Meter cascade: key of the parent node this device hangs under — either a
    # main-meter id (see ``AppConfig.main_meters``) or another device's ``key``.
    # Empty = unassigned (flat topology = legacy behaviour). Lets calibration
    # compare a meter against the SUM of its direct children rather than a single
    # sub-meter. Backward compatible: absent in old configs → "".
    parent: str = ""
    # Deducted tenant sub-meter. The device sits physically behind ``parent`` but
    # is NOT calibrated against it. Instead its (compensated) consumption is
    # SUBTRACTED from the parent meter's reading before the owner meters' drift
    # factor is derived, and it keeps its own (flat) compensation. Lets a single
    # utility meter that covers owner + tenant calibrate the owner correctly while
    # the tenant is billed on a fixed deviation surcharge. Default off = legacy.
    deduct_from_parent: bool = False
    # Net "meter behind meter" DISPLAY subtraction. When true and ``parent`` is
    # another device's key, this device's power/energy is virtually SUBTRACTED
    # from the parent device's shown values on the Live view and the Plots page
    # (e.g. a wallbox wired behind the house meter → the house tile shows the net
    # house load, the wallbox stays its own tile). Purely a display transform: the
    # stored samples are never modified, and a raw/gross view (``?raw=1``) shows
    # everything again. Independent of ``deduct_from_parent`` (which is a
    # calibration-only concept for a hand-read main meter). Default off = legacy.
    subtract_from_parent_display: bool = False


@dataclass(frozen=True)
class DownloadConfig:
    chunk_seconds: int = 12 * 3600
    overlap_seconds: int = 60
    timeout_seconds: float = 8.0
    retries: int = 3
    backoff_base_seconds: float = 1.5


@dataclass(frozen=True)
class CsvPackConfig:
    threshold_count: int = 120
    max_megabytes: int = 20
    remove_merged: bool = False


@dataclass(frozen=True)
class UiConfig:
    live_poll_seconds: float = 1.0
    # Several plots can be drawn in Live; keep redraw slightly throttled.
    plot_redraw_seconds: float = 1.0

    # UI language: de|en|es
    language: str = "de"

    # Desktop theme: "auto" | "light" | "dark"
    theme: str = "auto"

    # Web dashboard skin: "aurora" (glass + animated aurora, the default since
    # v16.71.0) or "classic" (the flat card design shipped up to v16.70.0).
    # Independent of ``theme`` — both skins have a light and a dark variant.
    skin: str = "aurora"

    # How much history is SHOWN in Live plots (minutes).
    live_window_minutes: int = 10

    # How much history is KEPT in memory (minutes).
    # Requirement: always keep at least 120 minutes so switching the window back
    # shows the full history again.
    live_retention_minutes: int = 120

    # Where exported reports/invoices/Excel/bundles are written. Empty string
    # = legacy default (= ``cfg_path.parent / "exports"``). Set to an absolute
    # path to redirect all export artifacts to a chosen location (e.g. a NAS
    # mount or an Obsidian-vault subfolder).
    export_directory: str = ""

    # Optional web dashboard for Live (served locally, viewable on phone/desktop).
    # Default True so the phone dashboard works out-of-the-box.
    live_web_enabled: bool = True
    live_web_port: int = 8765
    live_web_refresh_seconds: float = 1.0

    # SSL/HTTPS mode for the web dashboard:
    #   "auto"   = self-signed certificate (default, may cause browser warnings)
    #   "custom" = use user-provided cert/key files (e.g. Let's Encrypt)
    #   "off"    = plain HTTP (no encryption)
    live_web_ssl_mode: str = "auto"
    live_web_ssl_cert: str = ""   # path to PEM certificate file (for mode "custom")
    live_web_ssl_key: str = ""    # path to PEM private key file (for mode "custom")
    live_web_ssl_auto_renew: bool = True   # auto-renew Let's Encrypt certs via certbot
    live_web_ssl_renew_days: int = 30      # renew when fewer than N days remaining

    # iOS Widget settings
    widget_domain: str = ""       # auto-detected from SSL cert CN, e.g. "energie.example.de"
    widget_devices: str = ""      # comma-separated device keys, empty = all 3-phase devices (legacy)
    widget_profiles: List[WidgetProfile] = field(default_factory=list)

    # Optional token to protect the local web dashboard and remote actions.
    # If empty, the app may generate a random token on first start.
    live_web_token: str = ""

    # Optional smoothing for Live plots (rolling mean over a time window).
    live_smoothing_enabled: bool = False
    live_smoothing_seconds: int = 10

    # Live plot filter by time-of-day: all|day|night  (legacy, migrated to plot_theme_mode)
    live_daynight_mode: str = "all"
    # Day/Night split times (local time, HH:MM). Default: day 06:00-22:00.
    live_day_start: str = "06:00"
    live_night_start: str = "22:00"

    # Global plot theme: auto|day|night  (applies to all plots: Live + History)
    plot_theme_mode: str = "auto"

    # Optional Telegram notifications for alerts
    telegram_enabled: bool = False
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    telegram_verify_ssl: bool = True
    telegram_detail_level: str = "detailed"  # simple|detailed

    # Include last-10-min W/V/A plots as images in Telegram alarm messages
    telegram_alarm_plots_enabled: bool = True

    # Scheduled Telegram summaries
    telegram_daily_summary_enabled: bool = False
    telegram_daily_summary_time: str = "00:00"  # HH:MM, local time
    telegram_monthly_summary_enabled: bool = False
    telegram_monthly_summary_time: str = "00:00"  # HH:MM, local time
    telegram_summary_load_w: float = 200.0  # W threshold for VAR/cosφ stats
    telegram_daily_summary_last_sent: str = ""  # YYYY-MM-DD (optional)
    telegram_monthly_summary_last_sent: str = ""  # YYYY-MM (optional)



    # Webhook integration (generic HTTP POST, compatible with Home Assistant, ntfy.sh, Node-RED, Zapier, …)
    webhook_enabled: bool = False
    webhook_url: str = ""
    # Custom HTTP headers as a JSON object string, e.g. '{"Authorization": "Bearer mytoken"}'
    webhook_custom_headers: str = ""
    # Which event types trigger a webhook POST
    webhook_alarm_enabled: bool = True
    webhook_daily_summary_enabled: bool = False
    webhook_monthly_summary_enabled: bool = False

    # Auto-sync in the background (triggered from the GUI).

    # Auto-sync in the background (triggered from the GUI).
    autosync_enabled: bool = False
    autosync_interval_hours: int = 12
    # Optional: sub-hour granularity. When > 0, overrides autosync_interval_hours.
    autosync_interval_minutes: int = 0
    # One of: incremental|all|day|week|month
    autosync_mode: str = "incremental"

    # E-Mail report integration (SMTP)
    email_enabled: bool = False
    email_smtp_server: str = ""
    email_smtp_port: int = 587
    email_smtp_user: str = ""
    email_smtp_password: str = ""
    email_from_address: str = ""
    email_use_tls: bool = True
    # Comma-separated list of recipient addresses
    email_recipients: str = ""
    # Which event types trigger an e-mail
    email_alarm_enabled: bool = True
    email_daily_summary_enabled: bool = False
    email_monthly_summary_enabled: bool = False
    email_daily_summary_time: str = "00:00"    # HH:MM, local time
    email_monthly_summary_time: str = "00:00"  # HH:MM, local time
    # Attach an invoice PDF to the monthly report email
    email_monthly_invoice_enabled: bool = False

    # Which device page is selected in the desktop UI (0-based). Each page shows up to 2 devices.
    device_page_index: int = 0

    # Selected view type: "page" | "group" | "all"
    selected_view_type: str = "page"
    # Group name when selected_view_type == "group"
    selected_view_group: str = ""




@dataclass(frozen=True)
class DemoConfig:
    enabled: bool = False
    # Deterministic seed so demo behaviour is repeatable across restarts
    seed: int = 1234
    # One of: household|pv-home|heatpump|tenant-metering
    scenario: str = "household"

@dataclass(frozen=True)
class AlertRule:
    """Simple local alert rule evaluated on live samples."""
    rule_id: str = "rule1"
    enabled: bool = True
    device_key: str = "*"  # device key or '*' for all
    metric: str = "W"  # W|V|A|VAR|COSPHI (+ _L1/L2/L3)
    op: str = ">"  # >|<|>=|<=|=
    threshold: float = 0.0
    duration_seconds: int = 10
    cooldown_seconds: int = 120
    action_popup: bool = True
    action_beep: bool = True
    action_telegram: bool = False
    action_webhook: bool = False
    action_email: bool = False
    message: str = ""

@dataclass(frozen=True)
class BaseFeeSplitConfig:
    # "off"     = each device invoice charges the full base fee (legacy default)
    # "manual"  = use ``manual_shares`` (device_key → share_percent)
    # "by_kwh"  = pro-rate base fee by each device's actual kWh in the period
    mode: str = "off"
    # device_key -> share_percent (0..100). Only consulted when mode == "manual".
    # Stored as a tuple of (key, percent) pairs so the frozen dataclass stays hashable.
    manual_shares: tuple = ()

@dataclass(frozen=True)
class PricingConfig:
    electricity_price_eur_per_kwh: float = 0.3265

    # Base fee (Grundpreis)
    # Interpreted as per-year price. Like electricity price, this can be entered as gross (incl. VAT)
    # if base_fee_includes_vat is True.
    base_fee_eur_per_year: float = 127.51
    base_fee_includes_vat: bool = True

    # VAT handling
    # - electricity_price_eur_per_kwh is interpreted as *gross* (incl. VAT) if price_includes_vat is True
    # - VAT can be disabled entirely (vat_enabled=False)
    price_includes_vat: bool = True
    vat_enabled: bool = True
    vat_rate_percent: float = 19.0

    # CO₂ intensity of the electricity mix (grams CO₂ per kWh).
    # Country presets: DE ~380, AT ~120, CH ~30, green energy ~0.
    co2_intensity_g_per_kwh: float = 380.0

    # Future tariff periods. Each overrides price/base_fee from its start_date onward.
    tariff_schedule: List[TariffPeriod] = field(default_factory=list)

    # How the yearly base fee is attributed across sub-meter devices on
    # per-device invoices. Default "off" keeps the legacy behaviour where each
    # device invoice is billed the full base fee.
    base_fee_split: BaseFeeSplitConfig = field(default_factory=BaseFeeSplitConfig)

    def vat_rate(self) -> float:
        if not self.vat_enabled:
            return 0.0
        return max(0.0, float(self.vat_rate_percent)) / 100.0

    def unit_price_net(self) -> float:
        p = float(self.electricity_price_eur_per_kwh)
        r = self.vat_rate()
        if r <= 0:
            return p
        return p / (1.0 + r) if self.price_includes_vat else p

    def unit_price_gross(self) -> float:
        p = float(self.electricity_price_eur_per_kwh)
        r = self.vat_rate()
        if r <= 0:
            return p
        return p if self.price_includes_vat else p * (1.0 + r)

    def gross_from_entered(self, price: float) -> float:
        """Gross (incl. VAT) price for a unit price entered the way the main
        price is entered: as gross if ``price_includes_vat``, else as net."""
        p = float(price)
        r = self.vat_rate()
        if r <= 0:
            return p
        return p if self.price_includes_vat else p * (1.0 + r)

    def base_fee_year_net(self) -> float:
        """Return base fee per year as NET price."""
        p = float(self.base_fee_eur_per_year)
        r = self.vat_rate()
        if r <= 0:
            return p
        return p / (1.0 + r) if self.base_fee_includes_vat else p

    def base_fee_day_net(self, days_in_year: float = 365.0) -> float:
        """Net base fee per day (pro-rated from yearly)."""
        return self.base_fee_year_net() / float(days_in_year)

    # ── Tariff schedule helpers ──────────────────────────────────────────

    def effective_price_for_date(self, dt) -> float:
        """Return electricity_price_eur_per_kwh effective on *dt* (date or datetime)."""
        from datetime import date as _date, datetime as _dt
        d = dt.date() if isinstance(dt, _dt) else dt
        for period in sorted(self.tariff_schedule, key=lambda p: p.start_date, reverse=True):
            if period.start_date:
                try:
                    if d >= _date.fromisoformat(period.start_date):
                        return period.electricity_price_eur_per_kwh
                except ValueError:
                    continue
        return self.electricity_price_eur_per_kwh

    def effective_base_fee_for_date(self, dt) -> float:
        """Return base_fee_eur_per_year effective on *dt*."""
        from datetime import date as _date, datetime as _dt
        d = dt.date() if isinstance(dt, _dt) else dt
        for period in sorted(self.tariff_schedule, key=lambda p: p.start_date, reverse=True):
            if period.start_date:
                try:
                    if d >= _date.fromisoformat(period.start_date):
                        return period.base_fee_eur_per_year
                except ValueError:
                    continue
        return self.base_fee_eur_per_year

    def base_fee_share_for_device(
        self,
        device_key: str,
        period_kwh_by_device: Optional[Dict[str, float]] = None,
    ) -> float:
        """Return the fraction (0..1) of the yearly base fee attributed to
        *device_key*. Caller multiplies ``base_fee_day_net()`` by this fraction.

        Mode behaviour:
        - ``off``     → 1.0 (legacy: each invoice carries the full base fee).
        - ``manual``  → ``manual_shares[device_key] / sum(manual_shares.values())``.
          A zero or missing entry yields 0. If the configured shares sum to
          zero the result is also 0 (no normalization out of thin air).
        - ``by_kwh``  → ``period_kwh_by_device[device_key] / sum(period_kwh_by_device.values())``.
          If no kWh map is supplied or all devices recorded zero kWh the
          function falls back to an equal split across the supplied keys
          (or 1.0 when no map is supplied at all).
        """
        split = getattr(self, "base_fee_split", None) or BaseFeeSplitConfig()
        mode = (split.mode or "off").lower()
        if mode == "manual":
            shares = {str(k): float(v) for k, v in (split.manual_shares or ())}
            total = sum(max(0.0, v) for v in shares.values())
            if total <= 0:
                return 0.0
            return max(0.0, shares.get(str(device_key), 0.0)) / total
        if mode == "by_kwh":
            if not period_kwh_by_device:
                return 1.0
            cleaned = {str(k): max(0.0, float(v)) for k, v in period_kwh_by_device.items()}
            total_kwh = sum(cleaned.values())
            if total_kwh <= 0:
                # All-zero period → equal split, every configured device pays
                # the same fraction. Keeps the total base fee billed = 100%.
                n = max(1, len(cleaned))
                return 1.0 / n if str(device_key) in cleaned else 0.0
            return cleaned.get(str(device_key), 0.0) / total_kwh
        return 1.0  # "off" and any unknown value

    def effective_pricing_for_date(self, dt) -> "PricingConfig":
        """Return a PricingConfig with price/base_fee overridden for the given date.

        VAT settings and CO₂ intensity are inherited. Consumers can call
        .unit_price_gross() etc. on the result without API changes.
        """
        return PricingConfig(
            electricity_price_eur_per_kwh=self.effective_price_for_date(dt),
            base_fee_eur_per_year=self.effective_base_fee_for_date(dt),
            base_fee_includes_vat=self.base_fee_includes_vat,
            price_includes_vat=self.price_includes_vat,
            vat_enabled=self.vat_enabled,
            vat_rate_percent=self.vat_rate_percent,
            co2_intensity_g_per_kwh=self.co2_intensity_g_per_kwh,
        )



@dataclass(frozen=True)
class BillingParty:
    name: str = ""
    address_lines: List[str] = field(default_factory=list)
    vat_id: str = ""
    email: str = ""
    phone: str = ""
    iban: str = ""
    bic: str = ""


@dataclass(frozen=True)
class BillingConfig:
    issuer: BillingParty = BillingParty(name="Example Company Ltd", address_lines=["Example Street 1", "12345 Example City"], vat_id="GB000000000")
    customer: BillingParty = BillingParty(name="Customer", address_lines=["Customer Street 1", "12345 Customer City"])
    invoice_prefix: str = "INV"
    payment_terms_days: int = 14
    invoice_logo_path: str = ""


@dataclass(frozen=False)
class UpdatesConfig:
    # GitHub repository in the form "owner/repo"
    repo: str = "robeertm/shelly-energy-analyzer"
    # Check for updates on startup (non-blocking)
    check_on_start: bool = True
    # Auto-install updates on startup (only if user enabled it)
    auto_install: bool = False


@dataclass(frozen=True)
class SolarConfig:
    """PV/Solar integration settings."""
    enabled: bool = False
    # Key of the device at the grid connection point (negative power = export to grid)
    pv_meter_device_key: str = ""
    # Optional: key of a Shelly on the grid connection measuring *signed* net
    # power/energy (+ = import/Netzbezug, − = export/Einspeisung). When set, the
    # analyzer can derive feed-in and grid-import from this single meter even if
    # there is no dedicated PV-production CT. Empty = disabled.
    grid_meter_device_key: str = ""
    # Optional: which device the LIVE view shows (and colours green/red) as the
    # grid tile. Decouples display from the cost meter: e.g. cost derived from
    # the accurate external EMMA series ("grid_ext") while the familiar Shelly
    # grid meter stays the visible, coloured "Netz" tile. Empty = use
    # grid_meter_device_key for display too.
    grid_display_device_key: str = ""
    # Optional: key of the device carrying *PV production* power/energy (always
    # ≥ 0). Usually the synthetic "pv" device fed by an external PV source (see
    # PvSourceConfig). When set and it has data, the analyzer uses the measured
    # PV production instead of deriving it from the grid meter. Empty = derive.
    pv_production_device_key: str = ""
    # Optional: key of the device carrying *battery* power (+ charging, −
    # discharging). Usually the synthetic "battery" device fed by an external
    # source (see PvSourceConfig), but naming it here also covers a battery
    # measured by a Shelly — and lets demo mode show the battery-aware pages
    # without pretending an inverter integration is configured. Empty = derive
    # from the external source when one is set up.
    battery_device_key: str = ""
    # Feed-in tariff in €/kWh
    feed_in_tariff_eur_per_kwh: float = 0.082
    # Future feed-in tariff periods. Each overrides feed_in_tariff_eur_per_kwh
    # from its start_date onward (mirrors PricingConfig.tariff_schedule for the
    # import price). Older data keeps the previous feed-in tariff.
    feed_in_schedule: List["FeedInPeriod"] = field(default_factory=list)
    # Installed PV capacity in kWp (0 = unknown/not set)
    kw_peak: float = 0.0
    # Battery storage capacity in kWh (0 = no battery)
    battery_kwh: float = 0.0
    # Embodied CO₂ of PV production in kg per kWp (lifecycle, default ~1000 kg/kWp for typical Si panels)
    co2_production_kg_per_kwp: float = 1000.0
    # Lifecycle (embodied) CO₂ intensity of self-consumed PV energy, g/kWh.
    # Solar power is not truly zero-carbon: manufacturing the panels emits CO₂
    # amortised over the energy they produce. IPCC median for rooftop PV ≈ 41 g/kWh.
    pv_embodied_g_per_kwh: float = 40.0
    # Legacy (≤16.x): an all-in factor for a battery kWh. Since v17 a discharged
    # kWh carries the ORIGIN of what was stored (PV at its factor, or the grid
    # mix of the charging hour, both net of round-trip losses) plus the
    # storage's own manufacturing footprint below. Kept so old config files
    # still load; no longer used by the attribution.
    battery_embodied_g_per_kwh: float = 60.0
    # Manufacturing footprint of the storage itself, per DELIVERED kWh.
    # ~75 kg CO₂e per kWh of capacity (LFP/NMC home storage, 60–110 in the
    # literature) over ~4 000 full cycles ≈ 20 g/kWh. The stored energy's own
    # origin comes on top, hour by hour.
    battery_manufacturing_g_per_kwh: float = 20.0
    # Where the tenant circuits hang. False (the house rule since the tenant
    # module exists): a tenant meter sits grid-parallel right behind the
    # utility meter, so it only ever sees PV surplus that spills past the
    # whole house and grid — never the battery, which serves the owner's side
    # only. True: the tenant sits behind the house bus and shares its mix
    # (grid / PV / battery) like every owner circuit.
    battery_feeds_tenants: bool = False
    # PV amortization: total investment cost in EUR
    investment_eur: float = 0.0
    # Year of PV installation (for amortization timeline)
    installation_year: int = 0
    # Annual degradation rate in % (typical: 0.5%)
    degradation_pct: float = 0.5

    def effective_feed_in_for_date(self, dt) -> float:
        """Return feed_in_tariff_eur_per_kwh effective on *dt* (date or datetime).

        Picks the latest feed_in_schedule period whose start_date <= dt; falls
        back to the base feed_in_tariff_eur_per_kwh. Mirrors
        PricingConfig.effective_price_for_date for the export tariff.
        """
        from datetime import date as _date, datetime as _dt
        d = dt.date() if isinstance(dt, _dt) else dt
        for period in sorted(self.feed_in_schedule,
                             key=lambda p: p.start_date, reverse=True):
            if period.start_date:
                try:
                    if d >= _date.fromisoformat(period.start_date):
                        return float(period.feed_in_tariff_eur_per_kwh)
                except ValueError:
                    continue
        return float(self.feed_in_tariff_eur_per_kwh)


@dataclass(frozen=True)
class PvSourceConfig:
    """External PV / battery / grid data source.

    Universal bridge so any inverter or battery that is NOT measured by a Shelly
    can still feed the analyzer. Common systems (Huawei, SolarEdge, Fronius, SMA,
    Kostal, Sungrow, …) are already integrated in Home Assistant, so the default
    source reads their entities over the HA REST API; alternatively values can be
    subscribed from MQTT. The readings are ingested as synthetic devices
    ("pv", "battery", "grid_ext") into the same energy database and live store,
    so every downstream calculation (autarky, self-consumption, PV yield, sankey,
    battery SOC, spot cost, CO₂) works with real production/storage data.
    """
    enabled: bool = False
    # Connection method:
    #   "homeassistant" = poll HA REST /api/states (needs HA)
    #   "mqtt"          = subscribe to broker topics (needs an MQTT publisher)
    #   "modbus"        = read the inverter/dongle/EMMA directly over Modbus TCP
    #                     (NO Home Assistant required)
    #   "http"          = read a vendor local/cloud HTTP API, e.g. the Fronius
    #                     Solar API (NO Home Assistant required)
    source_type: str = "homeassistant"
    # Optional id of the manufacturer preset the user picked (see pv_presets).
    # Purely informational — the concrete fields below carry the actual config.
    preset_id: str = ""

    # ── Home Assistant REST ────────────────────────────────────────────
    # Base URL, e.g. "http://homeassistant.local:8123". Empty while running as
    # an HA add-on → the Supervisor proxy "http://supervisor/core" is used.
    ha_base_url: str = ""
    # Long-lived access token. Empty while running as an add-on → the add-on's
    # Supervisor token is used (requires homeassistant_api in the add-on).
    ha_token: str = ""
    ha_verify_ssl: bool = True
    pv_power_entity: str = ""        # W, PV production (≥ 0)
    battery_power_entity: str = ""   # W, signed (see battery_power_sign)
    battery_soc_entity: str = ""     # %, state of charge
    grid_power_entity: str = ""      # W, signed net grid (optional)
    house_power_entity: str = ""     # W, total house load (optional)
    pv_energy_today_entity: str = "" # kWh, cumulative PV yield today (optional)

    # ── Exact energy counters (kWh, cumulative/monotonic) ──────────────
    # When set, the interval energy fed to the DB rollup is the DELTA of these
    # cumulative counters between polls instead of the trapezoidal integral of
    # instantaneous power. That makes daily/weekly/monthly kWh match the source
    # system (e.g. HA Energy / the inverter) to the decimal, rather than only to
    # within power-integration error (~1-3 %). Signs are applied per role:
    # grid = import − export, battery = charge − discharge, pv = production
    # (≥ 0). Prefer lifetime totals (no midnight reset → no day-boundary gap).
    # The power entities above are still used for the live instantaneous tile.
    pv_energy_total_entity: str = ""         # kWh, cumulative PV production
    grid_import_energy_entity: str = ""      # kWh, cumulative grid import
    grid_export_energy_entity: str = ""      # kWh, cumulative grid export (feed-in)
    battery_charge_energy_entity: str = ""   # kWh, cumulative battery charge
    battery_discharge_energy_entity: str = "" # kWh, cumulative battery discharge

    # ── MQTT subscribe (broker creds reuse MqttConfig when empty) ───────
    mqtt_pv_power_topic: str = ""
    mqtt_battery_power_topic: str = ""
    mqtt_battery_soc_topic: str = ""
    mqtt_grid_power_topic: str = ""
    mqtt_house_power_topic: str = ""
    # Optional dotted JSON path if payloads are JSON objects, e.g. "value" or
    # "0.apower". Empty = payload is a plain number.
    mqtt_json_path: str = ""

    # ── Conventions ────────────────────────────────────────────────────
    # "charge_positive": +W = charging (default, matches most inverters/HA).
    # "discharge_positive": +W = discharging → sign is flipped on ingest.
    battery_power_sign: str = "charge_positive"
    # "import_positive": +W = grid import (default). "export_positive": flipped.
    grid_power_sign: str = "import_positive"
    poll_interval_seconds: int = 15

    # ── Modbus TCP (source_type="modbus") — works WITHOUT Home Assistant ─
    # Reads the inverter / hybrid / dongle / energy-manager directly. The
    # register_map selects how the raw registers are decoded: "sunspec" (the
    # SunSpec standard, used by SolarEdge, SMA, Fronius Gen24, Kostal, Sungrow,
    # GoodWe, …) or a vendor map ("huawei"). Presets pre-fill host/port/unit/map.
    modbus_host: str = ""
    modbus_port: int = 502
    modbus_unit_id: int = 1
    modbus_register_map: str = "sunspec"   # "sunspec" | "huawei"

    # ── HTTP API (source_type="http") — works WITHOUT Home Assistant ────
    # http_kind selects the API dialect. "fronius_solar_api" reads the local
    # Fronius Solar API (http://<ip>/solar_api/v1/…); no key needed.
    http_kind: str = "fronius_solar_api"
    http_base_url: str = ""                 # e.g. "http://192.0.2.50"
    http_api_key: str = ""                  # cloud APIs only
    http_site_id: str = ""                  # cloud APIs only (site/plant id)


@dataclass(frozen=True)
class AnomalyConfig:
    """Anomaly detection settings."""
    enabled: bool = False
    # Number of standard deviations required to trigger an anomaly
    sigma_threshold: float = 2.0
    # Minimum absolute deviation (kWh) to suppress noise for daily-consumption check
    min_deviation_kwh: float = 0.1
    # Rolling baseline window in days
    window_days: int = 30
    # Which checks to run
    check_unusual_daily: bool = True
    check_night_consumption: bool = True
    check_power_peak_time: bool = True
    # Notification channels
    action_telegram: bool = False
    action_webhook: bool = False
    action_email: bool = False
    # Automatic detection interval in minutes (0 = disabled)
    auto_interval_minutes: int = 15
    # Maximum entries kept in the in-memory + persisted history
    max_history: int = 200


@dataclass(frozen=True)
class Co2Config:
    """Grid CO₂ intensity integration settings.

    Two providers are supported:

    - **ENTSO-E** (EU only, zones use underscore form like ``DE_LU``).
      Requires a free API token from transparency.entsoe.eu.
    - **Electricity Maps** (global, zones use hyphen form like ``US-CAL-CISO``,
      ``JP-TK``). Requires a free API key from electricitymap.org.

    The fetch service dispatches to Electricity Maps automatically when
    the selected zone does not contain an underscore AND an Electricity
    Maps API key is configured; otherwise it uses ENTSO-E.
    """
    enabled: bool = False
    entso_e_api_token: str = ""
    # Electricity Maps API key (free tier at https://api.electricitymap.org)
    electricity_maps_api_key: str = ""
    # Bidding / Electricity-Maps zone. EU default uses the ENTSO-E format.
    bidding_zone: str = "DE_LU"
    # How often to fetch new data from the ENTSO-E API (hours)
    fetch_interval_hours: int = 1
    # Deprecated: kept for backward compat with existing config.json files.
    # The service now auto-detects the range from oldest measurement data.
    backfill_days: int = 7
    # Whether to highlight green / dirty hours in the 24h heatmap
    show_green_dirty_hours: bool = True
    # g CO₂/kWh threshold for "green" grid hours
    green_threshold_g_per_kwh: float = 150.0
    # g CO₂/kWh threshold for "dirty" grid hours
    dirty_threshold_g_per_kwh: float = 400.0
    # Enable cross-border flow adjustment (uses A11 physical flows + A65 load)
    cross_border_flows: bool = False


@dataclass(frozen=True)
class SpotPriceConfig:
    """Dynamic spot market electricity price settings."""
    enabled: bool = False
    # Primary API: "energy_charts" (EU, 15-min from Oct 2025), "awattar" (DE/AT,
    # hourly from 2015), "eia" (US wholesale daily, needs API key), or "aemo"
    # (Australian NEM, 30-min rolling window, no key).
    primary_api: str = "energy_charts"
    # Bidding zone. Format depends on provider: "DE-LU", "AT", ... for EU,
    # "US-CAL" / "US-TEX" / ... for the US, "AU-NSW" / "AU-VIC" / ... for AU.
    bidding_zone: str = "DE-LU"
    # Free API key registered at https://www.eia.gov/opendata/ — required
    # only when a US- prefixed zone is selected.
    eia_api_key: str = ""
    # How often to fetch new prices (hours)
    fetch_interval_hours: int = 1
    # Detailed markup breakdown (all in ct/kWh, net, excl. VAT)
    # These sum up to the total surcharge added on top of the EPEX Spot wholesale price.
    grid_fee_ct: float = 8.50          # Netzentgelte (varies by region, 6-13 ct/kWh)
    electricity_tax_ct: float = 2.05   # Stromsteuer (§3 StromStG, fixed by law)
    concession_fee_ct: float = 1.66    # Konzessionsabgabe (varies by municipality size)
    kwk_surcharge_ct: float = 0.277    # KWK-Aufschlag (annual, set by TSOs)
    sec19_surcharge_ct: float = 0.643  # §19 StromNEV-Umlage (annual)
    offshore_surcharge_ct: float = 0.656  # Offshore-Netzumlage (2025, annual)
    supplier_margin_ct: float = 1.50   # Anbieter-Marge (Tibber ~1, Ostrom ~2, 1Komma5° ~1)
    # Legacy single-value field (ignored if any breakdown field is explicitly set; kept for backward compat)
    markup_ct_per_kwh: float = 0.0
    # Whether to apply VAT on top of (spot price + markup)
    include_vat: bool = True
    # Show dynamic price comparison even if user has a fixed tariff
    show_as_comparison: bool = True
    # Tariff type: "fixed" = fixed tariff (dynamic as comparison only),
    # "dynamic" = dynamic spot tariff is the PRIMARY billing method
    tariff_type: str = "fixed"
    # Granularity used for spot cost & dynamic-tariff comparison:
    # "15min" (quarter-hourly, EPEX since Oct 2025) or "hour".
    price_resolution: str = "15min"

    def total_markup_ct(self) -> float:
        """Sum of all surcharge components in ct/kWh (net)."""
        return (self.grid_fee_ct + self.electricity_tax_ct + self.concession_fee_ct
                + self.kwk_surcharge_ct + self.sec19_surcharge_ct
                + self.offshore_surcharge_ct + self.supplier_margin_ct)


@dataclass(frozen=True)
class ForecastConfig:
    """Consumption forecasting settings."""
    enabled: bool = False
    horizon_days: int = 30
    history_days: int = 90


WEATHER_SOURCES = ("open_meteo", "met_no", "openweathermap")


@dataclass(frozen=True)
class WeatherConfig:
    """Weather source for the weather tab and the weather–energy correlation.

    ``source`` picks the provider: ``open_meteo`` (default, no account),
    ``met_no`` (MET Norway, no account) or ``openweathermap`` (needs ``api_key``).
    All of them use ``lat``/``lon``. ``fetch_interval_minutes`` is the shortest
    time between two live requests (MET Norway: never below 30).
    """
    enabled: bool = False
    source: str = "open_meteo"
    api_key: str = ""
    city: str = ""
    lat: float = 0.0
    lon: float = 0.0
    fetch_interval_minutes: int = 30


@dataclass(frozen=True)
class MqttConfig:
    """MQTT publisher for Home Assistant integration."""
    enabled: bool = False
    broker: str = "127.0.0.1"
    port: int = 1883
    username: str = ""
    password: str = ""
    topic_prefix: str = "shelly_analyzer"
    ha_discovery: bool = True
    ha_discovery_prefix: str = "homeassistant"
    publish_interval_seconds: float = 10.0
    use_tls: bool = False


@dataclass(frozen=True)
class TenantDef:
    """A single tenant definition for utility billing."""
    tenant_id: str = ""
    name: str = ""
    device_keys: List[str] = field(default_factory=list)
    unit: str = ""
    persons: int = 1
    move_in: str = ""
    move_out: str = ""
    address: str = ""
    phone: str = ""
    email: str = ""
    vat_id: str = ""


@dataclass(frozen=True)
class TenantConfig:
    """Tenant utility billing (Nebenkostenabrechnung) settings."""
    enabled: bool = False
    tenants: List[TenantDef] = field(default_factory=list)
    common_device_keys: List[str] = field(default_factory=list)
    billing_period_months: int = 12


@dataclass(frozen=True)
class DeviceGroup:
    """A logical group of devices (e.g. 'Apartment 1', 'Workshop')."""
    name: str
    device_keys: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class DeviceSchedule:
    """A timed on/off schedule for a Shelly switch/plug device.

    weekdays: list of integers 0–6 where 0 = Monday … 6 = Sunday.
    shelly_id_on / shelly_id_off: Shelly Schedule IDs returned by Schedule.Create
    (-1 means the schedule lives only locally in the app, not pushed to the device).
    """
    schedule_id: str
    device_key: str
    name: str
    time_on: str               # "HH:MM"
    time_off: str              # "HH:MM"
    weekdays: List[int] = field(default_factory=lambda: [0, 1, 2, 3, 4, 5, 6])
    enabled: bool = True
    switch_id: int = 0
    shelly_id_on: int = -1
    shelly_id_off: int = -1


@dataclass(frozen=True)
class AutoScheduleRule:
    """Spot-price-driven auto-switching rule for a Shelly relay.

    Each rule asks the scheduler: 'find the cheapest contiguous
    `duration_hours`-long block within today's `earliest_hour..latest_hour`
    window, on these `weekdays`, where avg-price <= `max_price_ct` if set;
    then keep this relay ON during that block and OFF otherwise.'

    `dry_run=True` (default) means the scheduler only logs decisions; no
    actual relay switching happens. The user must explicitly set
    `dry_run=False` per rule to enable live switching.
    """
    rule_id: str = ""
    name: str = ""
    enabled: bool = False
    dry_run: bool = True
    device_key: str = ""
    switch_id: int = 0
    duration_hours: float = 3.0
    earliest_hour: int = 0           # 0..23
    latest_hour: int = 24            # 1..24 (24 = end of day)
    weekdays: List[int] = field(default_factory=lambda: [0, 1, 2, 3, 4, 5, 6])
    max_price_ct: float = -999.0     # ct/kWh sentinel: < -100 means "no limit"
    max_runs_per_day: int = 1


@dataclass(frozen=True)
class SmartScheduleConfig:
    """Smart scheduling based on spot prices."""
    enabled: bool = False
    default_duration_hours: float = 3.0
    auto_schedule_enabled: bool = False     # global kill switch for all auto rules
    auto_rules: List[AutoScheduleRule] = field(default_factory=list)


@dataclass(frozen=True)
class PvSurplusConsumer:
    """A relay consumer for PV surplus control."""
    device_key: str = ""
    switch_id: int = 0
    priority: int = 1
    min_power_w: float = 500.0
    name: str = ""


@dataclass(frozen=True)
class PvSurplusConfig:
    """PV surplus control: auto-switch relays on solar excess."""
    enabled: bool = False
    on_threshold_w: float = 500.0
    off_threshold_w: float = 200.0
    debounce_seconds: int = 30
    consumers: List[PvSurplusConsumer] = field(default_factory=list)


@dataclass(frozen=True)
class EvChargingConfig:
    """EV charging session detection and logging."""
    enabled: bool = False
    wallbox_device_key: str = ""
    detection_threshold_w: float = 1500.0
    min_session_minutes: int = 5
    max_gap_minutes: int = 15
    # Group fragmented sessions of ONE physical charge into a single log entry.
    # Surplus (PV) charging pauses whenever the sun drops below the car's minimum
    # charge power, splitting one plugged-in charge into many short sessions.
    group_sessions: bool = True
    # Max gap between two sessions that may still belong to the same charge
    # (minutes). A daytime surplus pause is usually well under this; an overnight
    # gap is longer and stays separate.
    group_gap_minutes: int = 240
    # When a grid/PV meter is configured, a gap is only bridged if the available
    # grid export (surplus) during it stayed below this many watts — i.e. the car
    # *couldn't* have charged (it was still plugged in, waiting for sun) rather
    # than being unplugged while surplus was going spare. 0 = use
    # detection_threshold_w.
    group_surplus_floor_w: float = 0.0

    # ── Where the charged energy came from decides what it cost ─────────────
    # A wallbox on surplus (PV) charging buys almost nothing from the grid, so
    # pricing every kWh at the consumer tariff overstates the cost several-fold.
    # "auto"  — split by measured source whenever a grid meter and a PV or
    #           battery series cover the charge; flat tariff otherwise.
    # "split" — always attempt the split (still flat where data is missing).
    # "flat"  — every kWh at the consumer tariff (behaviour up to v16.77).
    cost_source_mode: str = "auto"
    # What a self-produced kWh costs. "free" = 0 (it was never bought — the
    # convention the Costs tab already prices owner circuits with), "feed_in" =
    # the feed-in tariff it would have earned had it been exported (opportunity
    # cost), "full" = the consumer tariff.
    solar_cost_model: str = "free"

    # ── Handing the charge log to a car app (the EV-Tracker link) ───────────
    # A car app knows which car charged and how its battery filled; this
    # analyzer knows how much energy went through the wallbox and where it came
    # from. Neither can answer the other's half. The link lets the car app
    # *fetch* finished charges — it never pushes, never writes, and reaches
    # nothing but the charge log.
    link_enabled: bool = False
    # A token of its own, deliberately not the web token: it opens
    # /api/v1/ev/* and nothing else, so handing it to another program does not
    # hand over the installation. Empty = the link stays shut even with
    # link_enabled on — an empty token would otherwise match an empty header.
    link_token: str = ""
    # A charge is only offered once it has been over for this long. While the
    # car still draws, the log keeps extending the entry and its id moves with
    # it, so a reader that fetched early would file the same charge twice.
    link_settle_minutes: int = 20


@dataclass(frozen=True)
class TariffTemplate:
    """A tariff template for comparison."""
    name: str = ""
    provider: str = ""
    tariff_type: str = "fixed"  # fixed | tou | spot
    price_eur_per_kwh: float = 0.30
    base_fee_eur_per_year: float = 100.0
    # For TOU tariffs
    ht_price: float = 0.35
    nt_price: float = 0.22
    ht_start: int = 6
    ht_end: int = 22
    # For spot tariffs
    spot_markup_ct: float = 15.0


@dataclass(frozen=True)
class TariffCompareConfig:
    """Tariff comparison settings."""
    enabled: bool = False
    custom_tariffs: List[TariffTemplate] = field(default_factory=list)


@dataclass(frozen=True)
class BatteryConfig:
    """Battery storage monitoring settings."""
    enabled: bool = False
    device_key: str = ""
    capacity_kwh: float = 10.0
    max_charge_rate_kw: float = 5.0
    max_discharge_rate_kw: float = 5.0
    efficiency_pct: float = 95.0


@dataclass(frozen=True)
class InfluxDBConfig:
    """InfluxDB time-series export."""
    enabled: bool = False
    url: str = "http://127.0.0.1:8086"
    token: str = ""
    org: str = ""
    bucket: str = "shelly"
    measurement: str = "energy"
    push_interval_seconds: int = 60
    version: int = 2  # 1 or 2


@dataclass(frozen=True)
class PrometheusConfig:
    """Prometheus metrics endpoint."""
    enabled: bool = False
    port: int = 9090
    path: str = "/metrics"


@dataclass(frozen=True)
class ApiConfig:
    """REST API v1 settings."""
    enabled: bool = False
    api_key: str = ""
    cors_allowed_origins: str = "*"
    rate_limit_per_minute: int = 60


@dataclass(frozen=True)
class AdvisorConfig:
    """AI Energy Advisor settings."""
    enabled: bool = False
    use_llm: bool = False
    llm_provider: str = "ollama"  # ollama | openai | anthropic
    llm_model: str = "llama3"
    ollama_url: str = "http://127.0.0.1:11434"
    openai_api_key: str = ""
    anthropic_api_key: str = ""


@dataclass(frozen=True)
class GamificationConfig:
    """Gamification / goals and badges settings."""
    enabled: bool = False
    weekly_goal_kwh: float = 0.0  # 0 = auto from last 4 weeks avg * 0.9
    monthly_goal_kwh: float = 0.0


@dataclass(frozen=True)
class LocationDef:
    """A single location (site) definition for multi-location support."""
    location_id: str = ""
    name: str = ""
    device_keys: List[str] = field(default_factory=list)
    db_file: str = ""  # empty = default DB


@dataclass(frozen=True)
class WidgetProfile:
    """A configurable iOS widget profile."""
    profile_id: str = "default"
    name: str = "Default"
    show_power: bool = True
    show_today: bool = True
    show_month: bool = True
    show_forecast: bool = True
    show_spot_price: bool = True
    show_spot_chart: bool = True
    show_co2: bool = True
    show_co2_chart: bool = True
    show_devices: bool = True
    show_power_chart: bool = False
    show_daily_chart: bool = False
    show_hourly_chart: bool = False
    devices: str = ""
    refresh_minutes: int = 5


@dataclass(frozen=True)
class ControlRoom:
    """A room that devices can be assigned to."""
    room_id: str = ""
    name: str = ""
    icon: str = ""
    device_keys: List[str] = field(default_factory=list)


@dataclass(frozen=True)
class DeviceControlConfig:
    """Device control panel — switches, dimmers, covers, RGB."""
    enabled: bool = False
    rooms: List[ControlRoom] = field(default_factory=list)


@dataclass(frozen=True)
class MultiLocationConfig:
    """Multi-location support settings."""
    enabled: bool = False
    locations: List[LocationDef] = field(default_factory=list)
    active_location_id: str = ""  # empty = all / single-site mode


@dataclass(frozen=True)
class AppConfig:
    version: str = __version__
    devices: List[DeviceConfig] = field(default_factory=list)
    groups: List[DeviceGroup] = field(default_factory=list)
    # Physical reference meters (Hauptzähler/Zwischenzähler) the user reads by hand.
    # Empty by default → flat topology (legacy). Devices attach via DeviceConfig.parent.
    main_meters: List[MainMeter] = field(default_factory=list)

    download: DownloadConfig = field(default_factory=DownloadConfig)
    csv_pack: CsvPackConfig = field(default_factory=CsvPackConfig)
    ui: UiConfig = field(default_factory=UiConfig)
    updates: UpdatesConfig = field(default_factory=UpdatesConfig)
    demo: DemoConfig = field(default_factory=DemoConfig)
    pricing: PricingConfig = field(default_factory=PricingConfig)
    billing: BillingConfig = field(default_factory=BillingConfig)
    alerts: List[AlertRule] = field(default_factory=list)
    solar: SolarConfig = field(default_factory=SolarConfig)
    pv_source: PvSourceConfig = field(default_factory=PvSourceConfig)
    tou: TouConfig = field(default_factory=TouConfig)
    anomaly: AnomalyConfig = field(default_factory=AnomalyConfig)
    co2: Co2Config = field(default_factory=Co2Config)
    spot_price: SpotPriceConfig = field(default_factory=SpotPriceConfig)
    forecast: ForecastConfig = field(default_factory=ForecastConfig)
    weather: WeatherConfig = field(default_factory=WeatherConfig)
    mqtt: MqttConfig = field(default_factory=MqttConfig)
    tenant: TenantConfig = field(default_factory=TenantConfig)
    schedules: List[DeviceSchedule] = field(default_factory=list)

    # New feature configs
    smart_schedule: SmartScheduleConfig = field(default_factory=SmartScheduleConfig)
    pv_surplus: PvSurplusConfig = field(default_factory=PvSurplusConfig)
    ev_charging: EvChargingConfig = field(default_factory=EvChargingConfig)
    tariff_compare: TariffCompareConfig = field(default_factory=TariffCompareConfig)
    battery: BatteryConfig = field(default_factory=BatteryConfig)
    influxdb: InfluxDBConfig = field(default_factory=InfluxDBConfig)
    prometheus: PrometheusConfig = field(default_factory=PrometheusConfig)
    api: ApiConfig = field(default_factory=ApiConfig)
    advisor: AdvisorConfig = field(default_factory=AdvisorConfig)
    gamification: GamificationConfig = field(default_factory=GamificationConfig)
    multi_location: MultiLocationConfig = field(default_factory=MultiLocationConfig)
    device_control: DeviceControlConfig = field(default_factory=DeviceControlConfig)


def default_config_path(project_root: Optional[Path] = None) -> Path:
    if project_root is None:
        project_root = Path.cwd()
    return project_root / "config.json"


def _coerce_int(x: Any, default: int) -> int:
    try:
        return int(x)
    except Exception:
        return default


def _coerce_float(x: Any, default: float) -> float:
    try:
        return float(x)
    except Exception:
        return default


def _load_json(path: Path) -> Dict[str, Any]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("config.json must contain a JSON object")
    return raw


def _migrate_legacy(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Migrate legacy config formats to the current schema.

    Supported legacy shapes:
    - {"names": {"left": "Haus", ...}, "ips": {"left": "1.2.3.4", ...}}
    """
    if "devices" in raw and isinstance(raw.get("devices"), list):
        return raw

    names = raw.get("names")
    ips = raw.get("ips")
    if isinstance(names, dict) and isinstance(ips, dict) and ("left" in names or "right" in names):
        left_name = str(names.get("left", "Shelly 1"))
        right_name = str(names.get("right", "Shelly 2"))
        left_host = str(ips.get("left", "127.0.0.1"))
        right_host = str(ips.get("right", "127.0.0.1"))
        raw = dict(raw)
        raw["devices"] = [
            {"key": "shelly1", "name": left_name, "host": left_host, "em_id": 0},
            {"key": "shelly2", "name": right_name, "host": right_host, "em_id": 0},
        ]
        raw.pop("names", None)
        raw.pop("ips", None)
        return raw

    return raw


def _resolve_device_name(name: str, lang: str) -> str:
    """Translate a device name that is itself a translation key.

    Only ``a.b.c``-shaped names with no spaces are looked up, and only when the
    lookup actually finds something — a real device called "Keller" or one a
    user named "Pool 2.0" is returned untouched.
    """
    try:
        from shelly_analyzer.i18n import resolve_name
        return resolve_name(lang, name)
    except Exception:
        return name


def load_config(path: Optional[Path] = None) -> AppConfig:
    path = Path(path) if path else default_config_path()
    if not path.exists():
        # First run: create a minimal config without sample devices.
        # This avoids confusing 'Haus/Server' defaults and prevents noisy
        # startup logs about missing CSVs.
        cfg = AppConfig(devices=[])
        save_config(cfg, path)
        return cfg

    raw_original = _load_json(path)
    log_redact.remember(raw_original)
    raw = _migrate_legacy(raw_original)

    # Read the UI language up front: the device loop below needs it, and the
    # full ``ui`` block is not parsed until much further down.
    _ui_early = raw.get("ui") if isinstance(raw.get("ui"), dict) else {}
    _cfg_lang = str(_ui_early.get("language", UiConfig.language) or "en")

    devices_raw = raw.get("devices")
    if not isinstance(devices_raw, list):
        raise ValueError("config.json: 'devices' must be a list")
    # Allow empty device lists so the app can start in a 'first run' setup mode.

    devices: List[DeviceConfig] = []
    for i, d in enumerate(devices_raw):
        if not isinstance(d, dict):
            raise ValueError(f"config.json: devices[{i}] must be an object")
        key = str(d.get("key", f"shelly{i+1}"))
        # Demo devices are written with a translation key as their name so the
        # generated house is labelled in the user's language.  Resolve it here,
        # once, so every consumer downstream sees a real name — and so the next
        # config save migrates the key away for good.
        name = _resolve_device_name(str(d.get("name", key)), _cfg_lang)
        host = str(d.get("host", "127.0.0.1"))
        em_id = _coerce_int(d.get("em_id", 0), 0)
        kind = str(d.get("kind", "em") or "em").strip().lower()
        if kind not in {"em", "switch", "unknown"}:
            kind = "em"
        gen = _coerce_int(d.get("gen", 0), 0)
        model = str(d.get("model", "") or "")
        _phases_default = 3 if kind == "em" else 1
        phases = _coerce_int(d.get("phases", _phases_default), _phases_default)
        if kind != "em" and phases <= 1:
            phases = 1
        supports_emdata = bool(d.get("supports_emdata", True if kind == "em" else False))
        username = str(d.get("username", "admin") or "admin")
        password = str(d.get("password", "") or "")
        history_raw = d.get("compensation_history", []) or []
        history_entries: List[CompensationEntry] = []
        if isinstance(history_raw, list):
            for h in history_raw:
                if not isinstance(h, dict):
                    continue
                try:
                    eff_ts = _coerce_int(h.get("effective_from_ts", 0), 0)
                    pct = _coerce_float(h.get("percent", 0.0), 0.0)
                except Exception:
                    continue
                if eff_ts <= 0:
                    continue
                history_entries.append(CompensationEntry(
                    effective_from_ts=eff_ts,
                    percent=pct,
                    note=str(h.get("note", "") or "")[:200],
                    meter_kwh=_coerce_float(h.get("meter_kwh", 0.0), 0.0),
                    raw_kwh=_coerce_float(h.get("raw_kwh", 0.0), 0.0),
                ))
        history_entries.sort(key=lambda e: e.effective_from_ts)
        devices.append(
            DeviceConfig(
                key=key,
                name=name,
                host=host,
                em_id=em_id,
                kind=kind,
                gen=gen,
                model=model,
                phases=phases,
                supports_emdata=supports_emdata,
                username=username,
                password=password,
                compensation_percent=_coerce_float(d.get("compensation_percent", 0.0), 0.0),
                compensation_history=tuple(history_entries),
                parent=str(d.get("parent", "") or "").strip(),
                deduct_from_parent=bool(d.get("deduct_from_parent", False)),
                subtract_from_parent_display=bool(d.get("subtract_from_parent_display", False)),
            )
        )

    # Main meters (Hauptzähler/Zwischenzähler) — optional, empty in legacy configs.
    main_meters: List[MainMeter] = []
    mm_raw = raw.get("main_meters", [])
    if isinstance(mm_raw, list):
        seen_mm: set = set()
        for m in mm_raw:
            if not isinstance(m, dict):
                continue
            mid = str(m.get("id", "") or "").strip()
            if not mid or mid in seen_mm:
                continue
            seen_mm.add(mid)
            rd_raw = m.get("readings", []) or []
            readings = []
            if isinstance(rd_raw, list):
                for r in rd_raw:
                    if not isinstance(r, dict):
                        continue
                    ts = _coerce_int(r.get("ts", 0), 0)
                    if ts <= 0:
                        continue
                    readings.append(MeterReading(
                        ts=ts,
                        kwh=_coerce_float(r.get("kwh", 0.0), 0.0),
                        export_kwh=_coerce_float(r.get("export_kwh", 0.0), 0.0),
                    ))
            readings.sort(key=lambda r: r.ts)
            main_meters.append(MainMeter(
                id=mid,
                name=str(m.get("name", "") or "").strip(),
                serial=str(m.get("serial", "") or "").strip(),
                readings=tuple(readings),
            ))

    dwn = raw.get("download", {}) if isinstance(raw.get("download"), dict) else {}
    download = DownloadConfig(
        chunk_seconds=_coerce_int(dwn.get("chunk_seconds", DownloadConfig.chunk_seconds), DownloadConfig.chunk_seconds),
        overlap_seconds=_coerce_int(dwn.get("overlap_seconds", DownloadConfig.overlap_seconds), DownloadConfig.overlap_seconds),
        timeout_seconds=_coerce_float(dwn.get("timeout_seconds", DownloadConfig.timeout_seconds), DownloadConfig.timeout_seconds),
        retries=_coerce_int(dwn.get("retries", DownloadConfig.retries), DownloadConfig.retries),
        backoff_base_seconds=_coerce_float(dwn.get("backoff_base_seconds", DownloadConfig.backoff_base_seconds), DownloadConfig.backoff_base_seconds),
    )

    pack = raw.get("csv_pack", {}) if isinstance(raw.get("csv_pack"), dict) else {}
    csv_pack = CsvPackConfig(
        threshold_count=_coerce_int(pack.get("threshold_count", CsvPackConfig.threshold_count), CsvPackConfig.threshold_count),
        max_megabytes=_coerce_int(pack.get("max_megabytes", CsvPackConfig.max_megabytes), CsvPackConfig.max_megabytes),
        remove_merged=bool(pack.get("remove_merged", CsvPackConfig.remove_merged)),
    )

    def _parse_widget_profiles(raw_list):
        profiles: List[WidgetProfile] = []
        if not isinstance(raw_list, list):
            return profiles
        for p in raw_list:
            if not isinstance(p, dict):
                continue
            pid = str(p.get("profile_id", "") or "").strip()
            pname = str(p.get("name", "") or "").strip()
            if not pid:
                pid = pname.lower().replace(" ", "_").replace("/", "_") if pname else f"profile_{len(profiles) + 1}"
            if not pname:
                pname = pid.replace("_", " ").title()
            profiles.append(WidgetProfile(
                profile_id=pid,
                name=pname,
                show_power=bool(p.get("show_power", True)),
                show_today=bool(p.get("show_today", True)),
                show_month=bool(p.get("show_month", True)),
                show_forecast=bool(p.get("show_forecast", True)),
                show_spot_price=bool(p.get("show_spot_price", True)),
                show_spot_chart=bool(p.get("show_spot_chart", True)),
                show_co2=bool(p.get("show_co2", True)),
                show_co2_chart=bool(p.get("show_co2_chart", True)),
                show_devices=bool(p.get("show_devices", True)),
                show_power_chart=bool(p.get("show_power_chart", False)),
                show_daily_chart=bool(p.get("show_daily_chart", False)),
                show_hourly_chart=bool(p.get("show_hourly_chart", False)),
                devices=str(p.get("devices", "") or ""),
                refresh_minutes=max(1, _coerce_int(p.get("refresh_minutes", 5), 5)),
            ))
        return profiles

    ui_raw = raw.get("ui", {}) if isinstance(raw.get("ui"), dict) else {}
    ui = UiConfig(
        live_poll_seconds=_coerce_float(ui_raw.get("live_poll_seconds", UiConfig.live_poll_seconds), UiConfig.live_poll_seconds),
        plot_redraw_seconds=_coerce_float(ui_raw.get("plot_redraw_seconds", UiConfig.plot_redraw_seconds), UiConfig.plot_redraw_seconds),
        language=str(ui_raw.get("language", UiConfig.language)),
        theme=str(ui_raw.get("theme", UiConfig.theme) or "auto"),
        skin=("classic" if str(ui_raw.get("skin", UiConfig.skin) or "").strip().lower() == "classic"
              else UiConfig.skin),
        live_retention_minutes=_coerce_int(ui_raw.get("live_retention_minutes", UiConfig.live_retention_minutes), UiConfig.live_retention_minutes),
        live_window_minutes=_coerce_int(ui_raw.get("live_window_minutes", UiConfig.live_window_minutes), UiConfig.live_window_minutes),
        export_directory=str(ui_raw.get("export_directory", UiConfig.export_directory) or ""),
        live_web_enabled=bool(ui_raw.get("live_web_enabled", UiConfig.live_web_enabled)),
        live_web_port=_coerce_int(ui_raw.get("live_web_port", UiConfig.live_web_port), UiConfig.live_web_port),
        live_web_refresh_seconds=_coerce_float(ui_raw.get("live_web_refresh_seconds", UiConfig.live_web_refresh_seconds), UiConfig.live_web_refresh_seconds),
        live_web_ssl_mode=str(ui_raw.get("live_web_ssl_mode", UiConfig.live_web_ssl_mode) or "auto"),
        live_web_ssl_cert=str(ui_raw.get("live_web_ssl_cert", UiConfig.live_web_ssl_cert) or ""),
        live_web_ssl_key=str(ui_raw.get("live_web_ssl_key", UiConfig.live_web_ssl_key) or ""),
        live_web_ssl_auto_renew=bool(ui_raw.get("live_web_ssl_auto_renew", UiConfig.live_web_ssl_auto_renew)),
        live_web_ssl_renew_days=_coerce_int(ui_raw.get("live_web_ssl_renew_days", UiConfig.live_web_ssl_renew_days), UiConfig.live_web_ssl_renew_days),
        widget_domain=str(ui_raw.get("widget_domain", UiConfig.widget_domain) or ""),
        widget_devices=str(ui_raw.get("widget_devices", UiConfig.widget_devices) or ""),
        widget_profiles=_parse_widget_profiles(ui_raw.get("widget_profiles", [])),
        live_web_token=str(ui_raw.get("live_web_token", UiConfig.live_web_token) or ""),
        live_smoothing_enabled=bool(ui_raw.get("live_smoothing_enabled", UiConfig.live_smoothing_enabled)),
        live_smoothing_seconds=_coerce_int(ui_raw.get("live_smoothing_seconds", UiConfig.live_smoothing_seconds), UiConfig.live_smoothing_seconds),
        device_page_index=_coerce_int(ui_raw.get("device_page_index", UiConfig.device_page_index), UiConfig.device_page_index),
        selected_view_type=str(ui_raw.get("selected_view_type", UiConfig.selected_view_type) or "page"),
        selected_view_group=str(ui_raw.get("selected_view_group", UiConfig.selected_view_group) or ""),
        autosync_enabled=bool(ui_raw.get("autosync_enabled", UiConfig.autosync_enabled)),
        autosync_interval_hours=_coerce_int(ui_raw.get("autosync_interval_hours", UiConfig.autosync_interval_hours), UiConfig.autosync_interval_hours),
        autosync_interval_minutes=_coerce_int(ui_raw.get("autosync_interval_minutes", UiConfig.autosync_interval_minutes), UiConfig.autosync_interval_minutes),
        autosync_mode=str(ui_raw.get("autosync_mode", UiConfig.autosync_mode)),
        telegram_enabled=bool(ui_raw.get("telegram_enabled", UiConfig.telegram_enabled)),
        telegram_bot_token=str(ui_raw.get("telegram_bot_token", UiConfig.telegram_bot_token) or ""),
        telegram_chat_id=str(ui_raw.get("telegram_chat_id", UiConfig.telegram_chat_id) or ""),
        telegram_verify_ssl=bool(ui_raw.get("telegram_verify_ssl", UiConfig.telegram_verify_ssl)),
        telegram_detail_level=str(ui_raw.get("telegram_detail_level", UiConfig.telegram_detail_level) or UiConfig.telegram_detail_level),
        telegram_alarm_plots_enabled=bool(ui_raw.get("telegram_alarm_plots_enabled", UiConfig.telegram_alarm_plots_enabled)),
        telegram_daily_summary_enabled=bool(ui_raw.get("telegram_daily_summary_enabled", UiConfig.telegram_daily_summary_enabled)),
        telegram_daily_summary_time=str(ui_raw.get("telegram_daily_summary_time", UiConfig.telegram_daily_summary_time) or UiConfig.telegram_daily_summary_time),
        telegram_monthly_summary_enabled=bool(ui_raw.get("telegram_monthly_summary_enabled", UiConfig.telegram_monthly_summary_enabled)),
        telegram_monthly_summary_time=str(ui_raw.get("telegram_monthly_summary_time", UiConfig.telegram_monthly_summary_time) or UiConfig.telegram_monthly_summary_time),
        telegram_summary_load_w=_coerce_float(ui_raw.get("telegram_summary_load_w", UiConfig.telegram_summary_load_w), UiConfig.telegram_summary_load_w),
        telegram_daily_summary_last_sent=str(ui_raw.get("telegram_daily_summary_last_sent", UiConfig.telegram_daily_summary_last_sent) or ""),
        telegram_monthly_summary_last_sent=str(ui_raw.get("telegram_monthly_summary_last_sent", UiConfig.telegram_monthly_summary_last_sent) or ""),
        webhook_enabled=bool(ui_raw.get("webhook_enabled", UiConfig.webhook_enabled)),
        webhook_url=str(ui_raw.get("webhook_url", UiConfig.webhook_url) or ""),
        webhook_custom_headers=str(ui_raw.get("webhook_custom_headers", UiConfig.webhook_custom_headers) or ""),
        webhook_alarm_enabled=bool(ui_raw.get("webhook_alarm_enabled", UiConfig.webhook_alarm_enabled)),
        webhook_daily_summary_enabled=bool(ui_raw.get("webhook_daily_summary_enabled", UiConfig.webhook_daily_summary_enabled)),
        webhook_monthly_summary_enabled=bool(ui_raw.get("webhook_monthly_summary_enabled", UiConfig.webhook_monthly_summary_enabled)),
        email_enabled=bool(ui_raw.get("email_enabled", UiConfig.email_enabled)),
        email_smtp_server=str(ui_raw.get("email_smtp_server", UiConfig.email_smtp_server) or ""),
        email_smtp_port=_coerce_int(ui_raw.get("email_smtp_port", UiConfig.email_smtp_port), UiConfig.email_smtp_port),
        email_smtp_user=str(ui_raw.get("email_smtp_user", UiConfig.email_smtp_user) or ""),
        email_smtp_password=str(ui_raw.get("email_smtp_password", UiConfig.email_smtp_password) or ""),
        email_from_address=str(ui_raw.get("email_from_address", UiConfig.email_from_address) or ""),
        email_use_tls=bool(ui_raw.get("email_use_tls", UiConfig.email_use_tls)),
        email_recipients=str(ui_raw.get("email_recipients", UiConfig.email_recipients) or ""),
        email_alarm_enabled=bool(ui_raw.get("email_alarm_enabled", UiConfig.email_alarm_enabled)),
        email_daily_summary_enabled=bool(ui_raw.get("email_daily_summary_enabled", UiConfig.email_daily_summary_enabled)),
        email_monthly_summary_enabled=bool(ui_raw.get("email_monthly_summary_enabled", UiConfig.email_monthly_summary_enabled)),
        email_daily_summary_time=str(ui_raw.get("email_daily_summary_time", UiConfig.email_daily_summary_time) or UiConfig.email_daily_summary_time),
        email_monthly_summary_time=str(ui_raw.get("email_monthly_summary_time", UiConfig.email_monthly_summary_time) or UiConfig.email_monthly_summary_time),
        email_monthly_invoice_enabled=bool(ui_raw.get("email_monthly_invoice_enabled", UiConfig.email_monthly_invoice_enabled)),
        live_daynight_mode=str(ui_raw.get("live_daynight_mode", UiConfig.live_daynight_mode) or UiConfig.live_daynight_mode),
        live_day_start=str(ui_raw.get("live_day_start", UiConfig.live_day_start) or UiConfig.live_day_start),
        live_night_start=str(ui_raw.get("live_night_start", UiConfig.live_night_start) or UiConfig.live_night_start),
        plot_theme_mode=str(ui_raw.get("plot_theme_mode", UiConfig.plot_theme_mode) or UiConfig.plot_theme_mode),
    )

    updates_raw = raw.get("updates", {}) if isinstance(raw.get("updates"), dict) else {}
    updates = UpdatesConfig(
        repo=str(updates_raw.get("repo", UpdatesConfig.repo)),
        check_on_start=bool(updates_raw.get("check_on_start", UpdatesConfig.check_on_start)),
        auto_install=bool(updates_raw.get("auto_install", UpdatesConfig.auto_install)),
    )

    demo_raw = raw.get('demo', {}) if isinstance(raw.get('demo'), dict) else {}
    demo = DemoConfig(
        enabled=bool(demo_raw.get('enabled', False)),
        seed=_coerce_int(demo_raw.get('seed', DemoConfig.seed), DemoConfig.seed),
        scenario=str(demo_raw.get('scenario', DemoConfig.scenario) or DemoConfig.scenario),
    )


    def _parse_base_fee_split(raw_split: Any) -> BaseFeeSplitConfig:
        if not isinstance(raw_split, dict):
            return BaseFeeSplitConfig()
        mode = str(raw_split.get("mode", "off") or "off").lower()
        if mode not in ("off", "manual", "by_kwh"):
            mode = "off"
        shares_raw = raw_split.get("manual_shares") or {}
        pairs: List[tuple] = []
        if isinstance(shares_raw, dict):
            for k, v in shares_raw.items():
                try:
                    pairs.append((str(k), float(v)))
                except (TypeError, ValueError):
                    continue
        elif isinstance(shares_raw, list):
            for item in shares_raw:
                if isinstance(item, (list, tuple)) and len(item) == 2:
                    try:
                        pairs.append((str(item[0]), float(item[1])))
                    except (TypeError, ValueError):
                        continue
        return BaseFeeSplitConfig(mode=mode, manual_shares=tuple(pairs))

    pricing_raw = raw.get("pricing", {}) if isinstance(raw.get("pricing"), dict) else {}
    pricing = PricingConfig(
        base_fee_eur_per_year=_coerce_float(pricing_raw.get("base_fee_eur_per_year", PricingConfig.base_fee_eur_per_year), PricingConfig.base_fee_eur_per_year),
        base_fee_includes_vat=bool(pricing_raw.get("base_fee_includes_vat", PricingConfig.base_fee_includes_vat)),
        electricity_price_eur_per_kwh=_coerce_float(
            pricing_raw.get("electricity_price_eur_per_kwh", PricingConfig.electricity_price_eur_per_kwh),
            PricingConfig.electricity_price_eur_per_kwh,
        ),
        price_includes_vat=bool(pricing_raw.get("price_includes_vat", PricingConfig.price_includes_vat)),
        vat_enabled=bool(pricing_raw.get("vat_enabled", PricingConfig.vat_enabled)),
        vat_rate_percent=_coerce_float(pricing_raw.get("vat_rate_percent", PricingConfig.vat_rate_percent), PricingConfig.vat_rate_percent),
        co2_intensity_g_per_kwh=_coerce_float(pricing_raw.get("co2_intensity_g_per_kwh", PricingConfig.co2_intensity_g_per_kwh), PricingConfig.co2_intensity_g_per_kwh),
        tariff_schedule=[
            TariffPeriod(
                start_date=str(tp.get("start_date", "") or ""),
                electricity_price_eur_per_kwh=_coerce_float(
                    tp.get("electricity_price_eur_per_kwh", PricingConfig.electricity_price_eur_per_kwh),
                    PricingConfig.electricity_price_eur_per_kwh),
                base_fee_eur_per_year=_coerce_float(
                    tp.get("base_fee_eur_per_year", PricingConfig.base_fee_eur_per_year),
                    PricingConfig.base_fee_eur_per_year),
            )
            for tp in (pricing_raw.get("tariff_schedule") or [])
            if isinstance(tp, dict)
        ],
        base_fee_split=_parse_base_fee_split(pricing_raw.get("base_fee_split")),
    )

    def _party_from_raw(obj: Any, defaults: BillingParty) -> BillingParty:
        if not isinstance(obj, dict):
            return defaults
        # The settings page edits ONE textarea, `address`; the model stores
        # `address_lines`. The JSON the page merges into carries both, because
        # the dump derives `address` from the lines. So after any save the
        # object holds the NEW `address` next to the OLD `address_lines` —
        # and reading the list first meant the typed text was silently thrown
        # away and the previous address came back ("die verschwindet immer").
        # Whenever an `address` string is present it is therefore the one the
        # user last saw and edited, and it wins. This round-trips exactly:
        # the dump joins the lines with "\n" and this splits on "\n" again.
        if isinstance(obj.get("address"), str):
            lines = [ln.strip() for ln in obj["address"].split("\n") if ln.strip()]
        else:
            lines = obj.get("address_lines")
            if not isinstance(lines, list):
                lines = defaults.address_lines
        return BillingParty(
            name=str(obj.get("name", defaults.name)),
            address_lines=[str(x) for x in lines],
            vat_id=str(obj.get("vat_id", defaults.vat_id)),
            email=str(obj.get("email", defaults.email)),
            phone=str(obj.get("phone", defaults.phone)),
            iban=str(obj.get("iban", defaults.iban)),
            bic=str(obj.get("bic", defaults.bic)),
        )

    billing_raw = raw.get("billing", {}) if isinstance(raw.get("billing"), dict) else {}
    billing = BillingConfig(
        issuer=_party_from_raw(billing_raw.get("issuer"), BillingConfig().issuer),
        customer=_party_from_raw(billing_raw.get("customer"), BillingConfig().customer),
        invoice_prefix=str(billing_raw.get("invoice_prefix", BillingConfig.invoice_prefix)),
        payment_terms_days=_coerce_int(billing_raw.get("payment_terms_days", BillingConfig.payment_terms_days), BillingConfig.payment_terms_days),
        invoice_logo_path=str(billing_raw.get("invoice_logo_path", "") or ""),
    )

    alerts: List[AlertRule] = []
    alerts_raw = raw.get("alerts", [])
    if isinstance(alerts_raw, list):
        for i, a in enumerate(alerts_raw):
            if not isinstance(a, dict):
                continue
            rid = str(a.get("rule_id", a.get("id", f"rule{i+1}")) or f"rule{i+1}")
            metric = str(a.get("metric", "W") or "W").strip().upper()
            if metric in {"COSPHI", "COSΦ", "COS PHI", "COS_PHI"}:
                metric = "COSPHI"
            op = str(a.get("op", ">") or ">").strip()
            if op not in {">", "<", ">=", "<=", "=", "==", "=>", "=<"}:
                op = ">"
            alerts.append(
                AlertRule(
                    rule_id=rid,
                    enabled=bool(a.get("enabled", True)),
                    device_key=str(a.get("device_key", a.get("device", "*")) or "*").strip() or "*",
                    metric=metric,
                    op=op,
                    threshold=_coerce_float(a.get("threshold", 0.0), 0.0),
                    duration_seconds=_coerce_int(a.get("duration_seconds", a.get("duration", 10)), 10),
                    cooldown_seconds=_coerce_int(a.get("cooldown_seconds", a.get("cooldown", 120)), 120),
                    action_popup=bool(a.get("action_popup", a.get("popup", True))),
                    action_beep=bool(a.get("action_beep", a.get("beep", True))),
                    action_telegram=bool(a.get("action_telegram", a.get("telegram", False))),
                    action_webhook=bool(a.get("action_webhook", False)),
                    action_email=bool(a.get("action_email", False)),
                    message=str(a.get("message", "") or ""),
                )
            )

    solar_raw = raw.get("solar", {}) if isinstance(raw.get("solar"), dict) else {}
    solar = SolarConfig(
        enabled=bool(solar_raw.get("enabled", SolarConfig.enabled)),
        pv_meter_device_key=str(solar_raw.get("pv_meter_device_key", SolarConfig.pv_meter_device_key) or ""),
        grid_meter_device_key=str(solar_raw.get("grid_meter_device_key", SolarConfig.grid_meter_device_key) or ""),
        grid_display_device_key=str(solar_raw.get("grid_display_device_key", SolarConfig.grid_display_device_key) or ""),
        pv_production_device_key=str(solar_raw.get("pv_production_device_key", SolarConfig.pv_production_device_key) or ""),
        battery_device_key=str(solar_raw.get("battery_device_key", SolarConfig.battery_device_key) or ""),
        feed_in_tariff_eur_per_kwh=_coerce_float(
            solar_raw.get("feed_in_tariff_eur_per_kwh", SolarConfig.feed_in_tariff_eur_per_kwh),
            SolarConfig.feed_in_tariff_eur_per_kwh,
        ),
        feed_in_schedule=[
            FeedInPeriod(
                start_date=str(fp.get("start_date", "") or ""),
                feed_in_tariff_eur_per_kwh=_coerce_float(
                    fp.get("feed_in_tariff_eur_per_kwh", SolarConfig.feed_in_tariff_eur_per_kwh),
                    SolarConfig.feed_in_tariff_eur_per_kwh),
            )
            for fp in (solar_raw.get("feed_in_schedule") or [])
            if isinstance(fp, dict)
        ],
        kw_peak=_coerce_float(solar_raw.get("kw_peak", SolarConfig.kw_peak), SolarConfig.kw_peak),
        battery_kwh=_coerce_float(solar_raw.get("battery_kwh", SolarConfig.battery_kwh), SolarConfig.battery_kwh),
        co2_production_kg_per_kwp=_coerce_float(
            solar_raw.get("co2_production_kg_per_kwp", SolarConfig.co2_production_kg_per_kwp),
            SolarConfig.co2_production_kg_per_kwp,
        ),
        pv_embodied_g_per_kwh=_coerce_float(
            solar_raw.get("pv_embodied_g_per_kwh", SolarConfig.pv_embodied_g_per_kwh),
            SolarConfig.pv_embodied_g_per_kwh,
        ),
        battery_embodied_g_per_kwh=_coerce_float(
            solar_raw.get("battery_embodied_g_per_kwh", SolarConfig.battery_embodied_g_per_kwh),
            SolarConfig.battery_embodied_g_per_kwh,
        ),
        battery_manufacturing_g_per_kwh=_coerce_float(
            solar_raw.get("battery_manufacturing_g_per_kwh", SolarConfig.battery_manufacturing_g_per_kwh),
            SolarConfig.battery_manufacturing_g_per_kwh,
        ),
        battery_feeds_tenants=bool(solar_raw.get("battery_feeds_tenants", SolarConfig.battery_feeds_tenants)),
        investment_eur=_coerce_float(solar_raw.get("investment_eur", SolarConfig.investment_eur), SolarConfig.investment_eur),
        installation_year=_coerce_int(solar_raw.get("installation_year", SolarConfig.installation_year), SolarConfig.installation_year),
        degradation_pct=_coerce_float(solar_raw.get("degradation_pct", SolarConfig.degradation_pct), SolarConfig.degradation_pct),
    )

    tou_raw = raw.get("tou", {}) if isinstance(raw.get("tou"), dict) else {}
    _default_tou_rates = TouConfig().rates
    tou_rates_raw = tou_raw.get("rates", None)
    if isinstance(tou_rates_raw, list) and tou_rates_raw:
        tou_rates: List[TouRate] = []
        for r in tou_rates_raw:
            if not isinstance(r, dict):
                continue
            tou_rates.append(TouRate(
                name=str(r.get("name", "HT") or "HT"),
                price_eur_per_kwh=_coerce_float(r.get("price_eur_per_kwh", 0.35), 0.35),
                start_hour=_coerce_int(r.get("start_hour", 6), 6),
                end_hour=_coerce_int(r.get("end_hour", 22), 22),
                weekdays_only=bool(r.get("weekdays_only", False)),
            ))
        if not tou_rates:
            tou_rates = list(_default_tou_rates)
    else:
        tou_rates = list(_default_tou_rates)
    tou = TouConfig(
        enabled=bool(tou_raw.get("enabled", False)),
        rates=tou_rates,
        urdb_rate=str(tou_raw.get("urdb_rate", "") or "").strip(),
        urdb_api_key=str(tou_raw.get("urdb_api_key", "") or "").strip(),
        urdb_location=str(tou_raw.get("urdb_location", "") or "").strip(),
    )

    anomaly_raw = raw.get("anomaly", {}) if isinstance(raw.get("anomaly"), dict) else {}
    anomaly = AnomalyConfig(
        enabled=bool(anomaly_raw.get("enabled", AnomalyConfig.enabled)),
        sigma_threshold=_coerce_float(anomaly_raw.get("sigma_threshold", AnomalyConfig.sigma_threshold), AnomalyConfig.sigma_threshold),
        min_deviation_kwh=_coerce_float(anomaly_raw.get("min_deviation_kwh", AnomalyConfig.min_deviation_kwh), AnomalyConfig.min_deviation_kwh),
        window_days=_coerce_int(anomaly_raw.get("window_days", AnomalyConfig.window_days), AnomalyConfig.window_days),
        check_unusual_daily=bool(anomaly_raw.get("check_unusual_daily", AnomalyConfig.check_unusual_daily)),
        check_night_consumption=bool(anomaly_raw.get("check_night_consumption", AnomalyConfig.check_night_consumption)),
        check_power_peak_time=bool(anomaly_raw.get("check_power_peak_time", AnomalyConfig.check_power_peak_time)),
        action_telegram=bool(anomaly_raw.get("action_telegram", AnomalyConfig.action_telegram)),
        action_webhook=bool(anomaly_raw.get("action_webhook", AnomalyConfig.action_webhook)),
        action_email=bool(anomaly_raw.get("action_email", AnomalyConfig.action_email)),
        auto_interval_minutes=_coerce_int(anomaly_raw.get("auto_interval_minutes", AnomalyConfig.auto_interval_minutes), AnomalyConfig.auto_interval_minutes),
        max_history=_coerce_int(anomaly_raw.get("max_history", AnomalyConfig.max_history), AnomalyConfig.max_history),
    )

    co2_raw = raw.get("co2", {}) if isinstance(raw.get("co2"), dict) else {}
    co2 = Co2Config(
        enabled=bool(co2_raw.get("enabled", Co2Config.enabled)),
        entso_e_api_token=str(co2_raw.get("entso_e_api_token", Co2Config.entso_e_api_token) or ""),
        electricity_maps_api_key=str(co2_raw.get("electricity_maps_api_key", Co2Config.electricity_maps_api_key) or ""),
        bidding_zone=str(co2_raw.get("bidding_zone", Co2Config.bidding_zone) or "DE_LU"),
        fetch_interval_hours=_coerce_int(co2_raw.get("fetch_interval_hours", Co2Config.fetch_interval_hours), Co2Config.fetch_interval_hours),
        backfill_days=_coerce_int(co2_raw.get("backfill_days", Co2Config.backfill_days), Co2Config.backfill_days),
        show_green_dirty_hours=bool(co2_raw.get("show_green_dirty_hours", Co2Config.show_green_dirty_hours)),
        green_threshold_g_per_kwh=_coerce_float(co2_raw.get("green_threshold_g_per_kwh", Co2Config.green_threshold_g_per_kwh), Co2Config.green_threshold_g_per_kwh),
        dirty_threshold_g_per_kwh=_coerce_float(co2_raw.get("dirty_threshold_g_per_kwh", Co2Config.dirty_threshold_g_per_kwh), Co2Config.dirty_threshold_g_per_kwh),
        cross_border_flows=bool(co2_raw.get("cross_border_flows", Co2Config.cross_border_flows)),
    )

    spot_raw = raw.get("spot_price", {}) if isinstance(raw.get("spot_price"), dict) else {}
    # Migrate legacy single markup_ct_per_kwh: if breakdown fields are absent but markup exists, distribute
    _legacy_markup = _coerce_float(spot_raw.get("markup_ct_per_kwh", 0.0), 0.0)
    _has_breakdown = any(k in spot_raw for k in ("grid_fee_ct", "electricity_tax_ct", "supplier_margin_ct"))
    spot_price = SpotPriceConfig(
        enabled=bool(spot_raw.get("enabled", SpotPriceConfig.enabled)),
        primary_api=str(spot_raw.get("primary_api", SpotPriceConfig.primary_api) or "energy_charts"),
        bidding_zone=str(spot_raw.get("bidding_zone", SpotPriceConfig.bidding_zone) or "DE-LU"),
        eia_api_key=str(spot_raw.get("eia_api_key", SpotPriceConfig.eia_api_key) or ""),
        fetch_interval_hours=_coerce_int(spot_raw.get("fetch_interval_hours", SpotPriceConfig.fetch_interval_hours), SpotPriceConfig.fetch_interval_hours),
        grid_fee_ct=_coerce_float(spot_raw.get("grid_fee_ct", SpotPriceConfig.grid_fee_ct if _has_breakdown else (max(0, _legacy_markup - 7.5) if _legacy_markup > 0 else SpotPriceConfig.grid_fee_ct)), SpotPriceConfig.grid_fee_ct),
        electricity_tax_ct=_coerce_float(spot_raw.get("electricity_tax_ct", SpotPriceConfig.electricity_tax_ct), SpotPriceConfig.electricity_tax_ct),
        concession_fee_ct=_coerce_float(spot_raw.get("concession_fee_ct", SpotPriceConfig.concession_fee_ct), SpotPriceConfig.concession_fee_ct),
        kwk_surcharge_ct=_coerce_float(spot_raw.get("kwk_surcharge_ct", SpotPriceConfig.kwk_surcharge_ct), SpotPriceConfig.kwk_surcharge_ct),
        sec19_surcharge_ct=_coerce_float(spot_raw.get("sec19_surcharge_ct", SpotPriceConfig.sec19_surcharge_ct), SpotPriceConfig.sec19_surcharge_ct),
        offshore_surcharge_ct=_coerce_float(spot_raw.get("offshore_surcharge_ct", SpotPriceConfig.offshore_surcharge_ct), SpotPriceConfig.offshore_surcharge_ct),
        supplier_margin_ct=_coerce_float(spot_raw.get("supplier_margin_ct", SpotPriceConfig.supplier_margin_ct), SpotPriceConfig.supplier_margin_ct),
        markup_ct_per_kwh=_legacy_markup,
        include_vat=bool(spot_raw.get("include_vat", SpotPriceConfig.include_vat)),
        show_as_comparison=bool(spot_raw.get("show_as_comparison", SpotPriceConfig.show_as_comparison)),
        tariff_type=str(spot_raw.get("tariff_type", SpotPriceConfig.tariff_type) or "fixed"),
        price_resolution=("hour" if str(spot_raw.get("price_resolution", SpotPriceConfig.price_resolution) or "15min").lower() in ("hour", "hourly", "1h", "60min") else "15min"),
    )

    forecast_raw = raw.get("forecast", {}) if isinstance(raw.get("forecast"), dict) else {}
    forecast = ForecastConfig(
        enabled=bool(forecast_raw.get("enabled", ForecastConfig.enabled)),
        horizon_days=_coerce_int(forecast_raw.get("horizon_days", ForecastConfig.horizon_days), ForecastConfig.horizon_days),
        history_days=_coerce_int(forecast_raw.get("history_days", ForecastConfig.history_days), ForecastConfig.history_days),
    )

    pvsrc_raw = raw.get("pv_source", {}) if isinstance(raw.get("pv_source"), dict) else {}
    pv_source = PvSourceConfig(
        enabled=bool(pvsrc_raw.get("enabled", PvSourceConfig.enabled)),
        source_type=(str(pvsrc_raw.get("source_type", PvSourceConfig.source_type) or "").lower()
                     if str(pvsrc_raw.get("source_type", PvSourceConfig.source_type) or "").lower()
                        in ("mqtt", "modbus", "http", "homeassistant")
                     else "homeassistant"),
        preset_id=str(pvsrc_raw.get("preset_id", PvSourceConfig.preset_id) or ""),
        ha_base_url=str(pvsrc_raw.get("ha_base_url", PvSourceConfig.ha_base_url) or ""),
        ha_token=str(pvsrc_raw.get("ha_token", PvSourceConfig.ha_token) or ""),
        ha_verify_ssl=bool(pvsrc_raw.get("ha_verify_ssl", PvSourceConfig.ha_verify_ssl)),
        pv_power_entity=str(pvsrc_raw.get("pv_power_entity", PvSourceConfig.pv_power_entity) or ""),
        battery_power_entity=str(pvsrc_raw.get("battery_power_entity", PvSourceConfig.battery_power_entity) or ""),
        battery_soc_entity=str(pvsrc_raw.get("battery_soc_entity", PvSourceConfig.battery_soc_entity) or ""),
        grid_power_entity=str(pvsrc_raw.get("grid_power_entity", PvSourceConfig.grid_power_entity) or ""),
        house_power_entity=str(pvsrc_raw.get("house_power_entity", PvSourceConfig.house_power_entity) or ""),
        pv_energy_today_entity=str(pvsrc_raw.get("pv_energy_today_entity", PvSourceConfig.pv_energy_today_entity) or ""),
        pv_energy_total_entity=str(pvsrc_raw.get("pv_energy_total_entity", PvSourceConfig.pv_energy_total_entity) or ""),
        grid_import_energy_entity=str(pvsrc_raw.get("grid_import_energy_entity", PvSourceConfig.grid_import_energy_entity) or ""),
        grid_export_energy_entity=str(pvsrc_raw.get("grid_export_energy_entity", PvSourceConfig.grid_export_energy_entity) or ""),
        battery_charge_energy_entity=str(pvsrc_raw.get("battery_charge_energy_entity", PvSourceConfig.battery_charge_energy_entity) or ""),
        battery_discharge_energy_entity=str(pvsrc_raw.get("battery_discharge_energy_entity", PvSourceConfig.battery_discharge_energy_entity) or ""),
        mqtt_pv_power_topic=str(pvsrc_raw.get("mqtt_pv_power_topic", PvSourceConfig.mqtt_pv_power_topic) or ""),
        mqtt_battery_power_topic=str(pvsrc_raw.get("mqtt_battery_power_topic", PvSourceConfig.mqtt_battery_power_topic) or ""),
        mqtt_battery_soc_topic=str(pvsrc_raw.get("mqtt_battery_soc_topic", PvSourceConfig.mqtt_battery_soc_topic) or ""),
        mqtt_grid_power_topic=str(pvsrc_raw.get("mqtt_grid_power_topic", PvSourceConfig.mqtt_grid_power_topic) or ""),
        mqtt_house_power_topic=str(pvsrc_raw.get("mqtt_house_power_topic", PvSourceConfig.mqtt_house_power_topic) or ""),
        mqtt_json_path=str(pvsrc_raw.get("mqtt_json_path", PvSourceConfig.mqtt_json_path) or ""),
        battery_power_sign=("discharge_positive" if str(pvsrc_raw.get("battery_power_sign", PvSourceConfig.battery_power_sign) or "").lower() == "discharge_positive" else "charge_positive"),
        grid_power_sign=("export_positive" if str(pvsrc_raw.get("grid_power_sign", PvSourceConfig.grid_power_sign) or "").lower() == "export_positive" else "import_positive"),
        poll_interval_seconds=_coerce_int(pvsrc_raw.get("poll_interval_seconds", PvSourceConfig.poll_interval_seconds), PvSourceConfig.poll_interval_seconds),
        modbus_host=str(pvsrc_raw.get("modbus_host", PvSourceConfig.modbus_host) or ""),
        modbus_port=_coerce_int(pvsrc_raw.get("modbus_port", PvSourceConfig.modbus_port), PvSourceConfig.modbus_port),
        modbus_unit_id=_coerce_int(pvsrc_raw.get("modbus_unit_id", PvSourceConfig.modbus_unit_id), PvSourceConfig.modbus_unit_id),
        modbus_register_map=(str(pvsrc_raw.get("modbus_register_map", PvSourceConfig.modbus_register_map) or "sunspec").lower()
                             if str(pvsrc_raw.get("modbus_register_map", PvSourceConfig.modbus_register_map) or "").lower() in ("sunspec", "huawei")
                             else "sunspec"),
        http_kind=str(pvsrc_raw.get("http_kind", PvSourceConfig.http_kind) or "fronius_solar_api"),
        http_base_url=str(pvsrc_raw.get("http_base_url", PvSourceConfig.http_base_url) or ""),
        http_api_key=str(pvsrc_raw.get("http_api_key", PvSourceConfig.http_api_key) or ""),
        http_site_id=str(pvsrc_raw.get("http_site_id", PvSourceConfig.http_site_id) or ""),
    )

    weather_raw = raw.get("weather", {}) if isinstance(raw.get("weather"), dict) else {}
    _w_key = str(weather_raw.get("api_key", WeatherConfig.api_key) or "")
    _w_src_raw = weather_raw.get("source")
    if _w_src_raw is None:
        # Configs from before 17.11.0 had no source: whoever set a key was on
        # OpenWeatherMap and stays there; everyone else gets the keyless default.
        _w_src = "openweathermap" if _w_key.strip() else "open_meteo"
    else:
        _w_src = str(_w_src_raw or "").strip().lower()
        if _w_src not in WEATHER_SOURCES:
            _w_src = "open_meteo"
    weather = WeatherConfig(
        enabled=bool(weather_raw.get("enabled", WeatherConfig.enabled)),
        source=_w_src,
        api_key=_w_key,
        city=str(weather_raw.get("city", WeatherConfig.city) or ""),
        lat=_coerce_float(weather_raw.get("lat", WeatherConfig.lat), WeatherConfig.lat),
        lon=_coerce_float(weather_raw.get("lon", WeatherConfig.lon), WeatherConfig.lon),
        fetch_interval_minutes=_coerce_int(weather_raw.get("fetch_interval_minutes", WeatherConfig.fetch_interval_minutes), WeatherConfig.fetch_interval_minutes),
    )

    mqtt_raw = raw.get("mqtt", {}) if isinstance(raw.get("mqtt"), dict) else {}
    mqtt_cfg = MqttConfig(
        enabled=bool(mqtt_raw.get("enabled", MqttConfig.enabled)),
        broker=str(mqtt_raw.get("broker", MqttConfig.broker) or "127.0.0.1"),
        port=_coerce_int(mqtt_raw.get("port", MqttConfig.port), MqttConfig.port),
        username=str(mqtt_raw.get("username", MqttConfig.username) or ""),
        password=str(mqtt_raw.get("password", MqttConfig.password) or ""),
        topic_prefix=str(mqtt_raw.get("topic_prefix", MqttConfig.topic_prefix) or "shelly_analyzer"),
        ha_discovery=bool(mqtt_raw.get("ha_discovery", MqttConfig.ha_discovery)),
        ha_discovery_prefix=str(mqtt_raw.get("ha_discovery_prefix", MqttConfig.ha_discovery_prefix) or "homeassistant"),
        publish_interval_seconds=_coerce_float(mqtt_raw.get("publish_interval_seconds", MqttConfig.publish_interval_seconds), MqttConfig.publish_interval_seconds),
        use_tls=bool(mqtt_raw.get("use_tls", MqttConfig.use_tls)),
    )

    tenant_raw = raw.get("tenant", {}) if isinstance(raw.get("tenant"), dict) else {}
    tenant_tenants: List[TenantDef] = []
    for t in (tenant_raw.get("tenants", []) if isinstance(tenant_raw.get("tenants"), list) else []):
        if not isinstance(t, dict):
            continue
        dkeys = t.get("device_keys", [])
        if not isinstance(dkeys, list):
            dkeys = []
        tenant_tenants.append(TenantDef(
            tenant_id=str(t.get("tenant_id", "") or ""),
            name=str(t.get("name", "") or ""),
            device_keys=[str(k) for k in dkeys],
            unit=str(t.get("unit", "") or ""),
            persons=_coerce_int(t.get("persons", 1), 1),
            move_in=str(t.get("move_in", "") or ""),
            move_out=str(t.get("move_out", "") or ""),
            address=str(t.get("address", "") or ""),
            phone=str(t.get("phone", "") or ""),
            email=str(t.get("email", "") or ""),
            vat_id=str(t.get("vat_id", "") or ""),
        ))
    common_keys = tenant_raw.get("common_device_keys", [])
    if not isinstance(common_keys, list):
        common_keys = []
    tenant = TenantConfig(
        enabled=bool(tenant_raw.get("enabled", TenantConfig.enabled)),
        tenants=tenant_tenants,
        common_device_keys=[str(k) for k in common_keys],
        billing_period_months=_coerce_int(tenant_raw.get("billing_period_months", TenantConfig.billing_period_months), TenantConfig.billing_period_months),
    )

    groups: List[DeviceGroup] = []
    groups_raw = raw.get("groups", [])
    if isinstance(groups_raw, list):
        for g in groups_raw:
            if not isinstance(g, dict):
                continue
            gname = str(g.get("name", "") or "").strip()
            if not gname:
                continue
            gkeys = g.get("device_keys", [])
            if not isinstance(gkeys, list):
                gkeys = []
            groups.append(DeviceGroup(
                name=gname,
                device_keys=[str(k) for k in gkeys if k],
            ))

    schedules: List[DeviceSchedule] = []
    schedules_raw = raw.get("schedules", [])
    if isinstance(schedules_raw, list):
        for s in schedules_raw:
            if not isinstance(s, dict):
                continue
            sid = str(s.get("schedule_id", "") or "").strip()
            if not sid:
                continue
            wdays_raw = s.get("weekdays", [0, 1, 2, 3, 4, 5, 6])
            if not isinstance(wdays_raw, list):
                wdays_raw = [0, 1, 2, 3, 4, 5, 6]
            schedules.append(DeviceSchedule(
                schedule_id=sid,
                device_key=str(s.get("device_key", "") or "").strip(),
                name=str(s.get("name", "") or "").strip(),
                time_on=str(s.get("time_on", "06:00") or "06:00"),
                time_off=str(s.get("time_off", "07:00") or "07:00"),
                weekdays=[int(x) for x in wdays_raw if isinstance(x, (int, float))],
                enabled=bool(s.get("enabled", True)),
                switch_id=_coerce_int(s.get("switch_id", 0), 0),
                shelly_id_on=_coerce_int(s.get("shelly_id_on", -1), -1),
                shelly_id_off=_coerce_int(s.get("shelly_id_off", -1), -1),
            ))

    # ── New feature configs ──────────────────────────────────────────────
    ss_raw = raw.get("smart_schedule", {}) if isinstance(raw.get("smart_schedule"), dict) else {}
    auto_rules: List[AutoScheduleRule] = []
    for r in (ss_raw.get("auto_rules", []) if isinstance(ss_raw.get("auto_rules"), list) else []):
        if not isinstance(r, dict):
            continue
        wd_raw = r.get("weekdays", [0, 1, 2, 3, 4, 5, 6])
        if not isinstance(wd_raw, list):
            wd_raw = [0, 1, 2, 3, 4, 5, 6]
        wd = [int(x) for x in wd_raw if isinstance(x, (int, float)) and 0 <= int(x) <= 6]
        auto_rules.append(AutoScheduleRule(
            rule_id=str(r.get("rule_id", "") or ""),
            name=str(r.get("name", "") or ""),
            enabled=bool(r.get("enabled", False)),
            dry_run=bool(r.get("dry_run", True)),
            device_key=str(r.get("device_key", "") or ""),
            switch_id=_coerce_int(r.get("switch_id", 0), 0),
            duration_hours=_coerce_float(r.get("duration_hours", 3.0), 3.0),
            earliest_hour=max(0, min(23, _coerce_int(r.get("earliest_hour", 0), 0))),
            latest_hour=max(1, min(24, _coerce_int(r.get("latest_hour", 24), 24))),
            weekdays=wd or [0, 1, 2, 3, 4, 5, 6],
            max_price_ct=_coerce_float(r.get("max_price_ct", -999.0), -999.0),
            max_runs_per_day=max(1, _coerce_int(r.get("max_runs_per_day", 1), 1)),
        ))
    smart_schedule = SmartScheduleConfig(
        enabled=bool(ss_raw.get("enabled", False)),
        default_duration_hours=_coerce_float(ss_raw.get("default_duration_hours", 3.0), 3.0),
        auto_schedule_enabled=bool(ss_raw.get("auto_schedule_enabled", False)),
        auto_rules=auto_rules,
    )

    pvs_raw = raw.get("pv_surplus", {}) if isinstance(raw.get("pv_surplus"), dict) else {}
    pvs_consumers: List[PvSurplusConsumer] = []
    for c in (pvs_raw.get("consumers", []) if isinstance(pvs_raw.get("consumers"), list) else []):
        if isinstance(c, dict):
            pvs_consumers.append(PvSurplusConsumer(
                device_key=str(c.get("device_key", "") or ""),
                switch_id=_coerce_int(c.get("switch_id", 0), 0),
                priority=_coerce_int(c.get("priority", 1), 1),
                min_power_w=_coerce_float(c.get("min_power_w", 500.0), 500.0),
                name=str(c.get("name", "") or ""),
            ))
    pv_surplus = PvSurplusConfig(
        enabled=bool(pvs_raw.get("enabled", False)),
        on_threshold_w=_coerce_float(pvs_raw.get("on_threshold_w", 500.0), 500.0),
        off_threshold_w=_coerce_float(pvs_raw.get("off_threshold_w", 200.0), 200.0),
        debounce_seconds=_coerce_int(pvs_raw.get("debounce_seconds", 30), 30),
        consumers=pvs_consumers,
    )

    evc_raw = raw.get("ev_charging", {}) if isinstance(raw.get("ev_charging"), dict) else {}
    ev_charging = EvChargingConfig(
        enabled=bool(evc_raw.get("enabled", False)),
        wallbox_device_key=str(evc_raw.get("wallbox_device_key", "") or ""),
        detection_threshold_w=_coerce_float(evc_raw.get("detection_threshold_w", 1500.0), 1500.0),
        min_session_minutes=_coerce_int(evc_raw.get("min_session_minutes", 5), 5),
        max_gap_minutes=_coerce_int(evc_raw.get("max_gap_minutes", 15), 15),
        group_sessions=bool(evc_raw.get("group_sessions", True)),
        group_gap_minutes=_coerce_int(evc_raw.get("group_gap_minutes", 240), 240),
        group_surplus_floor_w=_coerce_float(evc_raw.get("group_surplus_floor_w", 0.0), 0.0),
        cost_source_mode=(str(evc_raw.get("cost_source_mode", "auto") or "auto").strip().lower()
                          if str(evc_raw.get("cost_source_mode", "auto") or "auto").strip().lower()
                          in ("auto", "split", "flat") else "auto"),
        solar_cost_model=(str(evc_raw.get("solar_cost_model", "free") or "free").strip().lower()
                          if str(evc_raw.get("solar_cost_model", "free") or "free").strip().lower()
                          in ("free", "feed_in", "full") else "free"),
        link_enabled=bool(evc_raw.get("link_enabled", False)),
        link_token=str(evc_raw.get("link_token", "") or "").strip(),
        link_settle_minutes=max(0, _coerce_int(evc_raw.get("link_settle_minutes", 20), 20)),
    )

    tc_raw = raw.get("tariff_compare", {}) if isinstance(raw.get("tariff_compare"), dict) else {}
    tc_tariffs: List[TariffTemplate] = []
    for tt in (tc_raw.get("custom_tariffs", []) if isinstance(tc_raw.get("custom_tariffs"), list) else []):
        if isinstance(tt, dict):
            tc_tariffs.append(TariffTemplate(
                name=str(tt.get("name", "") or ""),
                provider=str(tt.get("provider", "") or ""),
                tariff_type=str(tt.get("tariff_type", "fixed") or "fixed"),
                price_eur_per_kwh=_coerce_float(tt.get("price_eur_per_kwh", 0.30), 0.30),
                base_fee_eur_per_year=_coerce_float(tt.get("base_fee_eur_per_year", 100.0), 100.0),
                ht_price=_coerce_float(tt.get("ht_price", 0.35), 0.35),
                nt_price=_coerce_float(tt.get("nt_price", 0.22), 0.22),
                ht_start=_coerce_int(tt.get("ht_start", 6), 6),
                ht_end=_coerce_int(tt.get("ht_end", 22), 22),
                spot_markup_ct=_coerce_float(tt.get("spot_markup_ct", 15.0), 15.0),
            ))
    tariff_compare = TariffCompareConfig(
        enabled=bool(tc_raw.get("enabled", False)),
        custom_tariffs=tc_tariffs,
    )

    bat_raw = raw.get("battery", {}) if isinstance(raw.get("battery"), dict) else {}
    battery_cfg = BatteryConfig(
        enabled=bool(bat_raw.get("enabled", False)),
        device_key=str(bat_raw.get("device_key", "") or ""),
        capacity_kwh=_coerce_float(bat_raw.get("capacity_kwh", 10.0), 10.0),
        max_charge_rate_kw=_coerce_float(bat_raw.get("max_charge_rate_kw", 5.0), 5.0),
        max_discharge_rate_kw=_coerce_float(bat_raw.get("max_discharge_rate_kw", 5.0), 5.0),
        efficiency_pct=_coerce_float(bat_raw.get("efficiency_pct", 95.0), 95.0),
    )

    idb_raw = raw.get("influxdb", {}) if isinstance(raw.get("influxdb"), dict) else {}
    influxdb_cfg = InfluxDBConfig(
        enabled=bool(idb_raw.get("enabled", False)),
        url=str(idb_raw.get("url", "http://127.0.0.1:8086") or "http://127.0.0.1:8086"),
        token=str(idb_raw.get("token", "") or ""),
        org=str(idb_raw.get("org", "") or ""),
        bucket=str(idb_raw.get("bucket", "shelly") or "shelly"),
        measurement=str(idb_raw.get("measurement", "energy") or "energy"),
        push_interval_seconds=_coerce_int(idb_raw.get("push_interval_seconds", 60), 60),
        version=_coerce_int(idb_raw.get("version", 2), 2),
    )

    prom_raw = raw.get("prometheus", {}) if isinstance(raw.get("prometheus"), dict) else {}
    prometheus_cfg = PrometheusConfig(
        enabled=bool(prom_raw.get("enabled", False)),
        port=_coerce_int(prom_raw.get("port", 9090), 9090),
        path=str(prom_raw.get("path", "/metrics") or "/metrics"),
    )

    api_raw = raw.get("api", {}) if isinstance(raw.get("api"), dict) else {}
    api_cfg = ApiConfig(
        enabled=bool(api_raw.get("enabled", False)),
        api_key=str(api_raw.get("api_key", "") or ""),
        cors_allowed_origins=str(api_raw.get("cors_allowed_origins", "*") or "*"),
        rate_limit_per_minute=_coerce_int(api_raw.get("rate_limit_per_minute", 60), 60),
    )

    adv_raw = raw.get("advisor", {}) if isinstance(raw.get("advisor"), dict) else {}
    advisor_cfg = AdvisorConfig(
        enabled=bool(adv_raw.get("enabled", False)),
        use_llm=bool(adv_raw.get("use_llm", False)),
        llm_provider=str(adv_raw.get("llm_provider", "ollama") or "ollama"),
        llm_model=str(adv_raw.get("llm_model", "llama3") or "llama3"),
        ollama_url=str(adv_raw.get("ollama_url", "http://127.0.0.1:11434") or "http://127.0.0.1:11434"),
        openai_api_key=str(adv_raw.get("openai_api_key", "") or ""),
        anthropic_api_key=str(adv_raw.get("anthropic_api_key", "") or ""),
    )

    gam_raw = raw.get("gamification", {}) if isinstance(raw.get("gamification"), dict) else {}
    gamification_cfg = GamificationConfig(
        enabled=bool(gam_raw.get("enabled", False)),
        weekly_goal_kwh=_coerce_float(gam_raw.get("weekly_goal_kwh", 0.0), 0.0),
        monthly_goal_kwh=_coerce_float(gam_raw.get("monthly_goal_kwh", 0.0), 0.0),
    )

    ml_raw = raw.get("multi_location", {}) if isinstance(raw.get("multi_location"), dict) else {}
    ml_locations: List[LocationDef] = []
    for loc in (ml_raw.get("locations", []) if isinstance(ml_raw.get("locations"), list) else []):
        if isinstance(loc, dict):
            lkeys = loc.get("device_keys", [])
            if not isinstance(lkeys, list):
                lkeys = []
            ml_locations.append(LocationDef(
                location_id=str(loc.get("location_id", "") or ""),
                name=str(loc.get("name", "") or ""),
                device_keys=[str(k) for k in lkeys],
                db_file=str(loc.get("db_file", "") or ""),
            ))
    multi_location_cfg = MultiLocationConfig(
        enabled=bool(ml_raw.get("enabled", False)),
        locations=ml_locations,
        active_location_id=str(ml_raw.get("active_location_id", "") or ""),
    )

    dc_raw = raw.get("device_control", {}) if isinstance(raw.get("device_control"), dict) else {}
    dc_rooms: List[ControlRoom] = []
    for rm in (dc_raw.get("rooms", []) if isinstance(dc_raw.get("rooms"), list) else []):
        if isinstance(rm, dict):
            rkeys = rm.get("device_keys", [])
            if not isinstance(rkeys, list):
                rkeys = []
            rname = str(rm.get("name", "") or "")
            rid = str(rm.get("room_id", "") or "")
            if not rid and rname:
                rid = rname.lower().replace(" ", "_").replace("/", "_")
            if not rid:
                rid = f"room_{len(dc_rooms) + 1}"
            dc_rooms.append(ControlRoom(
                room_id=rid,
                name=rname,
                icon=str(rm.get("icon", "") or ""),
                device_keys=[str(k) for k in rkeys],
            ))
    device_control_cfg = DeviceControlConfig(
        enabled=bool(dc_raw.get("enabled", False)),
        rooms=dc_rooms,
    )

    cfg = AppConfig(
        version=str(raw.get("version", __version__)),
        devices=devices,
        main_meters=main_meters,
        download=download,
        csv_pack=csv_pack,
        ui=ui,
        updates=updates,
        demo=demo,
        pricing=pricing,
        billing=billing,
        alerts=alerts,
        solar=solar,
        pv_source=pv_source,
        tou=tou,
        anomaly=anomaly,
        co2=co2,
        spot_price=spot_price,
        forecast=forecast,
        weather=weather,
        mqtt=mqtt_cfg,
        tenant=tenant,
        groups=groups,
        schedules=schedules,
        smart_schedule=smart_schedule,
        pv_surplus=pv_surplus,
        ev_charging=ev_charging,
        tariff_compare=tariff_compare,
        battery=battery_cfg,
        influxdb=influxdb_cfg,
        prometheus=prometheus_cfg,
        api=api_cfg,
        advisor=advisor_cfg,
        gamification=gamification_cfg,
        multi_location=multi_location_cfg,
        device_control=device_control_cfg,
    )

    # Write back migrated schema (and missing blocks) if needed
    needs_writeback = False
    if "devices" not in raw_original:
        needs_writeback = True
    if "pricing" not in raw_original:
        needs_writeback = True
    if "billing" not in raw_original:
        needs_writeback = True
    if "ui" in raw_original and isinstance(raw_original.get("ui"), dict):
        # Might miss new autosync fields
        if "autosync_enabled" not in raw_original["ui"]:
            needs_writeback = True
        if "live_smoothing_enabled" not in raw_original["ui"]:
            needs_writeback = True
        if "live_smoothing_seconds" not in raw_original["ui"]:
            needs_writeback = True
    if "pricing" in raw_original and isinstance(raw_original.get("pricing"), dict):
        if "vat_rate_percent" not in raw_original["pricing"]:
            needs_writeback = True
        if "base_fee_eur_per_year" not in raw_original["pricing"]:
            needs_writeback = True

    if "anomaly" not in raw_original:
        needs_writeback = True

    if needs_writeback:
        save_config(cfg, path)

    return cfg


def reconcile_meter_child_scalars(cfg: "AppConfig") -> "tuple[AppConfig, bool]":
    """Heal the legacy ``compensation_percent`` scalar of every main-meter child.

    A device attached to a main meter (``parent`` == a ``main_meters`` id) is
    calibrated *exclusively* from that meter's reading log — its scalar and
    history are fully derived by ``_recompute_meter_from_readings``. The write
    path keeps the scalar mirroring the latest history entry (0 when empty), but
    a config saved by an older build could carry a stale scalar with no backing
    history: e.g. a user deleted the reading that produced a −67 % grid factor, the
    history correctly went empty, yet the scalar lingered at −67 % — corrupting
    both the calibration display AND the actual data (the scalar is pushed as the
    pre-history compensation fallback, so it factored every 'Netz' sample).

    Reconcile each meter child's scalar to the percent of its newest history
    entry, or 0.0 when it has none. Standalone devices (no meter parent) are left
    untouched — they may be calibrated purely via the scalar (``/api/compensation
    /set``) with no history, which is legitimate. Returns (cfg, changed)."""
    from dataclasses import replace as _replace

    meter_ids = {str(getattr(m, "id", "") or "")
                 for m in (getattr(cfg, "main_meters", None) or [])}
    if not meter_ids:
        return cfg, False
    changed = False
    new_devices = list(cfg.devices)
    for i, d in enumerate(new_devices):
        if str(getattr(d, "parent", "") or "") not in meter_ids:
            continue
        hist = sorted((getattr(d, "compensation_history", ()) or ()),
                      key=lambda e: int(getattr(e, "effective_from_ts", 0) or 0))
        want = float(getattr(hist[-1], "percent", 0.0) or 0.0) if hist else 0.0
        have = float(getattr(d, "compensation_percent", 0.0) or 0.0)
        if abs(want - have) > 1e-9:
            new_devices[i] = _replace(d, compensation_percent=want)
            changed = True
    if not changed:
        return cfg, False
    return _replace(cfg, devices=new_devices), True


# One lock for every read-change-write of the configuration in this process.
# Hold it from reading ``state.cfg`` until the new config is saved and active:
# two saves at the same moment would otherwise both start from the old state and
# the second one would silently undo the first. Re-entrant, so a function that
# holds it may call another one that takes it.
CONFIG_LOCK = threading.RLock()


def write_config_text(path: Path, text: str, check: Optional[Callable[[Path], Any]] = None) -> None:
    """Replace the config file in one step: a crash, a full disk or a reader in
    between sees the old file or the new one, never half of one.

    *check* gets the finished temporary file; when it raises, the old file stays.
    The file holds passwords: only its owner may read it, stricter permissions
    stay, and the owner stays the same when the app runs as root. Where the file
    cannot be replaced (a single file mounted into a container) it is written in
    place."""
    path = Path(os.path.realpath(path))
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        old: Optional[os.stat_result] = path.stat()
    except OSError:
        old = None
    mode = ((stat.S_IMODE(old.st_mode) & 0o600) or 0o600) if old else 0o600
    try:
        with CONFIG_LOCK:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(text)
                fh.flush()
                os.fsync(fh.fileno())
            if check is not None:
                check(tmp)
            if old and os.name == "posix" and os.geteuid() == 0:
                try:
                    os.chown(tmp, old.st_uid, old.st_gid)
                except OSError:
                    pass
            try:
                os.chmod(tmp, mode)
            except OSError:
                pass
            try:
                os.replace(tmp, path)
            except OSError:
                path.write_text(tmp.read_text(encoding="utf-8"), encoding="utf-8")
            owner_only(path)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


def save_config(cfg: AppConfig, path: Optional[Path] = None) -> Path:
    path = Path(path) if path else default_config_path()
    data = config_to_dict(cfg)
    log_redact.remember(data)
    write_config_text(path, json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    return path


def config_to_dict(cfg: AppConfig) -> Dict[str, Any]:
    """The configuration as the JSON object that is stored in ``config.json``."""
    return {
        "version": cfg.version,
        "devices": [
            {
                "key": d.key,
                "name": d.name,
                "host": d.host,
                "em_id": d.em_id,
                "kind": getattr(d, "kind", "em"),
                "gen": getattr(d, "gen", 0),
                "model": getattr(d, "model", ""),
                "phases": getattr(d, "phases", 3),
                "supports_emdata": getattr(d, "supports_emdata", True),
                "username": getattr(d, "username", "admin") or "admin",
                "password": getattr(d, "password", "") or "",
                "compensation_percent": float(getattr(d, "compensation_percent", 0.0) or 0.0),
                "compensation_history": [
                    {
                        "effective_from_ts": int(getattr(h, "effective_from_ts", 0) or 0),
                        "percent": float(getattr(h, "percent", 0.0) or 0.0),
                        "note": str(getattr(h, "note", "") or ""),
                        "meter_kwh": float(getattr(h, "meter_kwh", 0.0) or 0.0),
                        "raw_kwh": float(getattr(h, "raw_kwh", 0.0) or 0.0),
                    }
                    for h in (getattr(d, "compensation_history", ()) or ())
                ],
                "parent": getattr(d, "parent", "") or "",
                "deduct_from_parent": bool(getattr(d, "deduct_from_parent", False)),
                "subtract_from_parent_display": bool(getattr(d, "subtract_from_parent_display", False)),
            }
            for d in cfg.devices
        ],
        "main_meters": [
            {
                "id": m.id, "name": m.name, "serial": m.serial,
                "readings": [
                    {"ts": int(getattr(r, "ts", 0) or 0),
                     "kwh": float(getattr(r, "kwh", 0.0) or 0.0),
                     "export_kwh": float(getattr(r, "export_kwh", 0.0) or 0.0)}
                    for r in (getattr(m, "readings", ()) or ())
                ],
            }
            for m in getattr(cfg, "main_meters", []) or []
        ],
        "download": {
            "chunk_seconds": cfg.download.chunk_seconds,
            "overlap_seconds": cfg.download.overlap_seconds,
            "timeout_seconds": cfg.download.timeout_seconds,
            "retries": cfg.download.retries,
            "backoff_base_seconds": cfg.download.backoff_base_seconds,
        },
        "csv_pack": {
            "threshold_count": cfg.csv_pack.threshold_count,
            "max_megabytes": cfg.csv_pack.max_megabytes,
            "remove_merged": cfg.csv_pack.remove_merged,
        },
        "ui": {
            "live_poll_seconds": cfg.ui.live_poll_seconds,
            "plot_redraw_seconds": cfg.ui.plot_redraw_seconds,
            "language": getattr(cfg.ui, "language", "de"),
            "theme": getattr(cfg.ui, "theme", "auto"),
            "skin": getattr(cfg.ui, "skin", "aurora"),
            "live_window_minutes": cfg.ui.live_window_minutes,
            "live_retention_minutes": getattr(cfg.ui, "live_retention_minutes", 120),
            "device_page_index": getattr(cfg.ui, "device_page_index", 0),
            "selected_view_type": getattr(cfg.ui, "selected_view_type", "page"),
            "selected_view_group": getattr(cfg.ui, "selected_view_group", ""),
            "autosync_enabled": cfg.ui.autosync_enabled,
            "autosync_interval_hours": cfg.ui.autosync_interval_hours,
            "autosync_interval_minutes": cfg.ui.autosync_interval_minutes,
            "autosync_mode": cfg.ui.autosync_mode,
            "export_directory": getattr(cfg.ui, "export_directory", ""),
            "live_web_enabled": cfg.ui.live_web_enabled,
            "live_web_port": cfg.ui.live_web_port,
            "live_web_refresh_seconds": cfg.ui.live_web_refresh_seconds,
            "live_web_ssl_mode": getattr(cfg.ui, "live_web_ssl_mode", "auto"),
            "live_web_ssl_cert": getattr(cfg.ui, "live_web_ssl_cert", ""),
            "live_web_ssl_key": getattr(cfg.ui, "live_web_ssl_key", ""),
            "live_web_ssl_auto_renew": getattr(cfg.ui, "live_web_ssl_auto_renew", True),
            "live_web_ssl_renew_days": getattr(cfg.ui, "live_web_ssl_renew_days", 30),
            "widget_domain": getattr(cfg.ui, "widget_domain", ""),
            "widget_devices": getattr(cfg.ui, "widget_devices", ""),
            "widget_profiles": [
                {
                    "profile_id": wp.profile_id,
                    "name": wp.name,
                    "show_power": wp.show_power,
                    "show_today": wp.show_today,
                    "show_month": wp.show_month,
                    "show_forecast": wp.show_forecast,
                    "show_spot_price": wp.show_spot_price,
                    "show_spot_chart": wp.show_spot_chart,
                    "show_co2": wp.show_co2,
                    "show_co2_chart": wp.show_co2_chart,
                    "show_devices": wp.show_devices,
                    "show_power_chart": wp.show_power_chart,
                    "show_daily_chart": wp.show_daily_chart,
                    "show_hourly_chart": wp.show_hourly_chart,
                    "devices": wp.devices,
                    "refresh_minutes": wp.refresh_minutes,
                }
                for wp in (getattr(cfg.ui, "widget_profiles", []) or [])
            ],
            "live_web_token": cfg.ui.live_web_token,
            "live_smoothing_enabled": getattr(cfg.ui, "live_smoothing_enabled", False),
            "live_smoothing_seconds": getattr(cfg.ui, "live_smoothing_seconds", 10),
            "live_daynight_mode": getattr(cfg.ui, "live_daynight_mode", "all"),
            "live_day_start": getattr(cfg.ui, "live_day_start", "06:00"),
            "live_night_start": getattr(cfg.ui, "live_night_start", "22:00"),
            "telegram_enabled": getattr(cfg.ui, "telegram_enabled", False),
            "telegram_bot_token": getattr(cfg.ui, "telegram_bot_token", ""),
            "telegram_chat_id": getattr(cfg.ui, "telegram_chat_id", ""),
            "telegram_verify_ssl": bool(getattr(cfg.ui, "telegram_verify_ssl", True)),
            "telegram_detail_level": getattr(cfg.ui, "telegram_detail_level", "detailed"),
            "telegram_daily_summary_enabled": getattr(cfg.ui, "telegram_daily_summary_enabled", False),
            "telegram_daily_summary_time": getattr(cfg.ui, "telegram_daily_summary_time", "00:00"),
            "telegram_monthly_summary_enabled": getattr(cfg.ui, "telegram_monthly_summary_enabled", False),
            "telegram_monthly_summary_time": getattr(cfg.ui, "telegram_monthly_summary_time", "00:00"),
            "telegram_alarm_plots_enabled": getattr(cfg.ui, "telegram_alarm_plots_enabled", True),
            "telegram_summary_load_w": getattr(cfg.ui, "telegram_summary_load_w", UiConfig.telegram_summary_load_w),
            "telegram_daily_summary_last_sent": getattr(cfg.ui, "telegram_daily_summary_last_sent", ""),
            "telegram_monthly_summary_last_sent": getattr(cfg.ui, "telegram_monthly_summary_last_sent", ""),
            "webhook_enabled": bool(getattr(cfg.ui, "webhook_enabled", False)),
            "webhook_url": str(getattr(cfg.ui, "webhook_url", "") or ""),
            "webhook_custom_headers": str(getattr(cfg.ui, "webhook_custom_headers", "") or ""),
            "webhook_alarm_enabled": bool(getattr(cfg.ui, "webhook_alarm_enabled", True)),
            "webhook_daily_summary_enabled": bool(getattr(cfg.ui, "webhook_daily_summary_enabled", False)),
            "webhook_monthly_summary_enabled": bool(getattr(cfg.ui, "webhook_monthly_summary_enabled", False)),
            "email_enabled": bool(getattr(cfg.ui, "email_enabled", False)),
            "email_smtp_server": str(getattr(cfg.ui, "email_smtp_server", "") or ""),
            "email_smtp_port": int(getattr(cfg.ui, "email_smtp_port", 587)),
            "email_smtp_user": str(getattr(cfg.ui, "email_smtp_user", "") or ""),
            "email_smtp_password": str(getattr(cfg.ui, "email_smtp_password", "") or ""),
            "email_from_address": str(getattr(cfg.ui, "email_from_address", "") or ""),
            "email_use_tls": bool(getattr(cfg.ui, "email_use_tls", True)),
            "email_recipients": str(getattr(cfg.ui, "email_recipients", "") or ""),
            "email_alarm_enabled": bool(getattr(cfg.ui, "email_alarm_enabled", True)),
            "email_daily_summary_enabled": bool(getattr(cfg.ui, "email_daily_summary_enabled", False)),
            "email_monthly_summary_enabled": bool(getattr(cfg.ui, "email_monthly_summary_enabled", False)),
            "email_daily_summary_time": str(getattr(cfg.ui, "email_daily_summary_time", "00:00") or "00:00"),
            "email_monthly_summary_time": str(getattr(cfg.ui, "email_monthly_summary_time", "00:00") or "00:00"),
            "email_monthly_invoice_enabled": bool(getattr(cfg.ui, "email_monthly_invoice_enabled", False)),
            "plot_theme_mode": getattr(cfg.ui, "plot_theme_mode", UiConfig.plot_theme_mode),
        },
        "updates": {
            "repo": getattr(getattr(cfg, "updates", UpdatesConfig()), "repo", UpdatesConfig.repo),
            "check_on_start": bool(getattr(getattr(cfg, "updates", UpdatesConfig()), "check_on_start", True)),
            "auto_install": bool(getattr(getattr(cfg, "updates", UpdatesConfig()), "auto_install", False)),
        },

        "demo": {
            "enabled": bool(getattr(cfg.demo, "enabled", False)),
            "seed": int(getattr(cfg.demo, "seed", 1234)),
            "scenario": str(getattr(cfg.demo, "scenario", "household") or "household"),
        },

        "alerts": [
            {
                "rule_id": r.rule_id,
                "enabled": r.enabled,
                "device_key": r.device_key,
                "metric": r.metric,
                "op": r.op,
                "threshold": r.threshold,
                "duration_seconds": r.duration_seconds,
                "cooldown_seconds": r.cooldown_seconds,
                "action_popup": r.action_popup,
                "action_beep": r.action_beep,
                "action_telegram": getattr(r, "action_telegram", False),
                "action_webhook": getattr(r, "action_webhook", False),
                "action_email": getattr(r, "action_email", False),
                "message": r.message,
            }
            for r in (getattr(cfg, "alerts", []) or [])
        ],
        "solar": {
            "enabled": bool(getattr(cfg.solar, "enabled", False)),
            "pv_meter_device_key": str(getattr(cfg.solar, "pv_meter_device_key", "") or ""),
            "grid_meter_device_key": str(getattr(cfg.solar, "grid_meter_device_key", "") or ""),
            "grid_display_device_key": str(getattr(cfg.solar, "grid_display_device_key", "") or ""),
            "pv_production_device_key": str(getattr(cfg.solar, "pv_production_device_key", "") or ""),
            "battery_device_key": str(getattr(cfg.solar, "battery_device_key", "") or ""),
            "feed_in_tariff_eur_per_kwh": float(getattr(cfg.solar, "feed_in_tariff_eur_per_kwh", 0.082)),
            "feed_in_schedule": [
                {
                    "start_date": fp.start_date,
                    "feed_in_tariff_eur_per_kwh": float(fp.feed_in_tariff_eur_per_kwh),
                }
                for fp in (getattr(cfg.solar, "feed_in_schedule", []) or [])
            ],
            "kw_peak": float(getattr(cfg.solar, "kw_peak", 0.0)),
            "battery_kwh": float(getattr(cfg.solar, "battery_kwh", 0.0)),
            "co2_production_kg_per_kwp": float(getattr(cfg.solar, "co2_production_kg_per_kwp", 1000.0)),
            "pv_embodied_g_per_kwh": float(getattr(cfg.solar, "pv_embodied_g_per_kwh", 40.0)),
            "battery_embodied_g_per_kwh": float(getattr(cfg.solar, "battery_embodied_g_per_kwh", 60.0)),
            "battery_manufacturing_g_per_kwh": float(getattr(cfg.solar, "battery_manufacturing_g_per_kwh", 20.0)),
            "battery_feeds_tenants": bool(getattr(cfg.solar, "battery_feeds_tenants", False)),
            "investment_eur": float(getattr(cfg.solar, "investment_eur", 0.0)),
            "installation_year": int(getattr(cfg.solar, "installation_year", 0)),
            "degradation_pct": float(getattr(cfg.solar, "degradation_pct", 0.5)),
        },
        "pv_source": {
            "enabled": bool(getattr(cfg.pv_source, "enabled", False)),
            "source_type": str(getattr(cfg.pv_source, "source_type", "homeassistant") or "homeassistant"),
            "preset_id": str(getattr(cfg.pv_source, "preset_id", "") or ""),
            "ha_base_url": str(getattr(cfg.pv_source, "ha_base_url", "") or ""),
            "ha_token": str(getattr(cfg.pv_source, "ha_token", "") or ""),
            "ha_verify_ssl": bool(getattr(cfg.pv_source, "ha_verify_ssl", True)),
            "pv_power_entity": str(getattr(cfg.pv_source, "pv_power_entity", "") or ""),
            "battery_power_entity": str(getattr(cfg.pv_source, "battery_power_entity", "") or ""),
            "battery_soc_entity": str(getattr(cfg.pv_source, "battery_soc_entity", "") or ""),
            "grid_power_entity": str(getattr(cfg.pv_source, "grid_power_entity", "") or ""),
            "house_power_entity": str(getattr(cfg.pv_source, "house_power_entity", "") or ""),
            "pv_energy_today_entity": str(getattr(cfg.pv_source, "pv_energy_today_entity", "") or ""),
            "pv_energy_total_entity": str(getattr(cfg.pv_source, "pv_energy_total_entity", "") or ""),
            "grid_import_energy_entity": str(getattr(cfg.pv_source, "grid_import_energy_entity", "") or ""),
            "grid_export_energy_entity": str(getattr(cfg.pv_source, "grid_export_energy_entity", "") or ""),
            "battery_charge_energy_entity": str(getattr(cfg.pv_source, "battery_charge_energy_entity", "") or ""),
            "battery_discharge_energy_entity": str(getattr(cfg.pv_source, "battery_discharge_energy_entity", "") or ""),
            "mqtt_pv_power_topic": str(getattr(cfg.pv_source, "mqtt_pv_power_topic", "") or ""),
            "mqtt_battery_power_topic": str(getattr(cfg.pv_source, "mqtt_battery_power_topic", "") or ""),
            "mqtt_battery_soc_topic": str(getattr(cfg.pv_source, "mqtt_battery_soc_topic", "") or ""),
            "mqtt_grid_power_topic": str(getattr(cfg.pv_source, "mqtt_grid_power_topic", "") or ""),
            "mqtt_house_power_topic": str(getattr(cfg.pv_source, "mqtt_house_power_topic", "") or ""),
            "mqtt_json_path": str(getattr(cfg.pv_source, "mqtt_json_path", "") or ""),
            "battery_power_sign": str(getattr(cfg.pv_source, "battery_power_sign", "charge_positive") or "charge_positive"),
            "grid_power_sign": str(getattr(cfg.pv_source, "grid_power_sign", "import_positive") or "import_positive"),
            "poll_interval_seconds": int(getattr(cfg.pv_source, "poll_interval_seconds", 15)),
            "modbus_host": str(getattr(cfg.pv_source, "modbus_host", "") or ""),
            "modbus_port": int(getattr(cfg.pv_source, "modbus_port", 502)),
            "modbus_unit_id": int(getattr(cfg.pv_source, "modbus_unit_id", 1)),
            "modbus_register_map": str(getattr(cfg.pv_source, "modbus_register_map", "sunspec") or "sunspec"),
            "http_kind": str(getattr(cfg.pv_source, "http_kind", "fronius_solar_api") or "fronius_solar_api"),
            "http_base_url": str(getattr(cfg.pv_source, "http_base_url", "") or ""),
            "http_api_key": str(getattr(cfg.pv_source, "http_api_key", "") or ""),
            "http_site_id": str(getattr(cfg.pv_source, "http_site_id", "") or ""),
        },
        "pricing": {
            "electricity_price_eur_per_kwh": cfg.pricing.electricity_price_eur_per_kwh,
            "base_fee_eur_per_year": cfg.pricing.base_fee_eur_per_year,
            "base_fee_includes_vat": cfg.pricing.base_fee_includes_vat,
            "price_includes_vat": cfg.pricing.price_includes_vat,
            "vat_enabled": cfg.pricing.vat_enabled,
            "vat_rate_percent": cfg.pricing.vat_rate_percent,
            "co2_intensity_g_per_kwh": getattr(cfg.pricing, "co2_intensity_g_per_kwh", 380.0),
            "tariff_schedule": [
                {
                    "start_date": tp.start_date,
                    "electricity_price_eur_per_kwh": tp.electricity_price_eur_per_kwh,
                    "base_fee_eur_per_year": tp.base_fee_eur_per_year,
                }
                for tp in (cfg.pricing.tariff_schedule or [])
            ],
            "base_fee_split": {
                "mode": getattr(cfg.pricing.base_fee_split, "mode", "off"),
                "manual_shares": {
                    str(k): float(v)
                    for k, v in (getattr(cfg.pricing.base_fee_split, "manual_shares", ()) or ())
                },
            },
        },
        "tou": {
            "enabled": bool(getattr(cfg.tou, "enabled", False)),
            "rates": [
                {
                    "name": r.name,
                    "price_eur_per_kwh": r.price_eur_per_kwh,
                    "start_hour": r.start_hour,
                    "end_hour": r.end_hour,
                    "weekdays_only": r.weekdays_only,
                }
                for r in (getattr(cfg.tou, "rates", []) or [])
            ],
            "urdb_rate": str(getattr(cfg.tou, "urdb_rate", "") or ""),
            "urdb_api_key": str(getattr(cfg.tou, "urdb_api_key", "") or ""),
            "urdb_location": str(getattr(cfg.tou, "urdb_location", "") or ""),
        },
        "billing": {
            "issuer": {
                "name": cfg.billing.issuer.name,
                "address_lines": cfg.billing.issuer.address_lines,
                "address": "\n".join(cfg.billing.issuer.address_lines),
                "vat_id": cfg.billing.issuer.vat_id,
                "email": cfg.billing.issuer.email,
                "phone": cfg.billing.issuer.phone,
                "iban": cfg.billing.issuer.iban,
                "bic": cfg.billing.issuer.bic,
            },
            "customer": {
                "name": cfg.billing.customer.name,
                "address_lines": cfg.billing.customer.address_lines,
                "vat_id": cfg.billing.customer.vat_id,
                "email": cfg.billing.customer.email,
                "phone": cfg.billing.customer.phone,
                "iban": cfg.billing.customer.iban,
                "bic": cfg.billing.customer.bic,
            },
            "invoice_prefix": cfg.billing.invoice_prefix,
            "payment_terms_days": cfg.billing.payment_terms_days,
            "invoice_logo_path": cfg.billing.invoice_logo_path,
        },
        "groups": [
            {
                "name": g.name,
                "device_keys": list(g.device_keys),
            }
            for g in (getattr(cfg, "groups", []) or [])
        ],
        "schedules": [
            {
                "schedule_id": s.schedule_id,
                "device_key": s.device_key,
                "name": s.name,
                "time_on": s.time_on,
                "time_off": s.time_off,
                "weekdays": list(s.weekdays),
                "enabled": s.enabled,
                "switch_id": s.switch_id,
                "shelly_id_on": s.shelly_id_on,
                "shelly_id_off": s.shelly_id_off,
            }
            for s in (getattr(cfg, "schedules", []) or [])
        ],
        "anomaly": {
            "enabled": bool(getattr(cfg.anomaly, "enabled", False)),
            "sigma_threshold": float(getattr(cfg.anomaly, "sigma_threshold", 2.0)),
            "min_deviation_kwh": float(getattr(cfg.anomaly, "min_deviation_kwh", 0.1)),
            "window_days": int(getattr(cfg.anomaly, "window_days", 30)),
            "check_unusual_daily": bool(getattr(cfg.anomaly, "check_unusual_daily", True)),
            "check_night_consumption": bool(getattr(cfg.anomaly, "check_night_consumption", True)),
            "check_power_peak_time": bool(getattr(cfg.anomaly, "check_power_peak_time", True)),
            "action_telegram": bool(getattr(cfg.anomaly, "action_telegram", False)),
            "action_webhook": bool(getattr(cfg.anomaly, "action_webhook", False)),
            "action_email": bool(getattr(cfg.anomaly, "action_email", False)),
            "auto_interval_minutes": int(getattr(cfg.anomaly, "auto_interval_minutes", 15)),
            "max_history": int(getattr(cfg.anomaly, "max_history", 200)),
        },
        "co2": {
            "enabled": bool(getattr(cfg.co2, "enabled", False)),
            "entso_e_api_token": str(getattr(cfg.co2, "entso_e_api_token", "") or ""),
            "electricity_maps_api_key": str(getattr(cfg.co2, "electricity_maps_api_key", "") or ""),
            "bidding_zone": str(getattr(cfg.co2, "bidding_zone", "DE_LU") or "DE_LU"),
            "fetch_interval_hours": int(getattr(cfg.co2, "fetch_interval_hours", 1)),
            "backfill_days": int(getattr(cfg.co2, "backfill_days", 7)),
            "show_green_dirty_hours": bool(getattr(cfg.co2, "show_green_dirty_hours", True)),
            "green_threshold_g_per_kwh": float(getattr(cfg.co2, "green_threshold_g_per_kwh", 150.0)),
            "dirty_threshold_g_per_kwh": float(getattr(cfg.co2, "dirty_threshold_g_per_kwh", 400.0)),
            "cross_border_flows": bool(getattr(cfg.co2, "cross_border_flows", False)),
        },
        "spot_price": {
            "enabled": bool(getattr(cfg.spot_price, "enabled", False)),
            "primary_api": str(getattr(cfg.spot_price, "primary_api", "energy_charts") or "energy_charts"),
            "bidding_zone": str(getattr(cfg.spot_price, "bidding_zone", "DE-LU") or "DE-LU"),
            "eia_api_key": str(getattr(cfg.spot_price, "eia_api_key", "") or ""),
            "fetch_interval_hours": int(getattr(cfg.spot_price, "fetch_interval_hours", 1)),
            "grid_fee_ct": float(getattr(cfg.spot_price, "grid_fee_ct", 8.50)),
            "electricity_tax_ct": float(getattr(cfg.spot_price, "electricity_tax_ct", 2.05)),
            "concession_fee_ct": float(getattr(cfg.spot_price, "concession_fee_ct", 1.66)),
            "kwk_surcharge_ct": float(getattr(cfg.spot_price, "kwk_surcharge_ct", 0.277)),
            "sec19_surcharge_ct": float(getattr(cfg.spot_price, "sec19_surcharge_ct", 0.643)),
            "offshore_surcharge_ct": float(getattr(cfg.spot_price, "offshore_surcharge_ct", 0.816)),
            "supplier_margin_ct": float(getattr(cfg.spot_price, "supplier_margin_ct", 2.50)),
            "include_vat": bool(getattr(cfg.spot_price, "include_vat", True)),
            "show_as_comparison": bool(getattr(cfg.spot_price, "show_as_comparison", True)),
            "tariff_type": str(getattr(cfg.spot_price, "tariff_type", "fixed") or "fixed"),
            "price_resolution": str(getattr(cfg.spot_price, "price_resolution", "15min") or "15min"),
        },
        "forecast": {
            "enabled": bool(getattr(cfg.forecast, "enabled", False)),
            "horizon_days": int(getattr(cfg.forecast, "horizon_days", 30)),
            "history_days": int(getattr(cfg.forecast, "history_days", 90)),
        },
        "weather": {
            "enabled": bool(getattr(cfg.weather, "enabled", False)),
            "source": str(getattr(cfg.weather, "source", "open_meteo") or "open_meteo"),
            "api_key": str(getattr(cfg.weather, "api_key", "") or ""),
            "city": str(getattr(cfg.weather, "city", "") or ""),
            "lat": float(getattr(cfg.weather, "lat", 0.0)),
            "lon": float(getattr(cfg.weather, "lon", 0.0)),
            "fetch_interval_minutes": int(getattr(cfg.weather, "fetch_interval_minutes", 30)),
        },
        "mqtt": {
            "enabled": bool(getattr(cfg.mqtt, "enabled", False)),
            "broker": str(getattr(cfg.mqtt, "broker", "localhost") or "127.0.0.1"),
            "port": int(getattr(cfg.mqtt, "port", 1883)),
            "username": str(getattr(cfg.mqtt, "username", "") or ""),
            "password": str(getattr(cfg.mqtt, "password", "") or ""),
            "topic_prefix": str(getattr(cfg.mqtt, "topic_prefix", "shelly_analyzer") or "shelly_analyzer"),
            "ha_discovery": bool(getattr(cfg.mqtt, "ha_discovery", True)),
            "ha_discovery_prefix": str(getattr(cfg.mqtt, "ha_discovery_prefix", "homeassistant") or "homeassistant"),
            "publish_interval_seconds": float(getattr(cfg.mqtt, "publish_interval_seconds", 10.0)),
            "use_tls": bool(getattr(cfg.mqtt, "use_tls", False)),
        },
        "tenant": {
            "enabled": bool(getattr(cfg.tenant, "enabled", False)),
            "tenants": [
                {
                    "tenant_id": t.tenant_id,
                    "name": t.name,
                    "device_keys": list(t.device_keys),
                    "unit": t.unit,
                    "persons": t.persons,
                    "move_in": t.move_in,
                    "move_out": t.move_out,
                    "address": t.address,
                    "phone": t.phone,
                    "email": t.email,
                    "vat_id": t.vat_id,
                }
                for t in (getattr(cfg.tenant, "tenants", []) or [])
            ],
            "common_device_keys": list(getattr(cfg.tenant, "common_device_keys", []) or []),
            "billing_period_months": int(getattr(cfg.tenant, "billing_period_months", 12)),
        },
        "smart_schedule": {
            "enabled": bool(getattr(cfg.smart_schedule, "enabled", False)),
            "default_duration_hours": float(getattr(cfg.smart_schedule, "default_duration_hours", 3.0)),
            "auto_schedule_enabled": bool(getattr(cfg.smart_schedule, "auto_schedule_enabled", False)),
            "auto_rules": [
                {
                    "rule_id": r.rule_id,
                    "name": r.name,
                    "enabled": r.enabled,
                    "dry_run": r.dry_run,
                    "device_key": r.device_key,
                    "switch_id": r.switch_id,
                    "duration_hours": r.duration_hours,
                    "earliest_hour": r.earliest_hour,
                    "latest_hour": r.latest_hour,
                    "weekdays": list(r.weekdays),
                    "max_price_ct": r.max_price_ct,
                    "max_runs_per_day": r.max_runs_per_day,
                }
                for r in (getattr(cfg.smart_schedule, "auto_rules", []) or [])
            ],
        },
        "pv_surplus": {
            "enabled": bool(getattr(cfg.pv_surplus, "enabled", False)),
            "on_threshold_w": float(getattr(cfg.pv_surplus, "on_threshold_w", 500.0)),
            "off_threshold_w": float(getattr(cfg.pv_surplus, "off_threshold_w", 200.0)),
            "debounce_seconds": int(getattr(cfg.pv_surplus, "debounce_seconds", 30)),
            "consumers": [
                {
                    "device_key": c.device_key,
                    "switch_id": c.switch_id,
                    "priority": c.priority,
                    "min_power_w": c.min_power_w,
                    "name": c.name,
                }
                for c in (getattr(cfg.pv_surplus, "consumers", []) or [])
            ],
        },
        "ev_charging": {
            "enabled": bool(getattr(cfg.ev_charging, "enabled", False)),
            "wallbox_device_key": str(getattr(cfg.ev_charging, "wallbox_device_key", "") or ""),
            "detection_threshold_w": float(getattr(cfg.ev_charging, "detection_threshold_w", 1500.0)),
            "min_session_minutes": int(getattr(cfg.ev_charging, "min_session_minutes", 5)),
            "max_gap_minutes": int(getattr(cfg.ev_charging, "max_gap_minutes", 15)),
            "group_sessions": bool(getattr(cfg.ev_charging, "group_sessions", True)),
            "group_gap_minutes": int(getattr(cfg.ev_charging, "group_gap_minutes", 240)),
            "group_surplus_floor_w": float(getattr(cfg.ev_charging, "group_surplus_floor_w", 0.0)),
            "cost_source_mode": str(getattr(cfg.ev_charging, "cost_source_mode", "auto") or "auto"),
            "solar_cost_model": str(getattr(cfg.ev_charging, "solar_cost_model", "free") or "free"),
            "link_enabled": bool(getattr(cfg.ev_charging, "link_enabled", False)),
            "link_token": str(getattr(cfg.ev_charging, "link_token", "") or ""),
            "link_settle_minutes": int(getattr(cfg.ev_charging, "link_settle_minutes", 20)),
        },
        "tariff_compare": {
            "enabled": bool(getattr(cfg.tariff_compare, "enabled", False)),
            "custom_tariffs": [
                {
                    "name": tt.name, "provider": tt.provider, "tariff_type": tt.tariff_type,
                    "price_eur_per_kwh": tt.price_eur_per_kwh, "base_fee_eur_per_year": tt.base_fee_eur_per_year,
                    "ht_price": tt.ht_price, "nt_price": tt.nt_price,
                    "ht_start": tt.ht_start, "ht_end": tt.ht_end,
                    "spot_markup_ct": tt.spot_markup_ct,
                }
                for tt in (getattr(cfg.tariff_compare, "custom_tariffs", []) or [])
            ],
        },
        "battery": {
            "enabled": bool(getattr(cfg.battery, "enabled", False)),
            "device_key": str(getattr(cfg.battery, "device_key", "") or ""),
            "capacity_kwh": float(getattr(cfg.battery, "capacity_kwh", 10.0)),
            "max_charge_rate_kw": float(getattr(cfg.battery, "max_charge_rate_kw", 5.0)),
            "max_discharge_rate_kw": float(getattr(cfg.battery, "max_discharge_rate_kw", 5.0)),
            "efficiency_pct": float(getattr(cfg.battery, "efficiency_pct", 95.0)),
        },
        "influxdb": {
            "enabled": bool(getattr(cfg.influxdb, "enabled", False)),
            "url": str(getattr(cfg.influxdb, "url", "http://127.0.0.1:8086") or "http://127.0.0.1:8086"),
            "token": str(getattr(cfg.influxdb, "token", "") or ""),
            "org": str(getattr(cfg.influxdb, "org", "") or ""),
            "bucket": str(getattr(cfg.influxdb, "bucket", "shelly") or "shelly"),
            "measurement": str(getattr(cfg.influxdb, "measurement", "energy") or "energy"),
            "push_interval_seconds": int(getattr(cfg.influxdb, "push_interval_seconds", 60)),
            "version": int(getattr(cfg.influxdb, "version", 2)),
        },
        "prometheus": {
            "enabled": bool(getattr(cfg.prometheus, "enabled", False)),
            "port": int(getattr(cfg.prometheus, "port", 9090)),
            "path": str(getattr(cfg.prometheus, "path", "/metrics") or "/metrics"),
        },
        "api": {
            "enabled": bool(getattr(cfg.api, "enabled", False)),
            "api_key": str(getattr(cfg.api, "api_key", "") or ""),
            "cors_allowed_origins": str(getattr(cfg.api, "cors_allowed_origins", "*") or "*"),
            "rate_limit_per_minute": int(getattr(cfg.api, "rate_limit_per_minute", 60)),
        },
        "advisor": {
            "enabled": bool(getattr(cfg.advisor, "enabled", False)),
            "use_llm": bool(getattr(cfg.advisor, "use_llm", False)),
            "llm_provider": str(getattr(cfg.advisor, "llm_provider", "ollama") or "ollama"),
            "llm_model": str(getattr(cfg.advisor, "llm_model", "llama3") or "llama3"),
            "ollama_url": str(getattr(cfg.advisor, "ollama_url", "http://127.0.0.1:11434") or "http://127.0.0.1:11434"),
            "openai_api_key": str(getattr(cfg.advisor, "openai_api_key", "") or ""),
            "anthropic_api_key": str(getattr(cfg.advisor, "anthropic_api_key", "") or ""),
        },
        "gamification": {
            "enabled": bool(getattr(cfg.gamification, "enabled", False)),
            "weekly_goal_kwh": float(getattr(cfg.gamification, "weekly_goal_kwh", 0.0)),
            "monthly_goal_kwh": float(getattr(cfg.gamification, "monthly_goal_kwh", 0.0)),
        },
        "multi_location": {
            "enabled": bool(getattr(cfg.multi_location, "enabled", False)),
            "locations": [
                {
                    "location_id": loc.location_id,
                    "name": loc.name,
                    "device_keys": list(loc.device_keys),
                    "db_file": loc.db_file,
                }
                for loc in (getattr(cfg.multi_location, "locations", []) or [])
            ],
            "active_location_id": str(getattr(cfg.multi_location, "active_location_id", "") or ""),
        },
        "device_control": {
            "enabled": bool(getattr(cfg.device_control, "enabled", False)),
            "rooms": [
                {
                    "room_id": rm.room_id,
                    "name": rm.name,
                    "icon": rm.icon,
                    "device_keys": list(rm.device_keys),
                }
                for rm in (getattr(cfg.device_control, "rooms", []) or [])
            ],
        },
    }
