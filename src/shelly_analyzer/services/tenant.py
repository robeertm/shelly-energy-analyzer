"""Tenant utility billing (Nebenkostenabrechnung).

Generates per-tenant annual utility bills based on device group assignments,
configurable billing periods, and proportional cost allocation.
"""
from __future__ import annotations

import datetime
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import pandas as pd

logger = logging.getLogger(__name__)


@dataclass
class TenantDef:
    """Definition of a single tenant."""
    tenant_id: str
    name: str
    device_keys: List[str] = field(default_factory=list)
    # Optional: flat/unit identifier
    unit: str = ""
    # Number of persons (for per-capita allocation of common areas)
    persons: int = 1
    # Move-in / move-out dates (ISO format, empty = full period)
    move_in: str = ""
    move_out: str = ""
    # Postal address — multi-line string, used as customer address in the
    # invoice PDF. Empty falls back to just the name + unit.
    address: str = ""
    email: str = ""
    phone: str = ""
    vat_id: str = ""


@dataclass
class TenantLineItem:
    """A single line item on a tenant bill."""
    description: str
    kwh: float
    unit_price: float
    amount: float
    device_key: str = ""
    device_name: str = ""


@dataclass
class TenantBill:
    """A complete tenant utility bill."""
    tenant: TenantDef
    period_start: str  # ISO date
    period_end: str
    line_items: List[TenantLineItem] = field(default_factory=list)
    subtotal_net: float = 0.0
    vat_amount: float = 0.0
    total_gross: float = 0.0
    total_kwh: float = 0.0
    base_fee_share: float = 0.0
    # Common area allocation
    common_area_kwh: float = 0.0
    common_area_cost: float = 0.0
    # Comparison
    avg_cost_per_person: float = 0.0
    cost_per_sqm: float = 0.0


@dataclass
class TenantReport:
    """Complete tenant billing report for a period."""
    bills: List[TenantBill] = field(default_factory=list)
    period_start: str = ""
    period_end: str = ""
    total_kwh: float = 0.0
    total_cost: float = 0.0
    common_area_kwh: float = 0.0
    generated_at: str = ""


def generate_tenant_bills(
    db,
    tenants: List[TenantDef],
    devices: list,
    price_eur_per_kwh: float = 0.3265,
    base_fee_eur_per_year: float = 127.51,
    vat_rate: float = 0.19,
    period_start: Optional[str] = None,
    period_end: Optional[str] = None,
    common_device_keys: Optional[List[str]] = None,
    lang: str = "en",
    base_fee_split_mode: str = "off",
    base_fee_split_manual_shares: Optional[Dict[str, float]] = None,
) -> TenantReport:
    """Generate utility bills for all tenants.

    Args:
        db: EnergyDB instance
        tenants: list of TenantDef
        devices: list of DeviceConfig (for name lookup)
        price_eur_per_kwh: electricity price
        base_fee_eur_per_year: annual base fee to split
        vat_rate: VAT rate (0.19 = 19%)
        period_start/end: ISO dates (YYYY-MM-DD), defaults to last 12 months
        common_device_keys: devices whose cost is split among all tenants by person count
        lang: i18n language code for line-item descriptions ("en"|"de"|...)
        base_fee_split_mode: how the base fee is attributed across tenants.
            "off"     → equal split (legacy).
            "manual"  → use ``base_fee_split_manual_shares`` (device-key → %),
                       each tenant's share = sum of shares of devices they own.
            "by_kwh"  → tenant share = their kWh / total tenant kWh in the
                       period. Bigger consumer pays more of the base fee.
        base_fee_split_manual_shares: per-device-key percentages (0..100).
            Only consulted when ``base_fee_split_mode == "manual"``.
    """
    from shelly_analyzer.i18n import t as _t
    manual_shares_map: Dict[str, float] = dict(base_fee_split_manual_shares or {})
    split_mode = (base_fee_split_mode or "off").lower()
    now = datetime.datetime.now()

    if period_end:
        end_dt = datetime.datetime.strptime(period_end, "%Y-%m-%d")
    else:
        end_dt = now
        period_end = now.strftime("%Y-%m-%d")

    if period_start:
        start_dt = datetime.datetime.strptime(period_start, "%Y-%m-%d")
    else:
        start_dt = end_dt - datetime.timedelta(days=365)
        period_start = start_dt.strftime("%Y-%m-%d")

    start_ts = int(start_dt.timestamp())
    # query_hourly includes its upper bound; the period ends before end_dt, or
    # the hour after it would be billed twice (to this period and to the next).
    end_ts = int(end_dt.timestamp()) - 1
    period_days = max(1, (end_dt - start_dt).days)

    # A switch/plug wired behind another device is already inside that device's
    # reading; billing both would charge the same kWh twice.
    from shelly_analyzer.services.net_display import nested_switch_keys
    _nested = nested_switch_keys(devices)
    if _nested:
        import dataclasses
        tenants = [dataclasses.replace(t, device_keys=[k for k in t.device_keys if k not in _nested])
                   for t in tenants]
        common_device_keys = [k for k in (common_device_keys or []) if k not in _nested]

    # Device name lookup
    dev_names = {d.key: d.name for d in devices}
    common_keys = set(common_device_keys or [])

    # All tenant device keys (to find unassigned/common devices)
    all_tenant_keys = set()
    for t in tenants:
        all_tenant_keys.update(t.device_keys)

    total_persons = sum(t.persons for t in tenants) or 1

    # Pre-fetch common area energy
    common_area_kwh = 0.0
    common_area_by_device: Dict[str, float] = {}
    for ck in common_keys:
        hourly = db.query_hourly(ck, start_ts=start_ts, end_ts=end_ts)
        if not hourly.empty:
            kwh = float(hourly["kwh"].sum())
            common_area_kwh += kwh
            common_area_by_device[ck] = kwh

    # Base fee share per tenant (proportional by days in period)
    base_fee_daily = base_fee_eur_per_year / 365.0
    total_base_fee = base_fee_daily * period_days

    # ── Pass 1: determine each tenant's active window + their period kWh ──
    # We need everyone's kWh before we can compute by_kwh base-fee shares,
    # so this pass collects raw numbers; pass 2 below builds the line items.
    tenant_window: Dict[str, tuple] = {}   # tenant_id -> (t_start, t_end, tenant_days, t_start_ts, t_end_ts)
    tenant_kwh_map: Dict[str, float] = {}  # tenant_id -> own-device kWh in window

    for tenant in tenants:
        t_start = start_dt
        t_end = end_dt
        if tenant.move_in:
            try:
                mi = datetime.datetime.strptime(tenant.move_in, "%Y-%m-%d")
                if mi > t_start:
                    t_start = mi
            except ValueError:
                pass
        if tenant.move_out:
            try:
                mo = datetime.datetime.strptime(tenant.move_out, "%Y-%m-%d")
                if mo < t_end:
                    t_end = mo
            except ValueError:
                pass
        tenant_days = max(1, (t_end - t_start).days)
        t_start_ts = int(t_start.timestamp())
        t_end_ts = int(t_end.timestamp()) - 1
        tenant_window[tenant.tenant_id] = (t_start, t_end, tenant_days, t_start_ts, t_end_ts)

        own_kwh = 0.0
        for dk in tenant.device_keys:
            hourly = db.query_hourly(dk, start_ts=t_start_ts, end_ts=t_end_ts)
            if not hourly.empty and "kwh" in hourly.columns:
                own_kwh += float(hourly["kwh"].sum())
        tenant_kwh_map[tenant.tenant_id] = own_kwh

    sum_tenant_kwh = sum(tenant_kwh_map.values())
    total_manual_shares = sum(max(0.0, float(v)) for v in manual_shares_map.values())

    def _base_fee_share_fraction(tenant: TenantDef) -> float:
        """Return the fraction (0..1) of the period's total base fee this
        tenant should pay. Sum across all tenants ≤ 1 — any remainder
        (e.g. a vacant-tenant period) is absorbed by the landlord."""
        if split_mode == "by_kwh":
            if sum_tenant_kwh > 0:
                return tenant_kwh_map.get(tenant.tenant_id, 0.0) / sum_tenant_kwh
            return 1.0 / max(len(tenants), 1)
        if split_mode == "manual" and total_manual_shares > 0:
            own = sum(max(0.0, float(manual_shares_map.get(dk, 0.0))) for dk in tenant.device_keys)
            return own / total_manual_shares
        # "off" — equal split among configured tenants (legacy).
        return 1.0 / max(len(tenants), 1)

    # ── Pass 2: build the actual bills and line items ──
    bills: List[TenantBill] = []

    for tenant in tenants:
        t_start, t_end, tenant_days, t_start_ts, t_end_ts = tenant_window[tenant.tenant_id]

        line_items: List[TenantLineItem] = []
        total_kwh = 0.0

        # Per-device energy
        for dk in tenant.device_keys:
            hourly = db.query_hourly(dk, start_ts=t_start_ts, end_ts=t_end_ts)
            if hourly.empty:
                continue
            kwh = float(hourly["kwh"].sum())
            if kwh <= 0:
                continue
            total_kwh += kwh
            amount = kwh * price_eur_per_kwh
            line_items.append(TenantLineItem(
                description=_t(lang, "tenant.bill.line_energy", device=dev_names.get(dk, dk)),
                kwh=round(kwh, 2),
                unit_price=price_eur_per_kwh,
                amount=round(amount, 2),
                device_key=dk,
                device_name=dev_names.get(dk, dk),
            ))

        # Common area share (by person count)
        person_share = tenant.persons / total_persons
        tenant_common_kwh = common_area_kwh * person_share
        tenant_common_cost = tenant_common_kwh * price_eur_per_kwh
        if tenant_common_kwh > 0.01:
            total_kwh += tenant_common_kwh
            line_items.append(TenantLineItem(
                description=_t(
                    lang,
                    "tenant.bill.line_common",
                    persons=tenant.persons,
                    total=total_persons,
                ),
                kwh=round(tenant_common_kwh, 2),
                unit_price=price_eur_per_kwh,
                amount=round(tenant_common_cost, 2),
            ))

        # Base fee share — respects pricing.base_fee_split mode.
        # tenant_days/period_days handles partial occupancy on top of the
        # cross-tenant share fraction; sum across tenants ≤ 1.
        tenant_share_frac = _base_fee_share_fraction(tenant)
        base_share = total_base_fee * (tenant_days / period_days) * tenant_share_frac
        if base_share > 0.01:
            line_items.append(TenantLineItem(
                description=_t(
                    lang,
                    "tenant.bill.line_base_fee",
                    days=tenant_days,
                    pct=round(tenant_share_frac * 100, 1),
                ),
                kwh=0,
                unit_price=0,
                amount=round(base_share, 2),
            ))

        subtotal = sum(li.amount for li in line_items)
        vat = subtotal * vat_rate
        total_gross = subtotal + vat

        bills.append(TenantBill(
            tenant=tenant,
            period_start=period_start,
            period_end=period_end,
            line_items=line_items,
            subtotal_net=round(subtotal, 2),
            vat_amount=round(vat, 2),
            total_gross=round(total_gross, 2),
            total_kwh=round(total_kwh, 2),
            base_fee_share=round(base_share, 2),
            common_area_kwh=round(tenant_common_kwh, 2),
            common_area_cost=round(tenant_common_cost, 2),
            avg_cost_per_person=round(total_gross / max(tenant.persons, 1), 2),
        ))

    total_kwh = sum(b.total_kwh for b in bills)
    total_cost = sum(b.total_gross for b in bills)

    return TenantReport(
        bills=bills,
        period_start=period_start,
        period_end=period_end,
        total_kwh=round(total_kwh, 2),
        total_cost=round(total_cost, 2),
        common_area_kwh=round(common_area_kwh, 2),
        generated_at=now.strftime("%Y-%m-%d %H:%M"),
    )
