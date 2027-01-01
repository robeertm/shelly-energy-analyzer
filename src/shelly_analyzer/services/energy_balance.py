"""Household energy balance — the single source of truth for the Costs and
CO₂ tabs once a PV / battery / grid source is present.

The analyzer historically priced every device as if all of its energy came from
the grid at the consumer tariff. That is correct for a grid-only home but wrong
once there is PV and/or storage: some energy is self-produced (cheaper, and only
carrying the panels' embodied CO₂), some is fed back to the grid (revenue, and a
CO₂ credit), and a tenant sub-circuit is billed at the full tariff regardless of
the owner's solar.

This module derives one physically consistent balance for a time range from the
device series already in the database:

    load = grid_import − grid_export + pv_production − batt_charge + batt_discharge

so the numbers on the Costs and CO₂ tabs always add up to the same picture. It is
fully generic: the grid meter, PV series, battery series and tenant circuits are
all taken from configuration, so any inverter/battery (Shelly-measured or bridged
in via the external PV source) works without code changes.

Sign conventions (as stored by Shelly EM data and the external PV source):
    grid meter : + = import from grid, − = export / feed-in
    battery    : + = charging,          − = discharging
    pv series  : ≥ 0 production
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

# Reserved synthetic device keys written by services/pv_source.py.
_PV_KEY = "pv"
_BATTERY_KEY = "battery"
_GRID_EXT_KEY = "grid_ext"


@dataclass
class EnergyBalance:
    """A consistent household balance over a time range (all kWh, magnitudes)."""

    # Grid connection.
    grid_import_kwh: float = 0.0      # drawn from grid
    grid_export_kwh: float = 0.0      # fed into grid (feed-in)
    # PV.
    pv_production_kwh: float = 0.0
    self_consumption_kwh: float = 0.0  # PV used on-site (production − export)
    # Battery.
    battery_charge_kwh: float = 0.0
    battery_discharge_kwh: float = 0.0
    battery_soc_pct: Optional[float] = None
    # Loads.
    total_load_kwh: float = 0.0       # everything the property consumed
    tenant_load_kwh: float = 0.0      # billed to tenants (always full tariff)
    owner_load_kwh: float = 0.0       # total − tenant
    # Metadata.
    autarky_pct: float = 0.0          # share of load NOT drawn from the grid
    self_sufficiency_pct: float = 0.0  # alias kept for clarity
    has_pv: bool = False
    has_battery: bool = False
    has_grid_meter: bool = False
    # An installation of plugs only: the load is the sum of its top-level plugs
    # and nothing else is known — no grid import, no feed-in (see plug_only_keys).
    plugs_only: bool = False
    tenant_names: List[str] = field(default_factory=list)
    tenant_breakdown: Dict[str, float] = field(default_factory=dict)  # name → kWh

    def as_dict(self) -> Dict[str, Any]:
        out = self._as_dict()
        if self.plugs_only:
            out["plugs_only"] = True       # absent otherwise: nothing changes for a meter
        return out

    def _as_dict(self) -> Dict[str, Any]:
        return {
            "grid_import_kwh": round(self.grid_import_kwh, 3),
            "grid_export_kwh": round(self.grid_export_kwh, 3),
            "pv_production_kwh": round(self.pv_production_kwh, 3),
            "self_consumption_kwh": round(self.self_consumption_kwh, 3),
            "battery_charge_kwh": round(self.battery_charge_kwh, 3),
            "battery_discharge_kwh": round(self.battery_discharge_kwh, 3),
            "battery_soc_pct": (round(self.battery_soc_pct, 1)
                                if self.battery_soc_pct is not None else None),
            "total_load_kwh": round(self.total_load_kwh, 3),
            "tenant_load_kwh": round(self.tenant_load_kwh, 3),
            "owner_load_kwh": round(self.owner_load_kwh, 3),
            "autarky_pct": round(self.autarky_pct, 1),
            "has_pv": self.has_pv,
            "has_battery": self.has_battery,
            "has_grid_meter": self.has_grid_meter,
            "tenant_names": list(self.tenant_names),
            "tenant_breakdown": {k: round(v, 3) for k, v in self.tenant_breakdown.items()},
        }


def _hourly_split(db, key: str, start_ts: int, end_ts: int) -> tuple:
    """(positive_sum_kwh, negative_abs_sum_kwh) of a device's hours in ``[start_ts, end_ts)``."""
    try:
        # query_hourly includes its upper bound: a finished month would otherwise
        # take the first hour of the next one with it.
        df = db.query_hourly(key, start_ts=start_ts, end_ts=int(end_ts) - 1)
    except Exception:
        return 0.0, 0.0
    if df is None or df.empty or "kwh" not in df.columns:
        return 0.0, 0.0
    import pandas as pd
    col = pd.to_numeric(df["kwh"], errors="coerce").fillna(0.0)
    pos = float(col[col > 0].sum())
    neg = float(col[col < 0].abs().sum())
    return pos, neg


def _hourly_sum(db, key: str, start_ts: int, end_ts: int) -> float:
    pos, neg = _hourly_split(db, key, start_ts, end_ts)
    return pos - neg


def household_unit_price(cfg, day=None) -> float:
    """The gross consumer tariff (EUR/kWh) in force on ``day`` (default today).

    One resolver for every "what did a kWh from the grid cost" question that
    turns kWh into money saved, so the Costs and Solar tabs can never price the
    same kWh differently (a dated tariff schedule included).
    """
    from datetime import date as _date
    pricing = getattr(cfg, "pricing", None)
    try:
        return float(pricing.effective_pricing_for_date(day or _date.today()).unit_price_gross())
    except Exception:
        pass
    try:
        return float(pricing.unit_price_gross())
    except Exception:
        return float(getattr(pricing, "electricity_price_eur_per_kwh", 0.30) or 0.30)


def solar_served_kwh(pv_direct_kwh: float, battery_discharge_kwh: float) -> float:
    """The one rule for "energy that did not have to be bought".

    PV that served loads directly plus what the battery gave back. PV that went
    INTO the battery is not counted when it is charged — it counts once, when
    it is discharged and actually replaces grid power. Counting it at charge
    time as well would book the same kWh twice (and the conversion losses as
    savings). Grid-charged battery energy is already paid for at import, so the
    battery's discharge is the saving and its grid charge is a cost — exactly
    what the grid-import line shows.
    """
    return max(0.0, float(pv_direct_kwh or 0.0)) + max(0.0, float(battery_discharge_kwh or 0.0))


def solar_savings(chain, price: float, start_ts: Optional[int] = None,
                  end_ts: Optional[int] = None) -> Dict[str, float]:
    """Savings over the hours of ``chain`` in ``[start_ts, end_ts)`` (all if
    no bounds): ``served × price`` with :func:`solar_served_kwh`.

    Every place that shows "saved" / "savings" for PV and battery — the Costs
    tab's energy balance, the Solar tab, reports and exports — reads this, so
    the same period on the same installation always shows the same number.
    """
    direct = dis = 0.0
    for h, hm in (getattr(chain, "hours", None) or {}).items():
        if start_ts is not None and h < start_ts:
            continue
        if end_ts is not None and h >= end_ts:
            continue
        direct += float(hm.pv_direct)
        dis += float(hm.bdis)
    served = solar_served_kwh(direct, dis)
    price = float(price or 0.0)
    return {
        "pv_direct_kwh": direct,
        "battery_discharge_kwh": dis,
        "served_kwh": served,
        "savings_eur": served * price,
        "battery_savings_eur": dis * price,
    }


def _resolve_source_keys(cfg) -> tuple:
    """Return (grid_key, pv_key, batt_key) for the balance/CO₂ chain.

    Mirrors the resolution in :func:`compute_balance`: a dedicated grid/PV meter
    from ``SolarConfig`` if set, else the synthetic series from the external PV
    source when the user mapped the corresponding entity/topic.
    """
    solar = getattr(cfg, "solar", None)
    pv_source = getattr(cfg, "pv_source", None)
    _pv_enabled = pv_source is not None and getattr(pv_source, "enabled", False)

    grid_key = ""
    if solar:
        grid_key = (str(getattr(solar, "grid_meter_device_key", "") or "")
                    or str(getattr(solar, "pv_meter_device_key", "") or ""))
    if not grid_key and _pv_enabled and (
            getattr(pv_source, "grid_power_entity", "")
            or getattr(pv_source, "mqtt_grid_power_topic", "")):
        grid_key = _GRID_EXT_KEY

    pv_key = str(getattr(solar, "pv_production_device_key", "") or "") if solar else ""
    if not pv_key and _pv_enabled and (
            getattr(pv_source, "pv_power_entity", "")
            or getattr(pv_source, "mqtt_pv_power_topic", "")):
        pv_key = _PV_KEY

    # A battery named in SolarConfig wins: it covers a battery measured by a
    # Shelly, and lets demo mode show the battery-aware pages without claiming
    # an inverter integration is set up. Falls back to the synthetic series an
    # external source writes.
    batt_key = str(getattr(solar, "battery_device_key", "") or "") if solar else ""
    if not batt_key and _pv_enabled and (
            getattr(pv_source, "battery_power_entity", "")
            or getattr(pv_source, "mqtt_battery_power_topic", "")):
        batt_key = _BATTERY_KEY
    return grid_key, pv_key, batt_key


def instantaneous_solar_share(pv_w: float, grid_w: float,
                              batt_w: float, tenant_load_w: float) -> float:
    """Fraction (0..1) of a tenant circuit's supply that is genuine PV surplus.

    A tenant runs grid-parallel and only benefits from PV *surplus* — the power
    the property actually exports after its own loads and battery. So it is
    "green" only while the property exports: with grid ``+`` = import / ``-`` =
    export, the surplus is ``max(0, -grid_w)`` capped at the tenant's own draw.
    Any grid import — even while the battery charges — means no surplus reaches
    the tenant, so it reads grid/red. ``pv_w``/``batt_w`` are accepted for
    call-site compatibility; the surplus is fully set by grid + tenant load.
    """
    export = max(0.0, -float(grid_w or 0.0))
    tl = max(0.0, float(tenant_load_w or 0.0))
    if tl <= 1e-9:
        return 1.0 if export > 1e-9 else 0.0
    return max(0.0, min(1.0, export / tl))


def household_solar_share(pv_w: float, grid_w: float, batt_w: float):
    """Fraction (0..1) of the household's CURRENT draw served directly by PV.

    A different question from :func:`instantaneous_solar_share`, which answers
    it for a tenant circuit: a tenant is served last and never touches the
    battery, so it is green only while the property EXPORTS. The household
    itself is served first, so its share is genuine self-consumption and does
    not depend on export at all.

    Signs follow the house convention: grid ``+`` = import / ``-`` = export,
    battery ``+`` = charging / ``-`` = discharging (see services/battery.py).

    ``pv_direct`` is what the roof serves to the house right now — production
    minus what leaves it (export) and what is put aside (battery charging).
    The load it is measured against is that same PV plus the grid import and
    the battery discharge, i.e. everything currently feeding the house.

    Battery discharge counts towards the LOAD, never towards the solar share:
    it is stored sunshine, not sunshine now, and the CO2 attribution keeps the
    two apart for the same reason. Returns ``None`` when nothing is drawing —
    a share of a zero load is not zero, it is undefined.
    """
    try:
        pv = float(pv_w or 0.0)
        grid = float(grid_w or 0.0)
        batt = float(batt_w or 0.0)
    except (TypeError, ValueError):
        return None
    # A meter that reports NaN must not turn into `NaN` in the JSON response —
    # strict parsers reject that outright, and the card would rather show
    # nothing than a broken payload.
    if not all(v == v for v in (pv, grid, batt)):
        return None
    pv = max(0.0, pv)
    export = max(0.0, -grid)
    imported = max(0.0, grid)
    charging = max(0.0, batt)
    discharging = max(0.0, -batt)
    pv_direct = max(0.0, pv - export - charging)
    load = pv_direct + imported + discharging
    if load <= 1e-9:
        return None
    return max(0.0, min(1.0, pv_direct / load))


def _tenant_key_map(cfg) -> tuple:
    """Return (tenant_keys, key_to_tenant_name)."""
    tenant_keys: List[str] = []
    key_to_tenant: Dict[str, str] = {}
    tenant_cfg = getattr(cfg, "tenant", None)
    if tenant_cfg is not None and getattr(tenant_cfg, "enabled", False):
        from shelly_analyzer.services.net_display import nested_switch_keys
        _nested = nested_switch_keys(getattr(cfg, "devices", []) or [])
        for tdef in (getattr(tenant_cfg, "tenants", []) or []):
            tname = getattr(tdef, "name", "") or getattr(tdef, "tenant_id", "") or "Tenant"
            for k in (getattr(tdef, "device_keys", []) or []):
                k = str(k)
                # a plug behind another meter is inside that meter's reading
                if k and k not in tenant_keys and k not in _nested:
                    tenant_keys.append(k)
                    key_to_tenant[k] = tname
    return tenant_keys, key_to_tenant


# ─────────────────────────────────────────────────────────────────────────────
# The supply chain, hour by hour — ONE rule for every CO₂ figure in the app
#
# Every tab that turns kWh into grams goes through here: the CO₂ tab, the Costs
# tab, the Plots curves, the heatmap, the live rates, the MQTT sensors, the
# digests, the exports and the invoices. Before, five of them multiplied a
# device's kWh by the grid mix regardless of where the energy came from — a
# house running on its battery at night scored 500 g/kWh.
#
# The rule: within one hour the house is one bus. Everything that was consumed
# in that hour — owner circuits and tenant circuits alike — was served by the
# same mixture of grid import, direct PV and battery discharge, so every kWh of
# that hour carries the same intensity:
#
#     mix_h = (G_imp·grid_mix + PV_direct·pv_mfg + B_dis·battery_int) / load_h
#
# Feed-in is charged nothing (it leaves the property; it is credited elsewhere
# as "avoided in the grid"). PV carries its manufacturing footprint per kWh; a
# battery kWh carries what was PUT IN (PV at its manufacturing factor, or the
# grid mix of the hour it was charged from, both divided by the round-trip
# efficiency) plus the storage's own manufacturing footprint per delivered kWh.
# ─────────────────────────────────────────────────────────────────────────────

_CHAIN_WARMUP_S = 14 * 86400   # battery content is a state → simulate it in


@dataclass
class HourMix:
    """What served the house in one hour, and what it cost in grams."""

    ci: float = 0.0          # grid intensity of the hour, g/kWh
    gi: float = 0.0          # grid import, kWh
    ge: float = 0.0          # grid export, kWh
    pv: float = 0.0          # PV production, kWh
    bch: float = 0.0         # battery charged, kWh
    bdis: float = 0.0        # battery discharged, kWh
    pv_direct: float = 0.0   # PV that served loads directly, kWh
    bch_pv: float = 0.0      # battery charge that came from PV, kWh
    bch_grid: float = 0.0    # battery charge that came from the grid, kWh
    gi_load: float = 0.0     # grid import that served loads (import − grid charging)
    load: float = 0.0        # pv_direct + gi_load + bdis
    bat_stored: float = 0.0  # origin intensity of a discharged kWh (before mfg), g/kWh
    bat_int: float = 0.0     # bat_stored + storage manufacturing, g/kWh
    g_grid: float = 0.0      # grams of the hour's load served by the grid
    g_pv: float = 0.0        # grams … by direct PV (manufacturing)
    g_bat: float = 0.0       # grams … by the battery (origin + manufacturing)
    g_bat_mfg: float = 0.0   # the manufacturing part of g_bat
    # The tenant circuits when they hang grid-parallel (SolarConfig
    # .battery_feeds_tenants False): served last, so they only see the PV that
    # spilled past the whole house, and the grid — never the battery, which is
    # the owner's. Owner circuits get the rest of the bus, the whole discharge
    # included. This is an attribution rule, not a meter: when the utility
    # meter imported less than the tenant drew beyond its PV surplus, the
    # difference is still a GRID kWh for the tenant (g_grid then exceeds
    # gi_load × ci — the house is owner bus + tenant bus, so the identity
    # owner + tenant = house holds). All zero on a one-bus chain.
    pv_mfg_ref: float = 40.0 # the chain's PV manufacturing factor, g/kWh
    two_bus: bool = False
    ten_load: float = 0.0    # tenant kWh in the hour (capped at the bus load)
    ten_pv: float = 0.0      # … of which PV surplus
    ten_grid: float = 0.0    # … of which grid (the rest)

    @property
    def grams(self) -> float:
        return self.g_grid + self.g_pv + self.g_bat

    def split_for(self, role: Optional[str]) -> tuple:
        """(grid, pv, battery) fractions of a kWh drawn by a ``role`` circuit
        ('owner' | 'tenant'); the bus mix when the chain has one bus."""
        if not self.two_bus or role not in ("owner", "tenant"):
            return self.grid_frac, self.pv_frac, self.bat_frac
        if role == "tenant":
            if self.ten_load <= 1e-9:
                return 1.0, 0.0, 0.0
            return self.ten_grid / self.ten_load, self.ten_pv / self.ten_load, 0.0
        og = max(0.0, self.gi_load - self.ten_grid)
        op = max(0.0, self.pv_direct - self.ten_pv)
        ob = self.bdis
        tot = og + op + ob
        if tot <= 1e-9:
            return self.grid_frac, self.pv_frac, self.bat_frac
        return og / tot, op / tot, ob / tot

    def mix_for(self, role: Optional[str]) -> float:
        """g/kWh for a kWh drawn by a ``role`` circuit in this hour."""
        if not self.two_bus or role not in ("owner", "tenant"):
            return self.mix
        fg, fp, fb = self.split_for(role)
        return fg * self.ci + fp * self.pv_mfg_ref + fb * self.bat_int

    @property
    def mix(self) -> float:
        """Intensity of every kWh consumed in this hour, g/kWh."""
        return (self.grams / self.load) if self.load > 1e-9 else self.ci

    @property
    def grid_frac(self) -> float:
        return (self.gi_load / self.load) if self.load > 1e-9 else 1.0

    @property
    def pv_frac(self) -> float:
        return (self.pv_direct / self.load) if self.load > 1e-9 else 0.0

    @property
    def bat_frac(self) -> float:
        return (self.bdis / self.load) if self.load > 1e-9 else 0.0


@dataclass
class SupplyChain:
    """Per-hour mixes over a range plus the factors they were built with."""

    hours: Dict[int, HourMix] = field(default_factory=dict)
    has_supply: bool = False          # a grid/PV series exists → chain is meaningful
    default_intensity: float = 380.0
    intensity_by_hour: Dict[int, float] = field(default_factory=dict)
    pv_mfg: float = 40.0
    bat_mfg: float = 20.0
    efficiency: float = 0.95
    bat_stored_last: float = 0.0      # origin intensity of the battery content at the end
    bat_kwh_last: float = 0.0

    def grid_intensity(self, hour_ts: int) -> float:
        ci = self.intensity_by_hour.get(int(hour_ts), self.default_intensity)
        return ci if (ci and ci > 0) else self.default_intensity

    def intensity(self, hour_ts: int, role: Optional[str] = None) -> float:
        """g/kWh for a kWh consumed in ``hour_ts`` (grid mix if the chain has
        no hour). ``role`` ('owner' | 'tenant') picks the circuit's own bus
        when the tenants hang grid-parallel; None = the house bus."""
        hm = self.hours.get(int(hour_ts))
        if hm is None or not self.has_supply:
            return self.grid_intensity(hour_ts)
        return hm.mix_for(role)

    def split(self, hour_ts: int, role: Optional[str] = None) -> tuple:
        """(grid, pv, battery) fractions of a kWh consumed in ``hour_ts``."""
        hm = self.hours.get(int(hour_ts))
        if hm is None or not self.has_supply or hm.load <= 1e-9:
            return 1.0, 0.0, 0.0
        return hm.split_for(role)

    def device_grams(self, hour_kwh: Dict[int, float], role: Optional[str] = None) -> Dict[str, float]:
        """Grams for a consumer's positive hourly kWh, by origin.

        Feed-in (negative kWh) is never charged; supply meters must not be
        passed here (their import IS the grid share of everybody else).
        ``role`` picks the tenant's own bus on a two-bus chain.
        """
        out = {"g": 0.0, "g_grid": 0.0, "g_pv": 0.0, "g_bat": 0.0,
               "kwh": 0.0, "kwh_grid": 0.0, "kwh_pv": 0.0, "kwh_bat": 0.0}
        for h, k in hour_kwh.items():
            k = float(k or 0.0)
            if k <= 0.0:
                continue
            hm = self.hours.get(int(h))
            if hm is None or not self.has_supply or hm.load <= 1e-9:
                ci = self.grid_intensity(h)
                out["g"] += k * ci
                out["g_grid"] += k * ci
                out["kwh"] += k
                out["kwh_grid"] += k
                continue
            fg, fp, fb = hm.split_for(role)
            out["g_grid"] += k * fg * hm.ci
            out["g_pv"] += k * fp * self.pv_mfg
            out["g_bat"] += k * fb * hm.bat_int
            out["kwh"] += k
            out["kwh_grid"] += k * fg
            out["kwh_pv"] += k * fp
            out["kwh_bat"] += k * fb
        out["g"] = out["g_grid"] + out["g_pv"] + out["g_bat"]
        return out

    def bucket_grams(self, hour_kwh: Dict[int, float], ranges,
                     grid_only: bool = False, role: Optional[str] = None) -> List[Optional[float]]:
        """Grams per ``(a, b)`` bucket for a device's hourly kWh (None = no data).

        ``grid_only`` is for a supply meter: its import is grid energy at the
        grid mix, never the house mix it helps to make. ``role`` picks the
        tenant's own bus on a two-bus chain.
        """
        return [g for g, _ in self.bucket_grams_kwh(hour_kwh, ranges, grid_only=grid_only, role=role)]

    def bucket_grams_kwh(self, hour_kwh: Dict[int, float], ranges,
                         grid_only: bool = False, role: Optional[str] = None) -> List[tuple]:
        """``[(grams, consumed_kwh)]`` per bucket; ``(None, None)`` = no data."""
        out: List[tuple] = []
        items = sorted((int(h), float(k or 0.0)) for h, k in hour_kwh.items())
        for ab in ranges:
            a, b = (ab[0], ab[1]) if ab else (None, None)
            if a is None or b is None:
                out.append((None, None))
                continue
            g = kw = 0.0
            seen = False
            for h, k in items:
                if h < a or h >= b:
                    continue
                seen = True
                if k > 0:
                    g += k * (self.grid_intensity(h) if grid_only else self.intensity(h, role))
                    kw += k
            out.append((round(g, 1), round(kw, 4)) if seen else (None, None))
        return out

    def bucket_intensity(self, ranges) -> List[Optional[float]]:
        """Load-weighted mix per bucket, g/kWh (the number a device kWh in that bucket pays on average)."""
        out: List[Optional[float]] = []
        keys = sorted(self.hours)
        for ab in ranges:
            a, b = (ab[0], ab[1]) if ab else (None, None)
            if a is None or b is None:
                out.append(None)
                continue
            g = l = 0.0
            for h in keys:
                if h < a or h >= b:
                    continue
                hm = self.hours[h]
                g += hm.grams
                l += hm.load
            out.append(round(g / l, 1) if l > 1e-9 else None)
        return out


def _series_map(db, key: str, start_ts: int, end_ts: int) -> Dict[int, float]:
    """Hourly kWh by hour start for the hours that begin in ``[start_ts, end_ts)``."""
    out: Dict[int, float] = {}
    if not key:
        return out
    try:
        df = db.query_hourly(key, start_ts=start_ts, end_ts=int(end_ts) - 1)
    except Exception:
        return out
    if df is None or df.empty or "kwh" not in df.columns:
        return out
    import pandas as pd
    for h, k in zip(df["hour_ts"], pd.to_numeric(df["kwh"], errors="coerce").fillna(0.0)):
        out[int(h)] = float(k)
    return out


def _battery_factors(cfg) -> tuple:
    """(pv_mfg g/kWh, battery_mfg g/kWh, round-trip efficiency 0..1)."""
    solar = getattr(cfg, "solar", None)
    pv_mfg = float(getattr(solar, "pv_embodied_g_per_kwh", 40.0) or 0.0) if solar else 0.0
    bat_mfg = float(getattr(solar, "battery_manufacturing_g_per_kwh", 20.0) or 0.0) if solar else 0.0
    bcfg = getattr(cfg, "battery", None)
    eff = float(getattr(bcfg, "efficiency_pct", 95.0) or 95.0) / 100.0 if bcfg else 0.95
    eff = min(1.0, max(0.5, eff))
    return pv_mfg, bat_mfg, eff


def build_supply_chain(db, cfg, start_ts: int, end_ts: int,
                       intensity_by_hour: Optional[Dict[int, float]] = None,
                       default_intensity: float = 380.0,
                       warmup_s: int = _CHAIN_WARMUP_S) -> SupplyChain:
    """Simulate the supply chain hour by hour over ``[start_ts, end_ts)``.

    The battery's content is a state: what it delivers tonight was put in this
    afternoon. So the simulation starts ``warmup_s`` before the range (or at the
    first hour there is data), seeded with the recorded state of charge if the
    battery service logged one, and assumes the seed content is PV-charged.
    Hours before ``start_ts`` are simulated but not returned.
    """
    di = float(default_intensity) if default_intensity and default_intensity > 0 else 380.0
    chain = SupplyChain(default_intensity=di, intensity_by_hour=dict(intensity_by_hour or {}))
    pv_mfg, bat_mfg, eta = _battery_factors(cfg)
    chain.pv_mfg, chain.bat_mfg, chain.efficiency = pv_mfg, bat_mfg, eta

    grid_key, pv_key, batt_key = _resolve_source_keys(cfg)
    if not grid_key and not pv_key:
        return chain
    chain.has_supply = True

    sim_start = int(start_ts) - int(warmup_s) if batt_key else int(start_ts)
    g_s = _series_map(db, grid_key, sim_start, end_ts)
    pv_s = _series_map(db, pv_key, sim_start, end_ts)
    b_s = _series_map(db, batt_key, sim_start, end_ts)
    if batt_key:
        # The range's own intensities are given; the warm-up needs the hours
        # before it too, or a grid-charged battery would be seeded at default.
        try:
            zone = str(getattr(getattr(cfg, "co2", None), "bidding_zone", "DE_LU") or "DE_LU")
            df_ci = db.query_co2_intensity(zone, sim_start, int(start_ts) + 3600)
            if df_ci is not None and not df_ci.empty:
                import pandas as pd
                for h, v in zip(df_ci["hour_ts"], pd.to_numeric(df_ci["intensity_g_per_kwh"], errors="coerce")):
                    if v == v and v > 0 and int(h) not in chain.intensity_by_hour:
                        chain.intensity_by_hour[int(h)] = float(v)
        except Exception:
            pass

    # Grid-parallel tenants (the default): their series is needed per hour to
    # give them their own bus — PV surplus and grid, never the battery.
    two_bus = False
    ten_s: Dict[int, float] = {}
    if not bool(getattr(getattr(cfg, "solar", None), "battery_feeds_tenants", False)):
        tenant_keys, _ = _tenant_key_map(cfg)
        for tk in tenant_keys:
            for h, k in _series_map(db, tk, sim_start, end_ts).items():
                ten_s[h] = ten_s.get(h, 0.0) + max(0.0, k)
        two_bus = bool(tenant_keys)
    chain.two_bus = two_bus

    hours = sorted(set(g_s) | set(pv_s) | set(b_s))
    # Battery content starts unknown; the warm-up (a home battery cycles
    # daily) settles it long before the first hour that is returned.
    s_kwh = 0.0
    s_g = 0.0
    for h in hours:
        ci = chain.grid_intensity(h)
        g = g_s.get(h, 0.0)
        pv = max(0.0, pv_s.get(h, 0.0))
        b = b_s.get(h, 0.0)
        gi = max(0.0, g)
        ge = max(0.0, -g)
        bch = max(0.0, b)
        bdis = max(0.0, -b)
        # PV first covers what leaves (export) and what is put aside (charging);
        # the remainder served loads directly. Charging beyond the PV that was
        # left came from the grid.
        pv_after_export = max(0.0, pv - ge)
        bch_pv = min(bch, pv_after_export)
        bch_grid = max(0.0, bch - bch_pv)
        pv_direct = max(0.0, pv_after_export - bch_pv)
        gi_load = max(0.0, gi - bch_grid)
        # Battery content: charge in (net of losses), discharge out at the
        # average origin intensity of what is inside.
        if bch > 0:
            s_g += bch_pv * pv_mfg + bch_grid * ci
            s_kwh += bch * eta
        if s_kwh > 1e-9:
            stored = s_g / s_kwh
        else:
            stored = pv_mfg / eta
        if bdis > 0:
            take = min(bdis, s_kwh)
            s_g = max(0.0, s_g - take * stored)
            s_kwh = max(0.0, s_kwh - take)
        bat_int = stored + bat_mfg
        load = pv_direct + gi_load + bdis
        hm = HourMix(ci=ci, gi=gi, ge=ge, pv=pv, bch=bch, bdis=bdis,
                     pv_direct=pv_direct, bch_pv=bch_pv, bch_grid=bch_grid,
                     gi_load=gi_load, load=load, bat_stored=stored, bat_int=bat_int,
                     g_grid=gi_load * ci, g_pv=pv_direct * pv_mfg,
                     g_bat=bdis * bat_int, g_bat_mfg=bdis * bat_mfg,
                     pv_mfg_ref=pv_mfg)
        if two_bus:
            # The tenant is served last: only PV that spilled past the whole
            # house (import and discharge both mean there was no surplus)
            # reaches it — the same rule as tenant_solar_share_buckets and
            # the live tile. The rest of its draw is grid; the owner keeps
            # the remaining PV, the remaining import and all of the battery.
            tl = min(max(0.0, ten_s.get(h, 0.0)), load)
            t_pv = min(pv_direct, max(0.0, tl - gi - bdis))
            t_grid = max(0.0, tl - t_pv)
            hm.two_bus = True
            hm.ten_load = tl
            hm.ten_pv = t_pv
            hm.ten_grid = t_grid
            # The house is the two buses together: the owner's remaining
            # import plus the tenant's grid kWh (see HourMix).
            hm.g_grid = (max(0.0, gi_load - t_grid) + t_grid) * ci
        if h >= int(start_ts):
            chain.hours[h] = hm
    chain.bat_stored_last = (s_g / s_kwh) if s_kwh > 1e-9 else (pv_mfg / eta)
    chain.bat_kwh_last = s_kwh
    return chain


def device_role(cfg, key: str) -> str:
    """'grid' | 'pv' | 'battery' | 'tenant' | 'owner' for a device key.

    Supply meters never appear as consumers in a CO₂ breakdown: the grid
    meter's import IS the grid share of everybody else, PV and battery series
    are sources. Everything else is a consumer — a tenant circuit if the tenant
    module names it, the owner's otherwise.
    """
    k = str(key or "")
    grid_key, pv_key, batt_key = _resolve_source_keys(cfg)
    solar = getattr(cfg, "solar", None)
    disp = str(getattr(solar, "grid_display_device_key", "") or "") if solar else ""
    if k in (_GRID_EXT_KEY, grid_key, disp) and k:
        return "grid"
    if k in (_PV_KEY, pv_key) and k:
        return "pv"
    if k in (_BATTERY_KEY, batt_key) and k:
        return "battery"
    tenant_keys, _ = _tenant_key_map(cfg)
    if k in tenant_keys:
        return "tenant"
    return "owner"


def plug_only_keys(cfg) -> List[str]:
    """Top-level plugs when the installation has no meter and no supply series.

    ``[]`` for every installation with a meter, a grid/PV meter or an external
    grid/PV source: for those nothing in this module changes.
    """
    from shelly_analyzer.services.net_display import plug_only_keys as _plug_only
    keys = _plug_only(getattr(cfg, "devices", []) or [])
    if not keys:
        return []
    grid_key, pv_key, _batt_key = _resolve_source_keys(cfg)
    if grid_key or pv_key:
        return []
    return keys


def consumer_devices(cfg) -> List[Any]:
    """The devices that count as consumers: the energy meters, or — only in an
    installation without any meter — its top-level plugs."""
    devices = getattr(cfg, "devices", []) or []
    plugs = plug_only_keys(cfg)
    if plugs:
        pool = [d for d in devices if str(getattr(d, "key", "")) in plugs]
    else:
        pool = [d for d in devices if str(getattr(d, "kind", "em")) == "em"]
    return [d for d in pool
            if device_role(cfg, getattr(d, "key", "")) in ("owner", "tenant")]


def consumer_keys(cfg) -> List[str]:
    """Consumer device keys, each meter once (a meter behind another meter is
    inside that meter's reading; ``household_keys`` knows the wiring)."""
    from shelly_analyzer.services.net_display import household_keys
    devs = consumer_devices(cfg)
    allowed = household_keys(devs)
    return [str(d.key) for d in devs if str(d.key) in allowed]


def consumer_hourly(db, cfg, key: str, start_ts: int, end_ts: int) -> Dict[int, float]:
    """A consumer's hourly kWh as the app displays it: net of the children it
    has given up (``subtract_from_parent_display``), never below zero."""
    from shelly_analyzer.services.net_display import net_display_children
    out = dict(_series_map(db, key, start_ts, end_ts))
    kids = net_display_children(getattr(cfg, "devices", []) or []).get(str(key), [])
    for ck in kids:
        for h, k in _series_map(db, ck, start_ts, end_ts).items():
            if h in out:
                out[h] = max(0.0, out[h] - max(0.0, k))
    return out


def measured_hours(db, cfg, start_ts: int, end_ts: int) -> Dict[str, int]:
    """How many hours of ``[start_ts, end_ts)`` hold data, per source.

    ``grid`` and ``pv`` are the supply meters, ``circuits`` the hours in which at
    least one consumer was measured. A comparison of two periods needs this: a
    sum over half a period is not comparable with a sum over a whole one.
    """
    grid_key, pv_key, _ = _resolve_source_keys(cfg)
    last = end_ts - 1  # the hourly query includes its upper bound
    circuits: set = set()
    for k in consumer_keys(cfg):
        circuits.update(_series_map(db, k, start_ts, last))
    return {"grid": len(_series_map(db, grid_key, start_ts, last)),
            "pv": len(_series_map(db, pv_key, start_ts, last)),
            "circuits": len(circuits)}


@dataclass
class Co2Breakdown:
    """A physically consistent CO₂ attribution over a time range (all kg).

    Feed-in (export) is energy leaving the property: it is **never** valued as a
    negative footprint or a credit here — the CO₂ tab must never show negative
    grams. Every consumed kWh is charged the intensity of the source that
    actually served it in that hour: grid import at the (hourly) grid mix, PV
    self-consumption and battery discharge at their embodied factors.
    """

    property_kg: float = 0.0        # on-site consumption footprint (owner + tenant), ≥ 0
    owner_kg: float = 0.0
    tenant_kg: float = 0.0
    tenant_breakdown: Dict[str, float] = field(default_factory=dict)  # name → kg
    grid_kg: float = 0.0            # operational grid-import CO₂
    pv_embodied_kg: float = 0.0     # embodied CO₂ of directly self-consumed PV
    battery_embodied_kg: float = 0.0
    solar_saved_kg: float = 0.0     # avoided vs. buying the same solar energy from the grid
    load_kwh: float = 0.0           # total on-site consumption
    pv_self_kwh: float = 0.0        # PV used on-site directly (not stored, not exported)
    battery_discharge_kwh: float = 0.0
    grid_import_kwh: float = 0.0
    tenant_load_kwh: float = 0.0
    effective_intensity: float = 0.0   # property_kg × 1000 / load_kwh (g/kWh)
    grid_intensity_avg: float = 0.0
    solar_share_pct: float = 0.0    # share of non-battery load served by PV
    autarky_pct: float = 0.0
    has_solar: bool = False
    # Added with the one-bus chain (v17): where the battery's energy came from,
    # what the exported surplus displaces, and the factors used.
    battery_origin_kg: float = 0.0     # origin of the discharged energy (PV/grid at charge time)
    battery_charge_kwh: float = 0.0
    battery_grid_charge_kwh: float = 0.0
    battery_intensity_avg: float = 0.0  # g/kWh of a discharged kWh, origin + manufacturing
    export_kwh: float = 0.0
    export_saved_kg: float = 0.0       # avoided at the neighbours' by the exported surplus
    pv_production_kwh: float = 0.0
    pv_mfg_g_per_kwh: float = 40.0
    battery_mfg_g_per_kwh: float = 20.0

    def as_dict(self) -> Dict[str, Any]:
        return {
            "net_kg": round(self.property_kg, 3),
            "property_kg": round(self.property_kg, 3),
            "owner_kg": round(self.owner_kg, 3),
            "tenant_kg": round(self.tenant_kg, 3),
            "tenant_breakdown": {k: round(v, 3) for k, v in self.tenant_breakdown.items()},
            "grid_kg": round(self.grid_kg, 3),
            "pv_embodied_kg": round(self.pv_embodied_kg, 3),
            "battery_embodied_kg": round(self.battery_embodied_kg, 3),
            "solar_saved_kg": round(self.solar_saved_kg, 3),
            "load_kwh": round(self.load_kwh, 3),
            "self_consumption_kwh": round(self.pv_self_kwh, 3),
            "battery_discharge_kwh": round(self.battery_discharge_kwh, 3),
            "grid_import_kwh": round(self.grid_import_kwh, 3),
            "tenant_load_kwh": round(self.tenant_load_kwh, 3),
            "effective_intensity": round(self.effective_intensity, 1) if self.load_kwh > 0 else None,
            "grid_intensity": round(self.grid_intensity_avg, 1),
            "solar_share_pct": round(self.solar_share_pct, 1) if self.load_kwh > 0 else None,
            "autarky_pct": round(self.autarky_pct, 1) if self.load_kwh > 0 else None,
            "battery_kg": round(self.battery_origin_kg + self.battery_embodied_kg, 3),
            "battery_origin_kg": round(self.battery_origin_kg, 3),
            "battery_charge_kwh": round(self.battery_charge_kwh, 3),
            "battery_grid_charge_kwh": round(self.battery_grid_charge_kwh, 3),
            "battery_intensity": round(self.battery_intensity_avg, 1),
            "export_kwh": round(self.export_kwh, 3),
            "export_saved_kg": round(self.export_saved_kg, 3),
            "pv_production_kwh": round(self.pv_production_kwh, 3),
            "pv_mfg_g_per_kwh": round(self.pv_mfg_g_per_kwh, 1),
            "battery_mfg_g_per_kwh": round(self.battery_mfg_g_per_kwh, 1),
            "has_solar": bool(self.has_solar),
        }


def compute_co2(db, cfg, start_ts: int, end_ts: int,
                intensity_by_hour: Optional[Dict[int, float]] = None,
                default_intensity: float = 380.0,
                chain: Optional["SupplyChain"] = None) -> Co2Breakdown:
    """Attribute CO₂ to on-site consumption over ``[start_ts, end_ts)``.

    Built on :func:`build_supply_chain` — the one rule every CO₂ figure in the
    app follows: within an hour the house is one bus, every consumed kWh
    (owner or tenant) carries the hour's mix of grid import, direct PV and
    battery discharge. Export is charged nothing, so nothing is ever negative,
    and tenant + owner always equal the property.
    """
    di = float(default_intensity) if default_intensity and default_intensity > 0 else 380.0
    res = Co2Breakdown()
    tenant_keys, key_to_tenant = _tenant_key_map(cfg)
    if chain is None:
        chain = build_supply_chain(db, cfg, start_ts, end_ts, intensity_by_hour, di)
    res.pv_mfg_g_per_kwh = chain.pv_mfg
    res.battery_mfg_g_per_kwh = chain.bat_mfg

    if not chain.has_supply:
        # ── Grid-only home: no supply-side meter/PV configured. Every
        #    consumption device's positive hourly energy is a grid draw at the
        #    grid mix; feed-in is impossible here, so nothing is ever negative.
        tenant_set = set(tenant_keys)
        int_sum = 0.0
        int_n = 0
        seen_hours: set = set()
        for dk in consumer_keys(cfg):
            is_tenant = dk in tenant_set
            tname = key_to_tenant.get(dk, "")
            for h, k in consumer_hourly(db, cfg, dk, start_ts, end_ts).items():
                if k <= 0:
                    continue
                ci = chain.grid_intensity(h)
                g = k * ci
                res.property_kg += g / 1000.0
                res.grid_kg += g / 1000.0
                res.grid_import_kwh += k
                res.load_kwh += k
                if is_tenant:
                    res.tenant_kg += g / 1000.0
                    res.tenant_load_kwh += k
                    if tname:
                        res.tenant_breakdown[tname] = res.tenant_breakdown.get(tname, 0.0) + g / 1000.0
                if int(h) not in seen_hours:
                    seen_hours.add(int(h))
                    int_sum += ci
                    int_n += 1
        res.owner_kg = max(0.0, res.property_kg - res.tenant_kg)
        res.grid_intensity_avg = (int_sum / int_n) if int_n else di
        res.effective_intensity = (res.property_kg * 1000.0 / res.load_kwh) if res.load_kwh > 0 else 0.0
        res.has_solar = False
        return res

    ten_s: Dict[int, Dict[str, float]] = {}
    for tk in tenant_keys:
        for h, k in _series_map(db, tk, start_ts, end_ts).items():
            row = ten_s.setdefault(int(h), {})
            tname = key_to_tenant[tk]
            row[tname] = row.get(tname, 0.0) + max(0.0, k)

    int_sum = 0.0
    int_n = 0
    stored_sum = 0.0
    for h, hm in chain.hours.items():
        res.grid_kg += hm.g_grid / 1000.0
        res.pv_embodied_kg += hm.g_pv / 1000.0
        res.battery_embodied_kg += hm.g_bat_mfg / 1000.0
        res.battery_origin_kg += (hm.g_bat - hm.g_bat_mfg) / 1000.0
        res.property_kg += hm.grams / 1000.0
        res.load_kwh += hm.load
        res.pv_self_kwh += hm.pv_direct
        res.battery_discharge_kwh += hm.bdis
        res.battery_charge_kwh += hm.bch
        res.battery_grid_charge_kwh += hm.bch_grid
        res.grid_import_kwh += hm.gi
        res.export_kwh += hm.ge
        res.pv_production_kwh += hm.pv
        # What this solar+battery energy would have cost from the grid — and
        # what the exported surplus displaces at the neighbours'.
        res.solar_saved_kg += max(0.0, (hm.pv_direct + hm.bdis) * hm.ci - hm.g_pv - hm.g_bat) / 1000.0
        res.export_saved_kg += max(0.0, hm.ge * (hm.ci - chain.pv_mfg)) / 1000.0
        stored_sum += hm.bdis * hm.bat_int
        int_sum += hm.ci
        int_n += 1
        for tname, tk in ten_s.get(h, {}).items():
            tk_c = min(tk, hm.load)          # a circuit cannot draw more than the bus carried
            tg = tk_c * hm.mix_for("tenant")
            res.tenant_breakdown[tname] = res.tenant_breakdown.get(tname, 0.0) + tg / 1000.0
            res.tenant_kg += tg / 1000.0
            res.tenant_load_kwh += tk_c
    # Tenant hours the supply series did not cover (a sub-meter synced ahead of
    # the inverter feed) are grid hours — nothing else can have served them.
    for h, row in ten_s.items():
        if h in chain.hours:
            continue
        ci = chain.grid_intensity(h)
        for tname, tk in row.items():
            tg = tk * ci
            res.tenant_breakdown[tname] = res.tenant_breakdown.get(tname, 0.0) + tg / 1000.0
            res.tenant_kg += tg / 1000.0
            res.tenant_load_kwh += tk
            res.property_kg += tg / 1000.0
            res.grid_kg += tg / 1000.0
            res.load_kwh += tk
            res.grid_import_kwh += tk

    res.owner_kg = max(0.0, res.property_kg - res.tenant_kg)
    res.grid_intensity_avg = (int_sum / int_n) if int_n else di
    res.effective_intensity = (res.property_kg * 1000.0 / res.load_kwh) if res.load_kwh > 0 else 0.0
    res.battery_intensity_avg = (stored_sum / res.battery_discharge_kwh) if res.battery_discharge_kwh > 0 else 0.0
    nonbat = res.load_kwh - res.battery_discharge_kwh
    res.solar_share_pct = (res.pv_self_kwh / nonbat * 100.0) if nonbat > 0 else 0.0
    res.autarky_pct = min(100.0, max(0.0, (1.0 - res.grid_import_kwh / res.load_kwh) * 100.0)) if res.load_kwh > 0 else 0.0
    res.has_solar = (res.pv_embodied_kg > 0.0 or res.battery_embodied_kg > 0.0
                     or res.battery_origin_kg > 0.0 or res.solar_saved_kg > 0.0 or res.pv_production_kwh > 0.0)
    return res


def compute_grid_cost_share(db, cfg, ranges, chain: Optional["SupplyChain"] = None) -> List[float]:
    """Per time-bucket fraction of the **owner's** consumption drawn from the grid.

    This is the rate an owner circuit (Haus, Wallbox, …) should be priced at:
    only grid-sourced energy costs money; directly self-consumed PV and battery
    discharge are free. Same physics as the CO₂ chain (one bus per hour — see
    :func:`build_supply_chain`): the owner's kWh in an hour carry the hour's
    grid fraction, and a battery charged FROM the grid is paid for in the hour
    it was charged (its discharge is then free, not paid twice).

    ``ranges`` is a list of ``(start_ts, end_ts)`` tuples (the plots buckets).
    Returns a list aligned with ``ranges``; ``1.0`` (full tariff) for buckets
    with no data or when no PV/grid meter is configured.
    """
    n = len(ranges)
    valid = [(a, b) for (a, b) in ranges if a is not None and b is not None]
    if not valid:
        return [1.0] * n
    lo = min(a for a, b in valid)
    hi = max(b for a, b in valid)
    if chain is None:
        chain = build_supply_chain(db, cfg, lo, hi)
    if not chain.has_supply:
        return [1.0] * n
    tenant_keys, _ = _tenant_key_map(cfg)
    ten_s: Dict[int, float] = {}
    for tk in tenant_keys:
        for h, k in _series_map(db, tk, lo, hi).items():
            ten_s[h] = ten_s.get(h, 0.0) + max(0.0, k)
    keys = sorted(chain.hours)

    shares: List[float] = []
    for ab in ranges:
        a, b = (ab[0], ab[1]) if ab else (None, None)
        if a is None or b is None:
            shares.append(1.0)
            continue
        owner_grid = owner_total = 0.0
        for h in keys:
            if h < a or h >= b:
                continue
            hm = chain.hours[h]
            tl = min(max(0.0, ten_s.get(h, 0.0)), hm.load)
            own = max(0.0, hm.load - tl)
            owner_grid += own * hm.split_for("owner")[0] + hm.bch_grid
            owner_total += own + hm.bch_grid
        shares.append(min(1.0, max(0.0, owner_grid / owner_total)) if owner_total > 0 else 1.0)
    return shares


def tenant_solar_share_buckets(db, cfg, ranges) -> List[float]:
    """Per time-bucket fraction (0..1) of the tenant's load covered by genuine
    **PV surplus** — the grid-parallel tenant's solar share, matching the live
    tile's :func:`instantaneous_solar_share`.

    The tenant is served **last**, after the owner's consumption and any battery
    charging, so every kWh of grid import **and** battery discharge is charged to
    the tenant first (owner priority); only PV that spills past the whole house
    reaches the tenant. This is deliberately **not** ``PV_direct / pool`` (which
    credits the tenant with a proportional slice of PV even while the battery is
    discharging to cover an owner deficit — i.e. when there is no surplus at all)
    and **not** ``1 − compute_grid_cost_share`` (the *owner's* fraction, which
    folds in free battery discharge and would green the tenant on a battery-fed
    night). Per hour, with sign conventions per the module docstring:

        tenant_pv = max(0, tenant_load − grid_import − battery_discharge)

    and the bucket share is ``Σ tenant_pv / Σ tenant_load``.

    Returns a list aligned with ``ranges``; ``0.0`` (full grid) for buckets with
    no tenant load or when no PV/grid meter is configured.
    """
    import pandas as pd

    n = len(ranges)
    grid_key, pv_key, batt_key = _resolve_source_keys(cfg)
    if not grid_key and not pv_key:
        return [0.0] * n
    valid = [(a, b) for (a, b) in ranges if a is not None and b is not None]
    if not valid:
        return [0.0] * n
    lo = min(a for a, b in valid)
    hi = max(b for a, b in valid)

    def _ser(key: str) -> Dict[int, float]:
        out: Dict[int, float] = {}
        if not key:
            return out
        try:
            df = db.query_hourly(key, start_ts=lo, end_ts=int(hi) - 1)
        except Exception:
            return out
        if df is None or df.empty or "kwh" not in df.columns:
            return out
        for h, k in zip(df["hour_ts"], pd.to_numeric(df["kwh"], errors="coerce").fillna(0.0)):
            out[int(h)] = float(k)
        return out

    g_s = _ser(grid_key)
    pv_s = _ser(pv_key)
    b_s = _ser(batt_key)
    tenant_keys, _ = _tenant_key_map(cfg)
    ten_s: Dict[int, float] = {}
    for tk in tenant_keys:
        for h, k in _ser(tk).items():
            ten_s[h] = ten_s.get(h, 0.0) + max(0.0, k)
    all_hours = sorted(set(g_s) | set(pv_s) | set(b_s) | set(ten_s))

    shares: List[float] = []
    for ab in ranges:
        a, b = (ab[0], ab[1]) if ab else (None, None)
        if a is None or b is None:
            shares.append(0.0)
            continue
        pv_sum = tl_sum = 0.0
        for h in all_hours:
            if h < a or h >= b:
                continue
            pv = max(0.0, pv_s.get(h, 0.0))
            if pv <= 0.0:
                # No PV that hour → no green to attribute (still counts as load).
                tl_sum += max(0.0, ten_s.get(h, 0.0))
                continue
            g_imp = max(0.0, g_s.get(h, 0.0))
            b_dis = max(0.0, -b_s.get(h, 0.0))
            tl = max(0.0, ten_s.get(h, 0.0))
            pv_sum += max(0.0, tl - g_imp - b_dis)
            tl_sum += tl
        shares.append(min(1.0, max(0.0, pv_sum / tl_sum)) if tl_sum > 0 else 0.0)
    return shares


def compute_balance(db, cfg, start_ts: int, end_ts: int,
                    live_today_kwh: Optional[Dict[str, float]] = None,
                    today_start_ts: Optional[int] = None) -> EnergyBalance:
    """Compute the household energy balance for ``[start_ts, end_ts)``.

    ``live_today_kwh`` (device_key → today's kWh from the live store) and
    ``today_start_ts`` (local-midnight epoch) let the balance stay correct for the
    current day: real sub-meters (tenant Shellys) only reach the DB on sync, so
    their hourly rollups lag intraday. When both are given and the period covers
    today, the tenant load uses hourly rollups up to today's midnight plus the
    live daily accumulator for today — no double count, always current.

    Everything is optional: with no PV/grid meter configured the balance simply
    reports the grid figures it can find (or zeros), and callers fall back to the
    legacy per-device costing. ``has_pv`` / ``has_grid_meter`` tell the caller
    whether a solar-aware breakdown is meaningful.
    """
    bal = EnergyBalance()

    # ── Which series are the sources. One resolver for the whole module: the
    #    chain, the CO₂ breakdown and device_role() all ask _resolve_source_keys,
    #    and this function used to resolve the battery on its own — a Shelly
    #    measuring the battery (SolarConfig.battery_device_key) was honoured
    #    everywhere EXCEPT here, so the balance reported has_battery False and a
    #    total_load short by (discharge − charge) while the Costs and CO₂ tabs
    #    had it right. Resolving once removes the divergence. ─────────────────
    grid_key, pv_key, batt_key = _resolve_source_keys(cfg)
    if grid_key:
        imp, exp = _hourly_split(db, grid_key, start_ts, end_ts)
        bal.grid_import_kwh = imp
        bal.grid_export_kwh = exp
        bal.has_grid_meter = True

    # ── PV production (measured). ────────────────────────────────────────────
    if pv_key:
        prod, _ = _hourly_split(db, pv_key, start_ts, end_ts)
        if prod > 0:
            bal.pv_production_kwh = prod
            bal.has_pv = True

    # ── Battery charge / discharge. ──────────────────────────────────────────
    if batt_key:
        charge, discharge = _hourly_split(db, batt_key, start_ts, end_ts)
        if charge > 0 or discharge > 0:
            bal.battery_charge_kwh = charge
            bal.battery_discharge_kwh = discharge
            bal.has_battery = True
    try:
        from shelly_analyzer.services.pv_source import latest_readings
        _lr = latest_readings()
        if _lr.get("soc_pct") is not None:
            bal.battery_soc_pct = float(_lr["soc_pct"])
    except Exception:
        pass

    # ── Self-consumed PV = production − export (clamped). ────────────────────
    bal.self_consumption_kwh = max(0.0, bal.pv_production_kwh - bal.grid_export_kwh)

    # ── Total load from the supply-side identity (no sub-meter double count):
    #    load = grid_import − grid_export + pv_production − charge + discharge.
    if bal.has_grid_meter or bal.has_pv:
        bal.total_load_kwh = max(0.0, (
            bal.grid_import_kwh - bal.grid_export_kwh
            + bal.pv_production_kwh
            - bal.battery_charge_kwh + bal.battery_discharge_kwh
        ))

    # ── Tenant circuits: billed at the full tariff regardless of solar. ──────
    tenant_cfg = getattr(cfg, "tenant", None)
    tenant_keys, key_to_tenant = _tenant_key_map(cfg)
    _use_live = (live_today_kwh is not None and today_start_ts is not None
                 and end_ts > int(today_start_ts))
    for k in tenant_keys:
        if _use_live:
            # Hourly rollups strictly BEFORE today's midnight (synced days) + live
            # daily accumulator for today (real sub-meters lag the DB until sync).
            # query_hourly bounds are inclusive, so end at midnight-1 to exclude
            # today's midnight-hour bucket (else it double-counts with live).
            cap = max(int(today_start_ts), int(start_ts))
            kwh = max(0.0, _hourly_sum(db, k, start_ts, cap - 1))
            kwh += max(0.0, float((live_today_kwh or {}).get(k, 0.0) or 0.0))
        else:
            kwh = max(0.0, _hourly_sum(db, k, start_ts, end_ts))
        if kwh <= 0:
            continue
        tname = key_to_tenant.get(k, "Tenant")
        bal.tenant_breakdown[tname] = bal.tenant_breakdown.get(tname, 0.0) + kwh
        bal.tenant_load_kwh += kwh
    bal.tenant_names = list(bal.tenant_breakdown.keys())

    # ── An installation of plugs only: there is no grid/PV series to read the
    #    load off, so the load is the sum of the top-level plugs. Nothing else
    #    is claimed — no grid import, no feed-in, no PV (has_* stay False).
    #    A meter anywhere makes plug_only_keys() empty: this block then does not run.
    if not (bal.has_grid_meter or bal.has_pv) and plug_only_keys(cfg):
        total = 0.0
        for k in consumer_keys(cfg):
            # The live accumulator stands in for today's hours only where the
            # live store has one for this plug; otherwise the rollup is all there is.
            if _use_live and k in (live_today_kwh or {}):
                cap = max(int(today_start_ts), int(start_ts))
                kwh = max(0.0, _hourly_sum(db, k, start_ts, cap - 1))
                kwh += max(0.0, float((live_today_kwh or {}).get(k, 0.0) or 0.0))
            else:
                kwh = max(0.0, _hourly_sum(db, k, start_ts, end_ts))
            total += kwh
        bal.total_load_kwh = total
        bal.plugs_only = True

    # Owner load = total − tenant (never negative). When we have no supply-side
    # load (grid-only, no meter), leave owner_load at 0 — the caller uses the
    # legacy per-device table instead.
    if bal.total_load_kwh > 0:
        bal.owner_load_kwh = max(0.0, bal.total_load_kwh - bal.tenant_load_kwh)
        bal.autarky_pct = min(100.0, max(0.0,
            (1.0 - bal.grid_import_kwh / bal.total_load_kwh) * 100.0))
    bal.self_sufficiency_pct = bal.autarky_pct

    return bal


# ─────────────────────────────────────────────────────────────────────────────
# Per-consumer source attribution at sample resolution
#
# compute_grid_cost_share() answers "what fraction of the owner's energy came
# from the grid in this hour" — enough to price a whole day, but not to price a
# single charge: a surplus (PV) charge modulates *with* the sun, so it collects
# a larger solar share than the hour's average load does, and a charge that
# starts at 17:50 must not be priced with the whole 17:00 hour.  The functions
# below do the same physics on the raw samples inside a given window.
# ─────────────────────────────────────────────────────────────────────────────

# An interval longer than this is a data gap, not a measurement: cap it so a
# missing hour cannot be integrated as if the last known power had persisted.
# Same cap the Shelly sample ingest uses when it integrates interval energy.
_SPLIT_MAX_DT_S = 600


def _gap_cap(ts) -> float:
    """How long an interval may be before it counts as a hole, for THIS series.

    🔴 A fixed 10 minutes is only right for an installation that samples faster
    than that. On one polling every 15 minutes — demo mode does, and so does a
    Shelly on a slow schedule — every interval was clipped from 900 s to 600 s,
    so the window came out two-thirds "covered" and a 20-minute poll would have
    fallen under the coverage floor and silently lost its source split
    altogether. The cap follows the series' own cadence, and only a real hole
    (well beyond the normal spacing) is still treated as one.
    """
    import numpy as np

    if ts is None or len(ts) < 3:
        return float(_SPLIT_MAX_DT_S)
    step = float(np.median(np.diff(ts)))
    if not (step > 0):
        return float(_SPLIT_MAX_DT_S)
    return max(float(_SPLIT_MAX_DT_S), 2.5 * step)


@dataclass
class SourceSplit:
    """Where one consumer's energy came from over one window (all kWh)."""

    solar_kwh: float = 0.0        # PV consumed directly, never stored or exported
    battery_kwh: float = 0.0      # discharged from the house battery
    grid_kwh: float = 0.0         # bought from the grid
    load_kwh: float = 0.0         # the consumer's own energy over the window
    covered_s: float = 0.0        # seconds of the window backed by supply samples
    window_s: float = 0.0
    resolution: str = "none"      # "samples" | "none"

    @property
    def coverage(self) -> float:
        """0..1 — how much of the window the supply meters actually covered."""
        if self.window_s <= 0:
            return 0.0
        return min(1.0, max(0.0, self.covered_s / self.window_s))

    def fractions(self) -> Optional[tuple]:
        """(solar, battery, grid) normalised to 1, or None when nothing is known.

        The three parts are *shares*, deliberately not absolute energies: the
        caller applies them to the consumer's own measured energy so the parts
        always add up to the whole the user sees, whatever small drift there is
        between the wallbox meter and the supply meters.
        """
        total = self.solar_kwh + self.battery_kwh + self.grid_kwh
        if total <= 1e-9:
            return None
        return (self.solar_kwh / total, self.battery_kwh / total,
                self.grid_kwh / total)


def _ts_seconds(series):
    """A pandas timestamp/epoch column as an int64 epoch-seconds numpy array."""
    import numpy as np
    import pandas as pd

    if pd.api.types.is_datetime64_any_dtype(series):
        if getattr(series.dt, "tz", None) is not None:
            series = series.dt.tz_convert("UTC").dt.tz_localize(None)
        return series.astype("datetime64[s]").astype("int64").to_numpy()
    return pd.to_numeric(series, errors="coerce").fillna(0).astype("int64").to_numpy()


def _power_series(db, key: str, start_ts: int, end_ts: int):
    """``(ts[], watt[])`` for one device over a range, or ``(None, None)``.

    Reads **only** ``total_power``: the samples table carries around forty
    columns, and a ``SELECT *`` over a multi-hour window costs twenty times what
    the one column needed here does.
    """
    import numpy as np
    import pandas as pd

    if not key:
        return None, None
    df = None
    try:
        df = db.query_samples(key, start_ts=int(start_ts), end_ts=int(end_ts),
                              columns=["total_power"])
    except TypeError:
        # A storage backend (or a test double) without the columns parameter.
        try:
            df = db.query_samples(key, start_ts=int(start_ts), end_ts=int(end_ts))
        except Exception:
            return None, None
    except Exception:
        return None, None
    if df is None or getattr(df, "empty", True):
        return None, None
    if "timestamp" not in df.columns or "total_power" not in df.columns:
        return None, None
    ts = _ts_seconds(df["timestamp"])
    w = pd.to_numeric(df["total_power"], errors="coerce").fillna(0.0).to_numpy(dtype=float)
    if ts.size == 0:
        return None, None
    order = np.argsort(ts, kind="stable")
    return ts[order], w[order]


def _hold(grid_ts, src_ts, src_w):
    """Forward-fill ``src`` onto ``grid_ts``: value and age of the sample used.

    Returns ``(values, age_s)``; ``age_s`` is ``inf`` before the first sample so
    the caller can refuse to attribute a stretch no meter has seen.
    """
    import numpy as np

    if src_ts is None or src_ts.size == 0:
        return (np.zeros(grid_ts.size), np.full(grid_ts.size, np.inf))
    idx = np.searchsorted(src_ts, grid_ts, side="right") - 1
    ok = idx >= 0
    safe = np.where(ok, idx, 0)
    vals = np.where(ok, src_w[safe], 0.0)
    age = np.where(ok, grid_ts - src_ts[safe], np.inf)
    return vals, age


def _attribute(db, a, b, pad, g_ts, g_w, gr_ts, gr_w, pv_ts, pv_w,
               bt_ts, bt_w, tenant_keys):
    """Per sample: what fed the consumer, in watts.

    The one place the attribution is written down. :func:`consumer_source_split`
    integrates the result, :func:`consumer_source_series` plots it — if the rule
    lived in both, one copy would drift and the chart would stop matching the
    price under it.

    Returns ``(load_w, solar_w, battery_w, grid_w, grid_age_s)``, all aligned
    with ``g_ts``. The three source arrays add up to ``load_w`` wherever a
    supply was measured, and to less where none was.
    """
    import numpy as np

    grid_v, grid_age = _hold(g_ts, gr_ts, gr_w)
    pv_v, _ = _hold(g_ts, pv_ts, pv_w)
    bt_v, _ = _hold(g_ts, bt_ts, bt_w)

    ten_v = np.zeros(g_ts.size)
    for tk in tenant_keys:
        t_ts, t_w = _power_series(db, tk, a - pad, b)
        tv, _ = _hold(g_ts, t_ts, t_w)
        ten_v += np.maximum(0.0, tv)

    g_imp = np.maximum(0.0, grid_v)
    g_exp = np.maximum(0.0, -grid_v)
    b_chg = np.maximum(0.0, bt_v)
    b_dis = np.maximum(0.0, -bt_v)
    pv_direct = np.maximum(0.0, np.maximum(0.0, pv_v) - g_exp - b_chg)
    pool = pv_direct + g_imp
    t_load = np.minimum(ten_v, pool)
    own_nb = np.maximum(0.0, pool - t_load)
    with np.errstate(divide="ignore", invalid="ignore"):
        own_grid = np.where(pool > 0, own_nb * g_imp / pool, 0.0)
        own_solar = np.where(pool > 0, own_nb * pv_direct / pool, 0.0)
    own_total = own_nb + b_dis
    load = np.maximum(0.0, g_w)
    with np.errstate(divide="ignore", invalid="ignore"):
        share = np.where(own_total > 0, np.minimum(1.0, load / own_total), 0.0)

    return (load, share * own_solar, share * b_dis, share * own_grid, grid_age)


def consumer_source_split(db, cfg, windows, load_key: str = "",
                          load_ts=None, load_w=None) -> List["SourceSplit"]:
    """Split one consumer's energy per window into solar / battery / grid.

    ``windows`` is a list of ``(start_ts, end_ts)``. The consumer's own power
    series is read from ``load_key`` unless ``load_ts``/``load_w`` are supplied
    (the EV log already holds the wallbox samples and must not read them twice).

    The physics is the one the Costs tab already prices every owner circuit
    with — :func:`compute_grid_cost_share` — evaluated on samples instead of
    whole hours. Per interval, with the module's sign conventions:

        G_imp = max(0, grid)              G_exp = max(0, −grid)
        B_chg = max(0, batt)              B_dis = max(0, −batt)
        PV_direct = max(0, pv − G_exp − B_chg)   # PV that reached the loads
        pool      = PV_direct + G_imp            # the non-battery supply bus

    The tenant is grid-parallel and never battery-fed, so it takes its slice of
    the pool first; the battery serves the owner only:

        own_nb   = max(0, pool − tenant_load)
        own_total = own_nb + B_dis

    and the consumer, being one of the owner's loads, takes its **proportional**
    share of what fed the owner in that instant:

        w = min(1, P_consumer / own_total)

    Proportional and not "the EV is the marginal load, so it gets the grid
    first": every other owner circuit in this app is priced pro-rata, and the
    shares of all consumers then add up to exactly what the house drew. Charging
    the car is not what made the grid import happen, and there is no measurement
    that could say otherwise.
    """
    import numpy as np

    out: List[SourceSplit] = []
    grid_key, pv_key, batt_key = _resolve_source_keys(cfg)
    tenant_keys, _ = _tenant_key_map(cfg)
    # No supply-side meter at all ⇒ nothing can be attributed; every window
    # comes back empty and the caller keeps flat pricing.
    if not grid_key or not (pv_key or batt_key):
        return [SourceSplit(window_s=max(0.0, float(b - a))) for a, b in windows]

    have_load = load_ts is not None and load_w is not None and len(load_ts) > 0

    for (a, b) in windows:
        a, b = int(a), int(b)
        res = SourceSplit(window_s=max(0.0, float(b - a)))
        if b <= a:
            out.append(res)
            continue

        # The consumer's timestamps are the natural grid: its energy is what we
        # are attributing, and the supply series only has to say what fed it.
        if have_load:
            g_ts, g_w = load_ts, load_w
        else:
            g_ts, g_w = _power_series(db, load_key, a, b)
        if g_ts is not None and g_ts.size:
            # Clip here and not only at the caller: a storage backend that
            # answers a range generously (or a live tail concatenated on) would
            # otherwise integrate energy from outside the charge into it.
            m = (g_ts >= a) & (g_ts <= b)
            g_ts, g_w = g_ts[m], g_w[m]
        if g_ts is None or g_ts.size < 2:
            out.append(res)
            continue

        # Supply series are read one window wider than the window itself so the
        # forward fill has a value at the very first sample instead of starting
        # blind (they are polled every 15 s … 1 min, an hour is plenty).
        pad = 3600
        gr_ts, gr_w = _power_series(db, grid_key, a - pad, b)
        pv_ts, pv_w = _power_series(db, pv_key, a - pad, b)
        bt_ts, bt_w = _power_series(db, batt_key, a - pad, b)
        if gr_ts is None:
            out.append(res)
            continue

        parts = _attribute(db, a, b, pad, g_ts, g_w, gr_ts, gr_w, pv_ts, pv_w,
                           bt_ts, bt_w, tenant_keys)
        load, sol_w, bat_w, grd_w, grid_age = parts

        # Trapezoidal integration over the consumer's own intervals; an interval
        # longer than the gap cap is data loss, not a measurement.
        cap = _gap_cap(g_ts)
        dt = np.diff(g_ts).astype(float)
        dt = np.minimum(dt, cap)
        dt = np.maximum(dt, 0.0)

        def _integrate(v):
            return float(np.sum((v[:-1] + v[1:]) * 0.5 * dt)) / 3600.0 / 1000.0

        res.solar_kwh = _integrate(sol_w)
        res.battery_kwh = _integrate(bat_w)
        res.grid_kwh = _integrate(grd_w)
        res.load_kwh = _integrate(load)

        # Only stretches where the grid meter really had a recent sample count as
        # covered — a charge in a window the meter did not see must fall back to
        # flat pricing rather than silently read as 100 % grid.
        fresh = (grid_age[:-1] <= cap) & (grid_age[1:] <= cap)
        res.covered_s = float(np.sum(dt[fresh]))
        res.resolution = "samples"
        out.append(res)

    return out


def _load_only_series(g_ts, g_w, max_points: int, alles_netz: bool) -> dict:
    """The charge curve of a house that cannot split it — same shape, honest.

    Two very different houses end up here and they must not be told apart only
    by a footnote:

    * ``alles_netz`` — no PV, no battery anywhere in the configuration. Then the
      grid band IS the load curve. Nothing is being guessed: a house with no
      generation has no second source to have drawn from.
    * otherwise — generation exists, but this window has no attribution (no grid
      meter, or no data). The bands stay at zero and ``measured`` is false, so
      the reader draws the load line over hatching instead of a red area. An
      unmeasured share must never appear as a share.
    """
    import numpy as np

    n = int(max(1, min(int(max_points), g_ts.size)))
    if g_ts.size > n:
        edges = np.linspace(float(g_ts[0]), float(g_ts[-1]) + 1e-6, n + 1)
        idx = np.clip(np.searchsorted(edges, g_ts, side="right") - 1, 0, n - 1)
        cnt = np.bincount(idx, minlength=n).astype(float)
        keep = cnt > 0

        def _mean(v):
            return (np.bincount(idx, weights=v, minlength=n) /
                    np.where(cnt > 0, cnt, 1.0))[keep]

        ts_out = _mean(g_ts.astype(float)).astype("int64")
        load_o = _mean(g_w)
    else:
        ts_out, load_o = g_ts.astype("int64"), g_w

    dt = np.clip(np.diff(g_ts).astype(float), 0.0, _gap_cap(g_ts))
    lief = float(np.sum(dt[(g_w[:-1] > 1.0) | (g_w[1:] > 1.0)]))
    _kwh_lo = float(np.sum(0.5 * (g_w[:-1] + g_w[1:]) * dt)) / 3.6e6
    return {
        "ts": [int(x) for x in ts_out],
        "load_w": [round(float(x), 1) for x in load_o],
        "solar_w": [0.0] * len(ts_out),
        "battery_w": [0.0] * len(ts_out),
        "grid_w": ([round(float(x), 1) for x in load_o] if alles_netz
                   else [0.0] * len(ts_out)),
        # "measured" is about the SPLIT, not about the wallbox: the load curve
        # is measured in both cases. Where there is no generation the split is
        # settled by the house itself, so it counts as known.
        "measured": [bool(alles_netz)] * len(ts_out),
        "seconds": {
            "solar": 0.0, "battery": 0.0,
            "grid": round(lief, 0) if alles_netz else 0.0,
            "total": round(float(np.sum(dt)), 0),
        },
        "kwh": {
            "solar": 0.0, "battery": 0.0,
            "grid": round(_kwh_lo, 3) if alles_netz else 0.0,
            "total": round(_kwh_lo, 3),
        },
        "points": int(len(ts_out)),
        "raw_points": int(g_ts.size),
        "split": "grid_only" if alles_netz else "unknown",
    }


def consumer_source_series(db, cfg, start_ts: int, end_ts: int,
                           load_key: str = "", load_ts=None, load_w=None,
                           max_points: int = 360) -> Optional[dict]:
    """The same attribution, kept as a curve instead of a single number.

    Answers "when exactly was there grid draw, sun, battery — or all three at
    once" for one charge: per bucket the consumer's power and how many watts of
    it came from each source. The three always add up to the load wherever a
    supply was measured.

    Two things are worth keeping apart when reading it:

    * **Which sources were flowing** at a given minute is a measurement — the
      grid meter's sign, the battery's sign, the PV reading. Exact.
    * **How much of the car's power each one contributed** is an allocation:
      several loads share one bus, and electrons carry no labels. It follows the
      same pro-rata rule the price does, so the curve and the price under it can
      never tell different stories.

    Buckets are means over equal time slices (never every n-th sample: dropping
    samples would hide exactly the short grid spikes this is meant to show).

    The ``split`` key says which of three different statements the bands make:

    * ``"measured"`` — supplies were metered and attributed, as described above.
    * ``"grid_only"`` — this house has **no** PV and no battery configured, so
      every watt the wallbox drew came off the grid. That is not an assumption
      about the weather, it is the house: the band is red because there is
      nothing else it could be.
    * ``"unknown"`` — generation exists but the window cannot be attributed (no
      grid meter, or its series does not cover the charge). The load curve is
      still returned, the bands stay empty and ``measured`` is false everywhere,
      because painting it red here WOULD be a guess.

    Returns ``None`` only when there is no load curve at all.
    """
    import numpy as np

    grid_key, pv_key, batt_key = _resolve_source_keys(cfg)
    hat_erzeugung = bool(pv_key or batt_key)
    a, b = int(start_ts), int(end_ts)
    if b <= a:
        return None

    if load_ts is not None and load_w is not None and len(load_ts):
        g_ts, g_w = load_ts, load_w
    else:
        g_ts, g_w = _power_series(db, load_key, a, b)
    if g_ts is None or g_ts.size == 0:
        return None
    m = (g_ts >= a) & (g_ts <= b)
    g_ts, g_w = g_ts[m], g_w[m]
    if g_ts.size < 2:
        return None

    # 🔴 The charge curve must not hang on the solar equipment. Before, a house
    # without a grid meter or without PV got no curve at all — yet the wallbox
    # meter knows the exact course of every charge, and that is the picture the
    # owner (and the car app) came for. Only the SPLIT needs those meters.
    if not grid_key or not hat_erzeugung:
        return _load_only_series(g_ts, g_w, max_points,
                                 alles_netz=not hat_erzeugung)

    pad = 3600
    gr_ts, gr_w = _power_series(db, grid_key, a - pad, b)
    if gr_ts is None:
        return None
    pv_ts, pv_w = _power_series(db, pv_key, a - pad, b)
    bt_ts, bt_w = _power_series(db, batt_key, a - pad, b)
    tenant_keys, _ = _tenant_key_map(cfg)

    load, sol, bat, grd, grid_age = _attribute(
        db, a, b, pad, g_ts, g_w, gr_ts, gr_w, pv_ts, pv_w, bt_ts, bt_w, tenant_keys)
    seen = grid_age <= _gap_cap(g_ts)

    n = int(max(1, min(int(max_points), g_ts.size)))
    if g_ts.size > n:
        edges = np.linspace(float(g_ts[0]), float(g_ts[-1]) + 1e-6, n + 1)
        idx = np.clip(np.searchsorted(edges, g_ts, side="right") - 1, 0, n - 1)
        cnt = np.bincount(idx, minlength=n).astype(float)
        keep = cnt > 0

        def _mean(v):
            return (np.bincount(idx, weights=v, minlength=n) /
                    np.where(cnt > 0, cnt, 1.0))[keep]

        ts_out = _mean(g_ts.astype(float)).astype("int64")
        load_o, sol_o, bat_o, grd_o = _mean(load), _mean(sol), _mean(bat), _mean(grd)
        seen_o = _mean(seen.astype(float)) >= 0.5
    else:
        ts_out = g_ts.astype("int64")
        load_o, sol_o, bat_o, grd_o, seen_o = load, sol, bat, grd, seen

    # ── Make the three bands meet the load curve ───────────────────────────
    # The supply meters and the wallbox are separate devices sampled at
    # different instants, so at a ramp the bus can read 6.0 kW while the car
    # reads 6.6 kW. That gap is measurement skew, not a fourth source: spread it
    # over the three proportionally, exactly as the energy totals already do
    # (price_by_source applies the *fractions* to the measured energy). Without
    # this the stacked area would show a hole under the curve and invite the
    # reader to look for a source that does not exist.
    # Where nothing was measured the bands stay at zero and `measured` says so —
    # scaling zeros up would invent a mix out of nothing.
    tot_o = sol_o + bat_o + grd_o
    with np.errstate(divide="ignore", invalid="ignore"):
        k = np.where((tot_o > 1e-6) & seen_o, load_o / np.maximum(tot_o, 1e-9), 0.0)
    sol_o, bat_o, grd_o = sol_o * k, bat_o * k, grd_o * k

    # How long each source actually flowed — the exact half of the answer, and
    # the one a stacked band makes hard to read when a sliver is 2 % tall.
    dt = np.diff(g_ts).astype(float)
    dt = np.clip(dt, 0.0, _gap_cap(g_ts))
    def _secs(v, floor=1.0):
        on = (v[:-1] > floor) | (v[1:] > floor)
        return float(np.sum(dt[on]))

    # And how much each source delivered — the number the reader came for.
    # Integrated on the attributed samples (trapezoid, gaps capped), so the
    # three add up to the measured charge the same way the price does.
    # The same skew correction as the drawn bands, applied per sample, so the
    # three kWh add up to the charge (the raw attribution leaves the meter
    # skew between wallbox and supply meters as a hole).
    _tot_r = sol + bat + grd
    with np.errstate(divide="ignore", invalid="ignore"):
        _k_r = np.where((_tot_r > 1e-6) & seen, load / np.maximum(_tot_r, 1e-9), 0.0)

    def _kwh(v, scale=True):
        vv = v * _k_r if scale else v
        return float(np.sum(0.5 * (vv[:-1] + vv[1:]) * dt)) / 3.6e6

    return {
        "ts": [int(x) for x in ts_out],
        "load_w": [round(float(x), 1) for x in load_o],
        "solar_w": [round(float(x), 1) for x in sol_o],
        "battery_w": [round(float(x), 1) for x in bat_o],
        "grid_w": [round(float(x), 1) for x in grd_o],
        "measured": [bool(x) for x in seen_o],
        "seconds": {
            "solar": round(_secs(sol), 0),
            "battery": round(_secs(bat), 0),
            "grid": round(_secs(grd), 0),
            "total": round(float(np.sum(dt)), 0),
        },
        "kwh": {
            "solar": round(_kwh(sol), 3),
            "battery": round(_kwh(bat), 3),
            "grid": round(_kwh(grd), 3),
            "total": round(_kwh(g_w, scale=False), 3),
        },
        "points": int(len(ts_out)),
        "raw_points": int(g_ts.size),
        "split": "measured",
    }


def live_mix(pv_w: float, grid_w: float, batt_w: float, grid_intensity: float,
             pv_mfg: float = 40.0, battery_intensity: float = 62.0) -> Dict[str, float]:
    """The one-bus rule on instantaneous watts — what a kWh drawn RIGHT NOW emits.

    Same physics as :func:`build_supply_chain` for one instant: PV first covers
    export and charging, the rest serves loads; grid import beyond what charges
    the battery serves loads; battery discharge serves loads at the intensity
    of what it holds (``battery_intensity`` = the chain's last stored origin
    plus the storage's manufacturing footprint). Returns intensity in g/kWh
    and the three fractions; a house drawing nothing reports the grid mix.
    """
    try:
        pv = max(0.0, float(pv_w or 0.0))
        grid = float(grid_w or 0.0)
        batt = float(batt_w or 0.0)
        ci = float(grid_intensity or 0.0)
    except (TypeError, ValueError):
        return {"intensity": float(grid_intensity or 0.0), "grid": 1.0, "pv": 0.0, "battery": 0.0, "load_w": 0.0}
    if not all(v == v for v in (pv, grid, batt)):
        return {"intensity": ci, "grid": 1.0, "pv": 0.0, "battery": 0.0, "load_w": 0.0}
    gi = max(0.0, grid)
    ge = max(0.0, -grid)
    bch = max(0.0, batt)
    bdis = max(0.0, -batt)
    pv_after_export = max(0.0, pv - ge)
    bch_pv = min(bch, pv_after_export)
    bch_grid = max(0.0, bch - bch_pv)
    pv_direct = max(0.0, pv_after_export - bch_pv)
    gi_load = max(0.0, gi - bch_grid)
    load = pv_direct + gi_load + bdis
    if load <= 1e-9:
        return {"intensity": ci, "grid": 1.0, "pv": 0.0, "battery": 0.0, "load_w": 0.0}
    g = gi_load * ci + pv_direct * pv_mfg + bdis * battery_intensity
    return {"intensity": g / load, "grid": gi_load / load, "pv": pv_direct / load,
            "battery": bdis / load, "load_w": load}


def live_mix_for_role(cfg, role: Optional[str], pv_w: float, grid_w: float, batt_w: float,
                      tenant_w: float, grid_intensity: float, pv_mfg: float = 40.0,
                      battery_intensity: float = 62.0) -> Dict[str, float]:
    """:func:`live_mix` for one circuit. On a one-bus home (or for the house
    itself, ``role`` None) it IS the house mix. With grid-parallel tenants
    (``solar.battery_feeds_tenants`` False) a tenant circuit is green only
    with the property's export — the live tile's rule
    (:func:`instantaneous_solar_share`) — and never battery; the owner's
    circuits get the rest of the bus, the whole discharge included.
    """
    house = live_mix(pv_w, grid_w, batt_w, grid_intensity, pv_mfg, battery_intensity)
    feeds = bool(getattr(getattr(cfg, "solar", None), "battery_feeds_tenants", False))
    if feeds or role not in ("owner", "tenant"):
        return house
    ci = float(grid_intensity or 0.0)
    tl = max(0.0, float(tenant_w or 0.0))
    fpv_t = instantaneous_solar_share(pv_w, grid_w, batt_w, tl) if tl > 1e-9 else 0.0
    if role == "tenant":
        return {"intensity": fpv_t * pv_mfg + (1.0 - fpv_t) * ci, "grid": 1.0 - fpv_t,
                "pv": fpv_t, "battery": 0.0, "load_w": tl}
    load = float(house.get("load_w") or 0.0)
    if load <= 1e-9:
        return house
    tl = min(tl, load)
    og = max(0.0, house["grid"] * load - (1.0 - fpv_t) * tl)
    op = max(0.0, house["pv"] * load - fpv_t * tl)
    ob = house["battery"] * load
    tot = og + op + ob
    if tot <= 1e-9:
        # The tenant took the whole bus (its meter reads more than the
        # supply meters carry): nothing is left to split, the owner's draw
        # is the house mix — not the grid.
        return house
    return {"intensity": (og * ci + op * pv_mfg + ob * battery_intensity) / tot,
            "grid": og / tot, "pv": op / tot, "battery": ob / tot, "load_w": tot}


def tenant_watts_now(cfg, watts_by_key: Dict[str, float]) -> float:
    """Sum of the tenant circuits' draw right now (W) from a ``key → W`` map."""
    tenant_keys, _ = _tenant_key_map(cfg)
    return sum(max(0.0, float(watts_by_key.get(k, 0.0) or 0.0)) for k in tenant_keys)


# ─────────────────────────────────────────────────────────────────────────────
# One source of truth for the REPORTS (daily / monthly digest, manual export)
#
# The reports historically summed every configured device — grid meter, PV
# series, battery and tenant circuits included. That repeats the double count
# :func:`household_keys` was written to stop on the Costs tab (a sub-meter
# behind a house meter counted twice), and adds two mistakes only a report
# made: a PV series is *generation*, so adding it inflates "consumption", and a
# grid meter is the *supply*, not a load. On a grid-only home with no
# sub-metering the naive sum happens to be right, which is why this survived —
# on an installation with solar, a battery, a tenant circuit and a meter behind
# a meter, every kWh and every euro on the report was wrong while the app's own
# tabs were right.
#
# Everything below therefore routes through one function, so the digest text,
# the digest PDF and the manual export can never drift apart again.
# ─────────────────────────────────────────────────────────────────────────────


@dataclass
class ReportConsumption:
    """What a report may print for a period: consumption, split and cost.

    ``basis`` says where ``total_kwh`` came from and belongs in the report, so a
    reader can tell a metered balance from a sum of circuits:

    ``"supply"``
        The supply-side identity of :func:`compute_balance`
        (grid import − export + PV − charge + discharge). Available as soon as a
        grid meter or a PV series exists; immune to sub-meter double counting.
    ``"devices"``
        Sum of the consumer circuits, each meter once (:func:`consumer_keys`),
        every one net of the children it has given up. The only basis available
        on a grid-only installation, and correct there.
    """

    basis: str = "devices"
    total_kwh: float = 0.0
    total_cost: float = 0.0
    owner_kwh: float = 0.0
    tenant_kwh: float = 0.0
    tenant_billed_eur: float = 0.0
    grid_cost_eur: float = 0.0
    feed_in_revenue_eur: float = 0.0
    owner_share: float = 1.0
    unit_price: float = 0.0
    keys: List[str] = field(default_factory=list)
    kwh_by_key: Dict[str, float] = field(default_factory=dict)
    hours_by_key: Dict[str, Dict[int, float]] = field(default_factory=dict)
    # Hourly load of the whole property, consistent with ``total_kwh``: taken
    # from the supply chain when there is one (so the profile and the headline
    # figure cannot disagree), else the circuits' net sum. Empty when the caller
    # asked for ``totals_only`` — half a profile would be worse than none.
    hours_total: Dict[int, float] = field(default_factory=dict)
    tenant_keys: List[str] = field(default_factory=list)
    excluded: Dict[str, str] = field(default_factory=dict)
    balance: Optional[EnergyBalance] = None

    def cost_for(self, key: str, kwh: float) -> float:
        """Price one circuit the way the Costs tab prices its tile.

        A tenant circuit pays the full tariff whatever the sun did; an owner
        circuit pays only for the share that actually came from the grid
        (directly self-consumed PV and battery discharge are free).
        """
        kwh = max(0.0, float(kwh or 0.0))
        if str(key) in self.tenant_keys:
            return kwh * self.unit_price
        return kwh * self.unit_price * self.owner_share

    def as_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "basis": self.basis,
            "total_kwh": round(self.total_kwh, 3),
            "total_cost": round(self.total_cost, 2),
            "owner_kwh": round(self.owner_kwh, 3),
            "tenant_kwh": round(self.tenant_kwh, 3),
            "tenant_billed_eur": round(self.tenant_billed_eur, 2),
            "grid_cost_eur": round(self.grid_cost_eur, 2),
            "feed_in_revenue_eur": round(self.feed_in_revenue_eur, 2),
            "owner_share": round(self.owner_share, 4),
            "excluded": dict(self.excluded),
        }
        if self.balance is not None:
            out["balance"] = self.balance.as_dict()
        return out


def _excluded_meters(cfg, kept: List[str]) -> Dict[str, str]:
    """Meters deliberately kept OUT of a report total, with the reason.

    Named rather than silently dropped: a report that says "5 of 8 meters are
    not consumption" can be checked, one that just prints a smaller number
    cannot.
    """
    out: Dict[str, str] = {}
    keptset = {str(k) for k in kept}
    devs = [d for d in (getattr(cfg, "devices", []) or [])]
    by_key = {str(getattr(d, "key", "")): d for d in devs}
    for d in devs:
        key = str(getattr(d, "key", "") or "")
        if not key or key in keptset:
            continue
        if str(getattr(d, "kind", "em")) != "em":
            continue                      # a switch is inside its circuit anyway
        role = device_role(cfg, key)
        if role in ("grid", "pv", "battery"):
            out[key] = role
            continue
        parent = str(getattr(d, "parent", "") or "")
        if parent and parent in by_key:
            out[key] = "behind %s" % (getattr(by_key[parent], "name", parent) or parent)
        else:
            out[key] = "not a consumer"
    return out


def report_consumption(db, cfg, start_ts: int, end_ts: int, *,
                       unit_price: float,
                       feed_in_tariff: float = 0.0,
                       live_today_kwh: Optional[Dict[str, float]] = None,
                       today_start_ts: Optional[int] = None,
                       totals_only: bool = False) -> ReportConsumption:
    """Consumption, owner/tenant split and cost for a report period.

    The one entry point every report shape must use. ``unit_price`` is the gross
    consumer tariff (EUR/kWh), ``feed_in_tariff`` the export rate — both only
    touch money, never the kWh.

    ``totals_only`` skips the hourly profile and the grid-served share — both
    build a supply chain, which a comparison figure ("same weekday last week",
    the 30-day average) does not need. The totals are identical either way.
    """
    unit_price = float(unit_price or 0.0)
    feed_in_tariff = float(feed_in_tariff or 0.0)

    rc = ReportConsumption(unit_price=unit_price)
    rc.balance = compute_balance(db, cfg, start_ts, end_ts,
                                 live_today_kwh=live_today_kwh,
                                 today_start_ts=today_start_ts)
    bal = rc.balance

    # Consumer circuits: each meter once, net of the children it gave up.
    rc.keys = list(consumer_keys(cfg))
    for k in rc.keys:
        hours = consumer_hourly(db, cfg, k, start_ts, end_ts)
        rc.hours_by_key[k] = hours
        rc.kwh_by_key[k] = sum(max(0.0, v) for v in hours.values())
    circuits_kwh = sum(rc.kwh_by_key.values())

    tenant_keys, _ = _tenant_key_map(cfg)
    rc.tenant_keys = [str(k) for k in tenant_keys]

    # The tenant figure comes from the balance when it has one (it knows the
    # intraday live accumulator), else from the circuits we just read.
    rc.tenant_kwh = float(bal.tenant_load_kwh or 0.0)
    if rc.tenant_kwh <= 0:
        rc.tenant_kwh = sum(v for k, v in rc.kwh_by_key.items() if k in rc.tenant_keys)

    if float(bal.total_load_kwh or 0.0) > 0 and not bal.plugs_only:
        rc.basis = "supply"
        rc.total_kwh = float(bal.total_load_kwh)
    else:
        # An installation of plugs only has no supply-side balance: the plugs
        # are the circuits, and the note says so ("sum of the metered circuits").
        rc.basis = "devices"
        rc.total_kwh = circuits_kwh
    rc.owner_kwh = max(0.0, rc.total_kwh - rc.tenant_kwh)

    # Hourly profile. With a supply chain the hour's load is the same identity
    # the total uses; without one it is the circuits, each counted once.
    if rc.basis == "supply" and not totals_only:
        try:
            _chain = build_supply_chain(db, cfg, start_ts, end_ts)
            if _chain.has_supply:
                rc.hours_total = {int(h): max(0.0, float(hm.load))
                                  for h, hm in _chain.hours.items()}
        except Exception:
            logger.debug("report hourly chain failed", exc_info=True)
    if not rc.hours_total and not totals_only:
        merged: Dict[int, float] = {}
        for hours in rc.hours_by_key.values():
            for h, v in hours.items():
                merged[int(h)] = merged.get(int(h), 0.0) + max(0.0, float(v))
        rc.hours_total = merged

    rc.owner_share = 1.0
    if not totals_only:
        try:
            rc.owner_share = float(compute_grid_cost_share(db, cfg, [(start_ts, end_ts)])[0])
        except Exception:
            logger.debug("report owner share failed", exc_info=True)

    rc.grid_cost_eur = float(bal.grid_import_kwh or 0.0) * unit_price
    rc.feed_in_revenue_eur = float(bal.grid_export_kwh or 0.0) * feed_in_tariff
    rc.tenant_billed_eur = rc.tenant_kwh * unit_price

    # What the period cost. With a grid meter that is the meter's net position —
    # the figure the utility bill is built from, and the only one a reader can
    # check against it. Without one, price the circuits the way the tiles do.
    if bal.has_grid_meter:
        rc.total_cost = rc.grid_cost_eur - rc.feed_in_revenue_eur
    else:
        rc.total_cost = rc.owner_kwh * unit_price * rc.owner_share + rc.tenant_billed_eur

    rc.excluded = _excluded_meters(cfg, rc.keys)
    return rc
