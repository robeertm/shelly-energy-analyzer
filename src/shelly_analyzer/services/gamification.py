from __future__ import annotations
import datetime
import logging
import time
from dataclasses import dataclass
from typing import Dict, List, Optional

_log = logging.getLogger(__name__)


@dataclass
class Badge:
    badge_id: str
    name: str
    description: str
    icon: str
    unlocked: bool = False
    unlocked_at: int = 0
    value: float = 0.0
    progress_pct: float = 0.0


@dataclass
class GoalStatus:
    goal_id: str
    period: str  # "weekly" | "monthly"
    target_kwh: Optional[float]  # None: no goal, no past period to make one of
    actual_kwh: float
    progress_pct: float
    achieved: bool
    period_start: int
    period_end: int
    remaining_kwh: float = 0.0
    saved_kwh: float = 0.0  # below the part of the goal that is due by now


@dataclass
class StreakInfo:
    current_streak_days: int = 0
    best_streak_days: int = 0
    streak_start: int = 0


# Badge definitions
BADGE_DEFS = [
    {"id": "saver_10", "name": "Energy saver", "desc": "10% less than last week", "icon": "\U0001f331", "threshold": 10},
    {"id": "saver_20", "name": "Savings champion", "desc": "20% less than last week", "icon": "\U0001f3c6", "threshold": 20},
    {"id": "low_standby", "name": "Standby killer", "desc": "Standby below 50 W", "icon": "\U0001f50c", "threshold": 50},
    {"id": "green_hour", "name": "Green hour", "desc": "Shifted consumption to low-CO\u2082 hours", "icon": "\U0001f30d", "threshold": 0},
    {"id": "solar_champ", "name": "Solar champion", "desc": ">80% self-consumption in one day", "icon": "\u2600\ufe0f", "threshold": 80},
    {"id": "streak_7", "name": "7-day streak", "desc": "7 days below daily target", "icon": "\U0001f525", "threshold": 7},
    {"id": "streak_30", "name": "30-day streak", "desc": "30 days below daily target", "icon": "\U0001f48e", "threshold": 30},
    {"id": "night_saver", "name": "Night saver", "desc": "Night consumption below 1 kWh", "icon": "\U0001f319", "threshold": 1},
    {"id": "peak_avoider", "name": "Peak avoider", "desc": "No peak load >3 kW per day", "icon": "\U0001f4c9", "threshold": 3000},
    {"id": "consistent", "name": "Consistently frugal", "desc": "4 weeks stable below average", "icon": "\u2b50", "threshold": 4},
]


def _today() -> datetime.date:
    return datetime.date.fromtimestamp(time.time())


def _midnight(day: datetime.date) -> int:
    return int(datetime.datetime.combine(day, datetime.time.min).timestamp())


def _consumer_keys(cfg) -> List[str]:
    if cfg is None:
        return []
    from shelly_analyzer.services.energy_balance import consumer_keys
    return consumer_keys(cfg)


def goal_keys(cfg) -> List[str]:
    """What the goals count: the consumers, each meter once, as everywhere else
    in the app. A house with nothing but its grid meter: that one."""
    return _consumer_keys(cfg) or [d.key for d in cfg.devices if getattr(d, "kind", "em") == "em"]


class GoalsEngine:
    """Manage consumption goals, badges, and streaks."""

    def __init__(self, cfg=None):
        self.cfg = cfg

    def check_weekly_goal(self, db, device_keys: List[str], target_kwh: float = 0) -> GoalStatus:
        """This week, Monday to Monday, against the goal.

        Without a goal of its own: 90 % of the average of the last four weeks,
        of those that were measured in full. None of them: no goal.
        """
        monday = _today() - datetime.timedelta(days=_today().weekday())
        start, end = _midnight(monday), _midnight(monday + datetime.timedelta(days=7))
        if target_kwh <= 0:
            weeks = [self._full_period(db, device_keys, _midnight(monday - datetime.timedelta(days=7 * w)),
                                       _midnight(monday - datetime.timedelta(days=7 * (w - 1))))
                     for w in range(1, 5)]
            weeks = [k for k in weeks if k]
            target_kwh = sum(weeks) / len(weeks) * 0.9 if weeks else 0
        return self._status(db, device_keys, f"weekly_{monday.isoformat()}", "weekly", start, end, target_kwh)

    def check_monthly_goal(self, db, device_keys: List[str], target_kwh: float = 0) -> GoalStatus:
        """This month against the goal; without one of its own, 90 % of the
        previous month, if that was measured in full."""
        first = _today().replace(day=1)
        start, end = _midnight(first), _midnight((first + datetime.timedelta(days=32)).replace(day=1))
        if target_kwh <= 0:
            before = (first - datetime.timedelta(days=1)).replace(day=1)
            target_kwh = (self._full_period(db, device_keys, _midnight(before), start) or 0) * 0.9
        return self._status(db, device_keys, f"monthly_{first.isoformat()}", "monthly", start, end, target_kwh)

    def _full_period(self, db, device_keys: List[str], start: int, end: int) -> Optional[float]:
        """The kWh of a past period, ``None`` unless it was measured in full: a
        half-recorded week would make a goal nobody can keep. The same rule as
        the month card (:mod:`month_compare`)."""
        from shelly_analyzer.services.month_compare import fully_measured

        source = "circuits" if _consumer_keys(self.cfg) else "grid"
        if self.cfg is None or not fully_measured(db, self.cfg, start, end, source):
            return None
        return self._sum_kwh(db, device_keys, start, end) or None

    def _status(self, db, device_keys: List[str], goal_id: str, period: str, start: int, end: int,
                target: float) -> GoalStatus:
        """``achieved``: up to now no more was used than the share of the goal
        that belongs to the time gone by. Half a week never "reaches" the goal
        of a whole one."""
        now = min(int(time.time()), end)
        actual = self._sum_kwh(db, device_keys, start, now)
        due = target * (now - start) / (end - start)
        has = target > 0
        return GoalStatus(
            goal_id=goal_id,
            period=period,
            target_kwh=round(target, 1) if has else None,
            actual_kwh=round(actual, 1),
            progress_pct=round(min(actual / target * 100, 200), 1) if has else 0.0,
            achieved=has and actual <= due,
            period_start=start,
            period_end=end,
            remaining_kwh=round(max(0.0, target - actual), 1),
            saved_kwh=round(max(0.0, due - actual), 1),
        )

    def check_badges(self, db, device_keys: List[str], cfg=None) -> List[Badge]:
        """Check all badge conditions and return status."""
        badges = []
        now = int(time.time())

        for bdef in BADGE_DEFS:
            badge = Badge(
                badge_id=bdef["id"],
                name=bdef["name"],
                description=bdef["desc"],
                icon=bdef["icon"],
            )

            try:
                if bdef["id"] == "saver_10":
                    badge = self._check_saving_badge(db, device_keys, badge, 10)
                elif bdef["id"] == "saver_20":
                    badge = self._check_saving_badge(db, device_keys, badge, 20)
                elif bdef["id"] == "streak_7":
                    streak = self.get_streak(db, device_keys)
                    badge.progress_pct = min(100, streak.current_streak_days / 7 * 100)
                    badge.unlocked = streak.current_streak_days >= 7
                elif bdef["id"] == "streak_30":
                    streak = self.get_streak(db, device_keys)
                    badge.progress_pct = min(100, streak.current_streak_days / 30 * 100)
                    badge.unlocked = streak.current_streak_days >= 30
                elif bdef["id"] == "night_saver":
                    badge = self._check_night_badge(db, device_keys, badge)
                elif bdef["id"] == "peak_avoider":
                    badge = self._check_peak_badge(db, device_keys, badge)
            except Exception as e:
                _log.debug("Badge %s check: %s", bdef["id"], e)

            badges.append(badge)

        return badges

    def get_streak(self, db, device_keys: List[str]) -> StreakInfo:
        """Calculate current streak of days under average daily consumption."""
        now = int(time.time())

        # Get last 60 days of daily totals
        start = now - 60 * 86400
        daily_kwh: Dict[str, float] = {}

        for key in device_keys:
            try:
                df = db.query_hourly(key, start, now)
                if df is None or df.empty:
                    continue
                for _, row in df.iterrows():
                    h_ts = int(row.get("hour_ts", 0))
                    day_key = datetime.date.fromtimestamp(h_ts).isoformat()
                    daily_kwh[day_key] = daily_kwh.get(day_key, 0) + float(row.get("kwh", 0) or 0)
            except Exception:
                pass

        if not daily_kwh:
            return StreakInfo()

        avg = sum(daily_kwh.values()) / len(daily_kwh)

        # Count streak from today backwards
        streak = 0
        best = 0
        today = _today()

        for i in range(60):
            day = (today - datetime.timedelta(days=i)).isoformat()
            kwh = daily_kwh.get(day, None)
            if kwh is not None and kwh <= avg:
                streak += 1
                best = max(best, streak)
            else:
                if i == 0:
                    continue  # Today might not be complete
                break

        return StreakInfo(
            current_streak_days=streak,
            best_streak_days=best,
            streak_start=int((today - datetime.timedelta(days=streak)).strftime("%s")) if streak > 0 else 0,
        )

    def _sum_kwh(self, db, device_keys: List[str], start_ts: int, end_ts: int) -> float:
        """kWh of ``[start_ts, end_ts)``; the hourly query includes its upper bound."""
        total = 0.0
        for key in device_keys:
            try:
                df = db.query_hourly(key, start_ts, end_ts - 1)
                if df is not None and not df.empty:
                    total += float(df["kwh"].sum())
            except Exception:
                pass
        return total

    def _has_data(self, db, device_keys: List[str], start_ts: int, end_ts: int) -> bool:
        for key in device_keys:
            try:
                df = db.query_hourly(key, start_ts, end_ts - 1)
                if df is not None and not df.empty:
                    return True
            except Exception:
                pass
        return False

    def _check_saving_badge(self, db, device_keys, badge, pct_threshold) -> Badge:
        """This week up to now against last week up to the same hour, from the
        second day on and only if both were measured to a comparable extent."""
        from shelly_analyzer.services.month_compare import comparable_windows

        now = int(time.time()) // 3600 * 3600
        monday = _today() - datetime.timedelta(days=_today().weekday())
        this_week, last_week = _midnight(monday), _midnight(monday - datetime.timedelta(days=7))
        gone = now - this_week
        if gone < 86400 or self.cfg is None or not comparable_windows(
                db, self.cfg, (this_week, now), (last_week, last_week + gone)):
            return badge

        this_kwh = self._sum_kwh(db, device_keys, this_week, now)
        last_kwh = self._sum_kwh(db, device_keys, last_week, last_week + gone)

        if last_kwh > 0:
            reduction = ((last_kwh - this_kwh) / last_kwh) * 100
            badge.progress_pct = min(100, max(0, reduction / pct_threshold * 100))
            badge.unlocked = reduction >= pct_threshold
            badge.value = round(reduction, 1)

        return badge

    def _check_night_badge(self, db, device_keys, badge) -> Badge:
        now = int(time.time())
        today = _today()
        yesterday = today - datetime.timedelta(days=1)
        night_start = int(datetime.datetime.combine(yesterday, datetime.time(22, 0)).timestamp())
        night_end = int(datetime.datetime.combine(today, datetime.time(6, 0)).timestamp())

        if not self._has_data(db, device_keys, night_start, night_end):
            return badge  # nothing measured is no quiet night
        night_kwh = self._sum_kwh(db, device_keys, night_start, night_end)
        badge.value = round(night_kwh, 2)
        badge.progress_pct = min(100, max(0, (1.0 - night_kwh) / 1.0 * 100)) if night_kwh < 1 else 0
        badge.unlocked = night_kwh < 1.0
        return badge

    def _check_peak_badge(self, db, device_keys, badge) -> Badge:
        # Check if yesterday had no peak above 3kW
        today = _today()
        yesterday = today - datetime.timedelta(days=1)
        day_start = int(datetime.datetime.combine(yesterday, datetime.time.min).timestamp())
        day_end = int(datetime.datetime.combine(today, datetime.time.min).timestamp())

        max_power = 0
        for key in device_keys:
            try:
                df = db.query_hourly(key, day_start, day_end - 1)
                if df is not None and not df.empty:
                    mp = float(df.get("max_power_w", 0).max()) if "max_power_w" in df.columns else 0
                    max_power = max(max_power, mp)
            except Exception:
                pass

        if max_power <= 0:
            return badge  # nothing measured
        badge.value = round(max_power, 0)
        badge.unlocked = max_power < 3000
        badge.progress_pct = min(100, max(0, (3000 - max_power) / 3000 * 100))
        return badge


def get_gamification_status(db, cfg) -> dict:
    """Main entry point for gamification data."""
    _dt = datetime
    engine = GoalsEngine(cfg)
    device_keys = goal_keys(cfg)

    weekly = engine.check_weekly_goal(db, device_keys, cfg.gamification.weekly_goal_kwh)
    monthly = engine.check_monthly_goal(db, device_keys, cfg.gamification.monthly_goal_kwh)
    badges = engine.check_badges(db, device_keys, cfg)
    streak = engine.get_streak(db, device_keys)

    # ── Daily history (last 30 days) ──────────────────────────────────
    now = int(time.time())
    today = _today()
    daily_history = []
    daily_kwh_map = {}
    start_30d = now - 30 * 86400
    for key in device_keys:
        try:
            df = db.query_hourly(key, start_30d, now)
            if df is not None and not df.empty:
                for _, row in df.iterrows():
                    h_ts = int(row.get("hour_ts", 0))
                    day_key = _dt.date.fromtimestamp(h_ts).isoformat()
                    daily_kwh_map[day_key] = daily_kwh_map.get(day_key, 0) + float(row.get("kwh", 0) or 0)
        except Exception:
            pass

    avg_daily = sum(daily_kwh_map.values()) / len(daily_kwh_map) if daily_kwh_map else 0
    daily_target = avg_daily * 0.9
    best_day = None
    worst_day = None
    for i in range(30):
        d = (today - _dt.timedelta(days=29 - i)).isoformat()
        kwh = round(daily_kwh_map.get(d, 0), 2)
        under = kwh <= daily_target and kwh > 0
        daily_history.append({"date": d, "kwh": kwh, "target": round(daily_target, 2), "under": under})
        if kwh > 0:
            if best_day is None or kwh < best_day["kwh"]:
                best_day = {"date": d, "kwh": kwh}
            if worst_day is None or kwh > worst_day["kwh"]:
                worst_day = {"date": d, "kwh": kwh}

    # ── Weekly history (last 8 weeks) ─────────────────────────────────
    weekly_history = []
    monday = today - _dt.timedelta(days=today.weekday())
    for w in range(7, -1, -1):
        ws = monday - _dt.timedelta(weeks=w)
        we = ws + _dt.timedelta(days=7)
        ws_ts = int(_dt.datetime.combine(ws, _dt.time.min).timestamp())
        we_ts = int(_dt.datetime.combine(we, _dt.time.min).timestamp())
        wk_kwh = engine._sum_kwh(db, device_keys, ws_ts, we_ts)
        weekly_history.append({
            "week_start": ws.isoformat(),
            "kwh": round(wk_kwh, 1),
            "target": weekly.target_kwh,
        })

    # ── Level / XP system ─────────────────────────────────────────────
    xp = 0
    xp += streak.current_streak_days * 10  # 10 XP per streak day
    xp += sum(50 for b in badges if b.unlocked)  # 50 XP per badge
    if weekly.achieved:
        xp += 100
    if monthly.achieved:
        xp += 200
    # Days under target
    days_under = sum(1 for dh in daily_history if dh["under"])
    xp += days_under * 5
    level = 1
    xp_for_next = 100
    remaining_xp = xp
    while remaining_xp >= xp_for_next:
        remaining_xp -= xp_for_next
        level += 1
        xp_for_next = int(xp_for_next * 1.3)
    level_progress_pct = round(remaining_xp / xp_for_next * 100, 1) if xp_for_next > 0 else 0

    # ── Savings estimate (EUR) ────────────────────────────────────────
    price_kwh = float(cfg.pricing.unit_price_gross())  # incl. VAT, as in the other tabs

    # ── Day ranking (best 10 and worst 5) ─────────────────────────────
    ranked_days = sorted(
        [dh for dh in daily_history if dh["kwh"] > 0],
        key=lambda x: x["kwh"],
    )
    best_days = ranked_days[:10]
    worst_days = ranked_days[-5:][::-1] if len(ranked_days) >= 5 else []

    return {
        "weekly_goal": {
            "target_kwh": weekly.target_kwh,
            "actual_kwh": weekly.actual_kwh,
            "progress_pct": weekly.progress_pct,
            "achieved": weekly.achieved,
            "remaining_kwh": weekly.remaining_kwh,
            "saved_kwh": weekly.saved_kwh,
        },
        "monthly_goal": {
            "target_kwh": monthly.target_kwh,
            "actual_kwh": monthly.actual_kwh,
            "progress_pct": monthly.progress_pct,
            "achieved": monthly.achieved,
            "remaining_kwh": monthly.remaining_kwh,
            "saved_kwh": monthly.saved_kwh,
        },
        "badges": [
            {
                "badge_id": b.badge_id,
                "name": b.name,
                "description": b.description,
                "icon": b.icon,
                "unlocked": b.unlocked,
                "progress_pct": b.progress_pct,
                "value": b.value,
            }
            for b in badges
        ],
        "streak": {
            "current_days": streak.current_streak_days,
            "best_days": streak.best_streak_days,
        },
        "unlocked_count": sum(1 for b in badges if b.unlocked),
        "total_badges": len(badges),
        "daily_history": daily_history,
        "weekly_history": weekly_history,
        "level": level,
        "xp": xp,
        "xp_for_next": xp_for_next,
        "xp_in_level": remaining_xp,
        "level_progress_pct": level_progress_pct,
        "avg_daily_kwh": round(avg_daily, 2),
        "daily_target_kwh": round(daily_target, 2),
        "days_under_target": days_under,
        "days_total": len([dh for dh in daily_history if dh["kwh"] > 0]),
        "best_day": best_day,
        "worst_day": worst_day,
        "best_days": best_days,
        "worst_days": worst_days,
        "savings_eur": {
            "weekly": round(weekly.saved_kwh * price_kwh, 2),
            "monthly": round(monthly.saved_kwh * price_kwh, 2),
            "price_kwh": price_kwh,
        },
    }
