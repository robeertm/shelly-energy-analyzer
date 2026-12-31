from __future__ import annotations
import logging
import time
from dataclasses import dataclass
from datetime import datetime
from typing import List

from shelly_analyzer.i18n import format_number_local, normalize_lang, resolve_name, t

_log = logging.getLogger(__name__)


@dataclass
class Tip:
    category: str  # standby | anomaly | spot | weather | forecast | general
    priority: int  # 1=highest, 5=lowest
    title: str
    description: str
    potential_savings_eur: float = 0.0
    icon: str = "\U0001f4a1"


# How the language is called in the prompt of the optional language model.
LANGUAGE_NAMES = {"de": "German", "en": "English", "es": "Spanish", "fr": "French", "pt": "Portuguese",
                  "it": "Italian", "pl": "Polish", "cs": "Czech", "ru": "Russian"}


def _language(cfg) -> str:
    return normalize_lang(getattr(getattr(cfg, "ui", None), "language", "en") or "en")


def _unit_price(cfg) -> float:
    """What a kWh costs, incl. VAT: the amount the other tabs calculate with."""
    pricing = getattr(cfg, "pricing", None)
    gross = getattr(pricing, "unit_price_gross", None)
    return float(gross() if callable(gross)
                 else getattr(pricing, "electricity_price_eur_per_kwh", 0.30) or 0.30)


class _Text:
    """The words of a tip (``advisor.tip.<id>.title`` / ``.desc``) and its
    figures in the language of the app."""

    def __init__(self, cfg):
        self.lang = _language(cfg)

    def num(self, value: float, decimals: int, unit: str) -> str:
        return f"{format_number_local(self.lang, value, decimals)}\u202f{unit}"

    def pct(self, value: float) -> str:
        return format_number_local(self.lang, value, 0) + ("%" if self.lang == "en" else "\u202f%")

    def tip(self, category: str, tip_id: str, priority: int, icon: str, savings: float, **figures) -> Tip:
        title, text = (t(self.lang, f"advisor.tip.{tip_id}.{part}", **figures) for part in ("title", "desc"))
        return Tip(category=category, priority=priority, title=title, description=text,
                   potential_savings_eur=savings, icon=icon)


class RuleBasedAdvisor:
    """Generate energy-saving tips from existing analysis data."""

    def generate_tips(self, db, cfg, storage=None) -> List[Tip]:
        tips: List[Tip] = []

        try:
            tips.extend(self._standby_tips(db, cfg))
        except Exception as e:
            _log.warning("Advisor standby tips: %s", e)

        try:
            tips.extend(self._spot_price_tips(db, cfg))
        except Exception as e:
            _log.warning("Advisor spot tips: %s", e)

        try:
            tips.extend(self._consumption_tips(db, cfg))
        except Exception as e:
            _log.warning("Advisor consumption tips: %s", e)

        try:
            tips.extend(self._weather_tips(db, cfg))
        except Exception as e:
            _log.warning("Advisor weather tips: %s", e)

        try:
            tips.extend(self._general_tips(cfg))
        except Exception as e:
            _log.warning("Advisor general tips: %s", e)

        # Sort by potential savings (highest first), then priority
        tips.sort(key=lambda t: (-t.potential_savings_eur, t.priority))
        return tips

    def _standby_tips(self, db, cfg) -> List[Tip]:
        from shelly_analyzer.services.energy_balance import consumer_keys
        from shelly_analyzer.services.standby import analyze_standby

        tips = []
        say = _Text(cfg)
        # Each meter once, the grid and PV meters never: their base load is the
        # house, not an appliance on standby.
        keys = set(consumer_keys(cfg))
        for dev in cfg.devices:
            if str(dev.key) not in keys or getattr(dev, "kind", "em") != "em":
                continue
            result = analyze_standby(db, dev.key, dev.name, _unit_price(cfg))
            cost = float(result.annual_standby_cost) if result is not None else 0.0
            if cost > 10:
                tips.append(say.tip("standby", "standby", 2, "\U0001f50c", round(cost, 2),
                                    name=resolve_name(say.lang, dev.name),
                                    w=say.num(result.base_load_w, 0, "W"),
                                    eur=say.num(cost, 0, "\u20ac")))
        return tips

    def _spot_price_tips(self, db, cfg) -> List[Tip]:
        tips = []
        if not getattr(cfg.spot_price, 'enabled', False):
            return tips
        say = _Text(cfg)
        cur_h = (int(time.time()) // 3600) * 3600
        # The next 24 hours, as far as prices are known
        df = db.query_spot_prices(cfg.spot_price.bidding_zone, cur_h, cur_h + 24 * 3600)
        if df is None or df.empty:
            return tips
        prices = df["price_eur_mwh"].astype(float)
        min_price = prices.min() / 10.0  # ct/kWh
        spread = prices.max() / 10.0 - min_price
        if spread > 5:  # More than 5 ct spread
            cheap = datetime.fromtimestamp(int(df.loc[prices.idxmin(), "slot_ts"]))
            tips.append(say.tip("spot", "spot", 1, "\u26a1",
                                round(spread * 5 / 100 * 365, 2),  # Rough estimate: 5 kWh/day
                                spread=say.num(spread, 1, "ct/kWh"), time=cheap.strftime("%H:%M"),
                                price=say.num(min_price, 1, "ct/kWh")))
        return tips

    def _consumption_tips(self, db, cfg) -> List[Tip]:
        from shelly_analyzer.services.month_compare import _window_figures, comparable

        # Last 30 days against the 30 before, in full hours. The same figures
        # and the same rule as the month card: no comparison (and no cost)
        # unless both periods are measured to a comparable extent.
        end = int(time.time()) // 3600 * 3600
        mid, start = end - 30 * 86400, end - 60 * 86400
        recent, prev = (_window_figures(db, cfg, a, b - 1, unit_price=0.0,
                                        feed_in=0.0, intensity_for=None)
                        for a, b in ((mid, end), (start, mid)))
        if not comparable(recent, prev, "consumption_kwh"):
            return []
        recent_kwh = recent["consumption_kwh"] or 0.0
        prev_kwh = prev["consumption_kwh"] or 0.0
        if prev_kwh <= 0 or recent_kwh <= 0:
            return []
        say = _Text(cfg)
        change = (recent_kwh - prev_kwh) / prev_kwh * 100
        kwh, before = say.num(recent_kwh, 0, "kWh"), say.num(prev_kwh, 0, "kWh")
        if change > 10:
            extra_cost = (recent_kwh - prev_kwh) * _unit_price(cfg) * 12  # Annualized
            return [say.tip("forecast", "rising", 2, "\U0001f4c8", round(extra_cost, 2),
                            pct="+" + say.pct(change), kwh=kwh, prev=before)]
        if change < -10:
            return [say.tip("forecast", "falling", 4, "\U0001f389", 0.0,
                            pct="\u2212" + say.pct(-change), drop=say.pct(-change), kwh=kwh, prev=before)]
        return []

    def _weather_tips(self, db, cfg) -> List[Tip]:
        if not getattr(cfg.weather, 'enabled', False):
            return []
        cur_h = (int(time.time()) // 3600) * 3600
        df = db.query_weather(cur_h - 3600, cur_h + 3600)
        if df is None or df.empty:
            return []
        say = _Text(cfg)
        temp = float(df.iloc[-1].get("temp_c", 20))
        shown = say.num(temp, 1, "\u00b0C")
        if temp < 5:
            return [say.tip("weather", "cold", 3, "\U0001f321\ufe0f", 0.0, temp=shown)]
        if temp > 28:
            return [say.tip("weather", "heat", 3, "\u2600\ufe0f", 0.0, temp=shown)]
        return []

    def _general_tips(self, cfg) -> List[Tip]:
        tips = []
        say = _Text(cfg)
        if not getattr(cfg.spot_price, 'enabled', False):
            tips.append(say.tip("general", "no_spot", 3, "\U0001f4b0", 0.0))
        if not getattr(cfg.solar, 'enabled', False):
            tips.append(say.tip("general", "no_solar", 5, "\u2600\ufe0f", 0.0))
        return tips


class LlmAdvisor:
    """Optional LLM-based advisor that enriches rule-based tips."""

    def __init__(self, cfg, lang: str = "en"):
        self.cfg = cfg
        self.lang = lang

    def enrich_tips(self, tips: List[Tip], context: str = "") -> str:
        """Send tips + context to LLM for natural language summary."""
        provider = self.cfg.llm_provider

        prompt = self._build_prompt(tips, context)

        try:
            if provider == "ollama":
                return self._call_ollama(prompt)
            elif provider == "openai":
                return self._call_openai(prompt)
            elif provider == "anthropic":
                return self._call_anthropic(prompt)
        except Exception as e:
            _log.warning("LLM advisor error: %s", e)

        return ""

    def _build_prompt(self, tips: List[Tip], context: str) -> str:
        tip_text = "\n".join(
            f"- [{t.category}] {t.title}: {t.description} (savings: {t.potential_savings_eur} \u20ac/year)"
            for t in tips[:10]
        )
        return (
            "You are an energy advisor. Summarize the following energy-saving tips "
            "in a short, friendly paragraph. Prioritize by savings potential.\n\n"
            f"Tips:\n{tip_text}\n\n"
            f"Context: {context}\n\n"
            f"Answer (max 150 words, in {LANGUAGE_NAMES.get(self.lang, 'English')}):"
        )

    def _call_ollama(self, prompt: str) -> str:
        import requests
        resp = requests.post(
            f"{self.cfg.ollama_url}/api/generate",
            json={"model": self.cfg.llm_model, "prompt": prompt, "stream": False},
            timeout=30,
        )
        if resp.status_code == 200:
            return resp.json().get("response", "")
        return ""

    def _call_openai(self, prompt: str) -> str:
        import requests
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {self.cfg.openai_api_key}"},
            json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": prompt}], "max_tokens": 300},
            timeout=30,
        )
        if resp.status_code == 200:
            return resp.json()["choices"][0]["message"]["content"]
        return ""

    def _call_anthropic(self, prompt: str) -> str:
        import requests
        resp = requests.post(
            "https://api.anthropic.com/v1/messages",
            headers={
                "x-api-key": self.cfg.anthropic_api_key,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json",
            },
            json={"model": "claude-haiku-4-5-20251001", "max_tokens": 300,
                  "messages": [{"role": "user", "content": prompt}]},
            timeout=30,
        )
        if resp.status_code == 200:
            return resp.json()["content"][0]["text"]
        return ""


def get_advisor_tips(db, cfg, storage=None) -> dict:
    """Main entry point: get tips + optional LLM summary."""
    advisor = RuleBasedAdvisor()
    tips = advisor.generate_tips(db, cfg, storage)

    result = {
        "tips": [
            {
                "category": t.category,
                "priority": t.priority,
                "title": t.title,
                "description": t.description,
                "potential_savings_eur": t.potential_savings_eur,
                "icon": t.icon,
            }
            for t in tips
        ],
        "llm_summary": "",
        "total_savings_potential_eur": round(sum(t.potential_savings_eur for t in tips), 2),
    }

    # Optional LLM enrichment
    if getattr(cfg.advisor, 'use_llm', False) and tips:
        try:
            llm = LlmAdvisor(cfg.advisor, _language(cfg))
            result["llm_summary"] = llm.enrich_tips(tips)
        except Exception as e:
            _log.warning("LLM enrichment failed: %s", e)

    return result
