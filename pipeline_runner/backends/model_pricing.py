"""Managed ``modelPricing`` settings for gateway models.

Claude Code computes ``total_cost_usd`` from its own Anthropic price table.
When the runner points it at an OpenAI-compatible gateway, the model is
unknown and the figure can be off by an order of magnitude. Claude Code
v2.1.242+ accepts a ``modelPricing`` table, but only as a managed setting:
``/etc/claude-code/managed-settings.json`` on Linux. The runner writes that
file in each sandbox before the agent starts, so Claude Code's own
``total_cost_usd`` (and therefore Harbor's ATIF and the dashboard) is correct
without post-processing.

Prices are USD per 1 million tokens. DeepSeek entries use off-peak list
prices; peak windows follow DeepSeek's published rule: 01:00-04:00 and
06:00-10:00 UTC, Monday-Friday. Chinese public holidays are not encoded. A
sandbox keeps the rate of its creation time. Other gateway models use their
published list price with no peak multiplier. Override or add models with
``X5_MODEL_PRICES``:

    {"deepseek-v4.1-flash-1017": {"cache_hit": 0.003, "cache_miss": 0.15,
                                  "output": 0.6, "peak_multiplier": 2.0}}
"""

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime, time


@dataclass(frozen=True)
class Price:
    cache_hit: float
    cache_miss: float
    output: float
    peak_multiplier: float = 1.0


DEEPSEEK_FLASH = Price(cache_hit=0.003, cache_miss=0.15, output=0.60, peak_multiplier=2.0)
DEFAULT_PRICES = {
    "deepseek-v4.1-flash-1017": DEEPSEEK_FLASH,
    # DeepSeek's current API name; the legacy names route to the same model.
    "deepseek-flash": DEEPSEEK_FLASH,
    "deepseek-v4-flash": DEEPSEEK_FLASH,
    "deepseek-v4.1-flash": DEEPSEEK_FLASH,
    "deepseek-v4-pro": Price(cache_hit=0.022, cache_miss=0.66, output=1.98, peak_multiplier=2.0),
}


def _prices():
    prices = dict(DEFAULT_PRICES)
    raw = os.environ.get("X5_MODEL_PRICES")
    if not raw:
        return prices
    try:
        extra = json.loads(raw)
        for model, values in extra.items():
            prices[model] = Price(
                cache_hit=float(values["cache_hit"]),
                cache_miss=float(values["cache_miss"]),
                output=float(values["output"]),
                peak_multiplier=float(values.get("peak_multiplier", 1.0)),
            )
    except (ValueError, TypeError, KeyError):
        # A malformed override must not break sandbox setup; keep defaults.
        return dict(DEFAULT_PRICES)
    return prices


def price_for(model):
    if not model:
        return None
    return _prices().get(str(model).strip().rsplit("/", 1)[-1])


def is_peak(at):
    at = at.astimezone(UTC)
    if at.weekday() >= 5:
        return False
    clock = at.time()
    return time(1, 0) <= clock < time(4, 0) or time(6, 0) <= clock < time(10, 0)


def managed_settings(model, at=None):
    """Return the managed settings document for this model, or None."""
    return managed_settings_for([model], at)


def managed_settings_for(models, at=None):
    """Return one managed settings document covering several models."""
    overrides = {}
    multiplier_at = at or datetime.now(UTC)
    for model in models:
        price = price_for(model)
        if price is None:
            continue
        multiplier = price.peak_multiplier if is_peak(multiplier_at) else 1.0
        overrides[str(model)] = {
            "input": round(price.cache_miss * multiplier, 9),
            "output": round(price.output * multiplier, 9),
            "cacheRead": round(price.cache_hit * multiplier, 9),
            # This price schema does not specify a separate cache-write rate.
            "cacheWrite": 0.0,
        }
    if not overrides:
        return None
    return {"modelPricing": {"overrides": overrides}}
