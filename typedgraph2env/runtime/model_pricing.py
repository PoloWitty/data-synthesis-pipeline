"""Gateway model pricing overrides for Claude Code inside worker sandboxes.

Without explicit `modelPricing.overrides` in `/etc/claude-code/managed-settings.json`,
Claude Code falls back to Anthropic list pricing ($5/M input + $25/M output), inflating
reported `total_cost_usd` on non-Anthropic gateway models such as `deepseek-flash-1214`.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable

_PEAK_WINDOWS_UTC: tuple[tuple[int, int], ...] = ((1, 4), (6, 10))


@dataclass(frozen=True)
class Price:
    """USD per million tokens for one gateway model alias."""

    cache_hit: float
    cache_miss: float
    output: float
    peak_multiplier: float = 1.0

    def overrides(self, multiplier: float = 1.0) -> dict[str, float]:
        """Return a Claude Code `modelPricing.overrides` entry."""
        return {
            "input": round(self.cache_miss * multiplier, 6),
            "cacheRead": round(self.cache_hit * multiplier, 6),
            "output": round(self.output * multiplier, 6),
            "cacheWrite": 0.0,
        }


DEEPSEEK_FLASH = Price(cache_hit=0.003, cache_miss=0.15, output=0.60, peak_multiplier=2.0)
DEEPSEEK_PRO = Price(cache_hit=0.022, cache_miss=0.66, output=1.98, peak_multiplier=1.0)

DEFAULT_PRICES: dict[str, Price] = {
    "deepseek-v4.1-flash-1214-official": DEEPSEEK_FLASH,
    "deepseek-v4.1-flash-1214": DEEPSEEK_FLASH,
    "deepseek-flash-1214": DEEPSEEK_FLASH,
    "deepseek-flash": DEEPSEEK_FLASH,
    "deepseek-v4-flash": DEEPSEEK_FLASH,
    "deepseek-v4.1-flash": DEEPSEEK_FLASH,
    "deepseek-v4.1-flash-1017": DEEPSEEK_FLASH,
    "deepseek-v4-pro": DEEPSEEK_PRO,
}


def is_peak(at: datetime | None = None) -> bool:
    """Return True during gateway weekday peak hours (01-04 or 06-10 UTC)."""
    ts = (at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if ts.weekday() >= 5:
        return False
    return any(start <= ts.hour < end for start, end in _PEAK_WINDOWS_UTC)


def strip_provider(model: str) -> str:
    """Strip an optional `<provider>/` prefix from a model identifier."""
    clean = str(model or "").strip()
    if "/" in clean:
        return clean.split("/", 1)[1].strip()
    return clean


def _load_env_price_table(env_var: str) -> dict[str, Price]:
    raw = os.environ.get(env_var, "").strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"{env_var} must be valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"{env_var} must decode to a JSON object")
    out: dict[str, Price] = {}
    for name, spec in parsed.items():
        if not isinstance(name, str) or not isinstance(spec, dict):
            raise ValueError(f"{env_var}[{name!r}] must map a model name to a pricing dict")
        out[strip_provider(name)] = Price(
            cache_hit=float(spec.get("cache_hit", spec.get("cacheRead", 0.0))),
            cache_miss=float(spec.get("cache_miss", spec.get("input", 0.0))),
            output=float(spec.get("output", 0.0)),
            peak_multiplier=float(spec.get("peak_multiplier", 1.0)),
        )
    return out


def active_price_table() -> dict[str, Price]:
    """Return effective pricing table with `X5_MODEL_PRICES` / `TG2E_MODEL_PRICES` overrides."""
    prices = dict(DEFAULT_PRICES)
    for var in ("X5_MODEL_PRICES", "TG2E_MODEL_PRICES"):
        prices.update(_load_env_price_table(var))
    return prices


def resolve_model_price(model: str, *, table: dict[str, Price] | None = None) -> tuple[str, Price] | None:
    """Look up pricing for `model` (bare or provider-prefixed)."""
    bare = strip_provider(model)
    if not bare:
        return None
    prices = table if table is not None else active_price_table()
    price = prices.get(bare)
    if price is None:
        return None
    return bare, price


def managed_settings_for(
    models: Iterable[str] | None = None,
    *,
    at: datetime | None = None,
    base_settings: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build `/etc/claude-code/managed-settings.json` payload with `modelPricing.overrides`."""
    table = active_price_table()
    peak = is_peak(at)
    targets = list(models) if models is not None else list(table.keys())

    overrides: dict[str, dict[str, float]] = {}
    if isinstance(base_settings, dict):
        existing_mp = base_settings.get("modelPricing")
        if isinstance(existing_mp, dict) and isinstance(existing_mp.get("overrides"), dict):
            for k, v in existing_mp["overrides"].items():
                if isinstance(k, str) and isinstance(v, dict):
                    overrides[k] = dict(v)

    for model in targets:
        resolved = resolve_model_price(model, table=table)
        if resolved is None:
            continue
        bare, price = resolved
        mult = price.peak_multiplier if peak else 1.0
        overrides[bare] = price.overrides(multiplier=mult)

    result: dict[str, Any] = dict(base_settings) if isinstance(base_settings, dict) else {}
    if overrides:
        mp = dict(result.get("modelPricing") or {}) if isinstance(result.get("modelPricing"), dict) else {}
        mp["overrides"] = overrides
        result["modelPricing"] = mp
    return result


def estimate_cost_usd(
    model: str,
    *,
    prompt_tokens: int,
    completion_tokens: int,
    cached_tokens: int = 0,
    at: datetime | None = None,
) -> float | None:
    """Compute gateway USD cost for uncached input, cached input, and completion tokens."""
    resolved = resolve_model_price(model)
    if resolved is None:
        return None
    _, price = resolved
    mult = price.peak_multiplier if is_peak(at) else 1.0
    usd = (
        int(prompt_tokens) * price.cache_miss
        + int(cached_tokens) * price.cache_hit
        + int(completion_tokens) * price.output
    ) * mult / 1_000_000.0
    return round(usd, 8)
