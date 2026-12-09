import os
import unittest
from datetime import UTC, datetime
from unittest.mock import patch

from pipeline_runner.backends.model_pricing import (
    DEFAULT_PRICES, DEEPSEEK_FLASH, is_peak, managed_settings, managed_settings_for,
    price_for,
)


class ModelPricingTest(unittest.TestCase):
    def test_deepseek_flash_off_peak(self):
        settings = managed_settings(
            "deepseek-v4.1-flash-1017", datetime(2026, 11, 21, 9, 0, tzinfo=UTC),
        )
        self.assertEqual(settings, {
            "modelPricing": {"overrides": {"deepseek-v4.1-flash-1017": {
                "input": 0.15, "output": 0.60, "cacheRead": 0.003, "cacheWrite": 0.0,
            }}},
        })

    def test_deepseek_flash_peak_doubles(self):
        settings = managed_settings(
            "deepseek-v4.1-flash-1017", datetime(2026, 11, 20, 2, 0, tzinfo=UTC),
        )
        rates = settings["modelPricing"]["overrides"]["deepseek-v4.1-flash-1017"]
        self.assertEqual(rates, {
            "input": 0.30, "output": 1.20, "cacheRead": 0.006, "cacheWrite": 0.0,
        })

    def test_deepseek_flash_aliases_share_rates(self):
        self.assertIs(DEFAULT_PRICES["deepseek-flash"], DEEPSEEK_FLASH)
        with patch.dict(os.environ, {"X5_MODEL_PRICES": ""}):
            self.assertIs(price_for("deepseek-v4.1-flash"), DEEPSEEK_FLASH)
            settings = managed_settings_for(
                ["deepseek-flash", "deepseek-v4-pro"],
                datetime(2026, 11, 21, 9, 0, tzinfo=UTC),
            )
        self.assertEqual(
            settings["modelPricing"]["overrides"]["deepseek-flash"],
            {"input": 0.15, "output": 0.60, "cacheRead": 0.003, "cacheWrite": 0.0},
        )
        self.assertEqual(
            settings["modelPricing"]["overrides"]["deepseek-v4-pro"],
            {"input": 0.66, "output": 1.98, "cacheRead": 0.022, "cacheWrite": 0.0},
        )

    def test_peak_windows_are_utc_weekdays(self):
        self.assertTrue(is_peak(datetime(2026, 11, 20, 1, 0, tzinfo=UTC)))
        self.assertFalse(is_peak(datetime(2026, 11, 20, 4, 0, tzinfo=UTC)))
        self.assertTrue(is_peak(datetime(2026, 11, 20, 9, 59, tzinfo=UTC)))
        self.assertFalse(is_peak(datetime(2026, 11, 21, 2, 0, tzinfo=UTC)))

    def test_override_and_unknown_model(self):
        payload = '{"custom-model": {"cache_hit": 1, "cache_miss": 2, "output": 3}}'
        with patch.dict(os.environ, {"X5_MODEL_PRICES": payload}):
            settings = managed_settings("custom-model", datetime(2026, 11, 21, 9, 0, tzinfo=UTC))
        self.assertEqual(
            settings["modelPricing"]["overrides"]["custom-model"],
            {"input": 2.0, "output": 3.0, "cacheRead": 1.0, "cacheWrite": 0.0},
        )
        self.assertIsNone(managed_settings("anthropic/claude-sonnet-5"))
