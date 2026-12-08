"""Unit tests for gauge_outage_mux 3-tier fallback, OOD rejection, and cache invalidation."""

from __future__ import annotations

import json
import math
import unittest
from pathlib import Path

from ferry_berth_feats.gauge_outage_mux import GaugeMuxConfig, GaugeOutageMuxService

SEED_PATH = Path(__file__).resolve().parents[1] / "configs" / "berth_baselines_seed.json"


class TestGaugeOutageMux(unittest.TestCase):
    def setUp(self) -> None:
        seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))
        self.mux = GaugeOutageMuxService.from_seed_dict(seed)

    def test_tier1_live_sensor_selected_when_healthy(self) -> None:
        obs = [
            {"station_id": "TG-HKX-01", "status": "ONLINE", "age_minutes": 2.0, "tide_height_m": 1.72, "swell_height_m": 0.61},
            {"station_id": "BUOY-QZ-EAST", "status": "ONLINE", "age_minutes": 1.0, "tide_height_m": 1.90, "swell_height_m": 0.70},
        ]
        dec = self.mux.resolve_hydrology("HAIKOU_XUWEI", obs)
        self.assertEqual(dec.selected_tier, "LIVE_SENSOR")
        self.assertEqual(dec.source_station_id, "TG-HKX-01")
        self.assertAlmostEqual(dec.resolved_tide_m, 1.72, places=6)
        self.assertFalse(dec.ood_rejected)

    def test_tier2_corridor_buoy_fallback_with_datum_offset(self) -> None:
        obs = [
            {"station_id": "TG-HKX-01", "status": "OFFLINE", "age_minutes": 40.0, "tide_height_m": None, "swell_height_m": None},
            {"station_id": "BUOY-QZ-EAST", "status": "ONLINE", "age_minutes": 45.0, "tide_height_m": 1.90, "swell_height_m": 0.70},
            {"station_id": "BUOY-QZ-MID", "status": "ONLINE", "age_minutes": 5.0, "tide_height_m": 1.80, "swell_height_m": 0.65},
        ]
        dec = self.mux.resolve_hydrology("HAIKOU_XUWEI", obs)
        self.assertEqual(dec.selected_tier, "CORRIDOR_BUOY")
        self.assertEqual(dec.source_station_id, "BUOY-QZ-MID")
        # BUOY-QZ-MID offset is +0.05 in berth_baselines_seed.json
        self.assertAlmostEqual(dec.resolved_tide_m, 1.85, places=6)
        self.assertIn("GAUGE_FALLBACK_BUOY", dec.reason_codes)

    def test_tier3_route_baseline_fallback_on_total_outage(self) -> None:
        obs = [
            {"station_id": "TG-HKX-01", "status": "MAINTENANCE", "age_minutes": 1.0, "tide_height_m": 1.0, "swell_height_m": 0.5},
            {"station_id": "BUOY-QZ-EAST", "status": "OFFLINE", "age_minutes": 60.0, "tide_height_m": None, "swell_height_m": None},
        ]
        dec = self.mux.resolve_hydrology("HAIKOU_XUWEI", obs)
        self.assertEqual(dec.selected_tier, "ROUTE_BASELINE")
        self.assertAlmostEqual(dec.resolved_tide_m, 1.68, places=6)
        self.assertIn("GAUGE_FALLBACK_BASELINE", dec.reason_codes)

    def test_ood_storm_surge_rejected_with_calibration(self) -> None:
        storm_obs = [
            {"station_id": "TG-HKX-01", "status": "ONLINE", "age_minutes": 1.0, "tide_height_m": 9.8, "swell_height_m": 4.9}
        ]
        dec = self.mux.resolve_hydrology("HAIKOU_XUWEI", storm_obs)
        self.assertTrue(dec.ood_rejected)
        self.assertIn("OOD_SURGE_REJECTED", dec.reason_codes)
        self.assertLessEqual(dec.base_confidence, 0.25)
        self.assertAlmostEqual(sum(dec.calibrated_probs.values()), 1.0, places=6)
        self.assertTrue(math.isfinite(dec.free_energy))

    def test_config_hash_cache_invalidation_on_temperature_change(self) -> None:
        obs = [{"station_id": "TG-HKX-01", "status": "ONLINE", "age_minutes": 2.0, "tide_height_m": 1.7, "swell_height_m": 0.6}]
        d1 = self.mux.resolve_hydrology("HAIKOU_XUWEI", obs)
        d2 = self.mux.resolve_hydrology("HAIKOU_XUWEI", obs)
        self.assertFalse(d1.cache_hit)
        self.assertTrue(d2.cache_hit)

        self.mux.update_config(GaugeMuxConfig(contract_version=4, config_hash="new-hash", temperature=2.5))
        d3 = self.mux.resolve_hydrology("HAIKOU_XUWEI", obs)
        self.assertFalse(d3.cache_hit)
        self.assertNotAlmostEqual(d3.free_energy, d1.free_energy, places=4)

    def test_nan_sensor_reading_triggers_fallback_not_crash(self) -> None:
        obs = [
            {"station_id": "TG-HKX-01", "status": "ONLINE", "age_minutes": 1.0, "tide_height_m": float("nan"), "swell_height_m": 0.5},
        ]
        dec = self.mux.resolve_hydrology("HAIKOU_XUWEI", obs)
        self.assertEqual(dec.selected_tier, "ROUTE_BASELINE")
        self.assertTrue(math.isfinite(dec.resolved_tide_m))


if __name__ == "__main__":
    unittest.main()
