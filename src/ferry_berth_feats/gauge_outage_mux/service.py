"""Three-tier tide-gauge outage multiplexer with free-energy OOD check and config_hash cache."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any

from ferry_berth_feats.tide_welford_stat.service import TideWelfordStatService

from .contracts import (
    RISK_LABELS,
    GaugeMuxConfig,
    GaugeMuxDecision,
    RouteHydroBaseline,
    TideObservation,
)


class GaugeOutageMuxService:
    """Selects best available tide telemetry and flags out-of-distribution storm anomalies."""

    def __init__(
        self,
        baselines: dict[str, RouteHydroBaseline] | None = None,
        config: GaugeMuxConfig | None = None,
    ) -> None:
        self.baselines: dict[str, RouteHydroBaseline] = dict(baselines or {})
        self.config = config or GaugeMuxConfig()
        self._cache: dict[tuple[int, str, str], GaugeMuxDecision] = {}
        self.cache_invalidations = 0
        self.last_invalidation_hash: str | None = None

    @classmethod
    def from_seed_dict(
        cls,
        seed_payload: dict[str, Any],
        config: GaugeMuxConfig | None = None,
    ) -> "GaugeOutageMuxService":
        """Construct service from berth_baselines_seed.json payload."""
        routes_raw = seed_payload.get("routes", {})
        baselines: dict[str, RouteHydroBaseline] = {}
        for code, info in routes_raw.items():
            baselines[code] = RouteHydroBaseline(
                route_code=code,
                apron_elev_m=float(info["apron_elev_m"]),
                chart_depth_m=float(info["chart_depth_m"]),
                primary_gauge_id=str(info["primary_gauge_id"]),
                corridor_buoy_ids=[str(b) for b in info.get("corridor_buoy_ids", [])],
                corridor_buoy_offset_m={str(k): float(v) for k, v in info.get("corridor_buoy_offset_m", {}).items()},
                historical_tide_baseline_m=float(info["historical_tide_baseline_m"]),
                historical_swell_baseline_m=float(info["historical_swell_baseline_m"]),
                historical_tide_std_m=float(info.get("historical_tide_std_m", 0.45)),
                historical_swell_std_m=float(info.get("historical_swell_std_m", 0.25)),
                max_stale_minutes=float(info.get("max_stale_minutes", 18.0)),
            )
        return cls(baselines=baselines, config=config)

    def update_config(self, config: GaugeMuxConfig) -> None:
        """Update mux config and invalidate cache when contract version or hash changes."""
        changed = config.config_hash != self.config.config_hash or config.contract_version != self.config.contract_version
        self.config = config
        if changed:
            self.invalidate_cache(config.config_hash)

    def invalidate_cache(self, new_config_hash: str | None = None) -> int:
        """Purge cached gauge mux decisions."""
        cleared = len(self._cache)
        self._cache.clear()
        self.cache_invalidations += 1
        self.last_invalidation_hash = new_config_hash
        return cleared

    def cache_stats(self) -> dict[str, Any]:
        """Return mux cache occupancy and invalidation counters."""
        return {
            "entries": len(self._cache),
            "invalidations": self.cache_invalidations,
            "last_invalidation_hash": self.last_invalidation_hash,
            "active_config_hash": self.config.config_hash,
            "active_contract_version": self.config.contract_version,
        }

    def _is_valid_reading(self, obs: TideObservation | None, max_stale_min: float) -> bool:
        if obs is None:
            return False
        if obs.status.upper() != "ONLINE":
            return False
        if not math.isfinite(obs.age_minutes) or obs.age_minutes < 0.0 or obs.age_minutes > max_stale_min:
            return False
        if obs.tide_height_m is None or not math.isfinite(obs.tide_height_m):
            return False
        if obs.swell_height_m is None or not math.isfinite(obs.swell_height_m):
            return False
        return True

    def _default_baseline(self, route_code: str) -> RouteHydroBaseline:
        if route_code in self.baselines:
            return self.baselines[route_code]
        return RouteHydroBaseline(
            route_code=route_code,
            apron_elev_m=4.2,
            chart_depth_m=7.8,
            primary_gauge_id=f"TG-{route_code[:3]}-01",
            corridor_buoy_ids=[],
            corridor_buoy_offset_m={},
            historical_tide_baseline_m=1.65,
            historical_swell_baseline_m=0.65,
            historical_tide_std_m=0.45,
            historical_swell_std_m=0.25,
            max_stale_minutes=18.0,
        )

    def _temperature_calibrated_energy(
        self,
        tide_m: float,
        swell_m: float,
        z_norm: float,
        baseline: RouteHydroBaseline,
    ) -> tuple[dict[str, float], float]:
        """Compute max-shifted softmax probabilities and Helmholtz free energy under temperature T."""
        tide_dev = abs(tide_m - baseline.historical_tide_baseline_m)
        # Raw logits for SAFE_STOW, CAUTION_TRIM, HOLD_SURGE
        safe_logit = 2.6 - 1.2 * tide_dev - 1.6 * max(0.0, swell_m - 0.5)
        caution_logit = 1.4 + 0.7 * tide_dev + 0.5 * swell_m
        hold_logit = -1.2 + 1.5 * max(0.0, swell_m - 1.2) + 1.1 * max(0.0, tide_dev - 1.0)
        # Extreme OOD inputs push all logits strongly negative so Helmholtz free energy rises sharply
        ood_penalty = max(0.0, z_norm - 2.5) * 2.1
        logits = [safe_logit - ood_penalty, caution_logit - ood_penalty, hold_logit - ood_penalty]

        temp = max(0.1, float(self.config.temperature))
        scaled = [lv / temp for lv in logits]
        max_s = max(scaled)
        exps = [math.exp(sv - max_s) for sv in scaled]
        sum_exp = sum(exps)
        probs = {label: exps[idx] / sum_exp for idx, label in enumerate(RISK_LABELS)}
        log_sum_exp = max_s + math.log(sum_exp)
        free_energy = -temp * log_sum_exp
        return probs, free_energy

    def resolve_hydrology(
        self,
        route_code: str,
        observations: list[TideObservation] | list[dict[str, Any]],
        use_cache: bool = True,
    ) -> GaugeMuxDecision:
        """Resolve tide/swell via 3-tier fallback and execute calibrated OOD anomaly check."""
        parsed_obs: list[TideObservation] = []
        for item in observations:
            if isinstance(item, TideObservation):
                parsed_obs.append(item)
            elif isinstance(item, dict):
                parsed_obs.append(
                    TideObservation(
                        station_id=str(item.get("station_id", "")),
                        status=str(item.get("status", "OFFLINE")),
                        age_minutes=float(item.get("age_minutes", 999.0)),
                        tide_height_m=None if item.get("tide_height_m") is None else float(item["tide_height_m"]),
                        swell_height_m=None if item.get("swell_height_m") is None else float(item["swell_height_m"]),
                        wind_cross_mps=float(item.get("wind_cross_mps", 4.0)),
                        berth_surge_cm=float(item.get("berth_surge_cm", 6.0)),
                    )
                )

        cache_basis = {
            "route_code": route_code,
            "obs": [
                {
                    "id": o.station_id,
                    "st": o.status,
                    "age": round(o.age_minutes, 3),
                    "t": None if o.tide_height_m is None else round(o.tide_height_m, 6),
                    "s": None if o.swell_height_m is None else round(o.swell_height_m, 6),
                }
                for o in parsed_obs
            ],
        }
        obs_digest = hashlib.sha256(
            json.dumps(cache_basis, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:16]
        cache_key = (self.config.contract_version, self.config.config_hash, obs_digest)

        if use_cache and cache_key in self._cache:
            hit = self._cache[cache_key]
            return GaugeMuxDecision(
                route_code=hit.route_code,
                selected_tier=hit.selected_tier,
                source_station_id=hit.source_station_id,
                resolved_tide_m=hit.resolved_tide_m,
                resolved_swell_m=hit.resolved_swell_m,
                base_confidence=hit.base_confidence,
                calibrated_probs=dict(hit.calibrated_probs),
                free_energy=hit.free_energy,
                z_norm=hit.z_norm,
                ood_rejected=hit.ood_rejected,
                reason_codes=list(hit.reason_codes),
                contract_version=hit.contract_version,
                config_hash=hit.config_hash,
                cache_hit=True,
                diagnostics=dict(hit.diagnostics),
            )

        baseline = self._default_baseline(route_code)
        by_station = {o.station_id: o for o in parsed_obs if o.station_id}
        reason_codes: list[str] = []

        selected_tier = "ROUTE_BASELINE"
        source_station_id = f"BASELINE-{baseline.route_code}"
        resolved_tide_m = baseline.historical_tide_baseline_m
        resolved_swell_m = baseline.historical_swell_baseline_m
        base_confidence = 0.58
        wind_cross = 5.0
        surge_cm = 8.0

        primary = by_station.get(baseline.primary_gauge_id)
        if self._is_valid_reading(primary, baseline.max_stale_minutes):
            assert primary is not None
            selected_tier = "LIVE_SENSOR"
            source_station_id = primary.station_id
            resolved_tide_m = float(primary.tide_height_m)  # type: ignore[arg-type]
            resolved_swell_m = float(primary.swell_height_m)  # type: ignore[arg-type]
            base_confidence = 0.96
            wind_cross = primary.wind_cross_mps
            surge_cm = primary.berth_surge_cm
        else:
            buoy_chosen: TideObservation | None = None
            for buoy_id in baseline.corridor_buoy_ids:
                candidate = by_station.get(buoy_id)
                if self._is_valid_reading(candidate, baseline.max_stale_minutes * 1.5):
                    buoy_chosen = candidate
                    break
            if buoy_chosen is not None:
                offset = baseline.corridor_buoy_offset_m.get(buoy_chosen.station_id, 0.0)
                selected_tier = "CORRIDOR_BUOY"
                source_station_id = buoy_chosen.station_id
                resolved_tide_m = float(buoy_chosen.tide_height_m) + offset  # type: ignore[arg-type]
                resolved_swell_m = float(buoy_chosen.swell_height_m)  # type: ignore[arg-type]
                base_confidence = 0.81
                wind_cross = buoy_chosen.wind_cross_mps
                surge_cm = buoy_chosen.berth_surge_cm
                reason_codes.append("GAUGE_FALLBACK_BUOY")
            else:
                reason_codes.append("GAUGE_FALLBACK_BASELINE")

        # Use TideWelfordStatService to compute stabilized Z-norm against route hydrological priors
        welford = TideWelfordStatService(channels=("tide_height_m", "swell_height_m"))
        welford.seed_channel_prior("tide_height_m", baseline.historical_tide_baseline_m, baseline.historical_tide_std_m)
        welford.seed_channel_prior("swell_height_m", baseline.historical_swell_baseline_m, baseline.historical_swell_std_m)
        welford.lock()
        std_sample = welford.standardize_row(
            {"tide_height_m": resolved_tide_m, "swell_height_m": resolved_swell_m},
            sample_id=source_station_id,
            channels_subset=("tide_height_m", "swell_height_m"),
        )
        z_norm = std_sample.z_norm

        probs, free_energy = self._temperature_calibrated_energy(
            tide_m=resolved_tide_m,
            swell_m=resolved_swell_m,
            z_norm=z_norm,
            baseline=baseline,
        )

        physical_outlier = (
            resolved_tide_m > self.config.max_physical_tide_m
            or resolved_tide_m < self.config.min_physical_tide_m
            or resolved_swell_m > 6.5
            or resolved_swell_m < 0.0
        )
        ood_rejected = (
            physical_outlier
            or free_energy > self.config.ood_energy_threshold
            or z_norm > self.config.ood_z_threshold
        )
        if ood_rejected:
            reason_codes.append("OOD_SURGE_REJECTED")
            base_confidence = min(base_confidence, 0.25)

        decision = GaugeMuxDecision(
            route_code=route_code,
            selected_tier=selected_tier,
            source_station_id=source_station_id,
            resolved_tide_m=resolved_tide_m,
            resolved_swell_m=resolved_swell_m,
            base_confidence=base_confidence,
            calibrated_probs=probs,
            free_energy=free_energy,
            z_norm=z_norm,
            ood_rejected=ood_rejected,
            reason_codes=reason_codes,
            contract_version=self.config.contract_version,
            config_hash=self.config.config_hash,
            cache_hit=False,
            diagnostics={
                "apron_elev_m": baseline.apron_elev_m,
                "chart_depth_m": baseline.chart_depth_m,
                "wind_cross_mps": wind_cross,
                "berth_surge_cm": surge_cm,
                "z_scores": std_sample.z_scores,
            },
        )
        if use_cache:
            self._cache[cache_key] = decision
        return decision
