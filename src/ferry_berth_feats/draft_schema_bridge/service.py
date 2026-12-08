"""Multi-generation schema migration (v1/v2/v3), DAG cycle check, and config_hash cache."""

from __future__ import annotations

import bisect
import hashlib
import json
import math
from typing import Any

from .contracts import (
    FEET_TO_METERS,
    BridgedVehicleFeatures,
    DerivedGraphCycleError,
    SchemaBridgeConfig,
)


class DraftSchemaBridgeService:
    """Bridges v1/v2/v3 Ro-Ro vessel & vehicle payloads with cycle-checked derived feature graphs."""

    def __init__(self, config: SchemaBridgeConfig | None = None) -> None:
        self.config = config or SchemaBridgeConfig()
        self._cache: dict[tuple[int, str, str], BridgedVehicleFeatures] = {}
        self.cache_invalidations = 0
        self.last_invalidation_hash: str | None = None

    def update_config(self, config: SchemaBridgeConfig) -> None:
        """Replace active bridge configuration and purge cache if hash changed."""
        changed = config.config_hash != self.config.config_hash or config.contract_version != self.config.contract_version
        self.config = config
        if changed:
            self.invalidate_cache(config.config_hash)

    def invalidate_cache(self, new_config_hash: str | None = None) -> int:
        """Clear bridged feature cache upon contract upgrade or rollback."""
        cleared = len(self._cache)
        self._cache.clear()
        self.cache_invalidations += 1
        self.last_invalidation_hash = new_config_hash
        return cleared

    def cache_stats(self) -> dict[str, Any]:
        """Return cache occupancy and invalidation counters."""
        return {
            "entries": len(self._cache),
            "invalidations": self.cache_invalidations,
            "last_invalidation_hash": self.last_invalidation_hash,
            "active_config_hash": self.config.config_hash,
            "active_contract_version": self.config.contract_version,
        }

    def validate_and_toposort_graph(self, graph: dict[str, list[str]] | None = None) -> list[str]:
        """Validate derived feature dependency DAG via 3-color DFS and return topological order."""
        target = self.config.derived_feature_graph if graph is None else graph
        color: dict[str, int] = {}
        stack: list[str] = []
        order: list[str] = []

        all_nodes = sorted(set(target.keys()) | {dep for deps in target.values() for dep in deps})

        def visit(node: str) -> None:
            state = color.get(node, 0)
            if state == 1:
                idx = stack.index(node)
                raise DerivedGraphCycleError(stack[idx:] + [node])
            if state == 2:
                return
            color[node] = 1
            stack.append(node)
            for dep in target.get(node, ()):
                if dep == node:
                    raise DerivedGraphCycleError([node, node])
                visit(dep)
            stack.pop()
            color[node] = 2
            if node in target:
                order.append(node)

        for node in all_nodes:
            if color.get(node, 0) == 0:
                visit(node)
        return order

    def _to_float(self, val: Any, default: float) -> float:
        if val is None or isinstance(val, bool):
            return default
        if isinstance(val, (int, float)):
            num = float(val)
            return num if math.isfinite(num) else default
        text = str(val).replace(",", "").strip()
        for unit in ("ft", "m", "kg", "ton", "t", "cm", "deg", "%"):
            if text.lower().endswith(unit):
                text = text[: -len(unit)].strip()
                break
        try:
            num = float(text)
            return num if math.isfinite(num) else default
        except ValueError:
            return default

    def _detect_gen(self, payload: dict[str, Any]) -> str:
        gen = str(payload.get("schema_gen", "")).strip().lower()
        if gen in {"v1", "v2", "v3"}:
            return gen
        if "draft_ft" in payload or "gross_weight_kg" in payload or "apron_delta_cm" in payload:
            return "v1"
        if "draft_m" in payload or "axle_load_kg" in payload or "ramp_grade_pct" in payload:
            return "v2"
        return "v3"

    def _migrate_primary_fields(
        self,
        payload: dict[str, Any],
        tide_height_m: float,
        berth_apron_elev_m: float,
    ) -> tuple[str, float, float, float, list[str]]:
        gen = self._detect_gen(payload)
        warnings: list[str] = []

        if gen == "v1":
            draft_ft = self._to_float(payload.get("draft_ft"), 14.5)
            vessel_draft_m = draft_ft * FEET_TO_METERS
            gross_kg = self._to_float(payload.get("gross_weight_kg"), 24000.0)
            axles = max(1.0, self._to_float(payload.get("axle_count"), 2.0))
            axle_load_ton = (gross_kg / 1000.0) / axles
            if "apron_delta_cm" in payload:
                delta_m = self._to_float(payload.get("apron_delta_cm"), 60.0) / 100.0
                ramp_slope_deg = math.degrees(math.atan2(abs(delta_m), max(1.0, self.config.ramp_length_m)))
            else:
                delta_m = abs(berth_apron_elev_m - (tide_height_m + 1.8))
                ramp_slope_deg = math.degrees(math.atan2(delta_m, max(1.0, self.config.ramp_length_m)))
        elif gen == "v2":
            vessel_draft_m = self._to_float(payload.get("draft_m"), 4.6)
            axle_load_ton = self._to_float(payload.get("axle_load_kg"), 11000.0) / 1000.0
            if "ramp_grade_pct" in payload:
                pct = self._to_float(payload.get("ramp_grade_pct"), 5.5)
                ramp_slope_deg = math.degrees(math.atan(abs(pct) / 100.0))
            else:
                delta_m = abs(berth_apron_elev_m - (tide_height_m + 1.8))
                ramp_slope_deg = math.degrees(math.atan2(delta_m, max(1.0, self.config.ramp_length_m)))
        else:
            vessel_draft_m = self._to_float(payload.get("vessel_draft_m"), 4.8)
            axle_load_ton = self._to_float(payload.get("axle_load_ton"), 11.5)
            if "ramp_slope_deg" in payload:
                ramp_slope_deg = abs(self._to_float(payload.get("ramp_slope_deg"), 3.8))
            else:
                delta_m = abs(berth_apron_elev_m - (tide_height_m + 1.8))
                ramp_slope_deg = math.degrees(math.atan2(delta_m, max(1.0, self.config.ramp_length_m)))

        if vessel_draft_m <= 0.0:
            vessel_draft_m = 0.5
            warnings.append("NON_POSITIVE_DRAFT_CLAMPED")
        if axle_load_ton < 0.0:
            axle_load_ton = 0.0
            warnings.append("NEGATIVE_AXLE_CLAMPED")
        return gen, vessel_draft_m, axle_load_ton, ramp_slope_deg, warnings

    def _compute_derived_values(
        self,
        eval_order: list[str],
        vessel_draft_m: float,
        tide_height_m: float,
        chart_depth_m: float,
        berth_apron_elev_m: float,
        axle_load_ratio: float,
        measured_ramp_deg: float,
    ) -> dict[str, float]:
        env: dict[str, float] = {
            "vessel_draft_m": vessel_draft_m,
            "tide_height_m": tide_height_m,
            "chart_depth_m": chart_depth_m,
            "berth_apron_elev_m": berth_apron_elev_m,
            "axle_load_ratio": axle_load_ratio,
        }
        for node in eval_order:
            if node == "ukc_margin_m":
                env[node] = (chart_depth_m + tide_height_m) - vessel_draft_m
            elif node == "ramp_slope_deg":
                hydro_slope = math.degrees(
                    math.atan2(abs(berth_apron_elev_m - (tide_height_m + 1.8)), max(1.0, self.config.ramp_length_m))
                )
                env[node] = 0.65 * measured_ramp_deg + 0.35 * hydro_slope
            elif node == "effective_clearance_ratio":
                ukc = env.get("ukc_margin_m", (chart_depth_m + tide_height_m) - vessel_draft_m)
                env[node] = ukc / max(0.5, vessel_draft_m)
            elif node == "stow_stress_index":
                slope = env.get("ramp_slope_deg", measured_ramp_deg)
                clr = env.get("effective_clearance_ratio", 0.4)
                slope_ratio = slope / max(1.0, self.config.ramp_angle_limit_deg)
                clearance_penalty = max(0.0, 1.0 - min(1.5, clr))
                env[node] = 0.45 * axle_load_ratio + 0.30 * slope_ratio + 0.25 * clearance_penalty
            else:
                deps = self.config.derived_feature_graph.get(node, [])
                vals = [env.get(d, 0.0) for d in deps]
                env[node] = sum(vals) / len(vals) if vals else 0.0
        return env

    def bridge_record(
        self,
        payload: dict[str, Any],
        tide_height_m: float = 1.6,
        chart_depth_m: float = 7.9,
        berth_apron_elev_m: float = 4.25,
        use_cache: bool = True,
    ) -> BridgedVehicleFeatures:
        """Bridge a single vehicle record across v1/v2/v3 contracts using config_hash-keyed cache."""
        eval_order = self.validate_and_toposort_graph()
        cache_input = {
            "payload": payload,
            "tide_height_m": round(float(tide_height_m), 6),
            "chart_depth_m": round(float(chart_depth_m), 6),
            "berth_apron_elev_m": round(float(berth_apron_elev_m), 6),
        }
        payload_digest = hashlib.sha256(
            json.dumps(cache_input, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:16]
        cache_key = (self.config.contract_version, self.config.config_hash, payload_digest)

        if use_cache and cache_key in self._cache:
            cached = self._cache[cache_key]
            return BridgedVehicleFeatures(
                vehicle_id=cached.vehicle_id,
                source_schema_gen=cached.source_schema_gen,
                vessel_draft_m=cached.vessel_draft_m,
                axle_load_ton=cached.axle_load_ton,
                ramp_slope_deg=cached.ramp_slope_deg,
                draft_utilization=cached.draft_utilization,
                axle_load_ratio=cached.axle_load_ratio,
                ukc_margin_m=cached.ukc_margin_m,
                effective_clearance_ratio=cached.effective_clearance_ratio,
                stow_stress_index=cached.stow_stress_index,
                draft_bin_idx=cached.draft_bin_idx,
                axle_bin_idx=cached.axle_bin_idx,
                derived_eval_order=list(cached.derived_eval_order),
                contract_version=cached.contract_version,
                config_hash=cached.config_hash,
                cache_hit=True,
                warnings=list(cached.warnings),
                extra_derived=dict(cached.extra_derived),
            )

        gen, vessel_draft_m, axle_load_ton, measured_ramp_deg, warnings = self._migrate_primary_fields(
            payload, tide_height_m=tide_height_m, berth_apron_elev_m=berth_apron_elev_m
        )
        draft_util = vessel_draft_m / max(0.5, self.config.max_draft_m)
        axle_ratio = axle_load_ton / max(1.0, self.config.axle_load_limit_ton)

        env = self._compute_derived_values(
            eval_order=eval_order,
            vessel_draft_m=vessel_draft_m,
            tide_height_m=tide_height_m,
            chart_depth_m=chart_depth_m,
            berth_apron_elev_m=berth_apron_elev_m,
            axle_load_ratio=axle_ratio,
            measured_ramp_deg=measured_ramp_deg,
        )

        ukc_margin_m = env.get("ukc_margin_m", (chart_depth_m + tide_height_m) - vessel_draft_m)
        if ukc_margin_m < self.config.min_under_keel_clearance_m:
            warnings.append("LOW_UKC_CLEARANCE")

        draft_edges = sorted(self.config.binning_edges.get("draft_utilization", [0.4, 0.6, 0.75, 0.88, 0.95]))
        axle_edges = sorted(self.config.binning_edges.get("axle_ratio", [0.3, 0.55, 0.75, 0.9, 1.0]))
        draft_bin = bisect.bisect_right(draft_edges, draft_util)
        axle_bin = bisect.bisect_right(axle_edges, axle_ratio)

        result = BridgedVehicleFeatures(
            vehicle_id=str(payload.get("vehicle_id", "VEH-UNKNOWN")),
            source_schema_gen=gen,
            vessel_draft_m=vessel_draft_m,
            axle_load_ton=axle_load_ton,
            ramp_slope_deg=env.get("ramp_slope_deg", measured_ramp_deg),
            draft_utilization=draft_util,
            axle_load_ratio=axle_ratio,
            ukc_margin_m=ukc_margin_m,
            effective_clearance_ratio=env.get("effective_clearance_ratio", 0.0),
            stow_stress_index=env.get("stow_stress_index", 0.0),
            draft_bin_idx=draft_bin,
            axle_bin_idx=axle_bin,
            derived_eval_order=eval_order,
            contract_version=self.config.contract_version,
            config_hash=self.config.config_hash,
            cache_hit=False,
            warnings=warnings,
            extra_derived={k: v for k, v in env.items() if k not in {"vessel_draft_m", "tide_height_m", "chart_depth_m"}},
        )
        if use_cache:
            self._cache[cache_key] = result
        return result
