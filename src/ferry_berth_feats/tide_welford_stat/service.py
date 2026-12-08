"""Single-pass Welford online reduction and high-precision reference reconciliation."""

from __future__ import annotations

import math
from decimal import Decimal, getcontext
from typing import Any

from .contracts import (
    DEFAULT_WELFORD_EPS,
    TELEMETRY_CHANNELS,
    ChannelWelfordState,
    TideStandardizedSample,
    WelfordBatchReport,
)


class TideWelfordStatService:
    """Computes stable online tidal mean/variance/z-score avoiding cancellation and zero-div."""

    def __init__(
        self,
        channels: tuple[str, ...] = TELEMETRY_CHANNELS,
        eps: float = DEFAULT_WELFORD_EPS,
    ) -> None:
        self.channels = tuple(channels)
        self.eps = max(1e-15, float(eps))
        self._states: dict[str, ChannelWelfordState] = {
            ch: ChannelWelfordState(channel=ch) for ch in self.channels
        }
        self._locked = False

    def reset(self) -> None:
        """Clear all channel accumulators and unlock fitting."""
        self._states = {ch: ChannelWelfordState(channel=ch) for ch in self.channels}
        self._locked = False

    def lock(self) -> None:
        """Freeze fitted statistics for inference-time batch invariance."""
        self._locked = True

    def is_locked(self) -> bool:
        """Return whether channel accumulators are frozen."""
        return self._locked

    def seed_channel_prior(
        self,
        channel: str,
        mean: float,
        std: float,
        sample_count: int = 32,
    ) -> None:
        """Bootstrap a channel state from historical route baseline statistics."""
        if channel not in self._states:
            self._states[channel] = ChannelWelfordState(channel=channel)
        var = max(0.0, float(std)) ** 2
        cnt = max(1, int(sample_count))
        self._states[channel] = ChannelWelfordState(
            channel=channel,
            count=cnt,
            mean=float(mean),
            sum_sq_diff=var * float(cnt),
            min_val=float(mean) - float(std),
            max_val=float(mean) + float(std),
        )

    def fit_rows(self, rows: list[dict[str, Any]], lock_after: bool = False) -> dict[str, dict[str, Any]]:
        """Run single-pass Welford update over telemetry rows."""
        if self._locked:
            raise RuntimeError("Cannot fit Welford statistics while state is locked")
        for row in rows:
            for ch in self.channels:
                raw = row.get(ch)
                if raw is None or isinstance(raw, bool):
                    continue
                try:
                    val = float(raw)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(val):
                    self._states[ch].update(val)
        if lock_after:
            self._locked = True
        return self.snapshot_stats()

    def merge_states(self, other: "TideWelfordStatService") -> None:
        """Merge two Welford accumulators using Chan's parallel variance update."""
        if self._locked:
            raise RuntimeError("Cannot merge into locked Welford state")
        for ch, state_b in other._states.items():
            if state_b.count == 0:
                continue
            if ch not in self._states:
                self._states[ch] = ChannelWelfordState(channel=ch)
            state_a = self._states[ch]
            if state_a.count == 0:
                self._states[ch] = ChannelWelfordState(
                    channel=ch,
                    count=state_b.count,
                    mean=state_b.mean,
                    sum_sq_diff=state_b.sum_sq_diff,
                    min_val=state_b.min_val,
                    max_val=state_b.max_val,
                )
                continue
            n_a = state_a.count
            n_b = state_b.count
            n_total = n_a + n_b
            delta = state_b.mean - state_a.mean
            new_mean = state_a.mean + delta * (float(n_b) / float(n_total))
            new_sq = (
                state_a.sum_sq_diff
                + state_b.sum_sq_diff
                + (delta * delta) * (float(n_a * n_b) / float(n_total))
            )
            state_a.count = n_total
            state_a.mean = new_mean
            state_a.sum_sq_diff = max(0.0, new_sq)
            state_a.min_val = min(state_a.min_val, state_b.min_val)
            state_a.max_val = max(state_a.max_val, state_b.max_val)

    def snapshot_stats(self) -> dict[str, dict[str, Any]]:
        """Return immutable statistics dictionary per channel."""
        return {ch: state.to_dict(self.eps) for ch, state in self._states.items()}

    def standardize_row(
        self,
        row: dict[str, Any],
        sample_id: str = "SAMPLE-0",
        channels_subset: tuple[str, ...] | None = None,
    ) -> TideStandardizedSample:
        """Compute stabilized Z-scores and L2 Z-norm for a single telemetry sample."""
        target_channels = channels_subset or self.channels
        raw_vals: dict[str, float] = {}
        z_scores: dict[str, float] = {}
        zero_var_cols: list[str] = []

        sq_norm = 0.0
        for ch in target_channels:
            state = self._states.get(ch)
            raw = row.get(ch)
            if raw is None or isinstance(raw, bool):
                val = state.mean if state and state.count > 0 else 0.0
            else:
                try:
                    val = float(raw)
                except (TypeError, ValueError):
                    val = state.mean if state and state.count > 0 else 0.0
                if not math.isfinite(val):
                    val = state.mean if state and state.count > 0 else 0.0
            raw_vals[ch] = val

            if state is None or state.count == 0:
                z = 0.0
                zero_var_cols.append(ch)
            else:
                if state.is_zero_variance():
                    zero_var_cols.append(ch)
                denom = state.std_with_eps(self.eps)
                z = (val - state.mean) / denom
                if not math.isfinite(z):
                    z = 0.0
            z_scores[ch] = z
            sq_norm += z * z

        return TideStandardizedSample(
            sample_id=sample_id,
            raw_values=raw_vals,
            z_scores=z_scores,
            z_norm=math.sqrt(sq_norm),
            zero_variance_channels=sorted(set(zero_var_cols)),
        )

    def fit_and_standardize(
        self,
        rows: list[dict[str, Any]],
        lock_after: bool = False,
    ) -> WelfordBatchReport:
        """Fit Welford statistics across rows and return standardized samples plus diagnostics."""
        self.reset()
        self.fit_rows(rows, lock_after=lock_after)
        samples: list[TideStandardizedSample] = []
        zero_var_union: set[str] = set()
        for idx, row in enumerate(rows):
            sid = str(row.get("sample_id") or row.get("gauge_id") or f"OBS-{idx:04d}")
            sample = self.standardize_row(row, sample_id=sid)
            samples.append(sample)
            zero_var_union.update(sample.zero_variance_channels)

        warning_codes: list[str] = []
        if zero_var_union:
            warning_codes.append("ZERO_VARIANCE_CHANNEL")
        if not rows:
            warning_codes.append("EMPTY_TELEMETRY_BATCH")

        return WelfordBatchReport(
            row_count=len(rows),
            eps=self.eps,
            channel_stats=self.snapshot_stats(),
            standardized_samples=samples,
            zero_variance_channels=sorted(zero_var_union),
            warning_codes=warning_codes,
        )

    @staticmethod
    def verify_against_decimal_oracle(values: list[float], eps: float = DEFAULT_WELFORD_EPS) -> dict[str, float]:
        """Reconcile Welford mean/std against 50-digit Decimal exact computation."""
        if not values:
            return {"mean_abs_err": 0.0, "var_abs_err": 0.0, "std_abs_err": 0.0}
        getcontext().prec = 50
        state = ChannelWelfordState(channel="oracle_probe")
        for v in values:
            state.update(v)

        dec_vals = [Decimal(str(v)) for v in values]
        n_dec = Decimal(len(dec_vals))
        dec_mean = sum(dec_vals) / n_dec
        dec_var = sum((x - dec_mean) ** 2 for x in dec_vals) / n_dec
        dec_std = (dec_var + Decimal(str(eps))).sqrt()

        return {
            "welford_mean": state.mean,
            "oracle_mean": float(dec_mean),
            "mean_abs_err": abs(state.mean - float(dec_mean)),
            "var_abs_err": abs(state.population_variance() - float(dec_var)),
            "std_abs_err": abs(state.std_with_eps(eps) - float(dec_std)),
        }
