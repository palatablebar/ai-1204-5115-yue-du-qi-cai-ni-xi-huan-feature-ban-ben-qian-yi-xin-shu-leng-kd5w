"""Temperature-scaled calibration, hierarchical cold-title priors, and OOD gating."""

from __future__ import annotations

import math
from typing import Sequence

from book_rec_features.cold_title_fallback.contracts import (
    CalibrationPair,
    CalibrationSummary,
    ColdFallbackConfig,
    ColdTitleCandidate,
    FallbackDecision,
    FallbackTier,
)


def stable_sigmoid(logit: float) -> float:
    """Overflow-safe logistic sigmoid mapping (-inf, +inf) -> (0, 1)."""
    if not math.isfinite(logit):
        return 0.5
    if logit >= 0.0:
        z = math.exp(-min(logit, 60.0))
        return 1.0 / (1.0 + z)
    z = math.exp(max(logit, -60.0))
    return z / (1.0 + z)


def compute_binary_nll(pairs: Sequence[CalibrationPair], temperature: float) -> float:
    """Compute average binary negative log-likelihood at given temperature T > 0."""
    if not pairs:
        return 0.0
    t = max(float(temperature), 1e-4)
    total = 0.0
    eps = 1e-12
    for pair in pairs:
        prob = min(1.0 - eps, max(eps, stable_sigmoid(pair.raw_logit / t)))
        if pair.label == 1:
            total -= math.log(prob)
        else:
            total -= math.log(1.0 - prob)
    return total / float(len(pairs))


def compute_ece(
    pairs: Sequence[CalibrationPair],
    temperature: float,
    num_bins: int = 8,
) -> float:
    """Compute Expected Calibration Error across equal-width probability bins."""
    if not pairs:
        return 0.0
    t = max(float(temperature), 1e-4)
    bins = max(2, num_bins)
    bin_probs: list[list[float]] = [[] for _ in range(bins)]
    bin_labels: list[list[int]] = [[] for _ in range(bins)]
    for pair in pairs:
        prob = stable_sigmoid(pair.raw_logit / t)
        idx = min(bins - 1, int(prob * bins))
        bin_probs[idx].append(prob)
        bin_labels[idx].append(pair.label)

    n = float(len(pairs))
    ece = 0.0
    for probs, labels in zip(bin_probs, bin_labels):
        if not probs:
            continue
        avg_conf = sum(probs) / float(len(probs))
        avg_acc = sum(labels) / float(len(labels))
        ece += (len(probs) / n) * abs(avg_acc - avg_conf)
    return ece


def fit_temperature_scaling(
    pairs: Sequence[CalibrationPair],
    config: ColdFallbackConfig,
) -> CalibrationSummary:
    """Find optimal scalar temperature T minimizing NLL (and reducing ECE) for ."""
    if not pairs:
        return CalibrationSummary(
            optimal_temperature=config.calibration_initial_temperature,
            raw_ece=0.0,
            calibrated_ece=0.0,
            raw_nll=0.0,
            calibrated_nll=0.0,
            pair_count=0,
        )

    raw_nll = compute_binary_nll(pairs, 1.0)
    raw_ece = compute_ece(pairs, 1.0, config.calibration_bins)

    # Coarse log-spaced grid search followed by golden-section local refinement
    best_t = 1.0
    best_nll = raw_nll
    grid = [0.25 * (1.12 ** k) for k in range(42)]
    for cand_t in grid:
        nll = compute_binary_nll(pairs, cand_t)
        if nll < best_nll:
            best_nll = nll
            best_t = cand_t

    low = max(0.15, best_t / 1.25)
    high = min(20.0, best_t * 1.25)
    phi = (math.sqrt(5.0) - 1.0) / 2.0
    for _ in range(28):
        m1 = high - phi * (high - low)
        m2 = low + phi * (high - low)
        if compute_binary_nll(pairs, m1) < compute_binary_nll(pairs, m2):
            high = m2
        else:
            low = m1
    refined_t = 0.5 * (low + high)
    refined_nll = compute_binary_nll(pairs, refined_t)
    if refined_nll <= best_nll:
        best_t = refined_t
        best_nll = refined_nll

    cal_ece = compute_ece(pairs, best_t, config.calibration_bins)
    return CalibrationSummary(
        optimal_temperature=best_t,
        raw_ece=raw_ece,
        calibrated_ece=cal_ece,
        raw_nll=raw_nll,
        calibrated_nll=best_nll,
        pair_count=len(pairs),
    )


def evaluate_ood_reading_behavior(
    candidate: ColdTitleCandidate,
    config: ColdFallbackConfig,
) -> tuple[bool, float, tuple[str, ...]]:
    """Detect out-of-distribution reading durations, impossible speeds, and extreme energy."""
    reasons: list[str] = []
    sec = candidate.recent_read_sec
    pages = candidate.recent_pages

    if not math.isfinite(sec) or sec < 0.0:
        reasons.append("OOD_DURATION_NEGATIVE")
    elif sec > config.ood_max_duration_sec:
        reasons.append("OOD_DURATION_SPIKE")

    if pages < 0:
        reasons.append("OOD_PAGES_NEGATIVE")

    pages_per_min = 0.0
    if sec > 0.0 and pages > 0:
        pages_per_min = float(pages) / (sec / 60.0)
        if pages_per_min > config.ood_max_pages_per_min:
            reasons.append("OOD_SPEED_IMPOSSIBLE")
    elif sec == 0.0 and pages > 0:
        reasons.append("OOD_SPEED_IMPOSSIBLE")
        pages_per_min = config.ood_max_pages_per_min * 2.0

    # Robust OOD energy combines normalized excess duration, speed anomaly, and logit extremity
    dur_ratio = max(0.0, sec) / max(config.ood_max_duration_sec, 1.0)
    speed_ratio = pages_per_min / max(config.ood_max_pages_per_min, 1.0)
    logit_excess = max(0.0, abs(candidate.raw_logit) - 3.5)
    energy = (
        math.log1p(dur_ratio * dur_ratio * 4.0)
        + math.log1p(speed_ratio * speed_ratio * 4.0)
        + 0.65 * logit_excess
    )
    if energy > config.ood_energy_threshold:
        reasons.append("OOD_ENERGY_EXCEEDED")

    return bool(reasons), round(energy, 8), tuple(reasons)


class ColdTitlePriorEngine:
    """Multi-tier empirical-Bayes prior resolver paired with  calibration & OOD gate."""

    def __init__(self, config: ColdFallbackConfig | None = None) -> None:
        self.config = config or ColdFallbackConfig()
        self._temperature: float = self.config.calibration_initial_temperature
        self._calibration_summary: CalibrationSummary | None = None
        self._genre_counts: dict[str, tuple[int, int]] = {}
        self._author_counts: dict[str, tuple[int, int]] = {}
        self._global_prior: float = 0.18

    @property
    def temperature(self) -> float:
        return self._temperature

    @property
    def calibration_summary(self) -> CalibrationSummary | None:
        return self._calibration_summary

    def fit_calibration(self, pairs: Sequence[CalibrationPair]) -> CalibrationSummary:
        summary = fit_temperature_scaling(pairs, self.config)
        self._temperature = summary.optimal_temperature
        self._calibration_summary = summary
        return summary

    def load_priors(
        self,
        genre_counts: dict[str, tuple[int, int]],
        author_counts: dict[str, tuple[int, int]],
        global_prior: float,
    ) -> None:
        self._genre_counts = dict(genre_counts)
        self._author_counts = dict(author_counts)
        self._global_prior = min(0.95, max(0.01, float(global_prior)))

    def evaluate(
        self,
        candidate: ColdTitleCandidate,
        view_id: str,
        schema_digest: str,
        schema_version: int = 2,
    ) -> FallbackDecision:
        """Resolve prior tier, apply temperature scaling, and gate OOD reading anomalies."""
        raw_prob = stable_sigmoid(candidate.raw_logit)
        calibrated_prob = stable_sigmoid(candidate.raw_logit / max(self._temperature, 1e-4))
        ood_rejected, ood_energy, reasons = evaluate_ood_reading_behavior(candidate, self.config)

        # Slight deterministic alignment adjustment for view schema version priors
        view_prior_floor = min(0.9, max(0.05, self._global_prior * (1.0 + 0.01 * (schema_version - 2))))

        g_pos, g_cnt = self._genre_counts.get(candidate.genre, (0, 0))
        a_pos, a_cnt = self._author_counts.get(candidate.author_id, (0, 0))
        eb_k = max(1.0, self.config.empirical_bayes_strength)

        genre_prior = (float(g_pos) + eb_k * view_prior_floor) / (float(g_cnt) + eb_k) if g_cnt > 0 else view_prior_floor
        author_prior = (float(a_pos) + eb_k * genre_prior) / (float(a_cnt) + eb_k) if a_cnt > 0 else genre_prior

        is_cold_book = (
            candidate.book_age_days <= self.config.new_book_age_days
            or candidate.exposure_count < self.config.min_book_exposures
        )
        is_cold_reader = not candidate.reader_has_history

        if ood_rejected:
            tier = FallbackTier.OOD_REJECTED
            prior_score = min(genre_prior, self.config.ood_confidence_cap)
            final_prob = min(calibrated_prob, self.config.ood_confidence_cap)
        elif not is_cold_book and not is_cold_reader:
            tier = FallbackTier.WARM_OBSERVED
            obs = min(1.0, max(0.0, candidate.observed_ctr))
            exp_w = float(candidate.exposure_count)
            prior_score = (obs * exp_w + eb_k * author_prior) / (exp_w + eb_k)
            final_prob = calibrated_prob
        elif a_cnt >= self.config.min_author_exposures or (a_cnt > 0 and candidate.author_id in self._author_counts):
            tier = FallbackTier.TIER1_AUTHOR_GENRE_PRIOR
            prior_score = author_prior
            final_prob = 0.55 * calibrated_prob + 0.45 * prior_score
        elif g_cnt > 0:
            tier = FallbackTier.TIER2_GENRE_PRIOR
            prior_score = genre_prior
            final_prob = 0.45 * calibrated_prob + 0.55 * prior_score
        else:
            tier = FallbackTier.TIER3_GLOBAL_VIEW_PRIOR
            prior_score = view_prior_floor
            final_prob = 0.35 * calibrated_prob + 0.65 * prior_score

        return FallbackDecision(
            reader_id=candidate.reader_id,
            book_id=candidate.book_id,
            view_id=view_id,
            schema_digest=schema_digest,
            fallback_tier=tier,
            cold_prior_score=round(prior_score, 8),
            raw_prob=round(raw_prob, 8),
            calibrated_finish_prob=round(final_prob, 8),
            ood_rejected=ood_rejected,
            ood_energy_score=ood_energy,
            rejection_reasons=reasons,
        )
