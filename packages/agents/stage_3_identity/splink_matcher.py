"""Probabilistic entity matching using Splink 5.0.0 (DuckDB backend) + RapidFuzz."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd
import splink.comparison_library as cl
from splink import DuckDBAPI, Linker, SettingsCreator, block_on

from packages.agents.stage_3_identity.blocking import (
    NormalizedEntityCandidate,
    build_candidate_pairs,
)
from packages.agents.stage_3_identity.fuzzy_matcher import (
    FuzzyMatchBreakdown,
    compute_pairwise_similarity,
)
from packages.core.logging import get_logger

_logger = get_logger("packages.agents.stage_3_identity.splink")


@dataclass(frozen=True)
class PairwiseMatchEdge:
    """Scored candidate match pair combining Splink probabilistic & RapidFuzz signals."""

    left_id: str
    right_id: str
    splink_probability: float
    rapidfuzz_score: float
    combined_score: float
    blocking_keys: tuple[str, ...]
    breakdown: FuzzyMatchBreakdown


class SplinkEntityMatcher:
    """Runs blocked Splink 5.0.0 DuckDB inference combined with RapidFuzz guardrails."""

    def __init__(
        self,
        *,
        splink_threshold: float = 0.45,
        combined_match_threshold: float = 0.78,
    ) -> None:
        self.splink_threshold = splink_threshold
        self.combined_match_threshold = combined_match_threshold

    def _run_splink_probabilities(
        self,
        candidates: list[NormalizedEntityCandidate],
    ) -> dict[tuple[str, str], float]:
        if len(candidates) < 2:
            return {}

        rows: list[dict[str, Any]] = [
            {
                "unique_id": c.unique_id,
                "normalized_name": c.normalized_name or None,
                "normalized_domain": c.normalized_domain,
                "normalized_phone": c.normalized_phone,
                "normalized_address": c.normalized_address,
                "country_code": c.country_code,
                "state_code": c.state_code,
                "postal_code": c.postal_code,
            }
            for c in candidates
        ]
        df = pd.DataFrame(rows)

        settings = SettingsCreator(
            link_type="dedupe_only",
            unique_id_column_name="unique_id",
            comparisons=[
                cl.JaroWinklerAtThresholds("normalized_name", [0.92, 0.80]),
                cl.ExactMatch("normalized_domain"),
                cl.ExactMatch("normalized_phone"),
                cl.JaroWinklerAtThresholds("normalized_address", [0.85, 0.72]),
                cl.ExactMatch("state_code"),
            ],
            blocking_rules_to_generate_predictions=[
                block_on("normalized_domain"),
                block_on("normalized_phone"),
                block_on("country_code", "state_code"),
            ],
            retain_matching_columns=False,
            retain_intermediate_calculation_columns=False,
        )

        db_api = DuckDBAPI()
        try:
            sdf = db_api.register(df, table_name="stage3_candidates")
            linker = Linker(sdf, settings, log_level=40)
            pred = linker.inference.predict(threshold_match_probability=self.splink_threshold)
            pred_df = pred.as_pandas_dataframe()
        finally:
            db_api.duckdb_con.close()

        probs: dict[tuple[str, str], float] = {}
        for rec in pred_df.to_dict(orient="records"):
            uid_l = str(rec["unique_id_l"])
            uid_r = str(rec["unique_id_r"])
            key = (uid_l, uid_r) if uid_l < uid_r else (uid_r, uid_l)
            prob = float(rec["match_probability"])
            if prob > probs.get(key, 0.0):
                probs[key] = round(prob, 4)
        return probs

    def match_candidates(
        self,
        candidates: list[NormalizedEntityCandidate],
    ) -> list[PairwiseMatchEdge]:
        """Score blocked pairs using Splink 5.0.0 probabilistic + RapidFuzz hybrid logic."""
        if len(candidates) < 2:
            return []

        by_uid = {c.unique_id: c for c in candidates}
        candidate_pairs = build_candidate_pairs(candidates)
        pair_map: dict[tuple[str, str], tuple[str, ...]] = {}
        for i, j, keys in candidate_pairs:
            u1, u2 = candidates[i].unique_id, candidates[j].unique_id
            pair_key = (u1, u2) if u1 < u2 else (u2, u1)
            pair_map[pair_key] = keys

        splink_probs = self._run_splink_probabilities(candidates)
        for pair_key in splink_probs:
            pair_map.setdefault(pair_key, ("splink_block",))

        edges: list[PairwiseMatchEdge] = []
        for (u1, u2), blocking_keys in sorted(pair_map.items()):
            left = by_uid[u1]
            right = by_uid[u2]
            breakdown = compute_pairwise_similarity(left, right)
            if breakdown.conflicting_domain or breakdown.conflicting_country:
                continue

            splink_p = splink_probs.get((u1, u2), 0.0)
            rf_score = breakdown.combined_score

            # Combine probabilistic Splink confidence with deterministic RapidFuzz features
            if splink_p > 0.0:
                combined = 0.50 * splink_p + 0.50 * rf_score
                if (breakdown.domain_match or breakdown.phone_match) and breakdown.name_similarity >= 0.72:
                    combined = max(combined, 0.90)
            else:
                combined = rf_score

            combined = round(min(1.0, max(0.0, combined)), 4)
            if combined >= self.combined_match_threshold:
                edges.append(
                    PairwiseMatchEdge(
                        left_id=u1,
                        right_id=u2,
                        splink_probability=splink_p,
                        rapidfuzz_score=rf_score,
                        combined_score=combined,
                        blocking_keys=blocking_keys,
                        breakdown=breakdown,
                    )
                )

        _logger.info(
            "Stage 3 matching complete",
            extra={
                "metadata": {
                    "candidates": len(candidates),
                    "pairs_evaluated": len(pair_map),
                    "matched_edges": len(edges),
                }
            },
        )
        return edges
