"""Stage 3 Entity Resolution and Deduplication exports."""

from packages.agents.stage_3_identity.blocking import (
    NormalizedEntityCandidate,
    build_candidate_from_observations,
    build_candidate_pairs,
    generate_blocking_keys,
)
from packages.agents.stage_3_identity.clustering import (
    ResolvedEntityCluster,
    cluster_entities,
    compute_canonical_org_id,
)
from packages.agents.stage_3_identity.fuzzy_matcher import (
    FuzzyMatchBreakdown,
    compute_pairwise_similarity,
)
from packages.agents.stage_3_identity.normalizers import (
    NormalizedAddress,
    fold_ascii,
    normalize_address,
    normalize_company_name,
    normalize_domain,
    normalize_phone,
)
from packages.agents.stage_3_identity.pipeline import (
    STAGE3_RESOLUTION_VERSION,
    Stage3ResolutionService,
    Stage3ResolutionSummary,
)
from packages.agents.stage_3_identity.splink_matcher import (
    PairwiseMatchEdge,
    SplinkEntityMatcher,
)

__all__ = [
    "FuzzyMatchBreakdown",
    "NormalizedAddress",
    "NormalizedEntityCandidate",
    "PairwiseMatchEdge",
    "ResolvedEntityCluster",
    "STAGE3_RESOLUTION_VERSION",
    "SplinkEntityMatcher",
    "Stage3ResolutionService",
    "Stage3ResolutionSummary",
    "build_candidate_from_observations",
    "build_candidate_pairs",
    "cluster_entities",
    "compute_canonical_org_id",
    "compute_pairwise_similarity",
    "fold_ascii",
    "generate_blocking_keys",
    "normalize_address",
    "normalize_company_name",
    "normalize_domain",
    "normalize_phone",
]
