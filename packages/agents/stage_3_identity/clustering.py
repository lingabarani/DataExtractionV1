"""NetworkX connected-component entity clustering, domain conflict splitting, and survivorship."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

import networkx as nx

from packages.agents.stage_3_identity.blocking import NormalizedEntityCandidate
from packages.agents.stage_3_identity.splink_matcher import PairwiseMatchEdge


@dataclass(frozen=True)
class ResolvedEntityCluster:
    """Canonical entity cluster preserving member provenance and winning attributes."""

    canonical_org_id: str
    canonical_name: str
    normalized_name: str
    primary_domain: str | None
    normalized_phone: str | None
    country_code: str | None
    state_code: str | None
    city: str | None
    postal_code: str | None
    normalized_address: str | None
    primary_industry: str | None
    taxonomy_code: str | None
    confidence_score: float
    members: tuple[NormalizedEntityCandidate, ...]
    edges: tuple[PairwiseMatchEdge, ...] = field(default_factory=tuple)
    attributes_json: dict[str, Any] = field(default_factory=dict)


def compute_canonical_org_id(members: tuple[NormalizedEntityCandidate, ...]) -> str:
    """Compute deterministic canonical organization identifier from sorted source member keys."""
    tokens = sorted(f"{m.source_key}:{m.external_record_id}" for m in members)
    digest = hashlib.sha256("|".join(tokens).encode("utf-8")).hexdigest()[:16]
    return f"org_{digest}"


def _has_domain_conflict(
    component_nodes: set[str],
    by_uid: dict[str, NormalizedEntityCandidate],
) -> bool:
    domains = {
        by_uid[uid].normalized_domain
        for uid in component_nodes
        if by_uid[uid].normalized_domain
    }
    return len(domains) > 1


def _split_conflicting_component(
    subgraph: nx.Graph,
    by_uid: dict[str, NormalizedEntityCandidate],
) -> list[set[str]]:
    """Iteratively prune weakest bridge edges if a transitive chain links distinct domains."""
    working = subgraph.copy()
    while True:
        components = [set(c) for c in nx.connected_components(working)]
        conflicting = [c for c in components if _has_domain_conflict(c, by_uid)]
        if not conflicting:
            return components

        progressed = False
        for comp in conflicting:
            comp_edges = list(working.subgraph(comp).edges(data=True))
            if not comp_edges:
                continue
            weakest_u, weakest_v, _ = min(
                comp_edges,
                key=lambda item: float(item[2].get("weight", 0.0)),
            )
            working.remove_edge(weakest_u, weakest_v)
            progressed = True
        if not progressed:
            return components


def cluster_entities(
    candidates: list[NormalizedEntityCandidate],
    edges: list[PairwiseMatchEdge],
) -> list[ResolvedEntityCluster]:
    """Cluster matched candidates via NetworkX connected components and apply survivorship."""
    if not candidates:
        return []

    by_uid = {c.unique_id: c for c in candidates}
    edge_lookup: dict[tuple[str, str], PairwiseMatchEdge] = {}
    graph = nx.Graph()
    for c in candidates:
        graph.add_node(c.unique_id)

    for edge in edges:
        if edge.left_id in by_uid and edge.right_id in by_uid:
            graph.add_edge(edge.left_id, edge.right_id, weight=edge.combined_score)
            key = (
                (edge.left_id, edge.right_id)
                if edge.left_id < edge.right_id
                else (edge.right_id, edge.left_id)
            )
            edge_lookup[key] = edge

    final_components: list[set[str]] = []
    for raw_comp in nx.connected_components(graph):
        if _has_domain_conflict(raw_comp, by_uid):
            final_components.extend(_split_conflicting_component(graph.subgraph(raw_comp), by_uid))
        else:
            final_components.append(set(raw_comp))

    clusters: list[ResolvedEntityCluster] = []
    for comp_nodes in final_components:
        members = tuple(
            sorted(
                (by_uid[uid] for uid in comp_nodes),
                key=lambda m: (
                    0 if m.website_verified else 1,
                    -m.source_confidence,
                    m.source_key,
                    m.external_record_id,
                ),
            )
        )
        comp_edges: list[PairwiseMatchEdge] = []
        uid_list = sorted(comp_nodes)
        for i in range(len(uid_list)):
            for j in range(i + 1, len(uid_list)):
                pair_edge = edge_lookup.get((uid_list[i], uid_list[j]))
                if pair_edge is not None:
                    comp_edges.append(pair_edge)

        clusters.append(_apply_survivorship(members, tuple(comp_edges)))

    clusters.sort(key=lambda cl: cl.canonical_org_id)
    return clusters


def _pick_first_non_empty(members: tuple[NormalizedEntityCandidate, ...], attr: str) -> Any:
    for m in members:
        val = getattr(m, attr, None)
        if val is not None and str(val).strip():
            return val
    return None


def _apply_survivorship(
    members: tuple[NormalizedEntityCandidate, ...],
    edges: tuple[PairwiseMatchEdge, ...],
) -> ResolvedEntityCluster:
    lead = members[0]
    canon_id = compute_canonical_org_id(members)
    canon_name = str(_pick_first_non_empty(members, "raw_name") or lead.raw_name)
    norm_name = str(_pick_first_non_empty(members, "normalized_name") or lead.normalized_name)
    primary_domain = _pick_first_non_empty(members, "normalized_domain")
    norm_phone = _pick_first_non_empty(members, "normalized_phone")
    country_code = _pick_first_non_empty(members, "country_code")
    state_code = _pick_first_non_empty(members, "state_code")
    city = _pick_first_non_empty(members, "city")
    postal_code = _pick_first_non_empty(members, "postal_code")
    norm_addr = _pick_first_non_empty(members, "normalized_address")
    primary_industry = _pick_first_non_empty(members, "primary_industry")
    taxonomy_code = _pick_first_non_empty(members, "taxonomy_code")

    if edges:
        cluster_conf = round(sum(e.combined_score for e in edges) / len(edges), 4)
    else:
        cluster_conf = round(lead.source_confidence, 4)

    return ResolvedEntityCluster(
        canonical_org_id=canon_id,
        canonical_name=canon_name,
        normalized_name=norm_name,
        primary_domain=primary_domain,
        normalized_phone=norm_phone,
        country_code=country_code,
        state_code=state_code,
        city=city,
        postal_code=postal_code,
        normalized_address=norm_addr,
        primary_industry=primary_industry,
        taxonomy_code=taxonomy_code,
        confidence_score=cluster_conf,
        members=members,
        edges=edges,
        attributes_json={
            "source_channels": sorted({m.source_channel for m in members}),
            "source_keys": sorted({m.source_key for m in members}),
            "website_verified": any(m.website_verified for m in members),
            "website_url": _pick_first_non_empty(members, "website_url"),
        },
    )
