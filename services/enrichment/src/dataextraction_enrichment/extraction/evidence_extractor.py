"""Bounded JSON-LD organization claim extraction from verified HTML bytes."""

from __future__ import annotations

import json
from html.parser import HTMLParser

from dataextraction_enrichment.domain.entities import (
    CandidateClaim,
    ExtractionIssue,
    ExtractionResult,
    ObservationRef,
)


class _JsonLdScripts(HTMLParser):
    def __init__(self, max_scripts: int) -> None:
        super().__init__(convert_charrefs=True)
        self._max_scripts = max_scripts
        self._inside = False
        self._parts: list[str] = []
        self.scripts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag != "script":
            return
        media_type = dict(attrs).get("type")
        self._inside = bool(media_type and media_type.split(";", 1)[0].strip().lower() == "application/ld+json")
        self._parts = []

    def handle_data(self, data: str) -> None:
        if self._inside:
            self._parts.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "script" and self._inside:
            if len(self.scripts) >= self._max_scripts:
                raise ValueError("JSON-LD script limit exceeded")
            self.scripts.append("".join(self._parts))
            self._inside = False
            self._parts = []


def extract_organization_candidates(
    content: bytes,
    *,
    observation: ObservationRef,
    max_input_bytes: int,
    max_scripts: int,
    max_candidates: int,
) -> ExtractionResult:
    """Return asserted name/URL candidates with paths, without verification."""
    if any(type(value) is not int or value < 1 for value in (max_input_bytes, max_scripts, max_candidates)):
        raise ValueError("Extraction limits must be positive integers")
    if not isinstance(observation, ObservationRef):
        raise ValueError("A pinned observation reference is required")
    if not isinstance(content, bytes) or len(content) > max_input_bytes:
        raise ValueError("Evidence input exceeds the configured byte limit")
    try:
        html = content.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        return ExtractionResult((), (ExtractionIssue.INVALID_UTF8,))
    parser = _JsonLdScripts(max_scripts)
    parser.feed(html)
    parser.close()
    results: list[CandidateClaim] = []
    seen: set[tuple[str, str]] = set()
    malformed = False
    for script_index, script in enumerate(parser.scripts):
        try:
            parsed = json.loads(script)
        except (ValueError, RecursionError):
            malformed = True
            continue
        roots = parsed if isinstance(parsed, list) else [parsed]
        for root_index, root in enumerate(roots):
            if not isinstance(root, dict):
                continue
            graph = root.get("@graph")
            nodes = graph if isinstance(graph, list) else [root]
            for node_index, node in enumerate(nodes):
                if not isinstance(node, dict):
                    continue
                types = node.get("@type")
                if types != "Organization" and not (isinstance(types, list) and "Organization" in types):
                    continue
                for field_name, property_name in (("name", "name"), ("website_candidate", "url")):
                    value = node.get(property_name)
                    if not isinstance(value, str) or not value.strip():
                        continue
                    identity = (field_name, value)
                    if identity in seen:
                        continue
                    if len(results) >= max_candidates:
                        raise ValueError("Candidate claim limit exceeded")
                    seen.add(identity)
                    results.append(
                        CandidateClaim(
                            observation=observation,
                            evidence_path=f"jsonld/{script_index}/{root_index}/{node_index}/{property_name}",
                            field_name=field_name,
                            original_value=value,
                            extraction_method="jsonld-organization-v1",
                        )
                    )
    if malformed:
        return ExtractionResult((), (ExtractionIssue.MALFORMED_JSONLD,))
    if not results:
        return ExtractionResult((), (ExtractionIssue.NO_ORGANIZATION_CANDIDATE,))
    return ExtractionResult(tuple(results), ())
