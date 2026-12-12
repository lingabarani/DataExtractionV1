import { Workflow } from "lucide-react";

import { StatusBadge } from "@/components/StatusBadge";

const STAGES = [
  {
    stage: "Stage 1",
    name: "Multi-Source Business Discovery",
    detail:
      "Independent Google Maps & Open Directory workflows with isolated raw storage and checkpoints. No OSM/Overpass.",
    phase: "Phase 8",
  },
  {
    stage: "Stage 2",
    name: "Company Enrichment & AI Intelligence",
    detail:
      "Safe website crawling, HTML extraction, taxonomy mapping, tech stack detection, and structured local LLM outputs.",
    phase: "Phase 9",
  },
  {
    stage: "Stage 3",
    name: "Entity Resolution & Deduplication",
    detail:
      "Blocking, probabilistic Splink + RapidFuzz matching, NetworkX clustering, canonical IDs, and merge/unmerge history.",
    phase: "Phase 10",
  },
  {
    stage: "Stage 4",
    name: "Contact Intelligence & Verification",
    detail:
      "Public business contacts, role extraction, DNS/syntax email validation, phone normalization, and suppression enforcement.",
    phase: "Phase 11",
  },
  {
    stage: "Stage 5",
    name: "Unified Validation & Quality",
    detail:
      "Field rules, provenance checks, quality scoring, quarantine isolation, and approval gates before publication.",
    phase: "Phase 12",
  },
  {
    stage: "Stage 6",
    name: "Trusted Master Publication",
    detail:
      "Outbox pattern, operation ledger, idempotent manifests, DuckLake/MinIO/S3 snapshots, and partial-failure reconciliation.",
    phase: "Phase 13",
  },
  {
    stage: "Stage 7",
    name: "Search Projection & Serving",
    detail:
      "PostgreSQL FTS, pg_trgm, GIN indexes, Redis caching, exports, Live Query, and AI Chat (zero OpenSearch).",
    phase: "Phase 14",
  },
];

export default function PipelinesPage() {
  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-semibold tracking-tight text-slate-900">
          Pipelines &amp; Stages
        </h1>
        <p className="mt-1 text-sm text-slate-600">
          Seven-stage Temporal workflow architecture separating immutable source collection from downstream resolution and master publication.
        </p>
      </div>

      <div className="space-y-3">
        {STAGES.map((item) => (
          <div
            key={item.stage}
            className="rounded-xl border border-slate-200 bg-white p-4 shadow-sm flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3"
          >
            <div className="flex items-start gap-3">
              <div className="mt-0.5 flex h-8 w-8 shrink-0 items-center justify-center rounded-lg bg-slate-100 text-slate-700">
                <Workflow className="h-4 w-4" />
              </div>
              <div>
                <div className="flex items-center gap-2">
                  <span className="font-mono text-xs font-semibold text-sky-700">
                    {item.stage}
                  </span>
                  <h2 className="text-sm font-semibold text-slate-900">
                    {item.name}
                  </h2>
                </div>
                <p className="mt-1 text-xs text-slate-600">{item.detail}</p>
              </div>
            </div>
            <div className="shrink-0">
              <StatusBadge label={`Planned • ${item.phase}`} tone="neutral" />
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}
