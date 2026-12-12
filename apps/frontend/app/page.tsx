"use client";

import {
  Activity,
  Database,
  Globe2,
  RefreshCw,
  Server,
  ShieldCheck,
} from "lucide-react";
import Link from "next/link";

import { StatusBadge } from "@/components/StatusBadge";
import { usePlatformStatus } from "@/hooks/use-platform-status";

export default function HomePage() {
  const { health, readiness, overview, loading, error, lastUpdated, refresh } =
    usePlatformStatus();

  const readyTone =
    readiness?.status === "ready"
      ? "ok"
      : readiness?.status === "not_ready"
        ? "error"
        : "neutral";

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-4">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight text-slate-900">
            DataExtraction B2B Platform
          </h1>
          <p className="mt-1 text-sm text-slate-600">
            Local foundation console for PostgreSQL domains, FastAPI services, and staged orchestration readiness.
          </p>
        </div>

        <button
          type="button"
          onClick={() => void refresh()}
          disabled={loading}
          className="inline-flex items-center gap-2 rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-sm font-medium text-slate-700 shadow-sm hover:bg-slate-50 disabled:opacity-60"
        >
          <RefreshCw className={`h-4 w-4 ${loading ? "animate-spin" : ""}`} />
          <span>{loading ? "Checking..." : "Refresh Status"}</span>
        </button>
      </div>

      {error && !health && (
        <div
          role="alert"
          className="rounded-lg border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900"
        >
          <p className="font-medium">FastAPI backend is not reachable from browser</p>
          <p className="mt-0.5 text-amber-800">{error}</p>
        </div>
      )}

      {/* Top KPI Cards */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <div className="rounded-xl border border-slate-200 bg-white p-4 shadow-sm">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium uppercase tracking-wider text-slate-500">
              API Liveness
            </span>
            <Server className="h-4 w-4 text-slate-400" />
          </div>
          <div className="mt-3 flex items-center justify-between">
            <span className="text-lg font-semibold text-slate-900">
              {health ? "Online" : loading ? "Checking" : "Offline"}
            </span>
            <StatusBadge
              label={health ? health.status.toUpperCase() : "UNREACHABLE"}
              tone={health ? "ok" : loading ? "neutral" : "error"}
            />
          </div>
          <p className="mt-2 text-xs text-slate-500">
            {health ? `v${health.version} • ${health.environment}` : "Start API on :8000"}
          </p>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-4 shadow-sm">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium uppercase tracking-wider text-slate-500">
              Infrastructure
            </span>
            <Activity className="h-4 w-4 text-slate-400" />
          </div>
          <div className="mt-3 flex items-center justify-between">
            <span className="text-lg font-semibold text-slate-900">
              {readiness?.status === "ready"
                ? "Ready"
                : readiness?.status === "not_ready"
                  ? "Degraded"
                  : loading
                    ? "Checking"
                    : "Unknown"}
            </span>
            <StatusBadge
              label={readiness ? readiness.status.toUpperCase() : "NO DATA"}
              tone={readyTone}
            />
          </div>
          <p className="mt-2 text-xs text-slate-500">
            PostgreSQL + Redis readiness gate
          </p>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-4 shadow-sm">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium uppercase tracking-wider text-slate-500">
              Registered Sources
            </span>
            <Database className="h-4 w-4 text-slate-400" />
          </div>
          <div className="mt-3 flex items-baseline gap-2">
            <span className="text-2xl font-semibold text-slate-900">
              {overview ? overview.registered_sources_count : "--"}
            </span>
            <span className="text-xs text-slate-500">
              ({overview ? overview.enabled_sources_count : 0} enabled)
            </span>
          </div>
          <p className="mt-2 text-xs text-slate-500">
            Stage 1 connectors scheduled in Phase 8
          </p>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-4 shadow-sm">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium uppercase tracking-wider text-slate-500">
              PostgreSQL Domains
            </span>
            <ShieldCheck className="h-4 w-4 text-slate-400" />
          </div>
          <div className="mt-3 flex items-baseline gap-2">
            <span className="text-2xl font-semibold text-slate-900">
              {overview ? overview.domains.length : 10}
            </span>
            <span className="text-xs text-slate-500">schemas isolated</span>
          </div>
          <p className="mt-2 text-xs text-slate-500">
            {lastUpdated ? `Updated ${lastUpdated}` : "Alembic 0001 verified"}
          </p>
        </div>
      </div>

      {/* Scope & Schema Domains */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <section className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm">
          <div className="flex items-center gap-2">
            <Globe2 className="h-4 w-4 text-sky-600" />
            <h2 className="text-base font-semibold text-slate-900">
              Target Geographical Scope
            </h2>
          </div>
          <p className="mt-1 text-xs text-slate-500">
            Initial North America B2B master catalog coverage before expansion.
          </p>

          <div className="mt-4 space-y-3">
            {(
              overview?.geographies ?? [
                {
                  country_code: "US",
                  label: "United States",
                  subdivision_count: 50,
                },
                {
                  country_code: "MX",
                  label: "Mexico",
                  subdivision_count: 32,
                },
              ]
            ).map((geo) => (
              <div
                key={geo.country_code}
                className="flex items-center justify-between rounded-lg border border-slate-100 bg-slate-50 px-4 py-3"
              >
                <div>
                  <p className="text-sm font-medium text-slate-900">
                    {geo.label}
                  </p>
                  <p className="text-xs text-slate-500">
                    ISO Country Code: {geo.country_code}
                  </p>
                </div>
                <StatusBadge
                  label={`${geo.subdivision_count} subdivisions`}
                  tone="neutral"
                />
              </div>
            ))}
          </div>
        </section>

        <section className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm">
          <h2 className="text-base font-semibold text-slate-900">
            Logical Database Domains
          </h2>
          <p className="mt-1 text-xs text-slate-500">
            Schema boundaries enforced cleanly on local PostgreSQL 16 + PostGIS + pg_trgm.
          </p>
          <div className="mt-4 flex flex-wrap gap-2">
            {(
              overview?.domains ?? [
                "source_registry",
                "raw_extraction",
                "staging_extraction",
                "identity_resolution",
                "contact_intelligence",
                "validation_quality",
                "publication_ledger",
                "search_projections",
                "audit_compliance",
                "freshness_ops",
              ]
            ).map((domain) => (
              <span
                key={domain}
                className="rounded-md bg-slate-100 px-2.5 py-1 font-mono text-xs text-slate-700"
              >
                {domain}
              </span>
            ))}
          </div>

          <div className="mt-5 pt-4 border-t border-slate-100 flex flex-wrap gap-3 text-sm">
            <Link
              href="/sources"
              className="font-medium text-sky-700 hover:text-sky-800"
            >
              Inspect Source Registry →
            </Link>
            <Link
              href="/system"
              className="font-medium text-slate-700 hover:text-slate-900"
            >
              Open System Diagnostics →
            </Link>
          </div>
        </section>
      </div>
    </div>
  );
}
