"use client";

import { RefreshCw } from "lucide-react";

import { StatusBadge } from "@/components/StatusBadge";
import { usePlatformStatus } from "@/hooks/use-platform-status";

export default function SystemPage() {
  const { health, readiness, overview, loading, error, lastUpdated, refresh } =
    usePlatformStatus();

  const checks = readiness ? Object.entries(readiness.checks) : [];

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-4">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight text-slate-900">
            System &amp; Dependency Health
          </h1>
          <p className="mt-1 text-sm text-slate-600">
            Live verification of FastAPI `/health`, `/ready`, PostgreSQL PostGIS/pg_trgm, and Redis connectivity.
          </p>
        </div>

        <button
          type="button"
          onClick={() => void refresh()}
          disabled={loading}
          className="inline-flex items-center gap-2 rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-sm font-medium text-slate-700 shadow-sm hover:bg-slate-50 disabled:opacity-60"
        >
          <RefreshCw className={`h-4 w-4 ${loading ? "animate-spin" : ""}`} />
          <span>Run Health Check</span>
        </button>
      </div>

      {error && !health && (
        <div
          role="alert"
          className="rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-900"
        >
          {error}
        </div>
      )}

      <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold text-slate-900">
              API Process Metadata
            </h2>
            <StatusBadge
              label={health ? "Healthy" : loading ? "Checking" : "Offline"}
              tone={health ? "ok" : loading ? "neutral" : "error"}
            />
          </div>
          <dl className="mt-4 space-y-2 text-sm">
            <div className="flex justify-between">
              <dt className="text-slate-500">Service</dt>
              <dd className="font-mono text-slate-800">{health?.service ?? "--"}</dd>
            </div>
            <div className="flex justify-between">
              <dt className="text-slate-500">Environment</dt>
              <dd className="font-mono text-slate-800">{health?.environment ?? "--"}</dd>
            </div>
            <div className="flex justify-between">
              <dt className="text-slate-500">API Version</dt>
              <dd className="font-mono text-slate-800">{health?.version ?? "--"}</dd>
            </div>
            <div className="flex justify-between">
              <dt className="text-slate-500">Versioned Prefix</dt>
              <dd className="font-mono text-slate-800">
                {overview?.api_v1_prefix ?? "/api/v1"}
              </dd>
            </div>
            <div className="flex justify-between">
              <dt className="text-slate-500">Last Checked</dt>
              <dd className="font-mono text-slate-800">{lastUpdated ?? "--"}</dd>
            </div>
          </dl>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold text-slate-900">
              Downstream Dependencies
            </h2>
            <StatusBadge
              label={readiness ? readiness.status.toUpperCase() : "UNKNOWN"}
              tone={
                readiness?.status === "ready"
                  ? "ok"
                  : readiness?.status === "not_ready"
                    ? "error"
                    : "neutral"
              }
            />
          </div>

          <div className="mt-4 space-y-3">
            {checks.length === 0 ? (
              <p className="text-sm text-slate-500">
                {loading
                  ? "Probing PostgreSQL and Redis..."
                  : "No readiness check data returned."}
              </p>
            ) : (
              checks.map(([name, info]) => (
                <div
                  key={name}
                  className="rounded-lg border border-slate-100 bg-slate-50 px-3.5 py-2.5 flex items-center justify-between"
                >
                  <div>
                    <p className="font-mono text-sm font-medium text-slate-900">
                      {name}
                    </p>
                    <p className="text-xs text-slate-500">
                      Latency: {info.latency_ms} ms
                    </p>
                  </div>
                  <StatusBadge
                    label={info.status.toUpperCase()}
                    tone={info.status === "up" ? "ok" : "error"}
                  />
                </div>
              ))
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
