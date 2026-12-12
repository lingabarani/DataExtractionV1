"use client";

import { Database, RefreshCw } from "lucide-react";
import { useCallback, useEffect, useState } from "react";

import { StatusBadge } from "@/components/StatusBadge";
import {
  apiClient,
  type SourceSummaryItem,
} from "@/services/api-client";

const CHANNEL_FILTERS = [
  { value: "", label: "All Channels" },
  { value: "google_maps", label: "Google Maps" },
  { value: "open_directory", label: "Open Directories" },
];

export default function SourcesPage() {
  const [channel, setChannel] = useState<string>("");
  const [items, setItems] = useState<SourceSummaryItem[]>([]);
  const [total, setTotal] = useState<number>(0);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);

  const loadSources = useCallback(
    async (selectedChannel: string, isCancelled?: () => boolean) => {
      setLoading(true);
      try {
        const res = await apiClient.listSources({
          channel: selectedChannel || undefined,
          limit: 50,
        });
        if (isCancelled && isCancelled()) {
          return;
        }
        setItems(res.items);
        setTotal(res.total);
        setError(null);
      } catch (err) {
        if (isCancelled && isCancelled()) {
          return;
        }
        setItems([]);
        setTotal(0);
        setError(
          err instanceof Error
            ? err.message
            : "Unable to load source registry from API",
        );
      } finally {
        if (!isCancelled || !isCancelled()) {
          setLoading(false);
        }
      }
    },
    [],
  );

  useEffect(() => {
    let cancelled = false;
    const timer = setTimeout(() => {
      void loadSources(channel, () => cancelled);
    }, 0);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [channel, loadSources]);

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-4">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight text-slate-900">
            Source Registry
          </h1>
          <p className="mt-1 text-sm text-slate-600">
            Independent source definitions, rate limits, licensing metadata, and policy approvals.
          </p>
        </div>

        <button
          type="button"
          onClick={() => void loadSources(channel)}
          disabled={loading}
          className="inline-flex items-center gap-2 rounded-lg border border-slate-300 bg-white px-3.5 py-2 text-sm font-medium text-slate-700 shadow-sm hover:bg-slate-50 disabled:opacity-60"
        >
          <RefreshCw className={`h-4 w-4 ${loading ? "animate-spin" : ""}`} />
          <span>Reload</span>
        </button>
      </div>

      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap gap-2">
          {CHANNEL_FILTERS.map((opt) => (
            <button
              key={opt.value || "all"}
              type="button"
              onClick={() => setChannel(opt.value)}
              className={`rounded-lg px-3 py-1.5 text-sm font-medium transition-colors ${
                channel === opt.value
                  ? "bg-slate-900 text-white"
                  : "bg-white text-slate-700 border border-slate-200 hover:bg-slate-50"
              }`}
            >
              {opt.label}
            </button>
          ))}
        </div>
        <span className="text-xs text-slate-500">
          {total} source{total === 1 ? "" : "s"} registered
        </span>
      </div>

      {error ? (
        <div
          role="alert"
          className="rounded-lg border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-900"
        >
          {error}
        </div>
      ) : items.length === 0 ? (
        <div className="rounded-xl border border-dashed border-slate-300 bg-white p-8 text-center">
          <Database className="mx-auto h-8 w-8 text-slate-400" />
          <h2 className="mt-3 text-sm font-semibold text-slate-900">
            {loading ? "Loading source registry..." : "No sources registered yet"}
          </h2>
          <p className="mt-1 text-sm text-slate-500">
            Phase 6 connects this view to PostgreSQL `source_registry.sources`. Stage 1 Google Maps and Open Directory connectors will be registered in Phase 8.
          </p>
        </div>
      ) : (
        <div className="overflow-x-auto rounded-xl border border-slate-200 bg-white shadow-sm">
          <table className="min-w-full divide-y divide-slate-200 text-sm">
            <thead className="bg-slate-50 text-left text-xs font-medium uppercase tracking-wider text-slate-500">
              <tr>
                <th className="px-4 py-3">Source Key</th>
                <th className="px-4 py-3">Channel</th>
                <th className="px-4 py-3">Scope</th>
                <th className="px-4 py-3">Rate Limit</th>
                <th className="px-4 py-3">Policy</th>
                <th className="px-4 py-3">State</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {items.map((src) => (
                <tr key={src.source_key}>
                  <td className="px-4 py-3">
                    <p className="font-medium text-slate-900">{src.display_name}</p>
                    <p className="font-mono text-xs text-slate-500">{src.source_key}</p>
                  </td>
                  <td className="px-4 py-3 font-mono text-xs text-slate-700">
                    {src.channel}
                  </td>
                  <td className="px-4 py-3 text-slate-700">
                    {src.country_scope.join(", ") || "—"}
                  </td>
                  <td className="px-4 py-3 text-slate-700">
                    {src.rate_limit_rps} rps
                  </td>
                  <td className="px-4 py-3">
                    <StatusBadge
                      label={src.policy_approved ? "Approved" : "Pending Policy"}
                      tone={src.policy_approved ? "ok" : "warn"}
                    />
                  </td>
                  <td className="px-4 py-3">
                    <StatusBadge
                      label={src.enabled ? "Enabled" : "Disabled"}
                      tone={src.enabled ? "ok" : "neutral"}
                    />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
