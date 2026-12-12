"use client";

import { RefreshCw } from "lucide-react";
import React, { useCallback, useEffect, useState } from "react";

import { apiClient, FreshnessOverviewResponse } from "@/services/api-client";

export default function AdminOpsPage() {
  const [data, setData] = useState<FreshnessOverviewResponse | null>(null);
  const [statusMsg, setStatusMsg] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async (isCancelled?: () => boolean) => {
    setError(null);
    try {
      const resp = await apiClient.getFreshnessOverview();
      if (isCancelled && isCancelled()) return;
      setData(resp);
    } catch (err) {
      if (isCancelled && isCancelled()) return;
      setError(err instanceof Error ? err.message : "Failed to load admin overview");
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    const timer = setTimeout(() => {
      void load(() => cancelled);
    }, 0);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [load]);

  const handleSync = async () => {
    setStatusMsg(null);
    const res = await apiClient.syncProjections();
    setStatusMsg(`Synced ${String(res.companies_projected ?? 0)} projections.`);
    await load();
  };

  const handleScan = async () => {
    setStatusMsg(null);
    const res = await apiClient.triggerFreshnessScan();
    setStatusMsg(`Scanned ${String(res.monitors_evaluated ?? 0)} freshness monitors.`);
    await load();
  };

  return (
      <div className="space-y-6">
        <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
          <div>
            <h1 className="text-2xl font-bold text-slate-900">Freshness &amp; Ops</h1>
            <p className="text-sm text-slate-600 mt-1">
              Continuous freshness monitoring, change detection, quarantine status, and projection sync.
            </p>
          </div>
          <div className="flex gap-2">
            <button
              type="button"
              onClick={() => void handleSync()}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs font-medium text-slate-700 hover:bg-slate-50"
            >
              <RefreshCw className="h-3.5 w-3.5" />
              Sync Projections
            </button>
            <button
              type="button"
              onClick={() => void handleScan()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-slate-900 px-3 py-2 text-xs font-medium text-white hover:bg-slate-800"
            >
              Run Freshness Scan
            </button>
          </div>
        </div>

        {statusMsg && (
          <div className="rounded-lg bg-emerald-50 border border-emerald-200 p-3 text-sm text-emerald-700">
            {statusMsg}
          </div>
        )}
        {error && (
          <div className="rounded-lg bg-rose-50 border border-rose-200 p-3 text-sm text-rose-700">
            {error}
          </div>
        )}

        {data && (
          <div className="grid grid-cols-1 md:grid-cols-4 gap-4">
            <div className="bg-white rounded-xl border border-slate-200 p-4">
              <p className="text-xs text-slate-500">Approved Entities</p>
              <p className="text-2xl font-bold text-slate-900 mt-1">
                {data.approved_validation_count}
              </p>
            </div>
            <div className="bg-white rounded-xl border border-slate-200 p-4">
              <p className="text-xs text-slate-500">Active Quarantine</p>
              <p className="text-2xl font-bold text-amber-600 mt-1">{data.quarantine_count}</p>
            </div>
            <div className="bg-white rounded-xl border border-slate-200 p-4">
              <p className="text-xs text-slate-500">Freshness Monitors</p>
              <p className="text-2xl font-bold text-slate-900 mt-1">{data.monitors.length}</p>
            </div>
            <div className="bg-white rounded-xl border border-slate-200 p-4">
              <p className="text-xs text-slate-500">Change Events</p>
              <p className="text-2xl font-bold text-sky-600 mt-1">{data.recent_changes.length}</p>
            </div>
          </div>
        )}
      </div>
  );
}
