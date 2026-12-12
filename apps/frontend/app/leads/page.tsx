"use client";

import { Download, Plus } from "lucide-react";
import React, { useCallback, useEffect, useState } from "react";

import {
  apiClient,
  ExportJobResponse,
  getApiV1BaseUrl,
  LeadListItem,
} from "@/services/api-client";

export default function LeadsPage() {
  const [tenantId, setTenantId] = useState("default");
  const [lists, setLists] = useState<LeadListItem[]>([]);
  const [newListName, setNewListName] = useState("");
  const [exportFormat, setExportFormat] = useState("csv");
  const [lastExport, setLastExport] = useState<ExportJobResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(
    async (isCancelled?: () => boolean) => {
      setError(null);
      try {
        const data = await apiClient.listLeadLists(tenantId);
        if (isCancelled && isCancelled()) return;
        setLists(data);
      } catch (err) {
        if (isCancelled && isCancelled()) return;
        setError(err instanceof Error ? err.message : "Failed to load lead lists");
      }
    },
    [tenantId],
  );

  useEffect(() => {
    let cancelled = false;
    const timer = setTimeout(() => {
      void refresh(() => cancelled);
    }, 0);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [refresh]);

  const handleCreateList = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!newListName.trim()) return;
    try {
      await apiClient.createLeadList({ name: newListName.trim() }, tenantId);
      setNewListName("");
      await refresh();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to create lead list");
    }
  };

  const handleExport = async () => {
    setError(null);
    try {
      const job = await apiClient.createExport({ export_format: exportFormat }, tenantId);
      setLastExport(job);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Export failed");
    }
  };

  return (
      <div className="space-y-6">
        <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
          <div>
            <h1 className="text-2xl font-bold text-slate-900">Leads &amp; Exports</h1>
            <p className="text-sm text-slate-600 mt-1">
              Tenant-isolated B2B lead lists and CSV / JSON / Parquet dataset exports.
            </p>
          </div>
          <input
            type="text"
            value={tenantId}
            onChange={(e) => setTenantId(e.target.value)}
            aria-label="Tenant ID"
            className="rounded-lg border border-slate-300 px-3 py-1.5 text-sm font-mono bg-white"
          />
        </div>

        {error && (
          <div className="rounded-lg bg-rose-50 border border-rose-200 p-3 text-sm text-rose-700">
            {error}
          </div>
        )}

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <div className="bg-white rounded-xl border border-slate-200 p-5 space-y-4">
            <h2 className="text-base font-semibold text-slate-900">Lead Lists</h2>
            <form onSubmit={(e) => void handleCreateList(e)} className="flex gap-2">
              <input
                type="text"
                value={newListName}
                onChange={(e) => setNewListName(e.target.value)}
                placeholder="New lead list name..."
                className="flex-1 rounded-lg border border-slate-300 px-3 py-2 text-sm"
              />
              <button
                type="submit"
                className="inline-flex items-center gap-1.5 rounded-lg bg-slate-900 text-white px-4 py-2 text-sm font-medium"
              >
                <Plus className="h-4 w-4" />
                Create
              </button>
            </form>
            <ul className="divide-y divide-slate-100">
              {lists.length === 0 ? (
                <li className="py-4 text-sm text-slate-500">
                  No lead lists created yet for tenant {tenantId}.
                </li>
              ) : (
                lists.map((l) => (
                  <li key={l.id} className="py-3 flex items-center justify-between text-sm">
                    <div>
                      <p className="font-medium text-slate-900">{l.name}</p>
                      <p className="text-xs text-slate-400 font-mono">{l.id}</p>
                    </div>
                    <span className="text-xs text-slate-500 font-mono">{l.tenant_id}</span>
                  </li>
                ))
              )}
            </ul>
          </div>

          <div className="bg-white rounded-xl border border-slate-200 p-5 space-y-4">
            <h2 className="text-base font-semibold text-slate-900">Dataset Export</h2>
            <div className="flex items-center gap-3">
              <select
                value={exportFormat}
                onChange={(e) => setExportFormat(e.target.value)}
                aria-label="Export format"
                className="rounded-lg border border-slate-300 px-3 py-2 text-sm bg-white"
              >
                <option value="csv">CSV</option>
                <option value="json">JSON</option>
                <option value="parquet">Parquet</option>
              </select>
              <button
                type="button"
                onClick={() => void handleExport()}
                className="inline-flex items-center gap-2 rounded-lg bg-sky-600 text-white px-4 py-2 text-sm font-medium hover:bg-sky-700"
              >
                <Download className="h-4 w-4" />
                Generate Export
              </button>
            </div>
            {lastExport && (
              <div className="rounded-lg bg-slate-50 border border-slate-200 p-4 text-xs space-y-1.5">
                <p className="font-semibold text-slate-900">
                  Export Ready ({lastExport.export_format.toUpperCase()} · {lastExport.row_count} rows)
                </p>
                <p className="font-mono text-slate-500 break-all">SHA256: {lastExport.sha256}</p>
                <a
                  href={`${getApiV1BaseUrl()}/exports/${encodeURIComponent(lastExport.id)}/download`}
                  className="inline-flex items-center gap-1 text-sky-600 font-medium underline"
                >
                  Download artifact
                </a>
              </div>
            )}
          </div>
        </div>
      </div>
  );
}
