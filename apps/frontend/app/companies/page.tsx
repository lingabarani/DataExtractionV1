"use client";

import { Building2, Search, ShieldCheck } from "lucide-react";
import React, { useCallback, useEffect, useState } from "react";

import {
  apiClient,
  CompanyProfileResponse,
  CompanySearchItem,
} from "@/services/api-client";

export default function CompaniesPage() {
  const [query, setQuery] = useState("");
  const [country, setCountry] = useState("");
  const [fuzzy, setFuzzy] = useState(true);
  const [tenantId, setTenantId] = useState("default");
  const [items, setItems] = useState<CompanySearchItem[]>([]);
  const [total, setTotal] = useState(0);
  const [backend, setBackend] = useState("postgresql_fts_pg_trgm");
  const [cacheHit, setCacheHit] = useState(false);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<CompanyProfileResponse | null>(null);

  const runSearch = useCallback(
    async (isCancelled?: () => boolean) => {
      setLoading(true);
      setError(null);
      try {
        const resp = await apiClient.searchCompanies({
          q: query || undefined,
          fuzzy,
          country_code: country || undefined,
          limit: 25,
          tenantId,
        });
        if (isCancelled && isCancelled()) return;
        setItems(resp.items);
        setTotal(resp.total);
        setBackend(resp.search_backend);
        setCacheHit(resp.cache_hit);
      } catch (err) {
        if (isCancelled && isCancelled()) return;
        setError(err instanceof Error ? err.message : "Failed to search companies");
      } finally {
        if (!isCancelled || !isCancelled()) {
          setLoading(false);
        }
      }
    },
    [query, fuzzy, country, tenantId],
  );

  useEffect(() => {
    let cancelled = false;
    const timer = setTimeout(() => {
      void runSearch(() => cancelled);
    }, 0);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [runSearch]);

  const openProfile = async (canonicalOrgId: string) => {
    try {
      const prof = await apiClient.getCompanyProfile(canonicalOrgId, tenantId);
      setSelected(prof);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load profile");
    }
  };

  return (
      <div className="space-y-6">
        <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
          <div>
            <h1 className="text-2xl font-bold text-slate-900">Company Search</h1>
            <p className="text-sm text-slate-600 mt-1">
              PostgreSQL FTS &amp; pg_trgm search over Stage 6 trusted master companies.
            </p>
          </div>
          <div className="flex items-center gap-2 text-xs text-slate-500">
            <span className="rounded bg-slate-100 px-2 py-1 font-mono">{backend}</span>
            {cacheHit && (
              <span className="rounded bg-emerald-50 text-emerald-700 px-2 py-1 font-medium">
                Redis Cache Hit
              </span>
            )}
          </div>
        </div>

        <form
          onSubmit={(e) => {
            e.preventDefault();
            void runSearch();
          }}
          className="bg-white rounded-xl border border-slate-200 p-4 grid grid-cols-1 md:grid-cols-5 gap-3"
        >
          <div className="md:col-span-2 relative">
            <Search className="h-4 w-4 text-slate-400 absolute left-3 top-3" />
            <input
              type="text"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="Search business name, industry, city..."
              className="w-full rounded-lg border border-slate-300 pl-9 pr-3 py-2 text-sm"
            />
          </div>
          <select
            value={country}
            onChange={(e) => setCountry(e.target.value)}
            aria-label="Country filter"
            className="rounded-lg border border-slate-300 px-3 py-2 text-sm bg-white"
          >
            <option value="">All Countries (US &amp; MX)</option>
            <option value="US">United States (US)</option>
            <option value="MX">Mexico (MX)</option>
          </select>
          <input
            type="text"
            value={tenantId}
            onChange={(e) => setTenantId(e.target.value)}
            aria-label="Tenant ID"
            placeholder="Tenant ID"
            className="rounded-lg border border-slate-300 px-3 py-2 text-sm font-mono"
          />
          <div className="flex items-center justify-between gap-2">
            <label className="flex items-center gap-1.5 text-xs text-slate-700">
              <input
                type="checkbox"
                checked={fuzzy}
                onChange={(e) => setFuzzy(e.target.checked)}
              />
              Fuzzy
            </label>
            <button
              type="submit"
              className="rounded-lg bg-slate-900 text-white px-4 py-2 text-sm font-medium hover:bg-slate-800"
            >
              Search
            </button>
          </div>
        </form>

        {error && (
          <div className="rounded-lg bg-rose-50 border border-rose-200 p-3 text-sm text-rose-700">
            {error}
          </div>
        )}

        <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          <div className="lg:col-span-2 bg-white rounded-xl border border-slate-200 overflow-hidden">
            <div className="px-4 py-3 border-b border-slate-100 flex items-center justify-between">
              <span className="text-sm font-semibold text-slate-800">
                {loading ? "Searching..." : `${total} published companies matched`}
              </span>
            </div>
            <div className="divide-y divide-slate-100">
              {items.length === 0 && !loading ? (
                <div className="p-6 text-sm text-slate-500">
                  No matching companies projected for this tenant.
                </div>
              ) : (
                items.map((item) => (
                  <button
                    key={item.canonical_org_id}
                    type="button"
                    onClick={() => void openProfile(item.canonical_org_id)}
                    className="w-full text-left p-4 hover:bg-slate-50 transition-colors flex items-start justify-between gap-4"
                  >
                    <div>
                      <div className="flex items-center gap-2">
                        <Building2 className="h-4 w-4 text-sky-600" />
                        <span className="font-semibold text-slate-900">
                          {item.canonical_name}
                        </span>
                      </div>
                      <p className="text-xs text-slate-500 mt-1">
                        {item.city || "N/A"}, {item.state_code || ""} {item.country_code || ""} ·{" "}
                        {item.primary_domain || "No domain"} · {item.primary_industry || "Unclassified"}
                      </p>
                    </div>
                    <div className="text-right shrink-0">
                      <span className="inline-flex items-center gap-1 rounded-full bg-emerald-50 text-emerald-700 px-2.5 py-0.5 text-xs font-medium">
                        <ShieldCheck className="h-3.5 w-3.5" />
                        {(item.quality_score * 100).toFixed(0)}%
                      </span>
                      <p className="text-[11px] text-slate-400 mt-1 font-mono">
                        {item.approved_contacts_count} contacts
                      </p>
                    </div>
                  </button>
                ))
              )}
            </div>
          </div>

          <div className="bg-white rounded-xl border border-slate-200 p-4">
            <h2 className="text-sm font-semibold text-slate-900 border-b border-slate-100 pb-2">
              Company Profile &amp; Contacts
            </h2>
            {selected ? (
              <div className="mt-3 space-y-3 text-sm">
                <div>
                  <p className="font-bold text-slate-900">{selected.canonical_name}</p>
                  <p className="text-xs font-mono text-slate-500">{selected.canonical_org_id}</p>
                </div>
                <div className="text-xs space-y-1 text-slate-600">
                  <p>Domain: {selected.primary_domain || "N/A"}</p>
                  <p>Phone: {selected.normalized_phone || "N/A"}</p>
                  <p>
                    Location: {selected.city || ""}, {selected.state_code || ""}{" "}
                    {selected.country_code || ""}
                  </p>
                  <p>Sources: {selected.sources.join(", ") || "N/A"}</p>
                </div>
                <div>
                  <p className="text-xs font-semibold text-slate-700 uppercase tracking-wide">
                    Verified Contacts ({selected.contacts.length})
                  </p>
                  <ul className="mt-1 space-y-1.5">
                    {selected.contacts.map((c) => (
                      <li
                        key={c.contact_id}
                        className="rounded bg-slate-50 p-2 text-xs border border-slate-100"
                      >
                        <p className="font-medium text-slate-800">{c.contact_value}</p>
                        <p className="text-slate-500">
                          {c.normalized_role || c.contact_type} · {c.validation_status}
                        </p>
                      </li>
                    ))}
                  </ul>
                </div>
              </div>
            ) : (
              <p className="mt-3 text-xs text-slate-500">
                Select any company result to inspect verified contacts and source provenance.
              </p>
            )}
          </div>
        </div>
      </div>
  );
}
