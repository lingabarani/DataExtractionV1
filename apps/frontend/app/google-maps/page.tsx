"use client";

import { ChevronDown, ChevronRight, FileSpreadsheet, FolderTree, Globe, MapPin, Phone, Play, Star, Upload } from "lucide-react";
import React, { useCallback, useEffect, useState } from "react";

import {
  apiClient,
  GoogleMapsBusinessFullProfile,
  GoogleMapsRunProgressResponse,
  GoogleMapsStorageResponse,
  GoogleMapsTaxonomyImportResponse,
  StartGoogleMapsRunResponse,
} from "@/services/api-client";

export default function GoogleMapsStage1Page() {
  const [storage, setStorage] = useState<GoogleMapsStorageResponse | null>(null);
  const [runIdInput, setRunIdInput] = useState("");
  const [progress, setProgress] = useState<GoogleMapsRunProgressResponse | null>(null);
  const [selectedFilter, setSelectedFilter] = useState<{
    country_code?: string;
    state_code?: string;
    category_id?: string;
  }>({});
  const [expandedBusinessId, setExpandedBusinessId] = useState<string | null>(null);
  const [selectedProfile, setSelectedProfile] = useState<GoogleMapsBusinessFullProfile | null>(null);
  const [profileLoading, setProfileLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [taxonomyFile, setTaxonomyFile] = useState<File | null>(null);
  const [taxonomyVersionLabel, setTaxonomyVersionLabel] = useState("");
  const [uploadingTaxonomy, setUploadingTaxonomy] = useState(false);
  const [taxonomyUploadResult, setTaxonomyUploadResult] = useState<GoogleMapsTaxonomyImportResponse | null>(null);

  const [launchCountries, setLaunchCountries] = useState("US,MX");
  const [launchStates, setLaunchStates] = useState("");
  const [launchCategoryIds, setLaunchCategoryIds] = useState("");
  const [launchMaxBusinesses, setLaunchMaxBusinesses] = useState("50");
  const [launchMode, setLaunchMode] = useState("search_rpc");
  const [launchPlaywrightFallback, setLaunchPlaywrightFallback] = useState(true);
  const [launchWriteCsv, setLaunchWriteCsv] = useState(true);
  const [startingRun, setStartingRun] = useState(false);
  const [startedRunInfo, setStartedRunInfo] = useState<StartGoogleMapsRunResponse | null>(null);

  const loadStorage = useCallback(
    async (isCancelled?: () => boolean) => {
      setError(null);
      try {
        const res = await apiClient.getGoogleMapsStorage(selectedFilter);
        if (isCancelled && isCancelled()) return;
        setStorage(res);
      } catch (err) {
        if (isCancelled && isCancelled()) return;
        setError(err instanceof Error ? err.message : "Failed to load Google Maps storage");
      }
    },
    [selectedFilter],
  );

  useEffect(() => {
    let cancelled = false;
    const timer = setTimeout(() => {
      void loadStorage(() => cancelled);
    }, 0);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [loadStorage]);

  const handleLoadRunProgress = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!runIdInput.trim()) return;
    setError(null);
    try {
      const p = await apiClient.getGoogleMapsRunProgress(runIdInput.trim());
      setProgress(p);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to fetch run progress");
    }
  };

  const handleTaxonomyUpload = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!taxonomyFile) return;
    setUploadingTaxonomy(true);
    setError(null);
    try {
      const res = await apiClient.uploadGoogleMapsTaxonomy(
        taxonomyFile,
        taxonomyVersionLabel.trim() || undefined,
      );
      setTaxonomyUploadResult(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to upload taxonomy file");
    } finally {
      setUploadingTaxonomy(false);
    }
  };

  const handleStartStage1Run = async (e: React.FormEvent) => {
    e.preventDefault();
    setStartingRun(true);
    setError(null);
    try {
      const countries = launchCountries
        .split(",")
        .map((c) => c.trim().toUpperCase())
        .filter(Boolean);
      const parsedStates = launchStates
        .split(",")
        .map((s) => s.trim().toUpperCase())
        .filter(Boolean);
      const stateMap: Record<string, string[]> = {};
      if (parsedStates.length > 0 && countries.length > 0) {
        stateMap[countries[0]] = parsedStates;
      }
      const parsedCats = launchCategoryIds
        .split(",")
        .map((c) => c.trim())
        .filter(Boolean);
      const parsedMax = launchMaxBusinesses.trim() ? Number.parseInt(launchMaxBusinesses.trim(), 10) : null;

      const res = await apiClient.startGoogleMapsRun({
        country_sequence: countries.length > 0 ? countries : ["US", "MX"],
        state_codes_by_country: stateMap,
        category_ids: parsedCats,
        max_businesses: parsedMax && Number.isFinite(parsedMax) && parsedMax > 0 ? parsedMax : null,
        mode: launchMode,
        taxonomy_version_id: taxonomyUploadResult?.version_id ?? null,
        enable_playwright_fallback: launchPlaywrightFallback,
        write_csv: launchWriteCsv,
      });
      setStartedRunInfo(res);
      setRunIdInput(res.run_id);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to start Stage 1 Google Maps job");
    } finally {
      setStartingRun(false);
    }
  };

  const handleToggleProfile = async (businessId: string) => {
    if (expandedBusinessId === businessId) {
      setExpandedBusinessId(null);
      setSelectedProfile(null);
      return;
    }
    setExpandedBusinessId(businessId);
    setProfileLoading(true);
    setError(null);
    try {
      const detail = await apiClient.getGoogleMapsBusinessProfile(businessId);
      setSelectedProfile(detail);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load business profile details");
    } finally {
      setProfileLoading(false);
    }
  };

  const counters = storage?.deep_counters;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-bold text-slate-900">Google Maps Stage 1</h1>
        <p className="text-sm text-slate-600 mt-1">
          Logical discovery storage hierarchy: Country &rarr; State/Federal Entity &rarr; Main Category (internal tiles hidden), with full per-company detail, review, service, attribute, and media extraction.
        </p>
      </div>

      {error && (
        <div className="rounded-lg bg-rose-50 border border-rose-200 p-3 text-sm text-rose-700">
          {error}
        </div>
      )}

      {/* Stage 1 Deep Extraction Progress Counters */}
      <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-3">
        <div className="bg-white rounded-xl border border-slate-200 p-3">
          <p className="text-[11px] font-medium text-slate-500">Businesses Discovered</p>
          <p className="text-lg font-bold text-slate-900">{counters?.businesses_discovered ?? storage?.total_businesses ?? 0}</p>
        </div>
        <div className="bg-white rounded-xl border border-slate-200 p-3">
          <p className="text-[11px] font-medium text-slate-500">Details Collected</p>
          <p className="text-lg font-bold text-sky-700">{counters?.businesses_with_details ?? 0}</p>
          <p className="text-[10px] text-slate-400">
            {counters?.businesses_fully_extracted ?? 0} full &middot; {counters?.businesses_partially_extracted ?? 0} partial
          </p>
        </div>
        <div className="bg-white rounded-xl border border-slate-200 p-3">
          <p className="text-[11px] font-medium text-slate-500">Reviews Collected</p>
          <p className="text-lg font-bold text-amber-700">{counters?.reviews_collected ?? 0}</p>
        </div>
        <div className="bg-white rounded-xl border border-slate-200 p-3">
          <p className="text-[11px] font-medium text-slate-500">Services &amp; Photos</p>
          <p className="text-lg font-bold text-emerald-700">
            {counters?.services_collected ?? 0} <span className="text-xs font-normal text-slate-500">svc</span> &middot; {counters?.photos_indexed ?? 0} <span className="text-xs font-normal text-slate-500">img</span>
          </p>
        </div>
        <div className="bg-white rounded-xl border border-slate-200 p-3">
          <p className="text-[11px] font-medium text-slate-500">7-CSV Exports Ready</p>
          <p className="text-lg font-bold text-indigo-700">
            {counters?.csv_exports_completed ?? 0}
          </p>
        </div>
        <div className="bg-white rounded-xl border border-slate-200 p-3">
          <p className="text-[11px] font-medium text-slate-500">Failed / Blocked Sections</p>
          <p className="text-lg font-bold text-rose-700">
            {counters?.failed_extraction_tasks ?? 0} / {counters?.blocked_requests ?? 0}
          </p>
        </div>
      </div>

      {/* Taxonomy Upload & Single Stage 1 Job Launcher */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <form onSubmit={(e) => void handleTaxonomyUpload(e)} className="bg-white rounded-xl border border-slate-200 p-4 space-y-3">
          <div className="flex items-center gap-2 text-sm font-semibold text-slate-900">
            <Upload className="h-4 w-4 text-sky-600" />
            <h2>Upload Custom Taxonomy (CSV / ZIP)</h2>
          </div>
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-2 text-xs">
            <input
              type="file"
              accept=".csv,.zip"
              aria-label="Taxonomy CSV or ZIP file"
              onChange={(e) => setTaxonomyFile(e.target.files?.[0] ?? null)}
              className="rounded-lg border border-slate-300 px-2.5 py-1.5 text-xs file:mr-2 file:rounded file:border-0 file:bg-slate-100 file:px-2 file:py-1 file:text-xs"
            />
            <input
              type="text"
              value={taxonomyVersionLabel}
              onChange={(e) => setTaxonomyVersionLabel(e.target.value)}
              placeholder="Optional version label (e.g. v3-custom)"
              className="rounded-lg border border-slate-300 px-3 py-1.5 text-xs"
            />
          </div>
          <div className="flex items-center justify-between gap-2">
            <button
              type="submit"
              disabled={!taxonomyFile || uploadingTaxonomy}
              className="rounded-lg bg-slate-900 disabled:bg-slate-300 text-white px-4 py-1.5 text-xs font-medium"
            >
              {uploadingTaxonomy ? "Uploading..." : "Upload & Activate Taxonomy"}
            </button>
            {taxonomyUploadResult && (
              <span className="text-[11px] text-emerald-700 font-medium">
                Active: {taxonomyUploadResult.version_label} ({taxonomyUploadResult.main_categories_count} main cats / {taxonomyUploadResult.total_rows} rows)
              </span>
            )}
          </div>
        </form>

        <form onSubmit={(e) => void handleStartStage1Run(e)} className="bg-white rounded-xl border border-slate-200 p-4 space-y-3">
          <div className="flex items-center gap-2 text-sm font-semibold text-slate-900">
            <Play className="h-4 w-4 text-emerald-600" />
            <h2>Start Unified Stage 1 Google Maps Job</h2>
          </div>
          <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 text-xs">
            <input
              type="text"
              value={launchCountries}
              onChange={(e) => setLaunchCountries(e.target.value)}
              placeholder="Countries (US,MX)"
              aria-label="Country Sequence"
              className="rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono"
            />
            <input
              type="text"
              value={launchStates}
              onChange={(e) => setLaunchStates(e.target.value)}
              placeholder="States (e.g. RI,AL)"
              aria-label="State Codes"
              className="rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono"
            />
            <input
              type="text"
              value={launchCategoryIds}
              onChange={(e) => setLaunchCategoryIds(e.target.value)}
              placeholder="Category IDs (opt)"
              aria-label="Category IDs"
              className="rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono"
            />
            <input
              type="number"
              min={1}
              value={launchMaxBusinesses}
              onChange={(e) => setLaunchMaxBusinesses(e.target.value)}
              placeholder="Max businesses"
              aria-label="Max Businesses"
              className="rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono"
            />
          </div>
          <div className="flex flex-wrap items-center justify-between gap-3 text-xs">
            <div className="flex flex-wrap items-center gap-3">
              <select
                value={launchMode}
                onChange={(e) => setLaunchMode(e.target.value)}
                aria-label="Collection Mode"
                className="rounded border border-slate-300 px-2 py-1 text-xs"
              >
                <option value="search_rpc">search_rpc (live HTTPX)</option>
                <option value="fixture">fixture (offline test)</option>
              </select>
              <label className="inline-flex items-center gap-1 text-slate-600">
                <input
                  type="checkbox"
                  checked={launchPlaywrightFallback}
                  onChange={(e) => setLaunchPlaywrightFallback(e.target.checked)}
                />
                Playwright Fallback
              </label>
              <label className="inline-flex items-center gap-1 text-slate-600">
                <input
                  type="checkbox"
                  checked={launchWriteCsv}
                  onChange={(e) => setLaunchWriteCsv(e.target.checked)}
                />
                Write 7 CSVs
              </label>
            </div>
            <button
              type="submit"
              disabled={startingRun}
              className="rounded-lg bg-emerald-600 hover:bg-emerald-700 disabled:bg-emerald-300 text-white px-4 py-1.5 text-xs font-medium"
            >
              {startingRun ? "Starting..." : "Start Stage 1 Job"}
            </button>
          </div>
          {startedRunInfo && (
            <p className="text-[11px] text-emerald-700 font-mono">
              Started {startedRunInfo.run_id} ({startedRunInfo.workflow_id}) on {startedRunInfo.task_queue}
            </p>
          )}
        </form>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <div className="bg-white rounded-xl border border-slate-200 p-4 space-y-3">
          <div className="flex items-center justify-between border-b border-slate-100 pb-2">
            <span className="inline-flex items-center gap-2 text-sm font-semibold text-slate-900">
              <FolderTree className="h-4 w-4 text-sky-600" />
              Storage Hierarchy ({storage?.total_businesses ?? 0})
            </span>
            <button
              type="button"
              onClick={() => setSelectedFilter({})}
              className="text-xs text-sky-600 hover:underline"
            >
              Reset
            </button>
          </div>
          {!storage || storage.countries.length === 0 ? (
            <p className="text-xs text-slate-500">
              No Google Maps discoveries persisted yet.
            </p>
          ) : (
            <div className="space-y-3 text-xs">
              {storage.countries.map((country) => (
                <div key={country.country_code} className="space-y-1">
                  <button
                    type="button"
                    onClick={() => setSelectedFilter({ country_code: country.country_code })}
                    className="font-bold text-slate-900 hover:text-sky-600"
                  >
                    {country.country_name} ({country.business_count})
                  </button>
                  <div className="pl-3 space-y-1 border-l border-slate-200">
                    {country.states.map((st) => (
                      <div key={st.state_code} className="space-y-0.5">
                        <button
                          type="button"
                          onClick={() =>
                            setSelectedFilter({
                              country_code: country.country_code,
                              state_code: st.state_code,
                            })
                          }
                          className="font-medium text-slate-800 hover:text-sky-600"
                        >
                          {st.state_name} ({st.business_count})
                        </button>
                        <div className="pl-3 space-y-0.5 border-l border-slate-100">
                          {st.categories.map((cat) => (
                            <button
                              key={cat.category_id}
                              type="button"
                              onClick={() =>
                                setSelectedFilter({
                                  country_code: country.country_code,
                                  state_code: st.state_code,
                                  category_id: cat.category_id,
                                })
                              }
                              className="block text-left text-slate-600 hover:text-sky-600"
                            >
                              {cat.category_name} ({cat.business_count})
                            </button>
                          ))}
                        </div>
                      </div>
                    ))}
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>

        <div className="lg:col-span-2 space-y-6">
          <div className="bg-white rounded-xl border border-slate-200 p-4 space-y-3">
            <h2 className="text-sm font-semibold text-slate-900">Run Progress Inspector</h2>
            <form onSubmit={(e) => void handleLoadRunProgress(e)} className="flex gap-2">
              <input
                type="text"
                value={runIdInput}
                onChange={(e) => setRunIdInput(e.target.value)}
                placeholder="Enter Stage 1 run_id..."
                className="flex-1 rounded-lg border border-slate-300 px-3 py-1.5 text-sm font-mono"
              />
              <button
                type="submit"
                className="rounded-lg bg-slate-900 text-white px-4 py-1.5 text-xs font-medium"
              >
                Inspect Run
              </button>
            </form>
            {progress && (
              <div className="space-y-3 text-xs">
                {(progress.search_coverage ||
                  progress.extraction_completeness ||
                  progress.storage_completeness) && (
                  <div className="grid grid-cols-1 md:grid-cols-3 gap-2">
                    {progress.search_coverage && (
                      <div className="rounded bg-blue-50/60 border border-blue-100 p-2.5 space-y-0.5">
                        <p className="font-semibold text-blue-900">
                          Search Coverage ({progress.search_coverage.search_coverage_percent}%)
                        </p>
                        <p className="text-[11px] text-blue-800">
                          {progress.search_coverage.completed_tasks} ok &middot;{" "}
                          {progress.search_coverage.zero_result_tasks} zero &middot;{" "}
                          {progress.search_coverage.coverage_uncertain_tasks} uncertain &middot;{" "}
                          {progress.search_coverage.max_depth_reached_tasks} max_depth
                        </p>
                        <p className="text-[11px] text-blue-700">
                          {progress.search_coverage.pages_fetched} pages &middot;{" "}
                          {progress.search_coverage.failed_tasks} failed &middot;{" "}
                          {progress.search_coverage.blocked_tasks} blocked
                        </p>
                      </div>
                    )}
                    {progress.extraction_completeness && (
                      <div className="rounded bg-emerald-50/60 border border-emerald-100 p-2.5 space-y-0.5">
                        <p className="font-semibold text-emerald-900">
                          Extraction Completeness ({progress.extraction_completeness.avg_completeness_percent}%)
                        </p>
                        <p className="text-[11px] text-emerald-800">
                          {progress.extraction_completeness.unique_places} unique &middot;{" "}
                          {progress.extraction_completeness.completed_businesses} complete &middot;{" "}
                          {progress.extraction_completeness.partial_businesses} partial
                        </p>
                        <p className="text-[11px] text-emerald-700">
                          {progress.extraction_completeness.reviews_collected} reviews &middot;{" "}
                          {progress.extraction_completeness.failed_businesses} failed &middot;{" "}
                          {progress.extraction_completeness.blocked_businesses} blocked
                        </p>
                      </div>
                    )}
                    {progress.storage_completeness && (
                      <div className="rounded bg-amber-50/60 border border-amber-100 p-2.5 space-y-0.5">
                        <p className="font-semibold text-amber-900">
                          Storage Completeness ({progress.storage_completeness.storage_completeness_percent}%)
                        </p>
                        <p className="text-[11px] text-amber-800">
                          {progress.storage_completeness.csv_exported_businesses}/
                          {progress.storage_completeness.total_businesses_in_db} CSV exported
                        </p>
                        <p className="text-[11px] text-amber-700">
                          {progress.storage_completeness.csv_pending_businesses} pending &middot;{" "}
                          {progress.storage_completeness.csv_failed_businesses} failed
                        </p>
                      </div>
                    )}
                  </div>
                )}
                {progress.countries.map((c) => (
                  <div key={c.country_code} className="rounded bg-slate-50 p-3 border border-slate-100 space-y-1.5">
                    <p className="font-semibold text-slate-900">
                      {c.country_name}: {c.completed_states}/{c.total_states} states ({c.overall_progress_percent}%) &middot; {c.total_discovered_businesses} businesses
                    </p>
                    {c.states.map((st) => (
                      <div key={st.state_code} className="pl-3 border-l border-slate-200 space-y-1">
                        <p className="font-medium text-slate-800">
                          {st.state_name}: {st.completed_categories}/{st.total_categories} categories ({st.overall_progress_percent}%)
                        </p>
                        {st.categories.map((cat) => (
                          <p key={cat.category_id} className="pl-2 text-[11px] text-slate-600">
                            {cat.category_name} [{cat.status}]: {cat.successful_tasks} ok &middot; {cat.zero_result_tasks} zero &middot; {cat.limit_reached_tasks ?? 0} limit_reached &middot; {cat.failed_tasks} failed &middot; {cat.retried_tasks ?? 0} retried
                          </p>
                        ))}
                      </div>
                    ))}
                  </div>
                ))}
              </div>
            )}
          </div>

          <div className="bg-white rounded-xl border border-slate-200 overflow-hidden">
            <div className="px-4 py-3 border-b border-slate-100 text-sm font-semibold text-slate-900">
              Discovered Business Records ({storage?.records.length ?? 0})
            </div>
            <div className="divide-y divide-slate-100">
              {!storage || storage.records.length === 0 ? (
                <p className="p-4 text-xs text-slate-500">No business records match current filter.</p>
              ) : (
                storage.records.map((rec) => {
                  const isExpanded = expandedBusinessId === rec.id;
                  return (
                    <div key={rec.id} className="p-3.5 text-xs space-y-3">
                      <div className="flex items-start justify-between gap-3">
                        <div className="space-y-1">
                          <button
                            type="button"
                            onClick={() => void handleToggleProfile(rec.id)}
                            className="font-semibold text-slate-900 hover:text-sky-700 flex items-center gap-1.5 text-left"
                          >
                            {isExpanded ? (
                              <ChevronDown className="h-3.5 w-3.5 text-sky-600 shrink-0" />
                            ) : (
                              <ChevronRight className="h-3.5 w-3.5 text-slate-400 shrink-0" />
                            )}
                            <MapPin className="h-3.5 w-3.5 text-sky-600 shrink-0" />
                            <span>{rec.business_name}</span>
                          </button>
                          <p className="text-slate-500 pl-5">
                            {rec.country_code} &rarr; {rec.state_name} &rarr; {rec.category_name} &middot; {rec.primary_category || rec.subcategory_name}
                          </p>
                          <p className="text-slate-400 pl-5">{rec.address || rec.city || "N/A"}</p>
                          <div className="flex flex-wrap items-center gap-3 pl-5 text-[11px] text-slate-600">
                            {rec.phone && (
                              <span className="inline-flex items-center gap-1">
                                <Phone className="h-3 w-3 text-slate-400" />
                                {rec.phone}
                              </span>
                            )}
                            {rec.website && (
                              <span className="inline-flex items-center gap-1 text-sky-700">
                                <Globe className="h-3 w-3" />
                                {rec.website}
                              </span>
                            )}
                            {rec.services && rec.services.length > 0 && (
                              <span className="text-slate-500">
                                Services: {rec.services.slice(0, 3).join(", ")}
                                {rec.services.length > 3 ? ` +${rec.services.length - 3}` : ""}
                              </span>
                            )}
                          </div>
                        </div>
                        <div className="text-right shrink-0 space-y-1">
                          <div className="inline-flex items-center gap-1.5">
                            <span className="rounded-full bg-slate-100 px-2 py-0.5 text-[10px] font-semibold text-slate-700">
                              {rec.detail_extraction_status ?? "pending"}
                            </span>
                            <span className="rounded-full bg-sky-50 px-2 py-0.5 text-[10px] font-semibold text-sky-700">
                              {Math.round(rec.completeness_percent ?? 0)}%
                            </span>
                            <span className="inline-flex items-center gap-0.5 rounded-full bg-indigo-50 px-2 py-0.5 text-[10px] font-semibold text-indigo-700">
                              <FileSpreadsheet className="h-2.5 w-2.5" />
                              CSV: {rec.csv_export_status ?? "pending"}
                            </span>
                          </div>
                          <p className="font-mono text-[11px] text-slate-600 flex items-center justify-end gap-1">
                            {rec.rating !== null && (
                              <>
                                <Star className="h-3 w-3 text-amber-500 inline" />
                                {rec.rating} ({rec.review_count ?? 0})
                              </>
                            )}
                          </p>
                          <p className="text-[10px] text-slate-400">
                            {rec.reviews_collected ?? 0} rev &middot; {rec.services_collected ?? 0} svc &middot; {rec.photos_indexed ?? 0} img
                          </p>
                        </div>
                      </div>

                      {isExpanded && (
                        <div className="ml-5 rounded-lg border border-slate-200 bg-slate-50 p-4 space-y-4">
                          {profileLoading && !selectedProfile ? (
                            <p className="text-slate-500">Loading 12-section company profile...</p>
                          ) : selectedProfile && selectedProfile.id === rec.id ? (
                            <div className="grid grid-cols-1 md:grid-cols-2 gap-4 text-[11px]">
                              {/* 1. Basic Information */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">1. Basic Information</h3>
                                <p>Place ID: <span className="font-mono">{selectedProfile.place_id}</span></p>
                                <p>Type / Status: {selectedProfile.business_type || selectedProfile.primary_category || "N/A"} &middot; {selectedProfile.business_status || "N/A"}</p>
                                <p>Categories: {[selectedProfile.primary_category, ...selectedProfile.additional_categories].filter(Boolean).join(", ") || "N/A"}</p>
                                <p className="text-slate-600">{selectedProfile.description || "No description available"}</p>
                              </div>

                              {/* 2. Contact Information */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">2. Contact Information</h3>
                                <p>Phone: {selectedProfile.phone || "N/A"} ({selectedProfile.international_phone || "N/A"})</p>
                                <p>Additional Phones: {selectedProfile.additional_phones.join(", ") || "None"}</p>
                                <p>Website: {selectedProfile.website || "N/A"}</p>
                                <p>Appointment / Booking: {selectedProfile.appointment_url || selectedProfile.booking_url || "N/A"}</p>
                                <p>Emails: {selectedProfile.emails.join(", ") || "None exposed"}</p>
                              </div>

                              {/* 3. Location */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">3. Location</h3>
                                <p>Street: {selectedProfile.street_address || selectedProfile.address || "N/A"}</p>
                                <p>City / County / Postal: {selectedProfile.city || "N/A"} / {selectedProfile.county_district || "N/A"} / {selectedProfile.postal_code || "N/A"}</p>
                                <p>Coordinates: {selectedProfile.latitude ?? "?"}, {selectedProfile.longitude ?? "?"}</p>
                                <p>Plus Code: {selectedProfile.plus_code || "N/A"}</p>
                              </div>

                              {/* 4. Opening Hours */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">4. Opening Hours</h3>
                                <p>Timezone: {selectedProfile.timezone || "N/A"} &middot; Open Now: {selectedProfile.is_open_now === null ? "Unknown" : selectedProfile.is_open_now ? "Yes" : "No"}</p>
                                <pre className="text-[10px] bg-slate-50 p-1.5 rounded overflow-x-auto">
                                  {selectedProfile.opening_hours ? JSON.stringify(selectedProfile.opening_hours, null, 2) : "Not available"}
                                </pre>
                              </div>

                              {/* 5. Rating Summary */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">5. Rating Summary</h3>
                                <p>Overall: {selectedProfile.rating ?? "N/A"} ({selectedProfile.review_count ?? 0} total reviews)</p>
                                <p>Distribution: {Object.entries(selectedProfile.rating_distribution).map(([s, c]) => `${s}★:${c}`).join(" ") || "N/A"}</p>
                              </div>

                              {/* 7. Services */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">7. Services ({selectedProfile.services.length})</h3>
                                {selectedProfile.services.length === 0 ? (
                                  <p className="text-slate-400">No services listed</p>
                                ) : (
                                  selectedProfile.services.map((s) => (
                                    <p key={s.id}><span className="font-medium">{s.service_name}</span> ({s.service_category || "General"})</p>
                                  ))
                                )}
                              </div>

                              {/* 8. Products */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">8. Products ({selectedProfile.products.length})</h3>
                                {selectedProfile.products.length === 0 ? (
                                  <p className="text-slate-400">No products/menu items</p>
                                ) : (
                                  selectedProfile.products.map((p) => (
                                    <p key={p.id}><span className="font-medium">{p.product_name}</span> {p.price_text || ""}</p>
                                  ))
                                )}
                              </div>

                              {/* 9. Attributes */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">9. Attributes ({selectedProfile.attributes.length})</h3>
                                {selectedProfile.attributes.length === 0 ? (
                                  <p className="text-slate-400">No attributes extracted</p>
                                ) : (
                                  selectedProfile.attributes.map((a) => (
                                    <p key={a.id}><span className="font-medium">{a.attribute_group}:</span> {a.attribute_key} = {a.attribute_value}</p>
                                  ))
                                )}
                              </div>

                              {/* 6. Customer Reviews */}
                              <div className="md:col-span-2 bg-white rounded border border-slate-200 p-3 space-y-1.5">
                                <h3 className="font-semibold text-slate-900">6. Customer Reviews ({selectedProfile.reviews.length})</h3>
                                {selectedProfile.reviews.length === 0 ? (
                                  <p className="text-slate-400">No individual customer reviews extracted</p>
                                ) : (
                                  selectedProfile.reviews.map((rv) => (
                                    <div key={rv.id} className="border-t border-slate-100 pt-1.5">
                                      <p className="font-medium text-slate-800">
                                        {rv.reviewer_name || "Anonymous"} &middot; ★ {rv.star_rating ?? "?"} &middot; {rv.relative_time || rv.published_at || ""} (p.{rv.page_number})
                                      </p>
                                      <p className="text-slate-600">{rv.review_text}</p>
                                      {rv.owner_response && (
                                        <p className="text-sky-700 pl-3 border-l border-sky-200 mt-0.5">Owner: {rv.owner_response}</p>
                                      )}
                                    </div>
                                  ))
                                )}
                              </div>

                              {/* 10. Photos */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">10. Photos ({selectedProfile.media.length})</h3>
                                {selectedProfile.media.length === 0 ? (
                                  <p className="text-slate-400">No photos indexed</p>
                                ) : (
                                  selectedProfile.media.map((m) => (
                                    <p key={m.id}>[{m.photo_category}] {m.description || m.photo_id}</p>
                                  ))
                                )}
                              </div>

                              {/* 11. Source and Provenance */}
                              <div className="bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">11. Source and Provenance ({selectedProfile.provenance.length})</h3>
                                <p>Raw Observation: <span className="font-mono">{selectedProfile.raw_observation_id}</span></p>
                                <p>Detail Observation: <span className="font-mono">{selectedProfile.detail_raw_observation_id || "N/A"}</span></p>
                                <p>Fields Traced: {selectedProfile.provenance.map((p) => p.field_name).join(", ") || "discovery"}</p>
                              </div>

                              {/* 12. Extraction History */}
                              <div className="md:col-span-2 bg-white rounded border border-slate-200 p-3 space-y-1">
                                <h3 className="font-semibold text-slate-900">
                                  12. Extraction History &middot; CSV Export ({selectedProfile.csv_export_status ?? "pending"})
                                </h3>
                                <div className="flex flex-wrap gap-2">
                                  {selectedProfile.section_checkpoints.map((chk) => (
                                    <span key={chk.section_name} className="rounded bg-slate-100 px-2 py-0.5 text-[10px]">
                                      {chk.section_name}: <strong>{chk.status}</strong> ({chk.collected_records} rec, {chk.pages_processed}p)
                                    </span>
                                  ))}
                                </div>
                              </div>
                            </div>
                          ) : null}
                        </div>
                      )}
                    </div>
                  );
                })
              )}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
