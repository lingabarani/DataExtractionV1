export interface HealthResponse {
  status: "ok";
  service: string;
  environment: string;
  version: string;
  timestamp: string;
}

export interface DependencyCheckResult {
  status: "up" | "down";
  latency_ms: number;
  details: Record<string, unknown>;
}

export interface ReadinessResponse {
  status: "ready" | "not_ready";
  service: string;
  environment: string;
  version: string;
  timestamp: string;
  checks: Record<string, DependencyCheckResult>;
}

export interface SystemHealthResponse extends HealthResponse {
  api_v1_prefix: string;
  domains: string[];
}

export interface GeographyScopeItem {
  country_code: string;
  label: string;
  subdivision_count: number;
}

export interface SystemOverviewResponse {
  platform: string;
  environment: string;
  version: string;
  api_v1_prefix: string;
  domains: string[];
  registered_sources_count: number;
  enabled_sources_count: number;
  active_checkpoints_count: number;
  recent_runs_count: number;
  geographies: GeographyScopeItem[];
}

export interface SourceSummaryItem {
  source_key: string;
  display_name: string;
  channel: string;
  country_scope: string[];
  auth_mode: string;
  rate_limit_rps: number;
  license_name: string;
  enabled: boolean;
  policy_approved: boolean;
  allow_live_collection: boolean;
}

export interface SourcesListResponse {
  total: number;
  limit: number;
  offset: number;
  items: SourceSummaryItem[];
}

export interface CompanySearchItem {
  canonical_org_uuid: string;
  canonical_org_id: string;
  canonical_name: string;
  primary_domain: string | null;
  normalized_phone: string | null;
  country_code: string | null;
  state_code: string | null;
  city: string | null;
  postal_code: string | null;
  primary_industry: string | null;
  taxonomy_code: string | null;
  quality_score: number;
  approved_contacts_count: number;
  publication_version: string;
  tenant_id: string | null;
  relevance_score: number;
}

export interface CompanySearchResponse {
  total: number;
  limit: number;
  offset: number;
  search_backend: string;
  cache_hit: boolean;
  items: CompanySearchItem[];
}

export interface ContactProfileItem {
  contact_id: string;
  canonical_org_id: string | null;
  company_name: string | null;
  contact_type: string;
  full_name: string | null;
  normalized_role: string | null;
  department: string | null;
  seniority_level: string | null;
  is_role_based: boolean;
  contact_value: string;
  country_code: string | null;
  validation_status: string;
  confidence_score: number;
}

export interface CompanyProfileResponse extends CompanySearchItem {
  contacts: ContactProfileItem[];
  validation: Record<string, unknown> | null;
  sources: string[];
  field_provenance_count: number;
}

export interface LeadListItem {
  id: string;
  tenant_id: string;
  name: string;
  description: string | null;
  created_by: string;
  created_at: string;
}

export interface LeadEntryItem {
  id: string;
  lead_list_id: string;
  canonical_org_id: string;
  company_name: string;
  lead_status: string;
  notes: string | null;
}

export interface LeadListDetail extends LeadListItem {
  items: LeadEntryItem[];
}

export interface ExportJobResponse {
  id: string;
  tenant_id: string;
  export_format: string;
  status: string;
  row_count: number;
  sha256: string;
  created_at: string;
}

export interface LiveQueryResponse {
  question: string;
  llm_planned: boolean;
  query_plan: Record<string, unknown>;
  total: number;
  search_backend: string;
  items: CompanySearchItem[];
}

export interface AIChatResponse {
  question: string;
  answer: string;
  cited_canonical_org_ids: string[];
  llm_used: boolean;
  query_plan: Record<string, unknown>;
  total_matches: number;
  records: CompanySearchItem[];
}

export interface FreshnessOverviewResponse {
  monitors: Array<{
    canonical_org_id: string;
    staleness_status: string;
    refresh_interval_days: number;
    recheck_count: number;
    last_checked_at: string;
    next_recheck_at: string;
  }>;
  recent_changes: Array<{
    id: string;
    canonical_org_id: string;
    change_type: string;
    severity: string;
    changed_fields: Array<Record<string, unknown>>;
    revalidation_triggered: boolean;
    republished_version: string | null;
    detected_at: string;
  }>;
  quarantine_count: number;
  approved_validation_count: number;
}

export interface GoogleMapsStorageResponse {
  total_businesses: number;
  countries: Array<{
    country_code: string;
    country_name: string;
    business_count: number;
    states: Array<{
      state_code: string;
      state_name: string;
      business_count: number;
      categories: Array<{
        category_id: string;
        category_name: string;
        business_count: number;
      }>;
    }>;
  }>;
  records: Array<{
    id: string;
    run_id: string;
    country_code: string;
    state_code: string;
    state_name: string;
    category_id: string;
    category_name: string;
    subcategory_name: string;
    place_id: string;
    business_name: string;
    primary_category?: string | null;
    address: string | null;
    city: string | null;
    phone: string | null;
    website: string | null;
    rating: number | null;
    review_count?: number | null;
    services?: string[];
    detail_extraction_status?: string;
    completeness_percent?: number;
    csv_export_status?: string;
    csv_exported_sections?: string[];
    reviews_collected?: number;
    services_collected?: number;
    photos_indexed?: number;
  }>;
  deep_counters?: {
    businesses_discovered: number;
    businesses_with_details: number;
    businesses_partially_extracted: number;
    businesses_fully_extracted: number;
    reviews_collected: number;
    services_collected: number;
    photos_indexed: number;
    failed_extraction_tasks: number;
    blocked_requests: number;
    csv_exports_completed?: number;
  };
}

export interface GoogleMapsTaxonomyImportResponse {
  version_id: string | null;
  version_label: string;
  file_sha256: string;
  already_imported: boolean;
  total_rows: number;
  main_categories_count: number;
  general_rows_count: number;
  subcategory_rows_count: number;
  level3_rows_count: number;
  active_rows_count: number;
  inactive_rows_count: number;
  warnings: string[];
}

export interface StartGoogleMapsRunRequest {
  run_id?: string | null;
  country_sequence?: string[];
  state_codes_by_country?: Record<string, string[]>;
  category_ids?: string[];
  include_subcategories?: boolean;
  max_businesses?: number | null;
  mode?: string;
  taxonomy_version_id?: string | null;
  enable_playwright_fallback?: boolean;
  write_csv?: boolean;
}

export interface StartGoogleMapsRunResponse {
  run_id: string;
  workflow_id: string;
  task_queue: string;
  status: string;
  taxonomy_version_id: string | null;
  message: string;
}

export interface GoogleMapsBusinessFullProfile {
  id: string;
  run_id: string;
  country_code: string;
  state_code: string;
  state_name: string;
  category_id: string;
  category_name: string;
  subcategory_id: string;
  subcategory_name: string;
  place_id: string;
  cid: string | null;
  ftid: string | null;
  business_name: string;
  primary_category: string | null;
  additional_categories: string[];
  description: string | null;
  business_type: string | null;
  business_status: string | null;
  establishment_info: string | null;
  listing_url: string | null;
  address: string | null;
  street_address: string | null;
  street_number: string | null;
  street_name: string | null;
  city: string | null;
  county_district: string | null;
  postal_code: string | null;
  latitude: number | null;
  longitude: number | null;
  location_map_url: string | null;
  plus_code: string | null;
  branch_info: string | null;
  phone: string | null;
  additional_phones: string[];
  international_phone: string | null;
  website: string | null;
  appointment_url: string | null;
  booking_url: string | null;
  contact_url: string | null;
  emails: string[];
  opening_hours: Record<string, unknown> | null;
  timezone: string | null;
  is_open_now: boolean | null;
  temporarily_closed: boolean | null;
  permanently_closed: boolean | null;
  special_hours: Array<Record<string, unknown>>;
  holiday_hours: Array<Record<string, unknown>>;
  price_info: string | null;
  rating: number | null;
  review_count: number | null;
  rating_distribution: Record<string, number>;
  popular_times: Record<string, unknown> | null;
  live_busyness: Record<string, unknown> | null;
  questions_answers: Array<Record<string, unknown>>;
  highlights: string[];
  announcements: Array<Record<string, unknown>>;
  related_businesses: Array<Record<string, unknown>>;
  detail_extraction_status: string;
  completeness_percent: number;
  csv_export_status?: string;
  csv_exported_sections?: string[];
  section_statuses: Record<string, string>;
  extraction_metrics: Record<string, unknown>;
  raw_observation_id: string;
  detail_raw_observation_id: string | null;
  collected_at: string;
  extracted_at: string | null;
  reviews: Array<{
    id: string;
    review_id: string;
    reviewer_name: string | null;
    reviewer_profile_url: string | null;
    reviewer_profile_id: string | null;
    review_text: string | null;
    star_rating: number | null;
    published_at: string | null;
    relative_time: string | null;
    review_language: string | null;
    reviewer_photos: string[];
    likes_count: number | null;
    owner_response: string | null;
    owner_response_date: string | null;
    review_url: string | null;
    page_number: number;
  }>;
  services: Array<{
    id: string;
    service_name: string;
    service_description: string | null;
    service_category: string;
    price_info: string | null;
    service_url: string | null;
    booking_info: string | null;
  }>;
  products: Array<{
    id: string;
    product_name: string;
    product_description: string | null;
    product_category: string;
    price_text: string | null;
    currency: string | null;
    image_url: string | null;
    product_url: string | null;
    is_menu_item: boolean;
  }>;
  attributes: Array<{
    id: string;
    attribute_group: string;
    attribute_key: string;
    attribute_value: string;
  }>;
  media: Array<{
    id: string;
    photo_id: string;
    photo_url: string;
    photo_category: string;
    description: string | null;
    source_name: string;
  }>;
  section_checkpoints: Array<{
    section_name: string;
    status: string;
    available_records: number;
    collected_records: number;
    pages_processed: number;
    failed_pages: number;
    next_cursor_token: string | null;
    retry_count: number;
    last_error: string | null;
    last_collected_at: string | null;
  }>;
  provenance: Array<{
    field_name: string;
    source_key: string;
    observation_id: string | null;
    extraction_version: string;
    confidence: number;
    observed_at: string;
  }>;
}

export interface GoogleMapsRunProgressResponse {
  run_id: string;
  search_coverage?: {
    total_tasks: number;
    completed_tasks: number;
    zero_result_tasks: number;
    coverage_uncertain_tasks: number;
    max_depth_reached_tasks: number;
    failed_tasks: number;
    blocked_tasks: number;
    pending_tasks: number;
    subdivided_tasks: number;
    pages_fetched: number;
    search_coverage_percent: number;
  } | null;
  extraction_completeness?: {
    total_businesses: number;
    unique_places: number;
    completed_businesses: number;
    partial_businesses: number;
    failed_businesses: number;
    blocked_businesses: number;
    pending_businesses: number;
    avg_completeness_percent: number;
    reviews_collected: number;
  } | null;
  storage_completeness?: {
    total_businesses_in_db: number;
    csv_exported_businesses: number;
    csv_pending_businesses: number;
    csv_failed_businesses: number;
    storage_completeness_percent: number;
    csv_files: Record<string, Record<string, number>>;
  } | null;
  countries: Array<{
    country_code: string;
    country_name: string;
    total_states: number;
    completed_states: number;
    total_discovered_businesses: number;
    overall_progress_percent: number;
    states: Array<{
      state_code: string;
      state_name: string;
      total_categories: number;
      completed_categories: number;
      pending_categories: number;
      failed_categories: number;
      total_discovered_businesses: number;
      overall_progress_percent: number;
      categories: Array<{
        category_id: string;
        category_name: string;
        status: string;
        total_tasks?: number;
        total_discovered_businesses: number;
        successful_tasks: number;
        zero_result_tasks: number;
        limit_reached_tasks?: number;
        failed_tasks: number;
        retried_tasks?: number;
        retry_count: number;
      }>;
    }>;
  }>;
}

export interface ApiErrorPayload {
  error: string;
  message: string;
  retryable: boolean;
  correlation_id: string | null;
  details: Record<string, unknown>;
}

export class ApiClientError extends Error {
  readonly status: number;
  readonly code: string;
  readonly retryable: boolean;
  readonly correlationId: string | null;

  constructor(
    message: string,
    opts: {
      status?: number;
      code?: string;
      retryable?: boolean;
      correlationId?: string | null;
    } = {},
  ) {
    super(message);
    this.name = "ApiClientError";
    this.status = opts.status ?? 0;
    this.code = opts.code ?? "API_ERROR";
    this.retryable = opts.retryable ?? false;
    this.correlationId = opts.correlationId ?? null;
  }
}

const DEFAULT_API_V1_URL = "http://127.0.0.1:8000/api/v1";

export function getApiV1BaseUrl(): string {
  const configured = process.env.NEXT_PUBLIC_API_URL || DEFAULT_API_V1_URL;
  return configured.replace(/\/+$/, "");
}

export function getApiRootBaseUrl(): string {
  const v1 = getApiV1BaseUrl();
  try {
    const parsed = new URL(v1);
    return parsed.origin;
  } catch {
    return v1.replace(/\/api\/v1$/, "");
  }
}

async function fetchWithTimeout(
  url: string,
  options: {
    method?: string;
    body?: string;
    tenantId?: string;
    timeoutMs?: number;
  } = {},
): Promise<Response> {
  const { method = "GET", body, tenantId, timeoutMs = 8000 } = options;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const headers: Record<string, string> = {
    Accept: "application/json",
  };
  if (body !== undefined) {
    headers["Content-Type"] = "application/json";
  }
  if (tenantId) {
    headers["X-Tenant-ID"] = tenantId;
  }
  try {
    return await fetch(url, {
      method,
      cache: "no-store",
      headers,
      body,
      signal: controller.signal,
    });
  } catch (err) {
    const message =
      err instanceof Error ? err.message : "Network request to API failed";
    throw new ApiClientError(message, {
      status: 0,
      code: "API_UNREACHABLE",
      retryable: true,
    });
  } finally {
    clearTimeout(timer);
  }
}

async function parseJsonOrThrow<T>(response: Response): Promise<T> {
  let body: unknown = null;
  try {
    body = await response.json();
  } catch {
    body = null;
  }

  if (!response.ok) {
    const errPayload = (body ?? {}) as Partial<ApiErrorPayload>;
    throw new ApiClientError(
      errPayload.message || `API request failed with HTTP ${response.status}`,
      {
        status: response.status,
        code: errPayload.error || `HTTP_${response.status}`,
        retryable: Boolean(errPayload.retryable),
        correlationId:
          errPayload.correlation_id ??
          response.headers.get("X-Correlation-ID"),
      },
    );
  }

  return body as T;
}

export const apiClient = {
  async getLiveness(): Promise<HealthResponse> {
    const resp = await fetchWithTimeout(`${getApiRootBaseUrl()}/health`);
    return parseJsonOrThrow<HealthResponse>(resp);
  },

  async getReadiness(): Promise<ReadinessResponse> {
    const resp = await fetchWithTimeout(`${getApiRootBaseUrl()}/ready`);
    if (resp.status === 200 || resp.status === 503) {
      return (await resp.json()) as ReadinessResponse;
    }
    return parseJsonOrThrow<ReadinessResponse>(resp);
  },

  async getSystemHealth(): Promise<SystemHealthResponse> {
    const resp = await fetchWithTimeout(`${getApiV1BaseUrl()}/system/health`);
    return parseJsonOrThrow<SystemHealthResponse>(resp);
  },

  async getSystemOverview(): Promise<SystemOverviewResponse> {
    const resp = await fetchWithTimeout(`${getApiV1BaseUrl()}/system/overview`);
    return parseJsonOrThrow<SystemOverviewResponse>(resp);
  },

  async listSources(params?: {
    channel?: string;
    limit?: number;
    offset?: number;
  }): Promise<SourcesListResponse> {
    const search = new URLSearchParams();
    if (params?.channel) {
      search.set("channel", params.channel);
    }
    if (params?.limit !== undefined) {
      search.set("limit", String(params.limit));
    }
    if (params?.offset !== undefined) {
      search.set("offset", String(params.offset));
    }
    const qs = search.toString();
    const url = `${getApiV1BaseUrl()}/sources${qs ? `?${qs}` : ""}`;
    const resp = await fetchWithTimeout(url);
    return parseJsonOrThrow<SourcesListResponse>(resp);
  },

  async searchCompanies(params: {
    q?: string;
    fuzzy?: boolean;
    country_code?: string;
    state_code?: string;
    min_quality_score?: number;
    limit?: number;
    offset?: number;
    tenantId?: string;
  } = {}): Promise<CompanySearchResponse> {
    const search = new URLSearchParams();
    if (params.q) search.set("q", params.q);
    if (params.fuzzy !== undefined) search.set("fuzzy", String(params.fuzzy));
    if (params.country_code) search.set("country_code", params.country_code);
    if (params.state_code) search.set("state_code", params.state_code);
    if (params.min_quality_score !== undefined) {
      search.set("min_quality_score", String(params.min_quality_score));
    }
    if (params.limit !== undefined) search.set("limit", String(params.limit));
    if (params.offset !== undefined) search.set("offset", String(params.offset));
    const qs = search.toString();
    const url = `${getApiV1BaseUrl()}/companies/search${qs ? `?${qs}` : ""}`;
    const resp = await fetchWithTimeout(url, { tenantId: params.tenantId });
    return parseJsonOrThrow<CompanySearchResponse>(resp);
  },

  async getCompanyProfile(
    canonicalOrgId: string,
    tenantId?: string,
  ): Promise<CompanyProfileResponse> {
    const url = `${getApiV1BaseUrl()}/companies/${encodeURIComponent(canonicalOrgId)}`;
    const resp = await fetchWithTimeout(url, { tenantId });
    return parseJsonOrThrow<CompanyProfileResponse>(resp);
  },

  async listLeadLists(tenantId: string): Promise<LeadListItem[]> {
    const resp = await fetchWithTimeout(`${getApiV1BaseUrl()}/leads/lists`, {
      tenantId,
    });
    return parseJsonOrThrow<LeadListItem[]>(resp);
  },

  async createLeadList(
    payload: { name: string; description?: string },
    tenantId: string,
  ): Promise<LeadListItem> {
    const resp = await fetchWithTimeout(`${getApiV1BaseUrl()}/leads/lists`, {
      method: "POST",
      body: JSON.stringify(payload),
      tenantId,
    });
    return parseJsonOrThrow<LeadListItem>(resp);
  },

  async getLeadList(listId: string, tenantId: string): Promise<LeadListDetail> {
    const resp = await fetchWithTimeout(
      `${getApiV1BaseUrl()}/leads/lists/${encodeURIComponent(listId)}`,
      { tenantId },
    );
    return parseJsonOrThrow<LeadListDetail>(resp);
  },

  async addLeadItem(
    listId: string,
    payload: { canonical_org_id: string; lead_status?: string; notes?: string },
    tenantId: string,
  ): Promise<LeadEntryItem> {
    const resp = await fetchWithTimeout(
      `${getApiV1BaseUrl()}/leads/lists/${encodeURIComponent(listId)}/items`,
      {
        method: "POST",
        body: JSON.stringify(payload),
        tenantId,
      },
    );
    return parseJsonOrThrow<LeadEntryItem>(resp);
  },

  async createExport(
    payload: {
      export_format: string;
      query?: string;
      country_code?: string;
      min_quality_score?: number;
    },
    tenantId: string,
  ): Promise<ExportJobResponse> {
    const resp = await fetchWithTimeout(`${getApiV1BaseUrl()}/exports`, {
      method: "POST",
      body: JSON.stringify(payload),
      tenantId,
    });
    return parseJsonOrThrow<ExportJobResponse>(resp);
  },

  async runAiChat(
    question: string,
    tenantId?: string,
  ): Promise<AIChatResponse> {
    const resp = await fetchWithTimeout(`${getApiV1BaseUrl()}/assistant/chat`, {
      method: "POST",
      body: JSON.stringify({ question, limit: 8 }),
      tenantId,
      timeoutMs: 25000,
    });
    return parseJsonOrThrow<AIChatResponse>(resp);
  },

  async getFreshnessOverview(): Promise<FreshnessOverviewResponse> {
    const resp = await fetchWithTimeout(`${getApiV1BaseUrl()}/admin/freshness`);
    return parseJsonOrThrow<FreshnessOverviewResponse>(resp);
  },

  async syncProjections(): Promise<Record<string, unknown>> {
    const resp = await fetchWithTimeout(
      `${getApiV1BaseUrl()}/admin/projections/sync`,
      { method: "POST" },
    );
    return parseJsonOrThrow<Record<string, unknown>>(resp);
  },

  async triggerFreshnessScan(): Promise<Record<string, unknown>> {
    const resp = await fetchWithTimeout(
      `${getApiV1BaseUrl()}/admin/freshness/scan`,
      { method: "POST" },
    );
    return parseJsonOrThrow<Record<string, unknown>>(resp);
  },

  async getGoogleMapsStorage(params?: {
    run_id?: string;
    country_code?: string;
    state_code?: string;
    category_id?: string;
  }): Promise<GoogleMapsStorageResponse> {
    const search = new URLSearchParams();
    if (params?.run_id) search.set("run_id", params.run_id);
    if (params?.country_code) search.set("country_code", params.country_code);
    if (params?.state_code) search.set("state_code", params.state_code);
    if (params?.category_id) search.set("category_id", params.category_id);
    const qs = search.toString();
    const resp = await fetchWithTimeout(
      `${getApiV1BaseUrl()}/google-maps/storage${qs ? `?${qs}` : ""}`,
    );
    return parseJsonOrThrow<GoogleMapsStorageResponse>(resp);
  },

  async getGoogleMapsRunProgress(
    runId: string,
  ): Promise<GoogleMapsRunProgressResponse> {
    const resp = await fetchWithTimeout(
      `${getApiV1BaseUrl()}/google-maps/runs/${encodeURIComponent(runId)}/progress`,
    );
    return parseJsonOrThrow<GoogleMapsRunProgressResponse>(resp);
  },

  async getGoogleMapsBusinessProfile(
    businessId: string,
  ): Promise<GoogleMapsBusinessFullProfile> {
    const resp = await fetchWithTimeout(
      `${getApiV1BaseUrl()}/google-maps/businesses/${encodeURIComponent(businessId)}`,
    );
    return parseJsonOrThrow<GoogleMapsBusinessFullProfile>(resp);
  },

  async uploadGoogleMapsTaxonomy(
    file: File,
    versionLabel?: string,
  ): Promise<GoogleMapsTaxonomyImportResponse> {
    const formData = new FormData();
    formData.append("file", file);
    if (versionLabel && versionLabel.trim()) {
      formData.append("version_label", versionLabel.trim());
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 30000);
    try {
      const resp = await fetch(
        `${getApiV1BaseUrl()}/google-maps/taxonomy/upload`,
        {
          method: "POST",
          body: formData,
          headers: { Accept: "application/json" },
          signal: controller.signal,
        },
      );
      return parseJsonOrThrow<GoogleMapsTaxonomyImportResponse>(resp);
    } finally {
      clearTimeout(timer);
    }
  },

  async startGoogleMapsRun(
    payload: StartGoogleMapsRunRequest,
  ): Promise<StartGoogleMapsRunResponse> {
    const resp = await fetchWithTimeout(
      `${getApiV1BaseUrl()}/google-maps/runs`,
      {
        method: "POST",
        body: JSON.stringify(payload),
        timeoutMs: 15000,
      },
    );
    return parseJsonOrThrow<StartGoogleMapsRunResponse>(resp);
  },
};
