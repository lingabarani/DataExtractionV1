"use client";

import { useState, useEffect, useCallback, useRef } from "react";
import { api } from "@/lib/api";

export interface HeaderTelemetry {
  platform_status: string;
  temporal_status: string;
  database_status: string;
  opensearch_status: string;
  onereach_status: string;
  onereach_delivered?: number;
  active_workflows: number;
  pending_workflows: number;
  last_successful_run?: {
    timestamp: string;
    duration_sec: number;
    certified_records: number;
  };
  engine?: string;
}

export interface QueueTelemetryItem {
  id: string;
  name: string;
  agent: string;
  workers: number;
  pending: number;
  running: number;
  completed: number;
  failed: number;
  retrying: number;
  avg_wait_ms: number;
  status: "NOMINAL" | "ACTIVE" | "IDLE" | "PRESSURE" | "OVERLOADED";
}

export interface PlatformKPIMetrics {
  orgs_scraped: number;
  employees_discovered: number;
  domains_verified: number;
  identity_clusters: number;
  emails_found: number;
  emails_verified: number;
  execs_found: number;
  employment_edges: number;
  governance_approved: number;
  promoted_records: number;
  master_records: number;
  opensearch_docs: number;
  onereach_deliveries: number;
}

// ── In-Memory Global SWR Cache ───────────────────────────────────────────────
const GLOBAL_TELEMETRY_CACHE = {
  header: {
    platform_status: "UNKNOWN",
    temporal_status: "UNKNOWN",
    database_status: "UNKNOWN",
    opensearch_status: "UNKNOWN",
    onereach_status: "UNKNOWN",
    onereach_delivered: 0,
    active_workflows: 0,
    pending_workflows: 0,
    last_successful_run: undefined,
    engine: "TEMPORAL_DURABLE",
  } as HeaderTelemetry,

  kpis: {
    orgs_scraped: 0,
    employees_discovered: 0,
    domains_verified: 0,
    identity_clusters: 0,
    emails_found: 0,
    emails_verified: 0,
    execs_found: 0,
    employment_edges: 0,
    governance_approved: 0,
    promoted_records: 0,
    master_records: 0,
    opensearch_docs: 0,
    onereach_deliveries: 0,
  } as PlatformKPIMetrics,

  queues: [] as QueueTelemetryItem[],

  lastFetched: 0,
};

/**
 * High-performance Stale-While-Revalidate (SWR) hook for platform telemetry.
 * Instantly returns in-memory state on mount (0ms delay) and updates asynchronously in background.
 */
export function useTelemetryCache(refreshIntervalMs = 10000) {
  const [header, setHeader] = useState<HeaderTelemetry>(GLOBAL_TELEMETRY_CACHE.header);
  const [kpis, setKpis] = useState<PlatformKPIMetrics>(GLOBAL_TELEMETRY_CACHE.kpis);
  const [queues, setQueues] = useState<QueueTelemetryItem[]>(GLOBAL_TELEMETRY_CACHE.queues);
  const [isRevalidating, setIsRevalidating] = useState<boolean>(false);
  const isMountedRef = useRef(true);

  const revalidate = useCallback(async () => {
    setIsRevalidating(true);
    try {
      const [headerRes, queuesRes] = await Promise.allSettled([
        api.get<HeaderTelemetry>("/orchestration/header/status"),
        api.get<{ queues: QueueTelemetryItem[] }>("/orchestration/queues/status"),
      ]);

      if (!isMountedRef.current) return;

      if (headerRes.status === "fulfilled" && headerRes.value) {
        GLOBAL_TELEMETRY_CACHE.header = headerRes.value;
        setHeader(headerRes.value);
        if (headerRes.value.last_successful_run?.certified_records) {
          GLOBAL_TELEMETRY_CACHE.kpis.master_records = headerRes.value.last_successful_run.certified_records;
          GLOBAL_TELEMETRY_CACHE.kpis.opensearch_docs = headerRes.value.last_successful_run.certified_records;
        }
        if (typeof headerRes.value.onereach_delivered === "number") {
          GLOBAL_TELEMETRY_CACHE.kpis.onereach_deliveries = headerRes.value.onereach_delivered;
        }
        setKpis({ ...GLOBAL_TELEMETRY_CACHE.kpis });
      }

      if (queuesRes.status === "fulfilled" && queuesRes.value?.queues) {
        GLOBAL_TELEMETRY_CACHE.queues = queuesRes.value.queues;
        setQueues(queuesRes.value.queues);
      }

      GLOBAL_TELEMETRY_CACHE.lastFetched = Date.now();
    } catch {
      // Graceful fallback to cached state on transient timeout
    } finally {
      if (isMountedRef.current) {
        setIsRevalidating(false);
      }
    }
  }, []);

  useEffect(() => {
    isMountedRef.current = true;
    // Immediate background revalidation if cache is older than 5 seconds
    if (Date.now() - GLOBAL_TELEMETRY_CACHE.lastFetched > 5000) {
      void Promise.resolve().then(() => {
        if (isMountedRef.current) void revalidate();
      });
    }

    const interval = setInterval(revalidate, refreshIntervalMs);
    return () => {
      isMountedRef.current = false;
      clearInterval(interval);
    };
  }, [revalidate, refreshIntervalMs]);

  return {
    header,
    kpis,
    queues,
    isRevalidating,
    refresh: revalidate,
  };
}
