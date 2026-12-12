"use client";

import { useCallback, useEffect, useState } from "react";

import {
  apiClient,
  type HealthResponse,
  type ReadinessResponse,
  type SystemOverviewResponse,
} from "@/services/api-client";

export interface PlatformStatusState {
  health: HealthResponse | null;
  readiness: ReadinessResponse | null;
  overview: SystemOverviewResponse | null;
  loading: boolean;
  error: string | null;
  lastUpdated: string | null;
  refresh: () => Promise<void>;
}

export function usePlatformStatus(): PlatformStatusState {
  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [readiness, setReadiness] = useState<ReadinessResponse | null>(null);
  const [overview, setOverview] = useState<SystemOverviewResponse | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);
  const [lastUpdated, setLastUpdated] = useState<string | null>(null);

  const loadStatus = useCallback(async (isCancelled?: () => boolean) => {
    setLoading(true);
    const [healthRes, readyRes, overviewRes] = await Promise.allSettled([
      apiClient.getLiveness(),
      apiClient.getReadiness(),
      apiClient.getSystemOverview(),
    ]);

    if (isCancelled && isCancelled()) {
      return;
    }

    const errors: string[] = [];

    if (healthRes.status === "fulfilled") {
      setHealth(healthRes.value);
    } else {
      setHealth(null);
      errors.push(
        healthRes.reason instanceof Error
          ? healthRes.reason.message
          : "Health check failed",
      );
    }

    if (readyRes.status === "fulfilled") {
      setReadiness(readyRes.value);
    } else {
      setReadiness(null);
      errors.push(
        readyRes.reason instanceof Error
          ? readyRes.reason.message
          : "Readiness check failed",
      );
    }

    if (overviewRes.status === "fulfilled") {
      setOverview(overviewRes.value);
    } else {
      setOverview(null);
      errors.push(
        overviewRes.reason instanceof Error
          ? overviewRes.reason.message
          : "Overview check failed",
      );
    }

    setError(errors.length > 0 ? errors[0] : null);
    setLastUpdated(new Date().toLocaleTimeString());
    setLoading(false);
  }, []);

  useEffect(() => {
    let cancelled = false;
    const timer = setTimeout(() => {
      void loadStatus(() => cancelled);
    }, 0);
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [loadStatus]);

  const refresh = useCallback(async () => {
    await loadStatus();
  }, [loadStatus]);

  return {
    health,
    readiness,
    overview,
    loading,
    error,
    lastUpdated,
    refresh,
  };
}
