"use client";

import { useEffect, useState, useCallback } from "react";
import { api } from "@/lib/api";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Database, RefreshCw, ShieldAlert } from "lucide-react";

interface RegistrySource {
  source_id: string;
  name: string;
  country: string;
  channel: string;
  source_classification?: string;
  enabled: boolean;
  approval_status: string;
  registry_origin: string;
  credential_env?: string | null;
  configured?: boolean;
  masked?: string | null;
  rate_limit_rps?: number | null;
}

interface SourcesApiResponse {
  registry_summary?: {
    total_sources?: number;
    enabled_sources?: number;
    disabled_sources?: number;
  };
  registry_sources?: RegistrySource[];
}

export function SourceRegistryPanel() {
  const [data, setData] = useState<SourcesApiResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const loadSources = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await api.get<SourcesApiResponse>("/extraction/sources", { timeoutMs: 8000 });
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load source registry");
      setData(null);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadSources();
  }, [loadSources]);

  const sources = data?.registry_sources ?? [];
  const summary = data?.registry_summary;

  return (
    <Card className="border-border/60">
      <CardHeader className="flex flex-row items-center justify-between space-y-0 pb-3">
        <div className="flex items-center gap-2">
          <Database className="h-4 w-4 text-primary" />
          <CardTitle className="text-sm font-semibold">Authoritative Source Registry</CardTitle>
          {summary && (
            <Badge variant="outline" className="text-[11px] font-mono">
              {summary.enabled_sources ?? 0} / {summary.total_sources ?? sources.length} enabled
            </Badge>
          )}
        </div>
        <Button variant="outline" size="sm" onClick={() => void loadSources()} disabled={loading} className="h-8 gap-1.5 text-xs">
          <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
          Refresh
        </Button>
      </CardHeader>
      <CardContent>
        {loading ? (
          <p className="text-xs text-muted-foreground py-6 text-center">Loading registered sources...</p>
        ) : error ? (
          <div className="flex items-center gap-2 rounded-md border border-destructive/40 bg-destructive/5 p-3 text-xs text-destructive">
            <ShieldAlert className="h-4 w-4 shrink-0" />
            <span>Unable to load source registry: {error}</span>
          </div>
        ) : sources.length === 0 ? (
          <p className="text-xs text-muted-foreground py-6 text-center">No sources registered.</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-xs">
              <thead>
                <tr className="border-b border-border/60 text-left text-muted-foreground">
                  <th className="py-2 pr-3 font-medium">Source ID</th>
                  <th className="py-2 pr-3 font-medium">Name</th>
                  <th className="py-2 pr-3 font-medium">Country</th>
                  <th className="py-2 pr-3 font-medium">Channel</th>
                  <th className="py-2 pr-3 font-medium">Classification</th>
                  <th className="py-2 pr-3 font-medium">Credential</th>
                  <th className="py-2 pr-3 font-medium">Policy</th>
                  <th className="py-2 font-medium">Status</th>
                </tr>
              </thead>
              <tbody>
                {sources.map((src) => (
                  <tr key={src.source_id} className="border-b border-border/30 last:border-0">
                    <td className="py-2 pr-3 font-mono">{src.source_id}</td>
                    <td className="py-2 pr-3">{src.name}</td>
                    <td className="py-2 pr-3">{src.country}</td>
                    <td className="py-2 pr-3">{src.channel}</td>
                    <td className="py-2 pr-3 font-mono text-[11px]">{src.source_classification ?? "business_discovery"}</td>
                    <td className="py-2 pr-3 font-mono text-[11px]">
                      {src.credential_env
                        ? `${src.credential_env}: ${src.configured ? (src.masked ?? "SET") : "MISSING"}`
                        : "public"}
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px]">{src.approval_status}</td>
                    <td className="py-2">
                      <Badge variant={src.enabled ? "default" : "secondary"} className="text-[10px]">
                        {src.enabled ? "ENABLED" : "DENY"}
                      </Badge>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </CardContent>
    </Card>
  );
}
