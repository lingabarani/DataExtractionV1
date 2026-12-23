"use client";

import { useEffect, useState, useCallback } from "react";
import { api } from "@/lib/api";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Activity, Plug, RefreshCw, ShieldAlert } from "lucide-react";

interface McpServerSummary {
  server_id: string;
  name: string;
  transport: string;
  source_system: string;
  enabled: boolean;
  approval_status: string;
  connector_version: string;
  allowed_tools: string[];
  secret_ref: string | null;
  secret_configured: boolean;
  masked_credential: string | null;
  credential_expires_at: string | null;
  last_health_status: string;
  last_success_at: string | null;
  last_error: string | null;
  request_count: number;
  error_count: number;
  avg_latency_ms: number;
}

export function McpRegistryPanel() {
  const [servers, setServers] = useState<McpServerSummary[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);

  const loadServers = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await api.get<{ servers?: McpServerSummary[] }>("/mcp/servers", { timeoutMs: 8000 });
      setServers(res.servers ?? []);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load MCP servers");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadServers();
  }, [loadServers]);

  const toggleServer = async (srv: McpServerSummary) => {
    setBusyId(srv.server_id);
    try {
      await api.post(`/mcp/servers/${srv.server_id}/toggle`, { enabled: !srv.enabled });
      await loadServers();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to toggle MCP server");
    } finally {
      setBusyId(null);
    }
  };

  const testServer = async (serverId: string) => {
    setBusyId(serverId);
    try {
      await api.post(`/mcp/servers/${serverId}/test`, {});
      await loadServers();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Connectivity test failed");
    } finally {
      setBusyId(null);
    }
  };

  return (
    <Card className="border-border/60">
      <CardHeader className="flex flex-row items-center justify-between space-y-0 pb-3">
        <div className="flex items-center gap-2">
          <Plug className="h-4 w-4 text-primary" />
          <CardTitle className="text-sm font-semibold">MCP Server Registry & Telemetry</CardTitle>
          <Badge variant="outline" className="text-[11px] font-mono">
            {servers.filter((s) => s.enabled).length} / {servers.length} enabled
          </Badge>
        </div>
        <Button variant="outline" size="sm" onClick={() => void loadServers()} disabled={loading} className="h-8 gap-1.5 text-xs">
          <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
          Refresh
        </Button>
      </CardHeader>
      <CardContent>
        {error && (
          <div className="mb-3 flex items-center gap-2 rounded-md border border-destructive/40 bg-destructive/5 p-3 text-xs text-destructive">
            <ShieldAlert className="h-4 w-4 shrink-0" />
            <span>{error}</span>
          </div>
        )}
        {loading ? (
          <p className="text-xs text-muted-foreground py-6 text-center">Loading MCP servers...</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-xs">
              <thead>
                <tr className="border-b border-border/60 text-left text-muted-foreground">
                  <th className="py-2 pr-3 font-medium">Server</th>
                  <th className="py-2 pr-3 font-medium">Transport / Ver</th>
                  <th className="py-2 pr-3 font-medium">Allowlisted Tools</th>
                  <th className="py-2 pr-3 font-medium">Credential (Masked)</th>
                  <th className="py-2 pr-3 font-medium">Health / Telemetry</th>
                  <th className="py-2 font-medium">Actions</th>
                </tr>
              </thead>
              <tbody>
                {servers.map((srv) => (
                  <tr key={srv.server_id} className="border-b border-border/30 last:border-0">
                    <td className="py-2 pr-3">
                      <div className="font-mono font-medium">{srv.server_id}</div>
                      <div className="text-[11px] text-muted-foreground">{srv.source_system}</div>
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px]">
                      {srv.transport} v{srv.connector_version}
                    </td>
                    <td className="py-2 pr-3">
                      <span className="font-mono text-[11px]">{srv.allowed_tools.length} tools</span>
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px]">
                      {srv.secret_ref ? `${srv.secret_ref}: ${srv.masked_credential ?? "UNSET"}` : "none"}
                    </td>
                    <td className="py-2 pr-3">
                      <div className="flex items-center gap-1.5">
                        <Badge variant={srv.last_health_status === "healthy" ? "default" : "secondary"} className="text-[10px]">
                          {srv.last_health_status}
                        </Badge>
                        <span className="text-[11px] text-muted-foreground">
                          {srv.request_count} req / {srv.error_count} err / {srv.avg_latency_ms}ms
                        </span>
                      </div>
                      {srv.last_error && (
                        <div className="text-[10px] text-destructive truncate max-w-[220px]">{srv.last_error}</div>
                      )}
                    </td>
                    <td className="py-2 flex items-center gap-1.5">
                      <Button
                        variant="outline"
                        size="sm"
                        className="h-7 text-[11px]"
                        disabled={busyId === srv.server_id}
                        onClick={() => void toggleServer(srv)}
                      >
                        {srv.enabled ? "Disable" : "Enable"}
                      </Button>
                      <Button
                        variant="outline"
                        size="sm"
                        className="h-7 gap-1 text-[11px]"
                        disabled={busyId === srv.server_id || !srv.enabled}
                        onClick={() => void testServer(srv.server_id)}
                      >
                        <Activity className="h-3 w-3" />
                        Test
                      </Button>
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
