"use client";

import React, { useCallback, useEffect, useState } from "react";
import { RefreshCw, Server } from "lucide-react";

import { neurogridApi, type HealthStatus } from "@/lib/graphql";
import {
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
  StatusBadge,
} from "@/components/ui/Primitives";

export default function SystemHealthPage() {
  const [health, setHealth] = useState<HealthStatus | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const loadHealth = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const data = await neurogridApi.getSystemHealth();
      setHealth(data);
    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Unable to fetch system health from GraphQL."
      );
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadHealth();
  }, [loadHealth]);

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">System Health</h1>
          <p className="page-subtitle">
            Real-time backend and cloud integration readiness reported by{" "}
            <code>systemHealth</code>.
          </p>
        </div>
        <button
          type="button"
          className="btn"
          onClick={() => void loadHealth()}
          disabled={loading}
        >
          <RefreshCw size={15} />
          Check Now
        </button>
      </div>

      {error && <ErrorBanner message={error} onRetry={() => void loadHealth()} />}

      {loading ? (
        <div className="card">
          <LoadingSkeleton rows={5} />
        </div>
      ) : !health ? (
        <EmptyState
          title="Health information unavailable"
          description="Could not retrieve health status from the GraphQL backend."
        />
      ) : (
        <>
          <section className="card">
            <div className="card-header">
              <div style={{ display: "flex", alignItems: "center", gap: "0.6rem" }}>
                <Server size={18} />
                <h2 className="card-title">FastAPI + Strawberry GraphQL Service</h2>
              </div>
              <StatusBadge status={health.status} />
            </div>
            <div className="grid-kpi">
              <div>
                <div className="stat-label">Service</div>
                <div className="mono">{health.service}</div>
              </div>
              <div>
                <div className="stat-label">Version</div>
                <div className="mono">{health.version}</div>
              </div>
              <div>
                <div className="stat-label">Environment</div>
                <div className="mono">{health.environment}</div>
              </div>
              <div>
                <div className="stat-label">Checked At</div>
                <div>{new Date(health.timestamp).toLocaleString()}</div>
              </div>
            </div>
          </section>

          <div className="grid-2">
            {health.integrations.map((item) => (
              <section key={item.name} className="card">
                <div className="card-header">
                  <h3 className="card-title" style={{ textTransform: "capitalize" }}>
                    {item.name}
                  </h3>
                  <StatusBadge status={item.status} />
                </div>
                <div style={{ display: "flex", justifyContent: "space-between", fontSize: "0.85rem" }}>
                  <span style={{ color: "var(--text-muted)" }}>Latency</span>
                  <span className="mono">
                    {typeof item.latencyMs === "number"
                      ? `${item.latencyMs.toFixed(2)} ms`
                      : "N/A"}
                  </span>
                </div>
                {item.detail && (
                  <p style={{ color: "var(--text-secondary)", fontSize: "0.84rem" }}>
                    {item.detail}
                  </p>
                )}
              </section>
            ))}
          </div>
        </>
      )}
    </>
  );
}
