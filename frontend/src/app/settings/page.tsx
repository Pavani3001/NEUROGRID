"use client";

import React, { useEffect, useState } from "react";
import { CheckCircle2, ShieldAlert } from "lucide-react";

import {
  DEFAULT_GRAPHQL_HTTP_URL,
  DEFAULT_GRAPHQL_WS_URL,
  getConfiguredEndpoints,
  neurogridApi,
  saveConfiguredEndpoints,
} from "@/lib/graphql";
import { useTheme } from "@/components/ui/ThemeProvider";
import { useToast } from "@/components/ui/ToastProvider";

export default function SettingsPage() {
  const { theme, setTheme } = useTheme();
  const { notify } = useToast();
  const [httpUrl, setHttpUrl] = useState(DEFAULT_GRAPHQL_HTTP_URL);
  const [wsUrl, setWsUrl] = useState(DEFAULT_GRAPHQL_WS_URL);
  const [testing, setTesting] = useState(false);
  const [connectionState, setConnectionState] = useState<string>("Not tested");

  useEffect(() => {
    const current = getConfiguredEndpoints();
    setHttpUrl(current.httpUrl);
    setWsUrl(current.wsUrl);
  }, []);

  const handleSave = (e: React.FormEvent) => {
    e.preventDefault();
    saveConfiguredEndpoints(httpUrl, wsUrl);
    notify("success", "GraphQL endpoint preferences saved locally.");
  };

  const handleReset = () => {
    setHttpUrl(DEFAULT_GRAPHQL_HTTP_URL);
    setWsUrl(DEFAULT_GRAPHQL_WS_URL);
    saveConfiguredEndpoints(DEFAULT_GRAPHQL_HTTP_URL, DEFAULT_GRAPHQL_WS_URL);
    notify("info", "Restored default local GraphQL endpoints.");
  };

  const handleTestConnection = async () => {
    setTesting(true);
    try {
      saveConfiguredEndpoints(httpUrl, wsUrl);
      const health = await neurogridApi.getSystemHealth();
      setConnectionState(`Connected (${health.service} v${health.version})`);
      notify("success", "GraphQL endpoint responded.");
    } catch (err) {
      setConnectionState(
        err instanceof Error ? err.message : "Connection failed."
      );
      notify("error", "Failed to reach GraphQL endpoint.");
    } finally {
      setTesting(false);
    }
  };

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">Settings</h1>
          <p className="page-subtitle">
            Frontend appearance, non-secret GraphQL endpoints, and security posture.
          </p>
        </div>
      </div>

      <div className="grid-2">
        <section className="card">
          <h2 className="card-title">Appearance</h2>
          <div className="field">
            <label className="field-label" htmlFor="theme-select">
              Theme Mode
            </label>
            <select
              id="theme-select"
              className="select"
              value={theme}
              onChange={(e) => setTheme(e.target.value as "dark" | "light")}
            >
              <option value="dark">Dark Operations Theme</option>
              <option value="light">Light Theme</option>
            </select>
          </div>
        </section>

        <section className="card">
          <h2 className="card-title">GraphQL Endpoints (Non-Secret)</h2>
          <form
            onSubmit={handleSave}
            style={{ display: "flex", flexDirection: "column", gap: "0.85rem" }}
          >
            <div className="field">
              <label className="field-label" htmlFor="http-url">
                HTTP Endpoint
              </label>
              <input
                id="http-url"
                className="input mono"
                value={httpUrl}
                onChange={(e) => setHttpUrl(e.target.value)}
                required
              />
            </div>
            <div className="field">
              <label className="field-label" htmlFor="ws-url">
                WebSocket Subscription Endpoint
              </label>
              <input
                id="ws-url"
                className="input mono"
                value={wsUrl}
                onChange={(e) => setWsUrl(e.target.value)}
                required
              />
            </div>
            <div style={{ display: "flex", gap: "0.5rem", flexWrap: "wrap" }}>
              <button type="submit" className="btn btn-primary">
                Save Endpoints
              </button>
              <button type="button" className="btn" onClick={handleReset}>
                Reset Defaults
              </button>
              <button
                type="button"
                className="btn"
                onClick={() => void handleTestConnection()}
                disabled={testing}
              >
                <CheckCircle2 size={14} />
                {testing ? "Testing..." : "Test Connection"}
              </button>
            </div>
            <div style={{ fontSize: "0.82rem", color: "var(--text-muted)" }}>
              Status: <strong>{connectionState}</strong>
            </div>
          </form>
        </section>
      </div>

      <section className="card">
        <div className="card-header">
          <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
            <ShieldAlert size={18} style={{ color: "var(--warn)" }} />
            <h2 className="card-title">Authentication & Secret Handling Notice</h2>
          </div>
        </div>
        <p style={{ color: "var(--text-secondary)", fontSize: "0.88rem" }}>
          Multi-user authentication and per-user RBAC are not yet implemented.
          Local development relies on the backend&apos;s explicit development-mode
          GraphQL setting. Admin API keys, database URLs, LLM keys, Kafka secrets,
          and Redis/Elasticsearch credentials are never stored in browser storage
          or exposed in <code>NEXT_PUBLIC_</code> variables.
        </p>
      </section>
    </>
  );
}
