"use client";

import React, { useCallback, useEffect, useMemo, useState } from "react";
import { Eye, Pencil, Plus, Power, Search } from "lucide-react";

import { neurogridApi, type Agent } from "@/lib/graphql";
import {
  ConfirmDialog,
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
  Modal,
  StatusBadge,
} from "@/components/ui/Primitives";
import { useToast } from "@/components/ui/ToastProvider";

const AVAILABLE_CAPABILITIES = [
  "research",
  "analysis",
  "engineering",
  "cost_estimation",
  "risk_assessment",
  "verification",
  "summarization",
];

const FORBIDDEN_CONFIG_KEYS = [
  "api_key",
  "apikey",
  "secret",
  "password",
  "token",
  "database_url",
];

interface AgentFormState {
  name: string;
  role: string;
  description: string;
  systemPrompt: string;
  modelProvider: string;
  modelName: string;
  capabilities: string[];
  isActive: boolean;
}

const EMPTY_FORM: AgentFormState = {
  name: "",
  role: "researcher",
  description: "",
  systemPrompt: "",
  modelProvider: "openai",
  modelName: "gpt-4o-mini",
  capabilities: ["research"],
  isActive: true,
};

export default function AgentsPage() {
  const { notify } = useToast();
  const [agents, setAgents] = useState<Agent[]>([]);
  const [totalCount, setTotalCount] = useState(0);
  const [offset, setOffset] = useState(0);
  const limit = 20;

  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [search, setSearch] = useState("");
  const [statusFilter, setStatusFilter] = useState<"all" | "active" | "inactive">("all");
  const [sortBy, setSortBy] = useState<"name" | "role" | "createdAt">("createdAt");

  const [detailAgent, setDetailAgent] = useState<Agent | null>(null);
  const [formOpen, setFormOpen] = useState(false);
  const [editingAgent, setEditingAgent] = useState<Agent | null>(null);
  const [form, setForm] = useState<AgentFormState>(EMPTY_FORM);
  const [formErrors, setFormErrors] = useState<Record<string, string>>({});
  const [submitting, setSubmitting] = useState(false);

  const [confirmDisable, setConfirmDisable] = useState<Agent | null>(null);

  const loadAgents = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await neurogridApi.listAgents(statusFilter === "active", {
        offset,
        limit,
      });
      setAgents(res.items);
      setTotalCount(res.pageInfo.totalCount);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load agents.");
    } finally {
      setLoading(false);
    }
  }, [offset, statusFilter]);

  useEffect(() => {
    void loadAgents();
  }, [loadAgents]);

  const filteredAgents = useMemo(() => {
    const q = search.trim().toLowerCase();
    const list = agents.filter((a) => {
      if (statusFilter === "inactive" && a.isActive) return false;
      if (!q) return true;
      return (
        a.name.toLowerCase().includes(q) ||
        a.role.toLowerCase().includes(q) ||
        (a.description || "").toLowerCase().includes(q)
      );
    });
    return [...list].sort((a, b) => {
      if (sortBy === "name") return a.name.localeCompare(b.name);
      if (sortBy === "role") return a.role.localeCompare(b.role);
      return new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime();
    });
  }, [agents, search, statusFilter, sortBy]);

  const openCreate = () => {
    setEditingAgent(null);
    setForm(EMPTY_FORM);
    setFormErrors({});
    setFormOpen(true);
  };

  const openEdit = (agent: Agent) => {
    const rawCaps = Array.isArray(agent.configuration?.capabilities)
      ? (agent.configuration.capabilities as string[])
      : [];
    setEditingAgent(agent);
    setForm({
      name: agent.name,
      role: agent.role,
      description: agent.description || "",
      systemPrompt: agent.systemPrompt,
      modelProvider: agent.modelProvider,
      modelName: agent.modelName,
      capabilities: rawCaps,
      isActive: agent.isActive,
    });
    setFormErrors({});
    setFormOpen(true);
  };

  const validateForm = (): boolean => {
    const errs: Record<string, string> = {};
    if (!form.name.trim()) errs.name = "Agent name is required.";
    if (!form.role.trim()) errs.role = "Role is required.";
    if (!form.systemPrompt.trim()) errs.systemPrompt = "System prompt is required.";
    if (!form.modelProvider.trim()) errs.modelProvider = "Provider is required.";
    if (!form.modelName.trim()) errs.modelName = "Model name is required.";
    for (const k of FORBIDDEN_CONFIG_KEYS) {
      if (form.name.toLowerCase().includes(k)) {
        errs.name = "Agent name cannot contain secret key markers.";
      }
    }
    setFormErrors(errs);
    return Object.keys(errs).length === 0;
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!validateForm()) return;

    setSubmitting(true);
    try {
      const config = { capabilities: form.capabilities };
      const res = editingAgent
        ? await neurogridApi.updateAgent(editingAgent.id, {
            name: form.name.trim(),
            role: form.role.trim(),
            description: form.description.trim() || null,
            systemPrompt: form.systemPrompt,
            modelProvider: form.modelProvider.trim(),
            modelName: form.modelName.trim(),
            configuration: config,
            isActive: form.isActive,
          })
        : await neurogridApi.createAgent({
            name: form.name.trim(),
            role: form.role.trim(),
            description: form.description.trim() || null,
            systemPrompt: form.systemPrompt,
            modelProvider: form.modelProvider.trim(),
            modelName: form.modelName.trim(),
            configuration: config,
            isActive: form.isActive,
          });

      if (!res.success) {
        notify("error", res.error?.message || res.message);
        return;
      }
      notify("success", res.message);
      setFormOpen(false);
      await loadAgents();
    } catch (err) {
      notify("error", err instanceof Error ? err.message : "Agent operation failed.");
    } finally {
      setSubmitting(false);
    }
  };

  const handleToggleActive = async (agent: Agent) => {
    try {
      const res = agent.isActive
        ? await neurogridApi.disableAgent(agent.id)
        : await neurogridApi.enableAgent(agent.id);
      if (!res.success) {
        notify("error", res.error?.message || res.message);
        return;
      }
      notify("success", res.message);
      await loadAgents();
    } catch (err) {
      notify("error", err instanceof Error ? err.message : "Status update failed.");
    } finally {
      setConfirmDisable(null);
    }
  };

  const toggleCapability = (cap: string) => {
    setForm((prev) => ({
      ...prev,
      capabilities: prev.capabilities.includes(cap)
        ? prev.capabilities.filter((c) => c !== cap)
        : [...prev.capabilities, cap],
    }));
  };

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">Agent Management</h1>
          <p className="page-subtitle">
            Register, configure, and manage specialized AI agents backed by Neon
            PostgreSQL.
          </p>
        </div>
        <button type="button" className="btn btn-primary" onClick={openCreate}>
          <Plus size={15} />
          Create Agent
        </button>
      </div>

      <section className="card">
        <div
          style={{
            display: "flex",
            gap: "0.75rem",
            flexWrap: "wrap",
            alignItems: "center",
          }}
        >
          <div style={{ position: "relative", flex: "1 1 240px" }}>
            <Search
              size={15}
              style={{
                position: "absolute",
                left: "0.75rem",
                top: "50%",
                transform: "translateY(-50%)",
                color: "var(--text-muted)",
              }}
            />
            <input
              className="input"
              style={{ paddingLeft: "2.2rem" }}
              placeholder="Search agents by name, role, or description..."
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              aria-label="Search agents"
            />
          </div>
          <select
            className="select"
            style={{ width: "auto" }}
            value={statusFilter}
            onChange={(e) => {
              setOffset(0);
              setStatusFilter(e.target.value as "all" | "active" | "inactive");
            }}
            aria-label="Filter agents by status"
          >
            <option value="all">All Statuses</option>
            <option value="active">Enabled Only</option>
            <option value="inactive">Disabled Only</option>
          </select>
          <select
            className="select"
            style={{ width: "auto" }}
            value={sortBy}
            onChange={(e) => setSortBy(e.target.value as "name" | "role" | "createdAt")}
            aria-label="Sort agents"
          >
            <option value="createdAt">Newest First</option>
            <option value="name">Sort by Name</option>
            <option value="role">Sort by Role</option>
          </select>
        </div>

        {error && <ErrorBanner message={error} onRetry={() => void loadAgents()} />}

        {loading ? (
          <LoadingSkeleton rows={4} />
        ) : filteredAgents.length === 0 ? (
          <EmptyState
            title="No matching agents"
            description="Create a new specialized agent or adjust your search filters."
            action={
              <button type="button" className="btn btn-primary" onClick={openCreate}>
                <Plus size={14} />
                Create Agent
              </button>
            }
          />
        ) : (
          <>
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Name</th>
                    <th>Role</th>
                    <th>Model</th>
                    <th>Capabilities</th>
                    <th>Status</th>
                    <th>Updated</th>
                    <th>Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {filteredAgents.map((agent) => {
                    const caps = Array.isArray(agent.configuration?.capabilities)
                      ? (agent.configuration.capabilities as string[])
                      : [];
                    return (
                      <tr key={agent.id}>
                        <td>
                          <div style={{ fontWeight: 600 }}>{agent.name}</div>
                          {agent.description && (
                            <div style={{ fontSize: "0.78rem", color: "var(--text-muted)" }}>
                              {agent.description}
                            </div>
                          )}
                        </td>
                        <td>{agent.role}</td>
                        <td className="mono" style={{ fontSize: "0.78rem" }}>
                          {agent.modelProvider}/{agent.modelName}
                        </td>
                        <td>
                          <div style={{ display: "flex", gap: "0.3rem", flexWrap: "wrap" }}>
                            {caps.length > 0 ? (
                              caps.map((c) => (
                                <span key={c} className="badge">
                                  {c}
                                </span>
                              ))
                            ) : (
                              <span style={{ color: "var(--text-muted)" }}>None</span>
                            )}
                          </div>
                        </td>
                        <td>
                          <StatusBadge
                            status={agent.isActive ? "enabled" : "disabled"}
                          />
                        </td>
                        <td style={{ color: "var(--text-muted)", fontSize: "0.8rem" }}>
                          {new Date(agent.updatedAt).toLocaleString()}
                        </td>
                        <td>
                          <div style={{ display: "flex", gap: "0.35rem" }}>
                            <button
                              type="button"
                              className="btn btn-sm"
                              aria-label={`View ${agent.name}`}
                              onClick={() => setDetailAgent(agent)}
                            >
                              <Eye size={13} />
                            </button>
                            <button
                              type="button"
                              className="btn btn-sm"
                              aria-label={`Edit ${agent.name}`}
                              onClick={() => openEdit(agent)}
                            >
                              <Pencil size={13} />
                            </button>
                            <button
                              type="button"
                              className={`btn btn-sm ${agent.isActive ? "btn-danger" : ""}`}
                              onClick={() =>
                                agent.isActive
                                  ? setConfirmDisable(agent)
                                  : void handleToggleActive(agent)
                              }
                            >
                              <Power size={13} />
                              {agent.isActive ? "Disable" : "Enable"}
                            </button>
                          </div>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>

            <div className="card-header" style={{ paddingTop: "0.5rem" }}>
              <span style={{ fontSize: "0.82rem", color: "var(--text-muted)" }}>
                Showing {offset + 1}–{Math.min(offset + agents.length, totalCount)} of{" "}
                {totalCount}
              </span>
              <div style={{ display: "flex", gap: "0.5rem" }}>
                <button
                  type="button"
                  className="btn btn-sm"
                  disabled={offset === 0}
                  onClick={() => setOffset(Math.max(0, offset - limit))}
                >
                  Previous
                </button>
                <button
                  type="button"
                  className="btn btn-sm"
                  disabled={offset + agents.length >= totalCount}
                  onClick={() => setOffset(offset + limit)}
                >
                  Next
                </button>
              </div>
            </div>
          </>
        )}
      </section>

      <Modal
        open={formOpen}
        title={editingAgent ? `Edit Agent: ${editingAgent.name}` : "Create Agent"}
        onClose={() => setFormOpen(false)}
      >
        <form
          onSubmit={handleSubmit}
          style={{ display: "flex", flexDirection: "column", gap: "0.9rem" }}
        >
          <div className="form-grid">
            <div className="field">
              <label className="field-label" htmlFor="agent-name">
                Agent Name
              </label>
              <input
                id="agent-name"
                className="input"
                value={form.name}
                onChange={(e) => setForm({ ...form, name: e.target.value })}
              />
              {formErrors.name && <span className="field-error">{formErrors.name}</span>}
            </div>
            <div className="field">
              <label className="field-label" htmlFor="agent-role">
                Role
              </label>
              <input
                id="agent-role"
                className="input"
                value={form.role}
                onChange={(e) => setForm({ ...form, role: e.target.value })}
              />
              {formErrors.role && <span className="field-error">{formErrors.role}</span>}
            </div>
          </div>

          <div className="field">
            <label className="field-label" htmlFor="agent-desc">
              Description
            </label>
            <input
              id="agent-desc"
              className="input"
              value={form.description}
              onChange={(e) => setForm({ ...form, description: e.target.value })}
            />
          </div>

          <div className="form-grid">
            <div className="field">
              <label className="field-label" htmlFor="agent-provider">
                Model Provider
              </label>
              <input
                id="agent-provider"
                className="input"
                value={form.modelProvider}
                onChange={(e) => setForm({ ...form, modelProvider: e.target.value })}
              />
              {formErrors.modelProvider && (
                <span className="field-error">{formErrors.modelProvider}</span>
              )}
            </div>
            <div className="field">
              <label className="field-label" htmlFor="agent-model">
                Model Name
              </label>
              <input
                id="agent-model"
                className="input"
                value={form.modelName}
                onChange={(e) => setForm({ ...form, modelName: e.target.value })}
              />
              {formErrors.modelName && (
                <span className="field-error">{formErrors.modelName}</span>
              )}
            </div>
          </div>

          <div className="field">
            <label className="field-label" htmlFor="agent-prompt">
              System Instructions
            </label>
            <textarea
              id="agent-prompt"
              className="textarea"
              rows={4}
              value={form.systemPrompt}
              onChange={(e) => setForm({ ...form, systemPrompt: e.target.value })}
            />
            {formErrors.systemPrompt && (
              <span className="field-error">{formErrors.systemPrompt}</span>
            )}
          </div>

          <div className="field">
            <span className="field-label">Capabilities</span>
            <div style={{ display: "flex", gap: "0.45rem", flexWrap: "wrap" }}>
              {AVAILABLE_CAPABILITIES.map((cap) => {
                const selected = form.capabilities.includes(cap);
                return (
                  <button
                    key={cap}
                    type="button"
                    className={`btn btn-sm ${selected ? "btn-primary" : ""}`}
                    onClick={() => toggleCapability(cap)}
                  >
                    {cap}
                  </button>
                );
              })}
            </div>
          </div>

          <label style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
            <input
              type="checkbox"
              checked={form.isActive}
              onChange={(e) => setForm({ ...form, isActive: e.target.checked })}
            />
            <span>Agent enabled</span>
          </label>

          <div style={{ display: "flex", justifyContent: "flex-end", gap: "0.6rem" }}>
            <button type="button" className="btn" onClick={() => setFormOpen(false)}>
              Cancel
            </button>
            <button type="submit" className="btn btn-primary" disabled={submitting}>
              {submitting
                ? "Saving..."
                : editingAgent
                  ? "Save Changes"
                  : "Create Agent"}
            </button>
          </div>
        </form>
      </Modal>

      <Modal
        open={detailAgent !== null}
        title={detailAgent ? `Agent Details: ${detailAgent.name}` : ""}
        onClose={() => setDetailAgent(null)}
      >
        {detailAgent && (
          <div style={{ display: "flex", flexDirection: "column", gap: "0.75rem" }}>
            <div className="grid-2">
              <div>
                <div className="stat-label">ID</div>
                <div className="mono" style={{ fontSize: "0.8rem" }}>
                  {detailAgent.id}
                </div>
              </div>
              <div>
                <div className="stat-label">Status</div>
                <StatusBadge
                  status={detailAgent.isActive ? "enabled" : "disabled"}
                />
              </div>
            </div>
            <div>
              <div className="stat-label">System Prompt</div>
              <pre
                style={{
                  background: "var(--bg)",
                  padding: "0.75rem",
                  borderRadius: "8px",
                  whiteSpace: "pre-wrap",
                  fontSize: "0.82rem",
                  marginTop: "0.25rem",
                }}
              >
                {detailAgent.systemPrompt}
              </pre>
            </div>
            <div>
              <div className="stat-label">Configuration (Redacted)</div>
              <pre
                style={{
                  background: "var(--bg)",
                  padding: "0.75rem",
                  borderRadius: "8px",
                  whiteSpace: "pre-wrap",
                  fontSize: "0.8rem",
                  marginTop: "0.25rem",
                }}
              >
                {JSON.stringify(detailAgent.configuration, null, 2)}
              </pre>
            </div>
          </div>
        )}
      </Modal>

      <ConfirmDialog
        open={confirmDisable !== null}
        title="Disable Agent"
        message={`Disable agent "${confirmDisable?.name || ""}"? Disabled agents cannot be scheduled in new workflow validations.`}
        confirmLabel="Disable"
        danger
        onConfirm={() => {
          if (confirmDisable) void handleToggleActive(confirmDisable);
        }}
        onCancel={() => setConfirmDisable(null)}
      />
    </>
  );
}
