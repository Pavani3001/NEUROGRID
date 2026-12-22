"use client";

import React, { useCallback, useEffect, useMemo, useState } from "react";
import { useRouter } from "next/navigation";
import { CheckCircle2, Play, Plus, Search, Trash2 } from "lucide-react";

import {
  neurogridApi,
  type Agent,
  type Workflow,
  type WorkflowDefinitionInput,
  type WorkflowValidationResult,
} from "@/lib/graphql";
import {
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
  Modal,
  StatusBadge,
} from "@/components/ui/Primitives";
import { useToast } from "@/components/ui/ToastProvider";

interface DraftStep {
  stepId: string;
  name: string;
  agentId: string;
  requiredCapabilities: string[];
  dependsOnStepIds: string[];
  timeoutSeconds: number;
}

export default function WorkflowsPage() {
  const router = useRouter();
  const { notify } = useToast();

  const [workflows, setWorkflows] = useState<Workflow[]>([]);
  const [agents, setAgents] = useState<Agent[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [search, setSearch] = useState("");
  const [statusFilter, setStatusFilter] = useState("");

  // Designer state
  const [designerOpen, setDesignerOpen] = useState(false);
  const [wfName, setWfName] = useState("");
  const [wfDesc, setWfDesc] = useState("");
  const [maxSteps, setMaxSteps] = useState(25);
  const [maxConcurrency, setMaxConcurrency] = useState(5);
  const [steps, setSteps] = useState<DraftStep[]>([]);
  const [validationResult, setValidationResult] =
    useState<WorkflowValidationResult | null>(null);
  const [validating, setValidating] = useState(false);
  const [saving, setSaving] = useState(false);

  // Start workflow modal
  const [startTarget, setStartTarget] = useState<Workflow | null>(null);
  const [taskTitle, setTaskTitle] = useState("");
  const [taskDesc, setTaskDesc] = useState("");
  const [taskPriority, setTaskPriority] = useState(5);
  const [starting, setStarting] = useState(false);

  const loadData = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [wfRes, agRes] = await Promise.all([
        neurogridApi.listWorkflows(statusFilter || null, { offset: 0, limit: 50 }),
        neurogridApi.listAgents(false, { offset: 0, limit: 100 }),
      ]);
      setWorkflows(wfRes.items);
      setAgents(agRes.items);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load workflows.");
    } finally {
      setLoading(false);
    }
  }, [statusFilter]);

  useEffect(() => {
    void loadData();
  }, [loadData]);

  const filteredWorkflows = useMemo(() => {
    const q = search.trim().toLowerCase();
    return workflows.filter((w) => {
      if (!q) return true;
      return (
        w.name.toLowerCase().includes(q) ||
        (w.description || "").toLowerCase().includes(q)
      );
    });
  }, [workflows, search]);

  const openDesigner = () => {
    setWfName("");
    setWfDesc("");
    setMaxSteps(25);
    setMaxConcurrency(5);
    setValidationResult(null);
    const defaultAgentId = agents[0]?.id || "";
    setSteps([
      {
        stepId: "step_1",
        name: "Initial Analysis",
        agentId: defaultAgentId,
        requiredCapabilities: [],
        dependsOnStepIds: [],
        timeoutSeconds: 60,
      },
    ]);
    setDesignerOpen(true);
  };

  const addStep = () => {
    const idx = steps.length + 1;
    setSteps((prev) => [
      ...prev,
      {
        stepId: `step_${idx}`,
        name: `Step ${idx}`,
        agentId: agents[0]?.id || "",
        requiredCapabilities: [],
        dependsOnStepIds: prev.length > 0 ? [prev[prev.length - 1].stepId] : [],
        timeoutSeconds: 60,
      },
    ]);
  };

  const removeStep = (index: number) => {
    setSteps((prev) => prev.filter((_, i) => i !== index));
  };

  const buildDefinitionInput = (): WorkflowDefinitionInput => {
    const referencedIds = Array.from(new Set(steps.map((s) => s.agentId).filter(Boolean)));
    const wfAgents = referencedIds.map((aid) => {
      const found = agents.find((a) => a.id === aid);
      const caps = Array.isArray(found?.configuration?.capabilities)
        ? (found.configuration.capabilities as string[])
        : [];
      return {
        agentId: aid,
        name: found?.name || aid,
        role: found?.role || "worker",
        capabilities: caps,
        enabled: found?.isActive ?? true,
      };
    });

    return {
      name: wfName.trim() || "untitled-workflow",
      description: wfDesc.trim() || null,
      agents: wfAgents,
      steps: steps.map((s) => ({
        stepId: s.stepId.trim(),
        name: s.name.trim(),
        agentId: s.agentId,
        requiredCapabilities: s.requiredCapabilities,
        dependencies: s.dependsOnStepIds.map((dep) => ({ dependsOnStepId: dep })),
        timeoutSeconds: s.timeoutSeconds,
      })),
      limits: {
        maxSteps,
        maxConcurrency,
      },
    };
  };

  const handleValidate = async () => {
    setValidating(true);
    try {
      const res = await neurogridApi.validateWorkflow(buildDefinitionInput());
      setValidationResult(res);
      if (res.valid) {
        notify("success", "Workflow DAG validated successfully.");
      } else {
        notify("error", "Workflow validation reported errors.");
      }
    } catch (err) {
      notify("error", err instanceof Error ? err.message : "Validation request failed.");
    } finally {
      setValidating(false);
    }
  };

  const handleSaveWorkflow = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!wfName.trim()) {
      notify("error", "Workflow name is required.");
      return;
    }
    setSaving(true);
    try {
      const definition = buildDefinitionInput();
      const res = await neurogridApi.createWorkflow({
        name: wfName.trim(),
        description: wfDesc.trim() || null,
        status: "active",
        definition,
      });
      if (!res.success) {
        notify("error", res.error?.message || res.message);
        return;
      }
      notify("success", res.message);
      setDesignerOpen(false);
      await loadData();
    } catch (err) {
      notify("error", err instanceof Error ? err.message : "Failed to save workflow.");
    } finally {
      setSaving(false);
    }
  };

  const handleStartWorkflow = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!startTarget || !taskTitle.trim()) return;
    setStarting(true);
    try {
      const res = await neurogridApi.startWorkflow({
        workflowId: startTarget.id,
        taskTitle: taskTitle.trim(),
        taskDescription: taskDesc.trim() || null,
        priority: taskPriority,
      });
      if (!res.success || !res.task) {
        notify("error", res.error?.message || res.message);
        return;
      }
      notify("success", `Started task ${res.task.id}`);
      const startedTaskId = res.task.id;
      setStartTarget(null);
      router.push(`/executions?taskId=${startedTaskId}`);
    } catch (err) {
      notify("error", err instanceof Error ? err.message : "Failed to start workflow.");
    } finally {
      setStarting(false);
    }
  };

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">Workflow Designer</h1>
          <p className="page-subtitle">
            Design multi-agent DAG workflows, validate dependencies with{" "}
            <code>validateWorkflow</code>, and dispatch via transactional outbox.
          </p>
        </div>
        <button type="button" className="btn btn-primary" onClick={openDesigner}>
          <Plus size={15} />
          New Workflow
        </button>
      </div>

      <section className="card">
        <div style={{ display: "flex", gap: "0.75rem", flexWrap: "wrap" }}>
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
              placeholder="Search workflows..."
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </div>
          <select
            className="select"
            style={{ width: "auto" }}
            value={statusFilter}
            onChange={(e) => setStatusFilter(e.target.value)}
          >
            <option value="">All Statuses</option>
            <option value="active">Active</option>
            <option value="draft">Draft</option>
            <option value="paused">Paused</option>
            <option value="archived">Archived</option>
          </select>
        </div>

        {error && <ErrorBanner message={error} onRetry={() => void loadData()} />}

        {loading ? (
          <LoadingSkeleton rows={4} />
        ) : filteredWorkflows.length === 0 ? (
          <EmptyState
            title="No workflows found"
            description="Create a workflow DAG to orchestrate multiple specialized agents."
            action={
              <button type="button" className="btn btn-primary" onClick={openDesigner}>
                <Plus size={14} />
                New Workflow
              </button>
            }
          />
        ) : (
          <div style={{ display: "flex", flexDirection: "column", gap: "1rem" }}>
            {filteredWorkflows.map((wf) => (
              <div
                key={wf.id}
                style={{
                  border: "1px solid var(--border)",
                  borderRadius: "10px",
                  padding: "1rem",
                  background: "var(--bg-elevated)",
                  display: "flex",
                  flexDirection: "column",
                  gap: "0.75rem",
                }}
              >
                <div className="card-header">
                  <div>
                    <div style={{ display: "flex", alignItems: "center", gap: "0.6rem" }}>
                      <h3 style={{ fontSize: "1rem", fontWeight: 600 }}>{wf.name}</h3>
                      <StatusBadge status={wf.status} />
                    </div>
                    {wf.description && (
                      <p style={{ fontSize: "0.84rem", color: "var(--text-muted)" }}>
                        {wf.description}
                      </p>
                    )}
                  </div>
                  <button
                    type="button"
                    className="btn btn-primary btn-sm"
                    onClick={() => {
                      setStartTarget(wf);
                      setTaskTitle(`Run ${wf.name}`);
                      setTaskDesc("");
                    }}
                  >
                    <Play size={13} />
                    Start Workflow
                  </button>
                </div>

                {/* Visual Step Dependency Flow */}
                <div style={{ display: "flex", gap: "0.65rem", flexWrap: "wrap" }}>
                  {wf.steps.map((step) => {
                    const agent = agents.find((a) => a.id === step.agentId);
                    const deps = step.dependencies.map((d) => d.dependsOnStepId);
                    return (
                      <div
                        key={step.stepId}
                        style={{
                          border: "1px solid var(--border)",
                          borderRadius: "8px",
                          padding: "0.6rem 0.8rem",
                          background: "var(--surface)",
                          minWidth: "180px",
                        }}
                      >
                        <div className="mono" style={{ fontSize: "0.75rem", color: "var(--accent)" }}>
                          {step.stepId}
                        </div>
                        <div style={{ fontWeight: 600, fontSize: "0.86rem" }}>
                          {step.name}
                        </div>
                        <div style={{ fontSize: "0.78rem", color: "var(--text-muted)" }}>
                          Agent: {agent ? agent.name : step.agentId.slice(0, 8)}
                        </div>
                        {deps.length > 0 && (
                          <div style={{ fontSize: "0.75rem", color: "var(--warn)", marginTop: "0.2rem" }}>
                            Depends on: {deps.join(", ")}
                          </div>
                        )}
                      </div>
                    );
                  })}
                </div>
                <div style={{ fontSize: "0.76rem", color: "var(--text-muted)" }}>
                  Limits: maxSteps={wf.limits.maxSteps}, maxConcurrency=
                  {wf.limits.maxConcurrency} · Updated{" "}
                  {new Date(wf.updatedAt).toLocaleString()}
                </div>
              </div>
            ))}
          </div>
        )}
      </section>

      <Modal
        open={designerOpen}
        title="Design & Validate Workflow DAG"
        onClose={() => setDesignerOpen(false)}
      >
        <form
          onSubmit={handleSaveWorkflow}
          style={{ display: "flex", flexDirection: "column", gap: "0.9rem" }}
        >
          <div className="form-grid">
            <div className="field">
              <label className="field-label" htmlFor="wf-name">
                Workflow Name
              </label>
              <input
                id="wf-name"
                className="input"
                value={wfName}
                onChange={(e) => setWfName(e.target.value)}
                required
              />
            </div>
            <div className="field">
              <label className="field-label" htmlFor="wf-desc">
                Description
              </label>
              <input
                id="wf-desc"
                className="input"
                value={wfDesc}
                onChange={(e) => setWfDesc(e.target.value)}
              />
            </div>
          </div>

          <div className="form-grid">
            <div className="field">
              <label className="field-label" htmlFor="wf-max-steps">
                Max Steps
              </label>
              <input
                id="wf-max-steps"
                type="number"
                min={1}
                max={200}
                className="input"
                value={maxSteps}
                onChange={(e) => setMaxSteps(Number(e.target.value))}
              />
            </div>
            <div className="field">
              <label className="field-label" htmlFor="wf-max-conc">
                Max Concurrency
              </label>
              <input
                id="wf-max-conc"
                type="number"
                min={1}
                max={50}
                className="input"
                value={maxConcurrency}
                onChange={(e) => setMaxConcurrency(Number(e.target.value))}
              />
            </div>
          </div>

          <div className="card-header">
            <span className="field-label">Workflow Steps</span>
            <button type="button" className="btn btn-sm" onClick={addStep}>
              <Plus size={13} />
              Add Step
            </button>
          </div>

          {steps.map((step, idx) => (
            <div
              key={idx}
              style={{
                border: "1px solid var(--border)",
                borderRadius: "8px",
                padding: "0.75rem",
                display: "flex",
                flexDirection: "column",
                gap: "0.6rem",
              }}
            >
              <div className="form-grid">
                <div className="field">
                  <label className="field-label">Step ID</label>
                  <input
                    className="input mono"
                    value={step.stepId}
                    onChange={(e) => {
                      const val = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, stepId: val } : s))
                      );
                    }}
                  />
                </div>
                <div className="field">
                  <label className="field-label">Step Name</label>
                  <input
                    className="input"
                    value={step.name}
                    onChange={(e) => {
                      const val = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, name: val } : s))
                      );
                    }}
                  />
                </div>
              </div>
              <div className="form-grid">
                <div className="field">
                  <label className="field-label">Assigned Agent</label>
                  <select
                    className="select"
                    value={step.agentId}
                    onChange={(e) => {
                      const val = e.target.value;
                      setSteps((prev) =>
                        prev.map((s, i) => (i === idx ? { ...s, agentId: val } : s))
                      );
                    }}
                  >
                    <option value="">Select agent...</option>
                    {agents.map((a) => (
                      <option key={a.id} value={a.id}>
                        {a.name} ({a.role})
                      </option>
                    ))}
                  </select>
                </div>
                <div className="field">
                  <label className="field-label">Depends On (comma-separated step IDs)</label>
                  <input
                    className="input mono"
                    value={step.dependsOnStepIds.join(",")}
                    onChange={(e) => {
                      const deps = e.target.value
                        .split(",")
                        .map((d) => d.trim())
                        .filter(Boolean);
                      setSteps((prev) =>
                        prev.map((s, i) =>
                          i === idx ? { ...s, dependsOnStepIds: deps } : s
                        )
                      );
                    }}
                  />
                </div>
              </div>
              {steps.length > 1 && (
                <div style={{ display: "flex", justifyContent: "flex-end" }}>
                  <button
                    type="button"
                    className="btn btn-danger btn-sm"
                    onClick={() => removeStep(idx)}
                  >
                    <Trash2 size={13} />
                    Remove Step
                  </button>
                </div>
              )}
            </div>
          ))}

          {validationResult && (
            <div
              style={{
                border: `1px solid ${
                  validationResult.valid ? "var(--ok-border)" : "var(--err-border)"
                }`,
                background: validationResult.valid
                  ? "var(--ok-soft)"
                  : "var(--err-soft)",
                borderRadius: "8px",
                padding: "0.75rem",
                fontSize: "0.84rem",
              }}
            >
              {validationResult.valid ? (
                <div>
                  <strong>Valid DAG</strong> · Waves:{" "}
                  {validationResult.waves
                    .map((w, i) => `Wave ${i + 1}: [${w.join(", ")}]`)
                    .join(" → ")}
                </div>
              ) : (
                <ul style={{ paddingLeft: "1.1rem" }}>
                  {validationResult.errors.map((err, i) => (
                    <li key={i}>
                      <strong>{err.code}:</strong> {err.message}
                    </li>
                  ))}
                </ul>
              )}
            </div>
          )}

          <div style={{ display: "flex", justifyContent: "space-between", gap: "0.6rem" }}>
            <button
              type="button"
              className="btn"
              onClick={() => void handleValidate()}
              disabled={validating}
            >
              <CheckCircle2 size={14} />
              {validating ? "Validating..." : "Validate DAG"}
            </button>
            <div style={{ display: "flex", gap: "0.5rem" }}>
              <button type="button" className="btn" onClick={() => setDesignerOpen(false)}>
                Cancel
              </button>
              <button type="submit" className="btn btn-primary" disabled={saving}>
                {saving ? "Saving..." : "Save Workflow"}
              </button>
            </div>
          </div>
        </form>
      </Modal>

      <Modal
        open={startTarget !== null}
        title={`Start Workflow: ${startTarget?.name || ""}`}
        onClose={() => setStartTarget(null)}
      >
        <form
          onSubmit={handleStartWorkflow}
          style={{ display: "flex", flexDirection: "column", gap: "0.9rem" }}
        >
          <div className="field">
            <label className="field-label" htmlFor="start-task-title">
              Task Title
            </label>
            <input
              id="start-task-title"
              className="input"
              value={taskTitle}
              onChange={(e) => setTaskTitle(e.target.value)}
              required
            />
          </div>
          <div className="field">
            <label className="field-label" htmlFor="start-task-desc">
              Task Description
            </label>
            <textarea
              id="start-task-desc"
              className="textarea"
              rows={3}
              value={taskDesc}
              onChange={(e) => setTaskDesc(e.target.value)}
            />
          </div>
          <div className="field">
            <label className="field-label" htmlFor="start-task-priority">
              Priority (1–10)
            </label>
            <input
              id="start-task-priority"
              type="number"
              min={1}
              max={10}
              className="input"
              value={taskPriority}
              onChange={(e) => setTaskPriority(Number(e.target.value))}
            />
          </div>
          <div style={{ display: "flex", justifyContent: "flex-end", gap: "0.6rem" }}>
            <button type="button" className="btn" onClick={() => setStartTarget(null)}>
              Cancel
            </button>
            <button type="submit" className="btn btn-primary" disabled={starting}>
              <Play size={14} />
              {starting ? "Dispatching..." : "Start Execution"}
            </button>
          </div>
        </form>
      </Modal>
    </>
  );
}
