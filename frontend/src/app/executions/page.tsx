"use client";

import React, { useCallback, useEffect, useRef, useState } from "react";
import { Radio, RefreshCw, StopCircle } from "lucide-react";

import {
  neurogridApi,
  type AgentExecution,
  type AgentFinding,
  type SubscriptionStatus,
  type Task,
} from "@/lib/graphql";
import {
  ConfirmDialog,
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
  StatusBadge,
} from "@/components/ui/Primitives";
import { useToast } from "@/components/ui/ToastProvider";

interface LiveEventItem {
  eventId: string;
  eventType: string;
  timestamp: string;
  source: string;
  payload: Record<string, unknown>;
}

export default function ExecutionsPage() {
  const { notify } = useToast();

  const [tasks, setTasks] = useState<Task[]>([]);
  const [selectedTaskId, setSelectedTaskId] = useState<string>("");
  const [executions, setExecutions] = useState<AgentExecution[]>([]);
  const [selectedExecution, setSelectedExecution] =
    useState<AgentExecution | null>(null);
  const [findings, setFindings] = useState<AgentFinding[]>([]);

  const [statusFilter, setStatusFilter] = useState("");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [subStatus, setSubStatus] = useState<SubscriptionStatus>("disconnected");
  const [subError, setSubError] = useState<string | null>(null);
  const [liveEvents, setLiveEvents] = useState<LiveEventItem[]>([]);
  const seenEventIdsRef = useRef<Set<string>>(new Set());

  const [confirmCancel, setConfirmCancel] = useState(false);

  const loadTasks = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await neurogridApi.listTasks(statusFilter || null, {
        offset: 0,
        limit: 50,
      });
      setTasks(res.items);

      let initialId = selectedTaskId;
      if (!initialId && typeof window !== "undefined") {
        const paramId = new URLSearchParams(window.location.search).get("taskId");
        if (paramId) initialId = paramId;
      }
      if (!initialId && res.items.length > 0) {
        initialId = res.items[0].id;
      }
      if (initialId) setSelectedTaskId(initialId);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load tasks.");
    } finally {
      setLoading(false);
    }
  }, [selectedTaskId, statusFilter]);

  const loadExecutions = useCallback(async (taskId: string) => {
    if (!taskId) {
      setExecutions([]);
      return;
    }
    try {
      const res = await neurogridApi.listTaskExecutions(taskId, {
        offset: 0,
        limit: 50,
      });
      setExecutions(res.items);
      if (res.items.length > 0) {
        setSelectedExecution((prev) =>
          prev && res.items.some((e) => e.id === prev.id) ? prev : res.items[0]
        );
      } else {
        setSelectedExecution(null);
      }
    } catch (err) {
      setError(
        err instanceof Error ? err.message : "Failed to load task executions."
      );
    }
  }, []);

  useEffect(() => {
    void loadTasks();
  }, [loadTasks]);

  useEffect(() => {
    if (selectedTaskId) {
      void loadExecutions(selectedTaskId);
    }
  }, [selectedTaskId, loadExecutions]);

  useEffect(() => {
    if (!selectedExecution) {
      setFindings([]);
      return;
    }
    neurogridApi
      .getExecutionFindings(selectedExecution.id)
      .then(setFindings)
      .catch(() => setFindings([]));
  }, [selectedExecution]);

  const selectedExecId = selectedExecution?.id || "";

  // Real-time GraphQL subscriptions (taskUpdates + executionUpdates)
  useEffect(() => {
    if (!selectedTaskId) return;
    seenEventIdsRef.current.clear();
    setLiveEvents([]);
    setSubError(null);

    const pushEvent = (evt: LiveEventItem) => {
      if (seenEventIdsRef.current.has(evt.eventId)) return;
      seenEventIdsRef.current.add(evt.eventId);
      setLiveEvents((prev) => [evt, ...prev].slice(0, 25));
      void loadExecutions(selectedTaskId);
    };

    const unsubTask = neurogridApi.subscribeTaskUpdates(selectedTaskId, {
      onData: ({ taskUpdates }) => pushEvent(taskUpdates),
      onStatusChange: (status, detail) => {
        setSubStatus(status);
        if (detail) setSubError(detail);
      },
    });

    const unsubExec = selectedExecId
      ? neurogridApi.subscribeExecutionUpdates(selectedExecId, {
          onData: ({ executionUpdates }) => pushEvent(executionUpdates),
        })
      : undefined;

    return () => {
      unsubTask();
      if (unsubExec) unsubExec();
    };
  }, [selectedTaskId, selectedExecId, loadExecutions]);

  const selectedTask = tasks.find((t) => t.id === selectedTaskId) || null;

  const handleCancelTask = async () => {
    if (!selectedTaskId) return;
    try {
      const res = await neurogridApi.cancelTask(selectedTaskId);
      if (!res.success) {
        notify("error", res.error?.message || res.message);
        return;
      }
      notify("success", res.message);
      await loadTasks();
      await loadExecutions(selectedTaskId);
    } catch (err) {
      notify("error", err instanceof Error ? err.message : "Failed to cancel task.");
    } finally {
      setConfirmCancel(false);
    }
  };

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">Execution Monitor</h1>
          <p className="page-subtitle">
            Inspect task executions, correlation IDs, and best-effort Redis Pub/Sub
            real-time updates.
          </p>
        </div>
        <div style={{ display: "flex", gap: "0.5rem", alignItems: "center" }}>
          <StatusBadge status={subStatus} />
          <button
            type="button"
            className="btn"
            onClick={() => {
              void loadTasks();
              if (selectedTaskId) void loadExecutions(selectedTaskId);
            }}
          >
            <RefreshCw size={15} />
            Refresh
          </button>
        </div>
      </div>

      {error && <ErrorBanner message={error} onRetry={() => void loadTasks()} />}

      <section className="card">
        <div
          style={{
            display: "flex",
            gap: "0.75rem",
            flexWrap: "wrap",
            alignItems: "center",
            justifyContent: "space-between",
          }}
        >
          <div style={{ display: "flex", gap: "0.75rem", flexWrap: "wrap", flex: 1 }}>
            <select
              className="select"
              style={{ maxWidth: "360px" }}
              value={selectedTaskId}
              onChange={(e) => setSelectedTaskId(e.target.value)}
              aria-label="Select task"
            >
              <option value="">Select a task...</option>
              {tasks.map((t) => (
                <option key={t.id} value={t.id}>
                  {t.title} ({t.status})
                </option>
              ))}
            </select>
            <select
              className="select"
              style={{ width: "auto" }}
              value={statusFilter}
              onChange={(e) => setStatusFilter(e.target.value)}
              aria-label="Filter tasks by status"
            >
              <option value="">All Task Statuses</option>
              <option value="pending">Pending</option>
              <option value="running">Running</option>
              <option value="completed">Completed</option>
              <option value="failed">Failed</option>
              <option value="cancelled">Cancelled</option>
            </select>
          </div>

          {selectedTask &&
            ["pending", "queued", "running"].includes(selectedTask.status) && (
              <button
                type="button"
                className="btn btn-danger btn-sm"
                onClick={() => setConfirmCancel(true)}
              >
                <StopCircle size={14} />
                Cancel Task
              </button>
            )}
        </div>

        {loading ? (
          <LoadingSkeleton rows={4} />
        ) : executions.length === 0 ? (
          <EmptyState
            title="No executions for selected task"
            description="Select a task above or start a workflow to monitor agent executions."
          />
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Execution ID</th>
                  <th>Step</th>
                  <th>Agent ID</th>
                  <th>Status</th>
                  <th>Created</th>
                  <th>Error</th>
                </tr>
              </thead>
              <tbody>
                {executions.map((ex) => {
                  const stepId =
                    typeof ex.inputData?.step_id === "string"
                      ? ex.inputData.step_id
                      : "-";
                  const isSelected = selectedExecution?.id === ex.id;
                  return (
                    <tr
                      key={ex.id}
                      onClick={() => setSelectedExecution(ex)}
                      style={{
                        cursor: "pointer",
                        background: isSelected ? "var(--surface-hover)" : undefined,
                      }}
                    >
                      <td className="mono" style={{ fontSize: "0.78rem" }}>
                        {ex.id.slice(0, 8)}...
                      </td>
                      <td className="mono">{stepId}</td>
                      <td className="mono" style={{ fontSize: "0.78rem" }}>
                        {ex.agentId.slice(0, 8)}...
                      </td>
                      <td>
                        <StatusBadge status={ex.status} />
                      </td>
                      <td style={{ fontSize: "0.8rem", color: "var(--text-muted)" }}>
                        {new Date(ex.createdAt).toLocaleString()}
                      </td>
                      <td style={{ color: "var(--err)", fontSize: "0.8rem" }}>
                        {ex.errorMessage || "-"}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <div className="grid-2">
        <section className="card">
          <h2 className="card-title">Execution Detail</h2>
          {!selectedExecution ? (
            <EmptyState
              title="No execution selected"
              description="Click an execution row above to inspect inputs, outputs, and findings."
            />
          ) : (
            <div style={{ display: "flex", flexDirection: "column", gap: "0.75rem" }}>
              <div style={{ display: "flex", justifyContent: "space-between" }}>
                <span className="mono" style={{ fontSize: "0.78rem" }}>
                  {selectedExecution.id}
                </span>
                <StatusBadge status={selectedExecution.status} />
              </div>
              <div>
                <div className="stat-label">Input Data (Redacted)</div>
                <pre
                  style={{
                    background: "var(--bg)",
                    padding: "0.65rem",
                    borderRadius: "8px",
                    fontSize: "0.78rem",
                    overflowX: "auto",
                  }}
                >
                  {JSON.stringify(selectedExecution.inputData, null, 2)}
                </pre>
              </div>
              {selectedExecution.outputData && (
                <div>
                  <div className="stat-label">Output Data (Redacted)</div>
                  <pre
                    style={{
                      background: "var(--bg)",
                      padding: "0.65rem",
                      borderRadius: "8px",
                      fontSize: "0.78rem",
                      overflowX: "auto",
                    }}
                  >
                    {JSON.stringify(selectedExecution.outputData, null, 2)}
                  </pre>
                </div>
              )}
              <div>
                <div className="stat-label">
                  Recorded Findings ({findings.length})
                </div>
                {findings.length === 0 ? (
                  <p style={{ fontSize: "0.82rem", color: "var(--text-muted)" }}>
                    No findings recorded on this execution.
                  </p>
                ) : (
                  findings.map((f) => (
                    <div
                      key={f.findingId}
                      style={{
                        border: "1px solid var(--border)",
                        borderRadius: "8px",
                        padding: "0.6rem",
                        marginTop: "0.4rem",
                        fontSize: "0.84rem",
                      }}
                    >
                      {f.conclusion}
                    </div>
                  ))
                )}
              </div>
            </div>
          )}
        </section>

        <section className="card">
          <div className="card-header">
            <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
              <Radio size={16} />
              <h2 className="card-title">Real-Time Subscription Stream</h2>
            </div>
            <StatusBadge status={subStatus} />
          </div>
          {subError && (
            <p style={{ fontSize: "0.8rem", color: "var(--warn)" }}>
              Subscription note: {subError} (Redis Pub/Sub is best-effort; Kafka +
              Neon remain authoritative.)
            </p>
          )}
          {liveEvents.length === 0 ? (
            <EmptyState
              title="No live events received"
              description="When Redis Pub/Sub is connected and events fire for this task, they will stream here."
            />
          ) : (
            <div style={{ display: "flex", flexDirection: "column", gap: "0.5rem" }}>
              {liveEvents.map((ev) => (
                <div
                  key={ev.eventId}
                  style={{
                    border: "1px solid var(--border)",
                    borderRadius: "8px",
                    padding: "0.6rem",
                    fontSize: "0.8rem",
                  }}
                >
                  <div style={{ display: "flex", justifyContent: "space-between" }}>
                    <strong>{ev.eventType}</strong>
                    <span style={{ color: "var(--text-muted)" }}>
                      {new Date(ev.timestamp).toLocaleTimeString()}
                    </span>
                  </div>
                  <div className="mono" style={{ fontSize: "0.75rem", marginTop: "0.2rem" }}>
                    {JSON.stringify(ev.payload)}
                  </div>
                </div>
              ))}
            </div>
          )}
        </section>
      </div>

      <ConfirmDialog
        open={confirmCancel}
        title="Cancel Task"
        message="Cancel this task and all pending or running agent executions?"
        confirmLabel="Cancel Task"
        danger
        onConfirm={() => void handleCancelTask()}
        onCancel={() => setConfirmCancel(false)}
      />
    </>
  );
}
