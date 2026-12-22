"use client";

import React, { useCallback, useEffect, useState } from "react";
import { Printer } from "lucide-react";

import {
  neurogridApi,
  type AgentExecution,
  type AgentFinding,
  type CollaborationSummary,
  type Task,
} from "@/lib/graphql";
import {
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
  StatusBadge,
} from "@/components/ui/Primitives";

export default function ReportsPage() {
  const [tasks, setTasks] = useState<Task[]>([]);
  const [selectedTaskId, setSelectedTaskId] = useState("");
  const [executions, setExecutions] = useState<AgentExecution[]>([]);
  const [findings, setFindings] = useState<AgentFinding[]>([]);
  const [summary, setSummary] = useState<CollaborationSummary | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const loadTasks = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await neurogridApi.listTasks(null, { offset: 0, limit: 50 });
      setTasks(res.items);
      if (!selectedTaskId && res.items.length > 0) {
        setSelectedTaskId(res.items[0].id);
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load tasks for report.");
    } finally {
      setLoading(false);
    }
  }, [selectedTaskId]);

  useEffect(() => {
    void loadTasks();
  }, [loadTasks]);

  useEffect(() => {
    if (!selectedTaskId) return;
    Promise.all([
      neurogridApi.listTaskExecutions(selectedTaskId, { offset: 0, limit: 50 }),
      neurogridApi.getCollaborationSummary(selectedTaskId),
    ])
      .then(async ([execRes, sumRes]) => {
        setExecutions(execRes.items);
        setSummary(sumRes);
        const allFindings = await Promise.all(
          execRes.items.map((ex) =>
            neurogridApi.getExecutionFindings(ex.id).catch(() => [] as AgentFinding[])
          )
        );
        setFindings(allFindings.flat());
      })
      .catch(() => undefined);
  }, [selectedTaskId]);

  const selectedTask = tasks.find((t) => t.id === selectedTaskId) || null;

  return (
    <>
      <div className="page-header no-print">
        <div>
          <h1 className="page-title">Execution & Evidence Reports</h1>
          <p className="page-subtitle">
            Print-ready summary built strictly from recorded GraphQL task,
            execution, finding, and collaboration data.
          </p>
        </div>
        <button
          type="button"
          className="btn btn-primary"
          onClick={() => window.print()}
          disabled={!selectedTask}
        >
          <Printer size={15} />
          Print Report
        </button>
      </div>

      {error && <ErrorBanner message={error} onRetry={() => void loadTasks()} />}

      <section className="card no-print">
        <div className="field">
          <label className="field-label" htmlFor="report-task">
            Select Task
          </label>
          <select
            id="report-task"
            className="select"
            value={selectedTaskId}
            onChange={(e) => setSelectedTaskId(e.target.value)}
          >
            <option value="">Select task...</option>
            {tasks.map((t) => (
              <option key={t.id} value={t.id}>
                {t.title} ({t.status})
              </option>
            ))}
          </select>
        </div>
      </section>

      {loading ? (
        <div className="card">
          <LoadingSkeleton rows={5} />
        </div>
      ) : !selectedTask ? (
        <EmptyState
          title="No task selected"
          description="Select a task to generate its factual execution and evidence report."
        />
      ) : (
        <article className="card" style={{ gap: "1.25rem" }}>
          <div className="card-header">
            <div>
              <h2>{selectedTask.title}</h2>
              <div className="mono" style={{ fontSize: "0.78rem", color: "var(--text-muted)" }}>
                Task ID: {selectedTask.id}
              </div>
            </div>
            <StatusBadge status={selectedTask.status} />
          </div>

          {selectedTask.description && <p>{selectedTask.description}</p>}

          <div>
            <h3 className="card-title" style={{ marginBottom: "0.5rem" }}>
              Execution Outcomes ({executions.length})
            </h3>
            {executions.length === 0 ? (
              <p style={{ color: "var(--text-muted)" }}>No executions recorded.</p>
            ) : (
              <ul style={{ paddingLeft: "1.25rem", display: "flex", flexDirection: "column", gap: "0.35rem" }}>
                {executions.map((ex) => (
                  <li key={ex.id}>
                    <span className="mono">{ex.id.slice(0, 8)}...</span> —{" "}
                    <strong>{ex.status}</strong>
                    {ex.errorMessage ? ` (${ex.errorMessage})` : ""}
                  </li>
                ))}
              </ul>
            )}
          </div>

          <div>
            <h3 className="card-title" style={{ marginBottom: "0.5rem" }}>
              Findings, Limitations & Unverified Claims ({findings.length})
            </h3>
            {findings.length === 0 ? (
              <p style={{ color: "var(--text-muted)" }}>No findings recorded.</p>
            ) : (
              findings.map((f) => (
                <div
                  key={f.findingId}
                  style={{
                    borderTop: "1px solid var(--border-subtle)",
                    paddingTop: "0.65rem",
                    marginTop: "0.65rem",
                  }}
                >
                  <div style={{ fontWeight: 600 }}>{f.conclusion}</div>
                  {f.limitations.length > 0 && (
                    <div style={{ fontSize: "0.84rem", color: "var(--warn)" }}>
                      Limitations: {f.limitations.join("; ")}
                    </div>
                  )}
                  {f.uncertainty && (
                    <div style={{ fontSize: "0.84rem", color: "var(--text-muted)" }}>
                      Uncertainty: {f.uncertainty}
                    </div>
                  )}
                </div>
              ))
            )}
          </div>

          {summary && (
            <div>
              <h3 className="card-title" style={{ marginBottom: "0.4rem" }}>
                Collaboration Outcome
              </h3>
              <div style={{ display: "flex", alignItems: "center", gap: "0.6rem" }}>
                <StatusBadge status={summary.status} />
                <span>
                  {summary.totalFindings} findings · {summary.totalReviews} reviews ·{" "}
                  {summary.totalRevisions} revisions
                </span>
              </div>
              {summary.incompleteReason && (
                <p style={{ color: "var(--warn)", marginTop: "0.35rem" }}>
                  Incomplete reason: {summary.incompleteReason}
                </p>
              )}
            </div>
          )}
        </article>
      )}
    </>
  );
}
