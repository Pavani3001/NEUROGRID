"use client";

import React, { useCallback, useEffect, useState } from "react";
import Link from "next/link";
import { Activity, Bot, GitBranch, HeartPulse, RefreshCw } from "lucide-react";

import {
  neurogridApi,
  type Agent,
  type AgentExecution,
  type HealthStatus,
  type Task,
  type Workflow,
} from "@/lib/graphql";
import {
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
  StatusBadge,
} from "@/components/ui/Primitives";

export default function OverviewPage() {
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [agents, setAgents] = useState<Agent[]>([]);
  const [totalAgents, setTotalAgents] = useState(0);
  const [workflows, setWorkflows] = useState<Workflow[]>([]);
  const [totalWorkflows, setTotalWorkflows] = useState(0);
  const [tasks, setTasks] = useState<Task[]>([]);
  const [totalTasks, setTotalTasks] = useState(0);
  const [executions, setExecutions] = useState<AgentExecution[]>([]);
  const [health, setHealth] = useState<HealthStatus | null>(null);

  const loadDashboard = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [agentsRes, workflowsRes, tasksRes, healthRes] = await Promise.all([
        neurogridApi.listAgents(false, { offset: 0, limit: 50 }),
        neurogridApi.listWorkflows(null, { offset: 0, limit: 50 }),
        neurogridApi.listTasks(null, { offset: 0, limit: 20 }),
        neurogridApi.getSystemHealth(),
      ]);
      setAgents(agentsRes.items);
      setTotalAgents(agentsRes.pageInfo.totalCount);
      setWorkflows(workflowsRes.items);
      setTotalWorkflows(workflowsRes.pageInfo.totalCount);
      setTasks(tasksRes.items);
      setTotalTasks(tasksRes.pageInfo.totalCount);
      setHealth(healthRes);

      if (tasksRes.items.length > 0) {
        const execLists = await Promise.all(
          tasksRes.items.slice(0, 5).map((t) =>
            neurogridApi
              .listTaskExecutions(t.id, { offset: 0, limit: 50 })
              .then((r) => r.items)
              .catch(() => [] as AgentExecution[])
          )
        );
        setExecutions(execLists.flat());
      } else {
        setExecutions([]);
      }
    } catch (err) {
      setError(
        err instanceof Error ? err.message : "Failed to load NEUROGRID overview."
      );
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadDashboard();
  }, [loadDashboard]);

  const enabledAgents = agents.filter((a) => a.isActive).length;
  const runningExecs = executions.filter((e) => e.status === "running").length;
  const completedExecs = executions.filter((e) => e.status === "completed").length;
  const failedExecs = executions.filter((e) => e.status === "failed").length;

  const execChartData = [
    { label: "Running", count: runningExecs, color: "var(--info)" },
    { label: "Completed", count: completedExecs, color: "var(--ok)" },
    { label: "Failed", count: failedExecs, color: "var(--err)" },
    {
      label: "Pending/Other",
      count: Math.max(0, executions.length - runningExecs - completedExecs - failedExecs),
      color: "var(--warn)",
    },
  ];
  const maxChartCount = Math.max(1, ...execChartData.map((d) => d.count));

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">Operations Overview</h1>
          <p className="page-subtitle">
            Live multi-agent platform telemetry from the NEUROGRID GraphQL API.
          </p>
        </div>
        <button
          type="button"
          className="btn"
          onClick={() => void loadDashboard()}
          disabled={loading}
        >
          <RefreshCw size={15} />
          Refresh
        </button>
      </div>

      {error && <ErrorBanner message={error} onRetry={() => void loadDashboard()} />}

      {loading ? (
        <div className="card">
          <LoadingSkeleton rows={5} />
        </div>
      ) : (
        <>
          <div className="grid-kpi">
            <div className="card">
              <div className="stat-label">Total Agents</div>
              <div className="stat-value">{totalAgents}</div>
              <div style={{ fontSize: "0.8rem", color: "var(--text-muted)" }}>
                {enabledAgents} enabled
              </div>
            </div>
            <div className="card">
              <div className="stat-label">Workflows</div>
              <div className="stat-value">{totalWorkflows}</div>
              <div style={{ fontSize: "0.8rem", color: "var(--text-muted)" }}>
                {workflows.filter((w) => w.status === "active").length} active
              </div>
            </div>
            <div className="card">
              <div className="stat-label">Tasks</div>
              <div className="stat-value">{totalTasks}</div>
              <div style={{ fontSize: "0.8rem", color: "var(--text-muted)" }}>
                {tasks.filter((t) => t.status === "running").length} running
              </div>
            </div>
            <div className="card">
              <div className="stat-label">Running Executions</div>
              <div className="stat-value">{runningExecs}</div>
              <div style={{ fontSize: "0.8rem", color: "var(--text-muted)" }}>
                {completedExecs} completed · {failedExecs} failed
              </div>
            </div>
          </div>

          <div className="grid-2">
            <section className="card">
              <div className="card-header">
                <h2 className="card-title">Execution Status Distribution</h2>
                <Link href="/executions" className="btn btn-sm">
                  <Activity size={14} />
                  Monitor
                </Link>
              </div>
              {executions.length === 0 ? (
                <EmptyState
                  title="No executions recorded"
                  description="Start a workflow to see live execution status distribution."
                />
              ) : (
                <svg
                  viewBox="0 0 400 140"
                  width="100%"
                  height="140"
                  role="img"
                  aria-label="Execution status distribution chart"
                >
                  {execChartData.map((item, idx) => {
                    const y = 14 + idx * 30;
                    const barWidth = Math.round((item.count / maxChartCount) * 230);
                    return (
                      <g key={item.label}>
                        <text
                          x="0"
                          y={y + 14}
                          fill="var(--text-muted)"
                          fontSize="12"
                        >
                          {item.label}
                        </text>
                        <rect
                          x="110"
                          y={y}
                          width={Math.max(barWidth, item.count > 0 ? 6 : 0)}
                          height="18"
                          rx="4"
                          fill={item.color}
                        />
                        <text
                          x={118 + Math.max(barWidth, item.count > 0 ? 6 : 0)}
                          y={y + 14}
                          fill="var(--text)"
                          fontSize="12"
                          fontWeight="600"
                        >
                          {item.count}
                        </text>
                      </g>
                    );
                  })}
                </svg>
              )}
            </section>

            <section className="card">
              <div className="card-header">
                <h2 className="card-title">System Health</h2>
                <Link href="/health" className="btn btn-sm">
                  <HeartPulse size={14} />
                  Details
                </Link>
              </div>
              {!health ? (
                <EmptyState
                  title="Health status unavailable"
                  description="Connect to the GraphQL API to inspect infrastructure readiness."
                />
              ) : (
                <div style={{ display: "flex", flexDirection: "column", gap: "0.55rem" }}>
                  {health.integrations.map((integ) => (
                    <div
                      key={integ.name}
                      style={{
                        display: "flex",
                        alignItems: "center",
                        justifyContent: "space-between",
                        padding: "0.45rem 0",
                        borderBottom: "1px solid var(--border-subtle)",
                      }}
                    >
                      <span style={{ textTransform: "capitalize", fontWeight: 500 }}>
                        {integ.name}
                      </span>
                      <div style={{ display: "flex", alignItems: "center", gap: "0.6rem" }}>
                        {typeof integ.latencyMs === "number" && (
                          <span className="mono" style={{ fontSize: "0.75rem", color: "var(--text-muted)" }}>
                            {integ.latencyMs.toFixed(1)} ms
                          </span>
                        )}
                        <StatusBadge status={integ.status} />
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </section>
          </div>

          <div className="grid-2">
            <section className="card">
              <div className="card-header">
                <h2 className="card-title">Recent Tasks</h2>
                <Link href="/workflows" className="btn btn-sm">
                  <GitBranch size={14} />
                  Workflows
                </Link>
              </div>
              {tasks.length === 0 ? (
                <EmptyState
                  title="No tasks yet"
                  description="Create and start a workflow to queue your first multi-agent task."
                />
              ) : (
                <div className="table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Title</th>
                        <th>Status</th>
                        <th>Priority</th>
                        <th>Created</th>
                      </tr>
                    </thead>
                    <tbody>
                      {tasks.slice(0, 6).map((task) => (
                        <tr key={task.id}>
                          <td>
                            <Link
                              href={`/executions?taskId=${task.id}`}
                              style={{ color: "var(--accent)", fontWeight: 500 }}
                            >
                              {task.title}
                            </Link>
                          </td>
                          <td>
                            <StatusBadge status={task.status} />
                          </td>
                          <td>{task.priority}</td>
                          <td style={{ color: "var(--text-muted)" }}>
                            {new Date(task.createdAt).toLocaleString()}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>

            <section className="card">
              <div className="card-header">
                <h2 className="card-title">Registered Agents</h2>
                <Link href="/agents" className="btn btn-sm">
                  <Bot size={14} />
                  Manage Agents
                </Link>
              </div>
              {agents.length === 0 ? (
                <EmptyState
                  title="No agents configured"
                  description="Register specialized AI agents to assign them to workflow steps."
                />
              ) : (
                <div className="table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Name</th>
                        <th>Role</th>
                        <th>Model</th>
                        <th>Status</th>
                      </tr>
                    </thead>
                    <tbody>
                      {agents.slice(0, 6).map((agent) => (
                        <tr key={agent.id}>
                          <td style={{ fontWeight: 500 }}>{agent.name}</td>
                          <td>{agent.role}</td>
                          <td className="mono" style={{ fontSize: "0.78rem" }}>
                            {agent.modelProvider}/{agent.modelName}
                          </td>
                          <td>
                            <StatusBadge
                              status={agent.isActive ? "enabled" : "disabled"}
                            />
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>
          </div>
        </>
      )}
    </>
  );
}
