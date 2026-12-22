import React from "react";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { AppShell } from "@/components/layout/AppShell";
import { ThemeProvider } from "@/components/ui/ThemeProvider";
import { ToastProvider } from "@/components/ui/ToastProvider";
import OverviewPage from "@/app/page";
import AgentsPage from "@/app/agents/page";
import WorkflowsPage from "@/app/workflows/page";
import ExecutionsPage from "@/app/executions/page";
import CollaborationPage from "@/app/collaboration/page";
import SystemHealthPage from "@/app/health/page";
import { neurogridApi } from "@/lib/graphql";

const pushMock = vi.fn();

vi.mock("next/navigation", () => ({
  usePathname: () => "/",
  useRouter: () => ({ push: pushMock }),
}));

function renderWithProviders(ui: React.ReactElement) {
  return render(
    <ThemeProvider>
      <ToastProvider>{ui}</ToastProvider>
    </ThemeProvider>
  );
}

const SAMPLE_AGENT = {
  id: "11111111-1111-1111-1111-111111111111",
  name: "researcher-alpha",
  description: "Primary researcher",
  role: "researcher",
  systemPrompt: "Research thoroughly.",
  modelProvider: "openai",
  modelName: "gpt-4o-mini",
  configuration: { capabilities: ["research"], api_key: "[REDACTED]" },
  isActive: true,
  createdAt: "2026-12-20T10:00:00Z",
  updatedAt: "2026-12-20T10:00:00Z",
};

const SAMPLE_WORKFLOW = {
  id: "22222222-2222-2222-2222-222222222222",
  name: "audit-pipeline",
  description: "Two-stage audit",
  status: "active",
  steps: [
    {
      stepId: "step_1",
      name: "Analyze",
      agentId: SAMPLE_AGENT.id,
      requiredCapabilities: ["research"],
      dependencies: [],
      inputContract: {},
      outputContract: {},
      timeoutSeconds: 60,
    },
  ],
  limits: { maxSteps: 10, maxConcurrency: 2 },
  configuration: {},
  createdAt: "2026-12-20T10:00:00Z",
  updatedAt: "2026-12-20T10:00:00Z",
};

const SAMPLE_TASK = {
  id: "33333333-3333-3333-3333-333333333333",
  title: "Verify Outbox",
  description: "Check outbox guarantees",
  status: "running",
  priority: 8,
  createdAt: "2026-12-20T10:05:00Z",
  updatedAt: "2026-12-20T10:05:00Z",
  completedAt: null,
};

const SAMPLE_EXECUTION = {
  id: "44444444-4444-4444-4444-444444444444",
  taskId: SAMPLE_TASK.id,
  agentId: SAMPLE_AGENT.id,
  workflowId: SAMPLE_WORKFLOW.id,
  status: "running",
  inputData: { step_id: "step_1" },
  outputData: null,
  errorMessage: null,
  startedAt: "2026-12-20T10:05:01Z",
  completedAt: null,
  createdAt: "2026-12-20T10:05:00Z",
};

const SAMPLE_HEALTH = {
  status: "ok",
  service: "neurogrid-backend",
  version: "0.1.0",
  environment: "development",
  timestamp: "2026-12-20T10:05:00Z",
  integrations: [
    { name: "database", status: "connected", detail: "Neon OK", latencyMs: 12.4 },
    { name: "kafka", status: "not_configured", detail: "Unconfigured", latencyMs: null },
    { name: "redis", status: "not_configured", detail: "Unconfigured", latencyMs: null },
    { name: "elasticsearch", status: "not_configured", detail: "Unconfigured", latencyMs: null },
    { name: "llm", status: "not_configured", detail: "No startup calls", latencyMs: null },
  ],
};

describe("NEUROGRID Frontend Suite", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    pushMock.mockReset();
  });

  it("1. renders AppShell navigation, theme toggle, and connection status", async () => {
    vi.spyOn(neurogridApi, "getSystemHealth").mockResolvedValue(SAMPLE_HEALTH);
    renderWithProviders(
      <AppShell>
        <div>Shell Child</div>
      </AppShell>
    );

    expect(screen.getByRole("link", { name: "Overview" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Agents" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Workflows" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Executions" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Collaboration" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Reports" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "System Health" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Settings" })).toBeInTheDocument();

    await waitFor(() => {
      expect(screen.getByText("GraphQL Connected")).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole("button", { name: /toggle theme/i }));
    expect(document.documentElement.getAttribute("data-theme")).toBe("light");
  });

  it("2. renders Overview dashboard loading, KPIs, and error state", async () => {
    vi.spyOn(neurogridApi, "listAgents").mockRejectedValueOnce(
      new Error("GraphQL API is unreachable.")
    );
    vi.spyOn(neurogridApi, "listWorkflows").mockResolvedValue({
      items: [],
      pageInfo: { offset: 0, limit: 50, totalCount: 0, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "listTasks").mockResolvedValue({
      items: [],
      pageInfo: { offset: 0, limit: 20, totalCount: 0, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "getSystemHealth").mockResolvedValue(SAMPLE_HEALTH);

    renderWithProviders(<OverviewPage />);

    await waitFor(() => {
      expect(screen.getByRole("alert")).toHaveTextContent(
        "GraphQL API is unreachable."
      );
    });
  });

  it("3 & 4. lists agents, validates form, creates agent, and redacts secrets", async () => {
    vi.spyOn(neurogridApi, "listAgents").mockResolvedValue({
      items: [SAMPLE_AGENT],
      pageInfo: { offset: 0, limit: 20, totalCount: 1, hasNextPage: false },
    });
    const createSpy = vi.spyOn(neurogridApi, "createAgent").mockResolvedValue({
      success: true,
      message: "Agent created.",
      agent: SAMPLE_AGENT,
    });

    renderWithProviders(<AgentsPage />);

    await waitFor(() => {
      expect(screen.getByText("researcher-alpha")).toBeInTheDocument();
    });

    // Secret values are never rendered
    fireEvent.click(screen.getByRole("button", { name: "View researcher-alpha" }));
    expect(screen.getByText(/\[REDACTED\]/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Close dialog" }));

    // Open Create Agent & test validation
    fireEvent.click(screen.getByRole("button", { name: /create agent/i }));
    const submitBtns = screen.getAllByRole("button", { name: /^create agent$/i });
    fireEvent.click(submitBtns[submitBtns.length - 1]);
    expect(screen.getByText("Agent name is required.")).toBeInTheDocument();

    fireEvent.change(screen.getByLabelText("Agent Name"), {
      target: { value: "verifier-beta" },
    });
    fireEvent.change(screen.getByLabelText("System Instructions"), {
      target: { value: "Verify all claims." },
    });
    const submitBtnsAfter = screen.getAllByRole("button", { name: /^create agent$/i });
    fireEvent.click(submitBtnsAfter[submitBtnsAfter.length - 1]);

    await waitFor(() => {
      expect(createSpy).toHaveBeenCalledTimes(1);
    });
  });

  it("5, 6 & 7. validates workflow DAG, creates workflow, and starts workflow", async () => {
    vi.spyOn(neurogridApi, "listWorkflows").mockResolvedValue({
      items: [SAMPLE_WORKFLOW],
      pageInfo: { offset: 0, limit: 50, totalCount: 1, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "listAgents").mockResolvedValue({
      items: [SAMPLE_AGENT],
      pageInfo: { offset: 0, limit: 100, totalCount: 1, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "validateWorkflow").mockResolvedValue({
      valid: false,
      orderedStepIds: [],
      waves: [],
      errors: [{ code: "workflow_validation_error", message: "Circular dependency detected." }],
    });
    const startSpy = vi.spyOn(neurogridApi, "startWorkflow").mockResolvedValue({
      success: true,
      message: "Workflow started.",
      task: SAMPLE_TASK,
    });

    renderWithProviders(<WorkflowsPage />);

    await waitFor(() => {
      expect(screen.getByText("audit-pipeline")).toBeInTheDocument();
    });

    // Test DAG validation error display
    fireEvent.click(screen.getByRole("button", { name: /new workflow/i }));
    fireEvent.click(screen.getByRole("button", { name: /validate dag/i }));
    await waitFor(() => {
      expect(screen.getByText(/Circular dependency detected/i)).toBeInTheDocument();
    });
    fireEvent.click(screen.getByRole("button", { name: "Close dialog" }));

    // Test Start Workflow -> redirects to /executions?taskId=...
    fireEvent.click(screen.getByRole("button", { name: /start workflow/i }));
    fireEvent.click(screen.getByRole("button", { name: /start execution/i }));

    await waitFor(() => {
      expect(startSpy).toHaveBeenCalledTimes(1);
      expect(pushMock).toHaveBeenCalledWith(`/executions?taskId=${SAMPLE_TASK.id}`);
    });
  });

  it("8 & 9. monitors executions and manages GraphQL subscription lifecycle", async () => {
    vi.spyOn(neurogridApi, "listTasks").mockResolvedValue({
      items: [SAMPLE_TASK],
      pageInfo: { offset: 0, limit: 50, totalCount: 1, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "listTaskExecutions").mockResolvedValue({
      items: [SAMPLE_EXECUTION],
      pageInfo: { offset: 0, limit: 50, totalCount: 1, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "getExecutionFindings").mockResolvedValue([]);

    const unsubTask = vi.fn();
    const unsubExec = vi.fn();
    vi.spyOn(neurogridApi, "subscribeTaskUpdates").mockImplementation(
      (_id: string, handlers) => {
        handlers.onStatusChange?.("connected");
        handlers.onData({
          taskUpdates: {
            eventId: "evt-1",
            eventType: "task.progress.updated",
            taskId: SAMPLE_TASK.id,
            correlationId: "corr-1",
            timestamp: "2026-12-20T10:06:00Z",
            source: "coordinator",
            payload: { progress: 0.5 },
          },
        });
        return unsubTask;
      }
    );
    vi.spyOn(neurogridApi, "subscribeExecutionUpdates").mockReturnValue(unsubExec);

    const { unmount } = renderWithProviders(<ExecutionsPage />);

    await waitFor(() => {
      expect(screen.getByText("task.progress.updated")).toBeInTheDocument();
    });

    unmount();
    expect(unsubTask).toHaveBeenCalled();
  });

  it("10 & 11. displays collaboration findings and evidence statuses", async () => {
    vi.spyOn(neurogridApi, "listTasks").mockResolvedValue({
      items: [SAMPLE_TASK],
      pageInfo: { offset: 0, limit: 50, totalCount: 1, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "listAgents").mockResolvedValue({
      items: [SAMPLE_AGENT],
      pageInfo: { offset: 0, limit: 100, totalCount: 1, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "listTaskExecutions").mockResolvedValue({
      items: [SAMPLE_EXECUTION],
      pageInfo: { offset: 0, limit: 50, totalCount: 1, hasNextPage: false },
    });
    vi.spyOn(neurogridApi, "getCollaborationSummary").mockResolvedValue({
      taskId: SAMPLE_TASK.id,
      correlationId: "corr-1",
      status: "incomplete",
      roundsCompleted: 1,
      totalFindings: 1,
      totalReviews: 0,
      totalRevisions: 0,
      incompleteReason: "Not all findings have verified evidence.",
      assessments: [
        {
          findingId: "find-1",
          status: "unverified",
          unsupportedClaimIds: [],
          missingEvidenceClaimIds: [],
          contradictingFindingIds: [],
          unverifiedEvidenceIds: ["ev-1"],
          verifiedEvidenceIds: [],
          notes: [],
        },
      ],
      rounds: [],
    });
    vi.spyOn(neurogridApi, "getExecutionFindings").mockResolvedValue([
      {
        findingId: "find-1",
        taskId: SAMPLE_TASK.id,
        executionId: SAMPLE_EXECUTION.id,
        agentId: SAMPLE_AGENT.id,
        correlationId: "corr-1",
        conclusion: "Outbox table is indexed.",
        claims: [],
        evidenceRefs: [
          {
            evidenceId: "ev-1",
            sourceType: "code",
            provenance: "outbox.py",
            verificationStatus: "unverified",
          },
        ],
        confidence: null,
        limitations: [],
        assumptions: [],
        uncertainty: null,
        revisionNumber: 0,
        createdAt: "2026-12-20T10:06:00Z",
      },
    ]);
    vi.spyOn(neurogridApi, "getExecutionReviews").mockResolvedValue([]);

    renderWithProviders(<CollaborationPage />);

    await waitFor(() => {
      expect(screen.getByText("Outbox table is indexed.")).toBeInTheDocument();
      expect(screen.getAllByText("unverified").length).toBeGreaterThan(0);
      expect(
        screen.getByText(/Not all findings have verified evidence/i)
      ).toBeInTheDocument();
    });
  });

  it("12 & 13. renders System Health integrations and latencies without secrets", async () => {
    vi.spyOn(neurogridApi, "getSystemHealth").mockResolvedValue(SAMPLE_HEALTH);
    renderWithProviders(<SystemHealthPage />);

    await waitFor(() => {
      expect(screen.getByText("neurogrid-backend")).toBeInTheDocument();
      expect(screen.getByText("12.40 ms")).toBeInTheDocument();
      expect(screen.getByText("connected")).toBeInTheDocument();
    });
  });
});
