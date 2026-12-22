"use client";

import React, { useCallback, useEffect, useState } from "react";
import { MessageSquarePlus, RefreshCw, RotateCcw, ShieldCheck } from "lucide-react";

import {
  neurogridApi,
  type Agent,
  type AgentExecution,
  type AgentFinding,
  type AgentReview,
  type CollaborationSummary,
  type Task,
} from "@/lib/graphql";
import {
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
  Modal,
  StatusBadge,
} from "@/components/ui/Primitives";
import { useToast } from "@/components/ui/ToastProvider";

export default function CollaborationPage() {
  const { notify } = useToast();

  const [tasks, setTasks] = useState<Task[]>([]);
  const [agents, setAgents] = useState<Agent[]>([]);
  const [selectedTaskId, setSelectedTaskId] = useState("");
  const [executions, setExecutions] = useState<AgentExecution[]>([]);
  const [selectedExecId, setSelectedExecId] = useState("");

  const [summary, setSummary] = useState<CollaborationSummary | null>(null);
  const [findings, setFindings] = useState<AgentFinding[]>([]);
  const [reviews, setReviews] = useState<AgentReview[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  // Submit Finding modal
  const [submitOpen, setSubmitOpen] = useState(false);
  const [conclusion, setConclusion] = useState("");
  const [claimText, setClaimText] = useState("");
  const [provenance, setProvenance] = useState("");
  const [sourceRef, setSourceRef] = useState("");

  // Review / Revision modal
  const [reviewTarget, setReviewTarget] = useState<AgentFinding | null>(null);
  const [reviewerId, setReviewerId] = useState("");
  const [reviewComments, setReviewComments] = useState("");

  const loadBase = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [taskRes, agentRes] = await Promise.all([
        neurogridApi.listTasks(null, { offset: 0, limit: 50 }),
        neurogridApi.listAgents(false, { offset: 0, limit: 100 }),
      ]);
      setTasks(taskRes.items);
      setAgents(agentRes.items);
      if (agentRes.items.length > 0 && !reviewerId) {
        setReviewerId(agentRes.items[0].id);
      }
      if (!selectedTaskId && taskRes.items.length > 0) {
        setSelectedTaskId(taskRes.items[0].id);
      }
    } catch (err) {
      setError(
        err instanceof Error ? err.message : "Failed to load collaboration data."
      );
    } finally {
      setLoading(false);
    }
  }, [reviewerId, selectedTaskId]);

  const loadTaskCollaboration = useCallback(async (taskId: string) => {
    if (!taskId) return;
    try {
      const [execRes, sumRes] = await Promise.all([
        neurogridApi.listTaskExecutions(taskId, { offset: 0, limit: 50 }),
        neurogridApi.getCollaborationSummary(taskId),
      ]);
      setExecutions(execRes.items);
      setSummary(sumRes);
      if (execRes.items.length > 0) {
        setSelectedExecId((prev) =>
          prev && execRes.items.some((e) => e.id === prev)
            ? prev
            : execRes.items[0].id
        );
      } else {
        setSelectedExecId("");
      }
    } catch (err) {
      setError(
        err instanceof Error ? err.message : "Failed to load task collaboration."
      );
    }
  }, []);

  const loadExecutionDetails = useCallback(async (execId: string) => {
    if (!execId) {
      setFindings([]);
      setReviews([]);
      return;
    }
    try {
      const [fRes, rRes] = await Promise.all([
        neurogridApi.getExecutionFindings(execId),
        neurogridApi.getExecutionReviews(execId),
      ]);
      setFindings(fRes);
      setReviews(rRes);
    } catch {
      setFindings([]);
      setReviews([]);
    }
  }, []);

  useEffect(() => {
    void loadBase();
  }, [loadBase]);

  useEffect(() => {
    if (selectedTaskId) void loadTaskCollaboration(selectedTaskId);
  }, [selectedTaskId, loadTaskCollaboration]);

  useEffect(() => {
    void loadExecutionDetails(selectedExecId);
  }, [selectedExecId, loadExecutionDetails]);

  const handleSubmitFinding = async (e: React.FormEvent) => {
    e.preventDefault();
    const ex = executions.find((item) => item.id === selectedExecId);
    if (!ex || !conclusion.trim()) return;
    try {
      const res = await neurogridApi.submitFinding({
        taskId: selectedTaskId,
        executionId: ex.id,
        agentId: ex.agentId,
        conclusion: conclusion.trim(),
        claims: claimText.trim()
          ? [{ statement: claimText.trim(), polarity: "affirms" }]
          : [],
        evidenceRefs: provenance.trim()
          ? [
              {
                sourceType: "document",
                provenance: provenance.trim(),
                sourceRef: sourceRef.trim() || null,
                verificationStatus: "unverified",
              },
            ]
          : [],
      });
      if (!res.success) {
        notify("error", res.error?.message || res.message);
        return;
      }
      notify("success", res.message);
      setSubmitOpen(false);
      setConclusion("");
      setClaimText("");
      setProvenance("");
      setSourceRef("");
      await loadTaskCollaboration(selectedTaskId);
      await loadExecutionDetails(selectedExecId);
    } catch (err) {
      notify("error", err instanceof Error ? err.message : "Failed to submit finding.");
    }
  };

  const handleReviewFinding = async (requestRevision: boolean) => {
    if (!reviewTarget || !reviewerId) return;
    try {
      const res = requestRevision
        ? await neurogridApi.requestRevision({
            taskId: reviewTarget.taskId,
            executionId: reviewTarget.executionId,
            findingId: reviewTarget.findingId,
            reviewerAgentId: reviewerId,
            attemptNumber: reviewTarget.revisionNumber + 1,
            comments: reviewComments.trim() || null,
          })
        : await neurogridApi.reviewFinding({
            taskId: reviewTarget.taskId,
            executionId: reviewTarget.executionId,
            findingId: reviewTarget.findingId,
            reviewerAgentId: reviewerId,
            comments: reviewComments.trim() || null,
          });
      if (!res.success) {
        notify("error", res.error?.message || res.message);
        return;
      }
      notify("success", res.message);
      setReviewTarget(null);
      setReviewComments("");
      await loadTaskCollaboration(selectedTaskId);
      await loadExecutionDetails(selectedExecId);
    } catch (err) {
      notify("error", err instanceof Error ? err.message : "Collaboration action failed.");
    }
  };

  return (
    <>
      <div className="page-header">
        <div>
          <h1 className="page-title">Collaboration Explorer</h1>
          <p className="page-subtitle">
            Inspect shared findings, evidence provenance, peer reviews, and
            bounded revision requests.
          </p>
        </div>
        <div style={{ display: "flex", gap: "0.5rem" }}>
          <button
            type="button"
            className="btn"
            onClick={() => {
              if (selectedTaskId) void loadTaskCollaboration(selectedTaskId);
              if (selectedExecId) void loadExecutionDetails(selectedExecId);
            }}
          >
            <RefreshCw size={15} />
            Refresh
          </button>
          <button
            type="button"
            className="btn btn-primary"
            disabled={!selectedExecId}
            onClick={() => setSubmitOpen(true)}
          >
            <MessageSquarePlus size={15} />
            Submit Finding
          </button>
        </div>
      </div>

      {error && <ErrorBanner message={error} onRetry={() => void loadBase()} />}

      <section className="card">
        <div className="form-grid">
          <div className="field">
            <label className="field-label" htmlFor="collab-task">
              Task
            </label>
            <select
              id="collab-task"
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
          <div className="field">
            <label className="field-label" htmlFor="collab-exec">
              Execution
            </label>
            <select
              id="collab-exec"
              className="select"
              value={selectedExecId}
              onChange={(e) => setSelectedExecId(e.target.value)}
            >
              <option value="">Select execution...</option>
              {executions.map((ex) => (
                <option key={ex.id} value={ex.id}>
                  {ex.id.slice(0, 8)}... ({ex.status})
                </option>
              ))}
            </select>
          </div>
        </div>
      </section>

      {loading ? (
        <div className="card">
          <LoadingSkeleton rows={4} />
        </div>
      ) : (
        <>
          {summary && (
            <section className="card">
              <div className="card-header">
                <h2 className="card-title">Collaboration Summary</h2>
                <StatusBadge status={summary.status} />
              </div>
              <div className="grid-kpi">
                <div>
                  <div className="stat-label">Findings</div>
                  <div className="stat-value">{summary.totalFindings}</div>
                </div>
                <div>
                  <div className="stat-label">Reviews</div>
                  <div className="stat-value">{summary.totalReviews}</div>
                </div>
                <div>
                  <div className="stat-label">Revisions</div>
                  <div className="stat-value">{summary.totalRevisions}</div>
                </div>
                <div>
                  <div className="stat-label">Rounds</div>
                  <div className="stat-value">{summary.roundsCompleted}</div>
                </div>
              </div>
              {summary.incompleteReason && (
                <div style={{ fontSize: "0.85rem", color: "var(--warn)" }}>
                  Incomplete reason: {summary.incompleteReason}
                </div>
              )}
            </section>
          )}

          <div className="grid-2">
            <section className="card">
              <h2 className="card-title">Findings & Evidence</h2>
              {findings.length === 0 ? (
                <EmptyState
                  title="No findings recorded"
                  description="Findings submitted by agents for this execution will appear here with their evidence status."
                />
              ) : (
                findings.map((f) => {
                  const assessment = summary?.assessments.find(
                    (a) => a.findingId === f.findingId
                  );
                  return (
                    <div
                      key={f.findingId}
                      style={{
                        border: "1px solid var(--border)",
                        borderRadius: "10px",
                        padding: "0.85rem",
                        display: "flex",
                        flexDirection: "column",
                        gap: "0.5rem",
                      }}
                    >
                      <div className="card-header">
                        <span className="mono" style={{ fontSize: "0.75rem" }}>
                          {f.findingId.slice(0, 8)}... · rev {f.revisionNumber}
                        </span>
                        {assessment && <StatusBadge status={assessment.status} />}
                      </div>
                      <p style={{ fontWeight: 500 }}>{f.conclusion}</p>
                      {f.claims.map((c) => (
                        <div
                          key={c.claimId}
                          style={{ fontSize: "0.82rem", color: "var(--text-secondary)" }}
                        >
                          Claim ({c.polarity}): {c.statement}
                        </div>
                      ))}
                      {f.evidenceRefs.map((ev) => (
                        <div
                          key={ev.evidenceId}
                          style={{
                            display: "flex",
                            justifyContent: "space-between",
                            alignItems: "center",
                            background: "var(--bg)",
                            padding: "0.45rem 0.6rem",
                            borderRadius: "6px",
                            fontSize: "0.8rem",
                          }}
                        >
                          <span>
                            {ev.sourceType}: {ev.provenance}
                          </span>
                          <StatusBadge status={ev.verificationStatus} />
                        </div>
                      ))}
                      <div style={{ display: "flex", gap: "0.5rem", marginTop: "0.25rem" }}>
                        <button
                          type="button"
                          className="btn btn-sm"
                          onClick={() => setReviewTarget(f)}
                        >
                          <ShieldCheck size={13} />
                          Review / Request Revision
                        </button>
                      </div>
                    </div>
                  );
                })
              )}
            </section>

            <section className="card">
              <h2 className="card-title">Peer Reviews</h2>
              {reviews.length === 0 ? (
                <EmptyState
                  title="No peer reviews yet"
                  description="Review a finding from another agent to record an evidence assessment."
                />
              ) : (
                reviews.map((rev) => (
                  <div
                    key={rev.reviewId}
                    style={{
                      border: "1px solid var(--border)",
                      borderRadius: "10px",
                      padding: "0.85rem",
                      display: "flex",
                      flexDirection: "column",
                      gap: "0.4rem",
                    }}
                  >
                    <div className="card-header">
                      <span className="mono" style={{ fontSize: "0.76rem" }}>
                        Reviewer: {rev.reviewerAgentId.slice(0, 8)}...
                      </span>
                      <StatusBadge status={rev.approved ? "approved" : "rejected"} />
                    </div>
                    <div style={{ fontSize: "0.82rem" }}>
                      Evidence assessment: <StatusBadge status={rev.assessment.status} />
                    </div>
                    {rev.comments && (
                      <p style={{ fontSize: "0.84rem", color: "var(--text-secondary)" }}>
                        {rev.comments}
                      </p>
                    )}
                    <span style={{ fontSize: "0.75rem", color: "var(--text-muted)" }}>
                      {new Date(rev.createdAt).toLocaleString()}
                    </span>
                  </div>
                ))
              )}
            </section>
          </div>
        </>
      )}

      <Modal
        open={submitOpen}
        title="Submit Agent Finding"
        onClose={() => setSubmitOpen(false)}
      >
        <form
          onSubmit={handleSubmitFinding}
          style={{ display: "flex", flexDirection: "column", gap: "0.85rem" }}
        >
          <div className="field">
            <label className="field-label" htmlFor="finding-conclusion">
              Conclusion
            </label>
            <textarea
              id="finding-conclusion"
              className="textarea"
              rows={3}
              value={conclusion}
              onChange={(e) => setConclusion(e.target.value)}
              required
            />
          </div>
          <div className="field">
            <label className="field-label" htmlFor="finding-claim">
              Primary Claim (optional)
            </label>
            <input
              id="finding-claim"
              className="input"
              value={claimText}
              onChange={(e) => setClaimText(e.target.value)}
            />
          </div>
          <div className="form-grid">
            <div className="field">
              <label className="field-label" htmlFor="finding-prov">
                Evidence Provenance (optional)
              </label>
              <input
                id="finding-prov"
                className="input"
                value={provenance}
                onChange={(e) => setProvenance(e.target.value)}
              />
            </div>
            <div className="field">
              <label className="field-label" htmlFor="finding-ref">
                Source Reference (optional)
              </label>
              <input
                id="finding-ref"
                className="input"
                value={sourceRef}
                onChange={(e) => setSourceRef(e.target.value)}
              />
            </div>
          </div>
          <div style={{ display: "flex", justifyContent: "flex-end", gap: "0.5rem" }}>
            <button type="button" className="btn" onClick={() => setSubmitOpen(false)}>
              Cancel
            </button>
            <button type="submit" className="btn btn-primary">
              Submit Finding
            </button>
          </div>
        </form>
      </Modal>

      <Modal
        open={reviewTarget !== null}
        title="Peer Review / Revision Request"
        onClose={() => setReviewTarget(null)}
      >
        <div style={{ display: "flex", flexDirection: "column", gap: "0.85rem" }}>
          <div className="field">
            <label className="field-label" htmlFor="reviewer-agent">
              Reviewer Agent (self-review blocked by backend)
            </label>
            <select
              id="reviewer-agent"
              className="select"
              value={reviewerId}
              onChange={(e) => setReviewerId(e.target.value)}
            >
              {agents.map((a) => (
                <option key={a.id} value={a.id}>
                  {a.name} ({a.role})
                </option>
              ))}
            </select>
          </div>
          <div className="field">
            <label className="field-label" htmlFor="review-comments">
              Comments
            </label>
            <textarea
              id="review-comments"
              className="textarea"
              rows={3}
              value={reviewComments}
              onChange={(e) => setReviewComments(e.target.value)}
            />
          </div>
          <div style={{ display: "flex", justifyContent: "flex-end", gap: "0.5rem", flexWrap: "wrap" }}>
            <button type="button" className="btn" onClick={() => setReviewTarget(null)}>
              Cancel
            </button>
            <button
              type="button"
              className="btn"
              onClick={() => void handleReviewFinding(false)}
            >
              <ShieldCheck size={14} />
              Submit Review
            </button>
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => void handleReviewFinding(true)}
            >
              <RotateCcw size={14} />
              Request Revision
            </button>
          </div>
        </div>
      </Modal>
    </>
  );
}
