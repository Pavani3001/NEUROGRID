"use client";

import React from "react";
import { AlertTriangle, Inbox, RefreshCw, X } from "lucide-react";

export function StatusBadge({ status }: { status: string }) {
  const s = status.toLowerCase();
  let cls = "badge";
  if (
    [
      "ok",
      "healthy",
      "connected",
      "completed",
      "active",
      "enabled",
      "verified",
      "consensus",
      "approved",
    ].includes(s)
  ) {
    cls = "badge badge-ok";
  } else if (
    ["running", "queued", "pending", "connecting", "draft"].includes(s)
  ) {
    cls = "badge badge-info";
  } else if (
    [
      "degraded",
      "not_configured",
      "configured_not_connected",
      "unverified",
      "insufficient",
      "incomplete",
      "paused",
      "cancelled",
    ].includes(s)
  ) {
    cls = "badge badge-warn";
  } else if (
    [
      "failed",
      "unreachable",
      "unavailable",
      "conflicting",
      "error",
      "disabled",
      "rejected",
    ].includes(s)
  ) {
    cls = "badge badge-err";
  }

  return (
    <span className={cls}>
      <span className="status-dot" />
      <span>{status}</span>
    </span>
  );
}

export function LoadingSkeleton({ rows = 3 }: { rows?: number }) {
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: "0.65rem" }}>
      {Array.from({ length: rows }).map((_, i) => (
        <div
          key={i}
          className="skeleton"
          style={{ width: i === rows - 1 ? "65%" : "100%" }}
        />
      ))}
    </div>
  );
}

export function EmptyState({
  title,
  description,
  action,
}: {
  title: string;
  description: string;
  action?: React.ReactNode;
}) {
  return (
    <div className="empty-state">
      <Inbox size={26} />
      <div style={{ fontWeight: 600, color: "var(--text)" }}>{title}</div>
      <p style={{ maxWidth: "52ch", fontSize: "0.85rem" }}>{description}</p>
      {action}
    </div>
  );
}

export function ErrorBanner({
  message,
  onRetry,
}: {
  message: string;
  onRetry?: () => void;
}) {
  return (
    <div className="error-banner" role="alert">
      <div style={{ display: "flex", alignItems: "center", gap: "0.6rem" }}>
        <AlertTriangle size={18} />
        <span>{message}</span>
      </div>
      {onRetry && (
        <button type="button" className="btn btn-sm" onClick={onRetry}>
          <RefreshCw size={13} />
          Retry
        </button>
      )}
    </div>
  );
}

export function Modal({
  open,
  title,
  onClose,
  children,
}: {
  open: boolean;
  title: string;
  onClose: () => void;
  children: React.ReactNode;
}) {
  if (!open) return null;
  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true" aria-label={title}>
      <div className="modal">
        <div className="card-header">
          <h2 className="card-title">{title}</h2>
          <button
            type="button"
            className="btn btn-ghost btn-sm"
            aria-label="Close dialog"
            onClick={onClose}
          >
            <X size={16} />
          </button>
        </div>
        {children}
      </div>
    </div>
  );
}

export function ConfirmDialog({
  open,
  title,
  message,
  confirmLabel = "Confirm",
  danger = false,
  onConfirm,
  onCancel,
}: {
  open: boolean;
  title: string;
  message: string;
  confirmLabel?: string;
  danger?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}) {
  return (
    <Modal open={open} title={title} onClose={onCancel}>
      <p style={{ color: "var(--text-secondary)" }}>{message}</p>
      <div style={{ display: "flex", justifyContent: "flex-end", gap: "0.6rem" }}>
        <button type="button" className="btn" onClick={onCancel}>
          Cancel
        </button>
        <button
          type="button"
          className={`btn ${danger ? "btn-danger" : "btn-primary"}`}
          onClick={onConfirm}
        >
          {confirmLabel}
        </button>
      </div>
    </Modal>
  );
}
