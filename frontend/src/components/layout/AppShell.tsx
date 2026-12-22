"use client";

import React, { useEffect, useState } from "react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import {
  Activity,
  Bot,
  ChevronLeft,
  ChevronRight,
  FileText,
  GitBranch,
  HeartPulse,
  LayoutDashboard,
  Menu,
  MessageSquareShare,
  Moon,
  Settings as SettingsIcon,
  Sun,
  User,
  X,
} from "lucide-react";

import { neurogridApi } from "@/lib/graphql";
import { useTheme } from "@/components/ui/ThemeProvider";

export const NAV_ITEMS = [
  { label: "Overview", href: "/", icon: LayoutDashboard },
  { label: "Agents", href: "/agents", icon: Bot },
  { label: "Workflows", href: "/workflows", icon: GitBranch },
  { label: "Executions", href: "/executions", icon: Activity },
  { label: "Collaboration", href: "/collaboration", icon: MessageSquareShare },
  { label: "Reports", href: "/reports", icon: FileText },
  { label: "System Health", href: "/health", icon: HeartPulse },
  { label: "Settings", href: "/settings", icon: SettingsIcon },
];

export function AppShell({ children }: { children: React.ReactNode }) {
  const pathname = usePathname() || "/";
  const { theme, toggleTheme } = useTheme();
  const [collapsed, setCollapsed] = useState(false);
  const [mobileOpen, setMobileOpen] = useState(false);
  const [apiStatus, setApiStatus] = useState<"checking" | "connected" | "unavailable">(
    "checking"
  );

  useEffect(() => {
    let active = true;
    neurogridApi
      .getSystemHealth()
      .then(() => {
        if (active) setApiStatus("connected");
      })
      .catch(() => {
        if (active) setApiStatus("unavailable");
      });
    return () => {
      active = false;
    };
  }, [pathname]);

  const currentNav =
    NAV_ITEMS.find((item) =>
      item.href === "/" ? pathname === "/" : pathname.startsWith(item.href)
    ) || NAV_ITEMS[0];

  return (
    <div className="app-shell">
      <aside
        className={`sidebar ${collapsed ? "collapsed" : ""} ${
          mobileOpen ? "mobile-open" : ""
        }`}
        aria-label="Sidebar Navigation"
      >
        <div className="sidebar-brand">
          <Link href="/" className="brand-mark" onClick={() => setMobileOpen(false)}>
            <span className="brand-logo">N</span>
            {!collapsed && <span className="brand-name">NEUROGRID</span>}
          </Link>
          <button
            type="button"
            className="btn btn-ghost btn-sm"
            aria-label={collapsed ? "Expand sidebar" : "Collapse sidebar"}
            onClick={() => setCollapsed((c) => !c)}
          >
            {collapsed ? <ChevronRight size={16} /> : <ChevronLeft size={16} />}
          </button>
        </div>

        <nav className="sidebar-nav" aria-label="Main Navigation">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const isActive =
              item.href === "/"
                ? pathname === "/"
                : pathname.startsWith(item.href);
            return (
              <Link
                key={item.href}
                href={item.href}
                className={`sidebar-link ${isActive ? "active" : ""}`}
                onClick={() => setMobileOpen(false)}
                aria-current={isActive ? "page" : undefined}
              >
                <Icon size={18} />
                {!collapsed && <span>{item.label}</span>}
              </Link>
            );
          })}
        </nav>

        {!collapsed && (
          <div className="sidebar-footer">
            <div>Multi-Agent AI Ops</div>
            <div style={{ marginTop: "0.2rem" }}>GraphQL + Redis Pub/Sub</div>
          </div>
        )}
      </aside>

      <div className="main-area">
        <header className="topbar">
          <div className="topbar-left">
            <button
              type="button"
              className="btn btn-ghost btn-sm mobile-menu-btn"
              aria-label="Toggle mobile menu"
              onClick={() => setMobileOpen((o) => !o)}
            >
              {mobileOpen ? <X size={18} /> : <Menu size={18} />}
            </button>
            <nav className="breadcrumbs" aria-label="Breadcrumb">
              <span>NEUROGRID</span>
              <span>/</span>
              <span className="current">{currentNav.label}</span>
            </nav>
          </div>

          <div className="topbar-right">
            <span
              className={`badge ${
                apiStatus === "connected"
                  ? "badge-ok"
                  : apiStatus === "unavailable"
                    ? "badge-err"
                    : "badge-info"
              }`}
              title="GraphQL Backend Connection Status"
            >
              <span className="status-dot" />
              <span>
                {apiStatus === "connected"
                  ? "GraphQL Connected"
                  : apiStatus === "unavailable"
                    ? "GraphQL Unavailable"
                    : "Checking API..."}
              </span>
            </span>

            <button
              type="button"
              className="btn btn-sm"
              onClick={toggleTheme}
              aria-label="Toggle theme"
            >
              {theme === "dark" ? <Sun size={15} /> : <Moon size={15} />}
              <span>{theme === "dark" ? "Light" : "Dark"}</span>
            </button>

            <span
              className="badge"
              title="Multi-user authentication is not yet enabled; explicit dev mode."
            >
              <User size={13} />
              <span>Local Operator</span>
            </span>
          </div>
        </header>

        <main className="page-content">{children}</main>
      </div>
    </div>
  );
}
