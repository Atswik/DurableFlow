import Link from "next/link";
import type { ReactNode } from "react";
import { ThemeToggle } from "./theme-toggle";

export function Icon({ name, size = 18 }: { name: string; size?: number }) {
  const paths: Record<string, ReactNode> = {
    grid: <><rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/></>,
    refresh: <><path d="M20 7v5h-5"/><path d="M4 17v-5h5"/><path d="M5.4 9a7 7 0 0 1 12-2L20 12M4 12l2.6 5a7 7 0 0 0 12-2"/></>,
    back: <><path d="M19 12H5"/><path d="m11 18-6-6 6-6"/></>,
    clock: <><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></>,
    chevron: <path d="m9 18 6-6-6-6"/>,
    layers: <><path d="m12 3 9 5-9 5-9-5 9-5Z"/><path d="m3 12 9 5 9-5M3 16l9 5 9-5"/></>,
    terminal: <><rect x="3" y="4" width="18" height="16" rx="2"/><path d="m7 9 3 3-3 3m6 0h4"/></>,
  };
  return <svg width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">{paths[name]}</svg>;
}

export function Shell({ children }: { children: ReactNode }) {
  return <div className="shell">
    <aside className="sidebar">
      <Link href="/jobs" className="brand"><span className="brand-mark"><Icon name="layers" size={20}/></span><span>durable<span className="brand-light">flow</span><small>Execution platform</small></span></Link>
      <div className="side-label">WORKSPACE</div>
      <nav aria-label="Main navigation"><Link href="/jobs" className="side-link active"><Icon name="grid" size={18}/><span>Jobs</span><span className="side-active"/></Link></nav>
      <div className="side-bottom"><div className="side-help-icon"><Icon name="terminal" size={17}/></div><div><strong>Local workspace</strong><p>DurableFlow dashboard</p></div></div>
    </aside>
    <div className="workspace"><header className="topbar"><div className="breadcrumb"><span>Workspace</span><span className="slash">/</span><strong>Jobs</strong></div><div className="topbar-actions"><div className="top-right"><span className="env-dot"/> Local environment</div><ThemeToggle/></div></header><main>{children}</main></div>
  </div>;
}
export function Status({ status }: { status: string }) { return <span className={`status status-${status}`}><span className="status-dot"/>{status.replaceAll("_", " ")}</span>; }
