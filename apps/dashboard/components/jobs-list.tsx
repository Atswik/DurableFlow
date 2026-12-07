"use client";

import Link from "next/link";
import { useCallback, useEffect, useState } from "react";
import { dateTime, duration, getJson, type JobPage } from "../lib/api";
import { Icon, Status } from "./shell";

const statuses = ["pending", "running", "retry_wait", "succeeded", "failed", "canceled"];
export function JobsList() {
  const [status, setStatus] = useState("");
  const [type, setType] = useState("");
  const [cursor, setCursor] = useState<string | null>(null);
  const [pages, setPages] = useState<(string | null)[]>([]);
  const [page, setPage] = useState<JobPage | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [refresh, setRefresh] = useState(0);
  const updateStatus = (value: string) => { setStatus(value); setCursor(null); setPages([]); };
  const updateType = (value: string) => { setType(value); setCursor(null); setPages([]); };
  const load = useCallback(async (signal: AbortSignal) => {
    setLoading(true); setError("");
    const query = new URLSearchParams({ limit: "20" });
    if (status) query.set("status", status);
    if (type) query.set("type", type);
    if (cursor) query.set("after", cursor);
    try { setPage(await getJson<JobPage>(`/api/v1/jobs?${query}`, signal)); }
    catch (err) { if (!signal.aborted) { setPage(null); setError(err instanceof Error ? err.message : "Could not load jobs"); } }
    finally { if (!signal.aborted) setLoading(false); }
  }, [cursor, status, type]);
  useEffect(() => { const controller = new AbortController(); void load(controller.signal); return () => controller.abort(); }, [load, refresh]);
  return <div className="page">
    <div className="eyebrow">EXECUTION MONITOR</div>
    <div className="page-heading"><div><h1>Jobs</h1><p>Track the work flowing through your system.</p></div><div className="page-actions"><button className="button button-outline" onClick={() => setRefresh((n) => n + 1)} disabled={loading}><Icon name="refresh" size={16}/> Refresh</button><Link className="button button-primary" href="/jobs/new"><span aria-hidden="true">+</span> Create job</Link></div></div>
    <section className="panel" aria-labelledby="jobs-heading">
      <div className="panel-heading"><div><div className="heading-line"><span className="heading-icon"><Icon name="layers" size={18}/></span><h2 id="jobs-heading">Job activity</h2></div><p>Review jobs and inspect their execution history.</p></div><span className="panel-caption">YOUR WORKSPACE</span></div>
      <div className="filterbar"><div className="filters"><label><span>Status</span><span className="select-wrap"><select value={status} onChange={(e) => updateStatus(e.target.value)}><option value="">All statuses</option>{statuses.map((s) => <option value={s} key={s}>{s.replaceAll("_", " ")}</option>)}</select></span></label><label><span>Job type</span><span className="select-wrap"><select value={type} onChange={(e) => updateType(e.target.value)}><option value="">All types</option><option value="demo.add">demo.add</option><option value="demo.sleep">demo.sleep</option><option value="demo.flaky">demo.flaky</option></select></span></label></div><span className="filter-meta">Newest first</span></div>
      {error ? <div className="state-box" role="alert"><strong>Couldn’t load jobs</strong><p>{error}. Check that the API and database are running.</p><button className="text-button" onClick={() => setRefresh((n) => n + 1)}>Try again</button></div> : loading ? <div className="state-box"><span className="spinner"/> Loading jobs…</div> : !page?.jobs.length ? <div className="state-box"><span className="empty-icon"><Icon name="layers" size={22}/></span><strong>No jobs found</strong><p>Submit a job through the API, or adjust your filters.</p></div> : <div className="table-scroll"><table><thead><tr><th>JOB</th><th>STATUS</th><th>CREATED</th><th>DURATION</th><th>ATTEMPTS</th><th><span className="sr-only">View job</span></th></tr></thead><tbody>{page.jobs.map((job) => <tr key={job.id}><td><Link className="job-link" href={`/jobs/${job.id}`}><span className="job-glyph"><Icon name="terminal" size={16}/></span><span><strong>{job.jobType}</strong><small title={job.id}>{job.id.slice(0, 8)}</small></span></Link></td><td><Status status={job.status}/></td><td className="muted" title={job.createdAt}>{dateTime(job.createdAt)}</td><td className="muted">{duration(job.durationMs)}</td><td className="muted">{job.attemptsStarted} <span className="faint">/ {job.attemptLimit}</span></td><td><Link className="row-action" href={`/jobs/${job.id}`} aria-label={`View ${job.jobType} job ${job.id}`}><Icon name="chevron" size={17}/></Link></td></tr>)}</tbody></table></div>}
      <div className="panel-footer"><span>{page?.jobs.length ?? 0} {page?.jobs.length === 1 ? "job" : "jobs"} on this page</span><div className="pagination"><button className="button button-small" disabled={!pages.length || loading} onClick={() => { setCursor(pages.at(-1) ?? null); setPages(pages.slice(0, -1)); }}>Previous</button><span>Page {pages.length + 1}</span><button className="button button-small" disabled={!page?.hasMore || !page.nextCursor || loading} onClick={() => { if (page?.nextCursor) { setPages([...pages, cursor]); setCursor(page.nextCursor); } }}>Next</button></div></div>
    </section><p className="page-footnote"><Icon name="clock" size={15}/> Job activity is refreshed when you reload or select Refresh.</p>
  </div>;
}
