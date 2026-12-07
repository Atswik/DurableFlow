"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import { dateTime, duration, label, safeJson, type JobAttempt, type JobDetail, type JobEvent } from "../lib/api";
import { Icon, Status } from "./shell";
import { startJobMonitor } from "../lib/job-monitor";

type Connection = "connecting" | "live" | "reconnecting";
const eventNames: Record<string, string> = {
  "job.created": "Job created", "attempt.started": "Attempt started", "attempt.succeeded": "Attempt succeeded",
  "attempt.failed": "Attempt failed", "attempt.lease_expired": "Lease expired", "job.retry_scheduled": "Retry scheduled",
  "job.succeeded": "Job succeeded", "job.failed": "Job failed", "job.canceled": "Job canceled",
  "job.manual_retry_requested": "Manual retry requested",
};
function EventMark({ type }: { type: string }) {
  const failed = type.includes("failed") || type.includes("expired");
  const success = type.includes("succeeded");
  return <span className={`event-mark ${failed ? "event-failed" : success ? "event-success" : ""}`} aria-hidden="true">{failed ? "×" : success ? "✓" : "•"}</span>;
}
function JsonPanel({ title, value }: { title: string; value: unknown }) {
  const json = safeJson(value);
  const clipped = json.length > 8000;
  return <section className="detail-section"><h3>{title}</h3>{value == null ? <p className="detail-empty">No {title.toLowerCase()} available.</p> : <details className="json-details"><summary>View JSON {clipped && <span>(truncated)</span>}</summary><pre>{clipped ? `${json.slice(0, 8000)}\n… [truncated]` : json}</pre></details>}</section>;
}
export function JobDetailView({ id }: { id: string }) {
  const [job, setJob] = useState<JobDetail | null>(null);
  const [events, setEvents] = useState<JobEvent[]>([]);
  const [attempts, setAttempts] = useState<JobAttempt[] | null>(null);
  const [attemptError, setAttemptError] = useState(false);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const [connection, setConnection] = useState<Connection>("connecting");
  const [retry, setRetry] = useState(0);
  const [copyMessage, setCopyMessage] = useState("");
  const [retrying, setRetrying] = useState(false);
  const [retryError, setRetryError] = useState("");

  useEffect(() => {
    setEvents([]); setJob(null); setAttempts(null); setAttemptError(false); setError(""); setLoading(true); setConnection("connecting");
    return startJobMonitor(id, {
      job: (next) => { setJob(next); setError(""); setLoading(false); },
      jobError: (message) => { setError(message); setLoading(false); },
      attempts: (next) => { setAttempts(next); setAttemptError(false); },
      attemptsError: () => setAttemptError(true),
      event: (event) => setEvents((previous) => [...previous, event]),
      connection: setConnection,
    });
  }, [id, retry]);

  if (loading && !job) return <div className="page"><div className="state-box"><span className="spinner"/> Loading job…</div></div>;
  if (!job) return <div className="page"><Link href="/jobs" className="back-link"><Icon name="back" size={16}/> All jobs</Link><div className="state-box" role="alert"><strong>{error === "Job not found" ? "Job not found" : "Couldn’t load this job"}</strong><p>{error === "Job not found" ? "This job may not exist in the local workspace." : "Check that the API and database are running."}</p><button className="text-button" onClick={() => setRetry((n) => n + 1)}>Try again</button></div></div>;
  return <div className="page detail-page">
    <Link href="/jobs" className="back-link"><Icon name="back" size={16}/> All jobs</Link>
    <div className="detail-heading"><div><div className="eyebrow">JOB DETAILS</div><div className="detail-title"><h1>{job.jobType}</h1><Status status={job.status}/></div><p className="job-id">{job.id}</p></div><div className="detail-actions">{job.status === "failed" && <button className="button button-primary" disabled={retrying} onClick={async () => {
      if (!window.confirm("Retry this job? An earlier attempt may have already performed an external action. Running it again could repeat that action. This grants one more attempt.")) return;
      setRetrying(true); setRetryError("");
      try {
        const response = await fetch(`/api/v1/jobs/${encodeURIComponent(id)}/retry`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ expectedAttempt: job.attemptsStarted }) });
        if (!response.ok) { setRetryError(response.status === 409 ? "The job has changed. Refresh to see its current state." : "Could not request a retry. Check the API connection."); return; }
        setRetry((n) => n + 1);
      } catch { setRetryError("Could not confirm the retry. Refresh the job before trying again."); }
      finally { setRetrying(false); }
    }}>{retrying ? "Requesting…" : "Retry job"}</button>}<div><button className="button button-outline" onClick={() => { void navigator.clipboard.writeText(job.id).then(() => setCopyMessage("Copied"), () => setCopyMessage("Could not copy")); }}>Copy ID</button><span className="copy-message" role="status">{copyMessage}</span></div></div></div>
    {retryError && <div className="notice" role="alert">{retryError}</div>}
    {error && <div className="notice" role="status">Couldn’t refresh job details. The displayed state may be out of date.</div>}
    <div className="overview-grid"><div><span>CREATED</span><strong title={job.createdAt}>{dateTime(job.createdAt)}</strong></div><div><span>ATTEMPTS</span><strong>{job.attemptsStarted} <em>/ {job.attemptLimit}</em></strong></div><div><span>LATEST WORKER</span><strong className="worker-id" title={job.currentAttempt?.workerId}>{job.currentAttempt?.workerId ?? "Not assigned"}</strong></div><div><span>FINISHED</span><strong title={job.finishedAt ?? undefined}>{dateTime(job.finishedAt)}</strong></div></div>
    <div className="detail-grid"><section className="panel timeline-panel"><div className="panel-heading timeline-heading"><div><div className="heading-line"><span className="heading-icon"><Icon name="clock" size={18}/></span><h2>Execution timeline</h2></div><p>A durable record of this job’s activity.</p></div><span className={`connection connection-${connection}`} role="status"><span/>{connection === "live" ? "Live" : connection === "reconnecting" ? "Reconnecting" : "Connecting"}</span></div>
      {events.length === 0 ? <div className="state-box"><strong>No events yet</strong><p>Events will appear here as they are recorded.</p></div> : <ol className="timeline">{events.slice().reverse().map((event) => <li key={event.sequenceNo}><EventMark type={event.type}/><div className="event-content"><div className="event-top"><strong>{eventNames[event.type] ?? label(event.type)}</strong><time dateTime={event.occurredAt} title={event.occurredAt}>{dateTime(event.occurredAt)}</time></div><p>{event.message || eventNames[event.type] || label(event.type)}</p><div className="event-meta"><span>{event.actor.type}</span>{event.details.attemptNo !== undefined && <><i/> <span>Attempt {String(event.details.attemptNo)}</span></>}<i/><span>Sequence {event.sequenceNo}</span></div><details className="event-details"><summary>Event details</summary><pre>{safeJson(event.details).slice(0, 8000)}</pre></details></div></li>)}</ol>}
      <div className="timeline-footer"><span className="line-dot"/> Newest events first · ordered by sequence number</div></section>
      <aside className="panel info-panel"><div className="panel-heading"><div><div className="heading-line"><span className="heading-icon"><Icon name="terminal" size={18}/></span><h2>Job details</h2></div><p>Input, result, and attempts.</p></div></div><JsonPanel title="Payload" value={job.payload}/><JsonPanel title="Result" value={job.result}/><section className="detail-section"><h3>Attempt history</h3>{attemptError && <p className="attempt-warning" role="status">Couldn’t refresh attempts. They may be out of date.</p>}{attempts === null ? <p className="detail-empty">{attemptError ? "Attempts unavailable." : "Loading attempts…"}</p> : attempts.length === 0 ? <p className="detail-empty">No attempts yet.</p> : <div className="attempt-list">{attempts.slice().reverse().map((attempt) => <div className="attempt-card" key={attempt.id}><div><strong>Attempt {attempt.attemptNo}</strong><Status status={attempt.status}/></div><p title={attempt.workerId}>{attempt.workerId}</p><p>Started: <time dateTime={attempt.startedAt} title={attempt.startedAt}>{dateTime(attempt.startedAt)}</time></p><p>Duration: {attempt.durationMs === null ? "—" : duration(Number(attempt.durationMs))}</p>{attempt.errorCode && <p className="attempt-error">{attempt.errorCode}{attempt.errorMessage ? `: ${attempt.errorMessage}` : ""}</p>}</div>)}</div>}</section></aside></div>
  </div>;
}
