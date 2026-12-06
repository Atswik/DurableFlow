"use client";

import Link from "next/link";
import { useEffect, useRef, useState } from "react";
import { ApiError, dateTime, getJson, label, safeJson, type EventPage, type JobDetail, type JobEvent } from "../lib/api";
import { Icon, Status } from "./shell";

type Connection = "connecting" | "live" | "reconnecting";
const eventNames: Record<string, string> = {
  "job.created": "Job created", "attempt.started": "Attempt started", "attempt.succeeded": "Attempt succeeded",
  "attempt.failed": "Attempt failed", "attempt.lease_expired": "Lease expired", "job.retry_scheduled": "Retry scheduled",
  "job.succeeded": "Job succeeded", "job.failed": "Job failed", "job.canceled": "Job canceled",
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
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const [connection, setConnection] = useState<Connection>("connecting");
  const [retry, setRetry] = useState(0);
  const [copyMessage, setCopyMessage] = useState("");
  const cursor = useRef("0");

  useEffect(() => {
    let stopped = false;
    let source: EventSource | undefined;
    let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
    let detailRequest: AbortController | undefined;
    let opening = false;
    const controller = new AbortController();
    cursor.current = "0"; setEvents([]); setJob(null); setError(""); setLoading(true); setConnection("connecting");
    const jobPath = `/api/v1/jobs/${encodeURIComponent(id)}`;

    async function refreshJob() {
      detailRequest?.abort();
      const request = new AbortController();
      detailRequest = request;
      try {
        const next = await getJson<JobDetail>(jobPath, request.signal);
        if (!stopped && detailRequest === request) { setJob(next); setError(""); setLoading(false); }
      } catch (err) {
        if (!stopped && detailRequest === request && !request.signal.aborted) {
          setError(err instanceof Error ? err.message : "Could not load job");
          setLoading(false);
        }
      }
    }
    function scheduleReconnect() {
      if (stopped || reconnectTimer) return;
      source?.close(); source = undefined;
      setConnection("reconnecting");
      reconnectTimer = setTimeout(() => { reconnectTimer = undefined; void connect(); }, 1500);
    }
    function applyEvent(event: JobEvent): boolean {
      if (!/^[1-9][0-9]*$/.test(event.sequenceNo) || event.jobId !== id) return false;
      const next = BigInt(event.sequenceNo);
      const last = BigInt(cursor.current);
      if (next <= last) return true; // A replay can contain events already applied.
      if (next !== last + 1n) return false;
      cursor.current = event.sequenceNo;
      setEvents((previous) => [...previous, event]);
      return true;
    }
    async function connect() {
      if (stopped || opening) return;
      opening = true;
      try {
        // Reconcile durable pages first. Events committed during catch-up are read by SSE.
        while (!stopped) {
          const page = await getJson<EventPage>(`${jobPath}/events?after=${cursor.current}&limit=100`, controller.signal);
          for (const event of page.events) if (!applyEvent(event)) throw new Error("Event sequence gap");
          if (!page.hasMore) break;
          if (!page.events.length) throw new Error("Invalid event page");
        }
        if (stopped) return;
        void refreshJob();
        source = new EventSource(`${jobPath}/events/stream?after=${cursor.current}`);
        source.onopen = () => { if (!stopped) setConnection("live"); };
        source.onmessage = (message) => {
          try {
            const event = JSON.parse(message.data) as JobEvent;
            if (!applyEvent(event)) { scheduleReconnect(); return; }
            void refreshJob();
          } catch { scheduleReconnect(); }
        };
        // Reconcile from the last event applied to React, not just the browser's last received ID.
        source.onerror = scheduleReconnect;
      } catch (err) {
        if (!stopped) {
          if (err instanceof ApiError && err.status === 404) { setError("Job not found"); setLoading(false); }
          else scheduleReconnect();
        }
      } finally { opening = false; }
    }
    void refreshJob(); void connect();
    return () => { stopped = true; controller.abort(); detailRequest?.abort(); source?.close(); if (reconnectTimer) clearTimeout(reconnectTimer); };
  }, [id, retry]);

  if (loading && !job) return <div className="page"><div className="state-box"><span className="spinner"/> Loading job…</div></div>;
  if (!job) return <div className="page"><Link href="/jobs" className="back-link"><Icon name="back" size={16}/> All jobs</Link><div className="state-box" role="alert"><strong>{error === "Job not found" ? "Job not found" : "Couldn’t load this job"}</strong><p>{error === "Job not found" ? "This job may not exist in the local workspace." : "Check that the API and database are running."}</p><button className="text-button" onClick={() => setRetry((n) => n + 1)}>Try again</button></div></div>;
  return <div className="page detail-page">
    <Link href="/jobs" className="back-link"><Icon name="back" size={16}/> All jobs</Link>
    <div className="detail-heading"><div><div className="eyebrow">JOB DETAILS</div><div className="detail-title"><h1>{job.jobType}</h1><Status status={job.status}/></div><p className="job-id">{job.id}</p></div><div><button className="button button-outline" onClick={() => { void navigator.clipboard.writeText(job.id).then(() => setCopyMessage("Copied"), () => setCopyMessage("Could not copy")); }}>Copy ID</button><span className="copy-message" role="status">{copyMessage}</span></div></div>
    {error && <div className="notice" role="status">Couldn’t refresh job details. The displayed state may be out of date.</div>}
    <div className="overview-grid"><div><span>CREATED</span><strong title={job.createdAt}>{dateTime(job.createdAt)}</strong></div><div><span>ATTEMPTS</span><strong>{job.attemptsStarted} <em>/ {job.maxAttempts}</em></strong></div><div><span>LATEST WORKER</span><strong className="worker-id" title={job.currentAttempt?.workerId}>{job.currentAttempt?.workerId ?? "Not assigned"}</strong></div><div><span>FINISHED</span><strong title={job.finishedAt ?? undefined}>{dateTime(job.finishedAt)}</strong></div></div>
    <div className="detail-grid"><section className="panel timeline-panel"><div className="panel-heading timeline-heading"><div><div className="heading-line"><span className="heading-icon"><Icon name="clock" size={18}/></span><h2>Execution timeline</h2></div><p>A durable record of this job’s activity.</p></div><span className={`connection connection-${connection}`} role="status"><span/>{connection === "live" ? "Live" : connection === "reconnecting" ? "Reconnecting" : "Connecting"}</span></div>
      {events.length === 0 ? <div className="state-box"><strong>No events yet</strong><p>Events will appear here as they are recorded.</p></div> : <ol className="timeline">{events.slice().reverse().map((event) => <li key={event.sequenceNo}><EventMark type={event.type}/><div className="event-content"><div className="event-top"><strong>{eventNames[event.type] ?? label(event.type)}</strong><time dateTime={event.occurredAt} title={event.occurredAt}>{dateTime(event.occurredAt)}</time></div><p>{event.message || eventNames[event.type] || label(event.type)}</p><div className="event-meta"><span>{event.actor.type}</span>{event.details.attemptNo !== undefined && <><i/> <span>Attempt {String(event.details.attemptNo)}</span></>}<i/><span>Sequence {event.sequenceNo}</span></div><details className="event-details"><summary>Event details</summary><pre>{safeJson(event.details).slice(0, 8000)}</pre></details></div></li>)}</ol>}
      <div className="timeline-footer"><span className="line-dot"/> Newest events first · ordered by sequence number</div></section>
      <aside className="panel info-panel"><div className="panel-heading"><div><div className="heading-line"><span className="heading-icon"><Icon name="terminal" size={18}/></span><h2>Job details</h2></div><p>Input and latest result.</p></div></div><JsonPanel title="Payload" value={job.payload}/><JsonPanel title="Result" value={job.result}/><section className="detail-section"><h3>Latest attempt</h3>{job.currentAttempt ? <div className="attempt-card"><div><strong>Attempt {job.currentAttempt.attemptNo}</strong><Status status={job.currentAttempt.status}/></div><p title={job.currentAttempt.workerId}>{job.currentAttempt.workerId}</p></div> : <p className="detail-empty">No attempts yet.</p>}</section></aside></div>
  </div>;
}
