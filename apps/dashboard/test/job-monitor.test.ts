import assert from "node:assert/strict";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { startJobMonitor, type MonitorCallbacks } from "../lib/job-monitor";
import type { JobAttempt, JobEvent } from "../lib/api";

const jobId = "test-job";
const makeEvent = (sequence: number, type: string): JobEvent => ({
  id: String(sequence), jobId, sequenceNo: String(sequence), attemptId: sequence > 1 ? "attempt-1" : null,
  type, actor: { type: "worker", id: "worker-1" }, message: null, details: {}, occurredAt: "2026-01-01T00:00:00Z",
});
const makeAttempt = (status: string): JobAttempt => ({
  id: "attempt-1", jobId, attemptNo: 1, workerId: "worker-1", status,
  startedAt: "2026-01-01T00:00:00Z", endedAt: status === "running" ? null : "2026-01-01T00:00:01Z",
  durationMs: status === "running" ? null : "1000", errorCode: null, errorMessage: null,
});
async function waitFor(condition: () => boolean) {
  for (let i = 0; i < 100; i++) { if (condition()) return; await delay(5); }
  throw new Error("Timed out waiting for dashboard state");
}

test("reconnect catches up missed events and attempts without duplicates", async () => {
  let savedEvents = [makeEvent(1, "job.created"), makeEvent(2, "attempt.started")];
  let savedAttempts = [makeAttempt("running")];
  let status = "running";
  const displayedEvents: JobEvent[] = [];
  let displayedAttempts: JobAttempt[] = [];
  let displayedStatus = "";
  const connections: string[] = [];
  const streams: { url: string; source: EventSource; closed: boolean }[] = [];
  const read = (async (url: string) => {
    if (url.includes("/events?")) {
      const after = Number(new URL(url, "http://local").searchParams.get("after"));
      const events = savedEvents.filter((event) => Number(event.sequenceNo) > after);
      return { events, nextCursor: events.at(-1)?.sequenceNo ?? String(after), hasMore: false };
    }
    if (url.includes("/attempts?")) return { attempts: savedAttempts, nextCursor: 1, hasMore: false };
    return { id: jobId, status };
  }) as typeof import("../lib/api").getJson;
  const callbacks: MonitorCallbacks = {
    job: (job) => { displayedStatus = job.status; },
    jobError: (message) => { throw new Error(message); },
    attempts: (attempts) => { displayedAttempts = attempts; },
    attemptsError: () => { throw new Error("Unexpected attempt error"); },
    event: (event) => { displayedEvents.push(event); },
    connection: (state) => { connections.push(state); },
  };
  const stop = startJobMonitor(jobId, callbacks, { read, reconnectDelay: 1, stream: (url) => {
    const entry = { url, source: {} as EventSource, closed: false };
    entry.source.close = () => { entry.closed = true; };
    streams.push(entry);
    return entry.source;
  } });
  try {
    await waitFor(() => streams.length === 1 && displayedAttempts.length === 1 && displayedStatus === "running");
    const first = streams[0].source;
    first.onopen?.call(first, new Event("open"));
    assert.deepEqual(displayedEvents.map((event) => event.sequenceNo), ["1", "2"]);
    assert.match(streams[0].url, /after=2$/);
    assert.equal(displayedAttempts[0].status, "running");

    // The browser disconnects. The worker finishes while its event stream is down.
    first.onerror?.call(first, new Event("error"));
    assert.equal(streams[0].closed, true);
    assert.equal(connections.at(-1), "reconnecting");
    savedEvents = [...savedEvents, makeEvent(3, "attempt.succeeded"), makeEvent(4, "job.succeeded")];
    savedAttempts = [makeAttempt("succeeded")];
    status = "succeeded";
    await waitFor(() => streams.length === 2 && displayedAttempts[0]?.status === "succeeded" && displayedStatus === "succeeded");
    const resumed = streams[1].source;
    resumed.onopen?.call(resumed, new Event("open"));
    assert.match(streams[1].url, /after=4$/);
    assert.deepEqual(displayedEvents.map((event) => event.sequenceNo), ["1", "2", "3", "4"]);
    assert.deepEqual(displayedEvents.map((event) => event.type), ["job.created", "attempt.started", "attempt.succeeded", "job.succeeded"]);
    assert.equal(connections.at(-1), "live");

    // A replayed event must not be applied a second time.
    resumed.onmessage?.call(resumed, new MessageEvent("message", { data: JSON.stringify(savedEvents[3]) }));
    assert.deepEqual(displayedEvents.map((event) => event.sequenceNo), ["1", "2", "3", "4"]);
  } finally { stop(); }
  assert.equal(streams.at(-1)?.closed, true);
});
