import { ApiError, getJson, type AttemptPage, type EventPage, type JobAttempt, type JobDetail, type JobEvent } from "./api";

export type MonitorCallbacks = {
  job: (value: JobDetail) => void;
  jobError: (message: string) => void;
  attempts: (value: JobAttempt[]) => void;
  attemptsError: () => void;
  event: (value: JobEvent) => void;
  connection: (value: "live" | "reconnecting") => void;
};

type MonitorOptions = {
  read?: typeof getJson;
  stream?: (url: string) => EventSource;
  reconnectDelay?: number;
};

// Owns one job's connection and cursor. The caller supplies the UI state updates.
export function startJobMonitor(id: string, callbacks: MonitorCallbacks, options: MonitorOptions = {}) {
  const read = options.read ?? getJson;
  const openStream = options.stream ?? ((url) => new EventSource(url));
  const jobPath = `/api/v1/jobs/${encodeURIComponent(id)}`;
  const controller = new AbortController();
  let cursor = "0";
  let stopped = false;
  let source: EventSource | undefined;
  let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  let detailRequest: AbortController | undefined;
  let attemptRequest: AbortController | undefined;
  let opening = false;

  async function refreshJob() {
    detailRequest?.abort();
    const request = new AbortController();
    detailRequest = request;
    try {
      const job = await read<JobDetail>(jobPath, request.signal);
      if (!stopped && detailRequest === request) callbacks.job(job);
    } catch (err) {
      if (!stopped && detailRequest === request && !request.signal.aborted) callbacks.jobError(err instanceof Error ? err.message : "Could not load job");
    }
  }
  async function refreshAttempts() {
    attemptRequest?.abort();
    const request = new AbortController();
    attemptRequest = request;
    try {
      const all: JobAttempt[] = [];
      let after = 0;
      while (true) {
        const page = await read<AttemptPage>(`${jobPath}/attempts?after=${after}&limit=100`, request.signal);
        all.push(...page.attempts);
        if (!page.hasMore) break;
        if (page.nextCursor <= after) throw new Error("Invalid attempt page");
        after = page.nextCursor;
      }
      if (!stopped && attemptRequest === request) callbacks.attempts(all);
    } catch {
      if (!stopped && attemptRequest === request && !request.signal.aborted) callbacks.attemptsError();
    }
  }
  function scheduleReconnect() {
    if (stopped || reconnectTimer) return;
    source?.close(); source = undefined;
    callbacks.connection("reconnecting");
    reconnectTimer = setTimeout(() => { reconnectTimer = undefined; void connect(); }, options.reconnectDelay ?? 1500);
  }
  function applyEvent(event: JobEvent): boolean {
    if (!/^[1-9][0-9]*$/.test(event.sequenceNo) || event.jobId !== id) return false;
    const next = BigInt(event.sequenceNo);
    const last = BigInt(cursor);
    if (next <= last) return true;
    if (next !== last + 1n) return false;
    cursor = event.sequenceNo;
    callbacks.event(event);
    return true;
  }
  async function connect() {
    if (stopped || opening) return;
    opening = true;
    try {
      // Reconcile durable pages first. The stream catches events committed during catch-up.
      while (!stopped) {
        const page = await read<EventPage>(`${jobPath}/events?after=${cursor}&limit=100`, controller.signal);
        for (const event of page.events) if (!applyEvent(event)) throw new Error("Event sequence gap");
        if (!page.hasMore) break;
        if (!page.events.length) throw new Error("Invalid event page");
      }
      if (stopped) return;
      void refreshJob(); void refreshAttempts();
      source = openStream(`${jobPath}/events/stream?after=${cursor}`);
      source.onopen = () => { if (!stopped) callbacks.connection("live"); };
      source.onmessage = (message) => {
        try {
          const event = JSON.parse(message.data) as JobEvent;
          if (!applyEvent(event)) { scheduleReconnect(); return; }
          void refreshJob(); void refreshAttempts();
        } catch { scheduleReconnect(); }
      };
      source.onerror = scheduleReconnect;
    } catch (err) {
      if (!stopped) {
        if (err instanceof ApiError && err.status === 404) callbacks.jobError("Job not found");
        else scheduleReconnect();
      }
    } finally { opening = false; }
  }
  void refreshJob(); void refreshAttempts(); void connect();
  return () => { stopped = true; controller.abort(); detailRequest?.abort(); attemptRequest?.abort(); source?.close(); if (reconnectTimer) clearTimeout(reconnectTimer); };
}
