export type JobSummary = {
  id: string; jobType: string; status: string; createdAt: string; startedAt: string | null;
  finishedAt: string | null; attemptsStarted: number; maxAttempts: number; attemptLimit: number;
  workerId: string | null; durationMs: number | null;
};
export type JobDetail = {
  id: string; jobType: string; status: string; payload: unknown; result: unknown;
  attemptsStarted: number; maxAttempts: number; attemptLimit: number; createdAt: string; startedAt: string | null;
  finishedAt: string | null; runAt: string;
  currentAttempt: { id: string; attemptNo: number; status: string; workerId: string; startedAt: string; endedAt: string | null } | null;
};
export type JobEvent = {
  id: string; jobId: string; sequenceNo: string; attemptId: string | null; type: string;
  actor: { type: string; id: string | null }; message: string | null;
  details: Record<string, unknown>; occurredAt: string;
};
export type JobPage = { jobs: JobSummary[]; nextCursor: string | null; hasMore: boolean };
export type EventPage = { events: JobEvent[]; nextCursor: string; hasMore: boolean };
export type JobAttempt = { id: string; jobId: string; attemptNo: number; workerId: string; status: string; startedAt: string; endedAt: string | null; durationMs: string | null; errorCode: string | null; errorMessage: string | null };
export type AttemptPage = { attempts: JobAttempt[]; nextCursor: number; hasMore: boolean };

export class ApiError extends Error {
  constructor(public status: number) { super(status === 404 ? "Job not found" : `Request failed (${status})`); }
}
export async function getJson<T>(url: string, signal?: AbortSignal): Promise<T> {
  const response = await fetch(url, { signal, cache: "no-store" });
  if (!response.ok) throw new ApiError(response.status);
  return response.json() as Promise<T>;
}
export function dateTime(value: string | null): string {
  if (!value) return "—";
  return new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "medium" }).format(new Date(value));
}
export function duration(value: number | null): string {
  if (value === null) return "—";
  if (value < 1000) return `${Math.round(value)} ms`;
  if (value < 60000) return `${(value / 1000).toFixed(1)} s`;
  return `${Math.floor(value / 60000)}m ${Math.floor((value % 60000) / 1000)}s`;
}
export function label(value: string): string { return value.replaceAll("_", " ").replaceAll(".", " · "); }

// Avoid exposing common secret fields in the interface; event storage itself is unchanged.
export function safeJson(value: unknown): string {
  const seen = new WeakSet<object>();
  return JSON.stringify(value, (key, current: unknown) => {
    if (/password|secret|token|authorization|api.?key/i.test(key)) return "[redacted]";
    if (typeof current === "string" && current.length > 1000) return `${current.slice(0, 1000)}… [truncated]`;
    if (typeof current === "object" && current !== null) {
      if (seen.has(current)) return "[circular]";
      seen.add(current);
    }
    return current;
  }, 2) ?? "null";
}
