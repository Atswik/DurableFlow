"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useRef, useState, type FormEvent } from "react";
import { Icon } from "./shell";

type JobType = "demo.add" | "demo.sleep" | "demo.flaky";

export function CreateJobForm() {
  const router = useRouter();
  const [jobType, setJobType] = useState<JobType>("demo.sleep");
  const [a, setA] = useState("2");
  const [b, setB] = useState("3");
  const [duration, setDuration] = useState("10000");
  const [failAttempts, setFailAttempts] = useState("1");
  const [maxAttempts, setMaxAttempts] = useState("3");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState("");
  const inFlight = useRef(false);
  const submission = useRef<{ body: string; key: string } | null>(null);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (inFlight.current) return;
    const count = Number(maxAttempts);
    const payload = jobType === "demo.add" ? { a: Number(a), b: Number(b) }
      : jobType === "demo.sleep" ? { durationMs: Number(duration) }
      : { failAttempts: Number(failAttempts) };
    const validPayload = jobType === "demo.add" ? a.trim() !== "" && b.trim() !== "" && Number.isFinite(Number(a)) && Number.isFinite(Number(b))
      : jobType === "demo.sleep" ? duration.trim() !== "" && Number.isInteger(Number(duration)) && Number(duration) >= 0 && Number(duration) <= 60000
      : failAttempts.trim() !== "" && Number.isInteger(Number(failAttempts)) && Number(failAttempts) >= 0 && Number(failAttempts) <= 100;
    if (!validPayload || !Number.isInteger(count) || count < 1 || count > 100 || maxAttempts.trim() === "") {
      setError("Check the input values and try again."); return;
    }
    const body = JSON.stringify({ jobType, payload, maxAttempts: count });
    if (!submission.current || submission.current.body !== body) submission.current = { body, key: crypto.randomUUID() };
    inFlight.current = true; setSubmitting(true); setError("");
    try {
      const response = await fetch("/api/v1/jobs", {
        method: "POST", headers: { "Content-Type": "application/json", "Idempotency-Key": submission.current.key }, body,
      });
      if (!response.ok) {
        setError(response.status === 409 ? "This submission conflicts with an existing request. Change the inputs to start a new submission." : response.status === 400 ? "The API rejected these inputs. Check the values and try again." : "The request could not be completed. Try again with the same inputs.");
        return;
      }
      const job: unknown = await response.json();
      if (typeof job !== "object" || job === null || !("id" in job) || typeof job.id !== "string" || !/^[0-9a-f-]{36}$/i.test(job.id)) throw new Error("Invalid response");
      router.push(`/jobs/${job.id}`);
    } catch {
      setError("Could not confirm whether the job was created. Check the API connection and retry with the same inputs on this page. Leaving the page or changing the inputs starts a new submission and could create another job.");
    } finally { inFlight.current = false; setSubmitting(false); }
  }

  return <div className="page create-page">
    <Link href="/jobs" className="back-link"><Icon name="back" size={16}/> All jobs</Link>
    <div className="eyebrow">NEW JOB</div>
    <div className="page-heading"><div><h1>Create a job</h1><p>Choose a task and its input. A worker will process it when it is available.</p></div></div>
    <section className="panel create-panel" aria-labelledby="create-heading">
      <div className="panel-heading"><div><div className="heading-line"><span className="heading-icon"><Icon name="terminal" size={18}/></span><h2 id="create-heading">Job configuration</h2></div><p>Configure one of the available demo tasks.</p></div></div>
      <form className="create-form" onSubmit={submit}>
        <label className="form-field"><span>Job type</span><select value={jobType} onChange={(event) => { setJobType(event.target.value as JobType); setError(""); }} disabled={submitting}><option value="demo.sleep">demo.sleep — wait for a duration</option><option value="demo.add">demo.add — add two numbers</option><option value="demo.flaky">demo.flaky — simulate failures and retry</option></select></label>
        <div className="form-divider"/><div><h3>Task input</h3><p className="form-help">{jobType === "demo.sleep" ? "Keep a worker busy so you can observe the job running." : jobType === "demo.add" ? "The worker will calculate the sum of these numbers." : "The task fails the specified number of attempts before it succeeds."}</p></div>
        {jobType === "demo.add" ? <div className="form-row"><label className="form-field"><span>First number</span><input type="number" step="any" required value={a} onChange={(event) => setA(event.target.value)} disabled={submitting}/></label><label className="form-field"><span>Second number</span><input type="number" step="any" required value={b} onChange={(event) => setB(event.target.value)} disabled={submitting}/></label></div> : jobType === "demo.sleep" ? <label className="form-field"><span>Duration in milliseconds</span><input type="number" min="0" max="60000" step="1" required value={duration} onChange={(event) => setDuration(event.target.value)} disabled={submitting}/><small>0–60,000 milliseconds. 10,000 milliseconds is 10 seconds.</small></label> : <label className="form-field"><span>Attempts to fail</span><input type="number" min="0" max="100" step="1" required value={failAttempts} onChange={(event) => setFailAttempts(event.target.value)} disabled={submitting}/><small>Choose fewer failures than the maximum attempts to see a successful retry.</small></label>}
        <div className="form-divider"/><label className="form-field"><span>Maximum attempts</span><input type="number" min="1" max="100" step="1" required value={maxAttempts} onChange={(event) => setMaxAttempts(event.target.value)} disabled={submitting}/><small>Includes the first attempt. Allowed: 1–100.</small></label>
        {error && <p className="form-error" role="alert">{error}</p>}
        <div className="form-actions"><Link className="button" href="/jobs" aria-disabled={submitting} onClick={(event) => { if (submitting) event.preventDefault(); }}>Cancel</Link><button className="button button-primary" type="submit" disabled={submitting}>{submitting ? "Creating…" : "Create job"}</button></div>
      </form>
    </section>
  </div>;
}
