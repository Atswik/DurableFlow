import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import type { FastifyReply } from "fastify";
import type { Pool } from "pg";
import { getJobEvents } from "@durableflow/database";

type EventPage = NonNullable<Awaited<ReturnType<typeof getJobEvents>>>;

/** Send durable pages in order, then poll for new events until the client disconnects. */
export async function streamJobEvents(
  reply: FastifyReply, pool: Pool, jobId: string, initialCursor: string, initialPage: EventPage, shutdown: AbortSignal,
): Promise<void> {
  const response = reply.raw;
  const controller = new AbortController();
  const close = () => controller.abort();
  response.once("close", close);
  response.once("error", close);
  shutdown.addEventListener("abort", close, { once: true });
  if (response.destroyed || shutdown.aborted) close();
  reply.hijack();
  try {
    if (controller.signal.aborted) return;
    response.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      "X-Accel-Buffering": "no",
    });
    response.flushHeaders();
    // A comment opens the stream without changing the client's last event ID.
    response.write(": connected\n\n");
    let cursor = initialCursor;
    let page: EventPage | null = initialPage;
    let lastKeepalive = Date.now();
    while (!controller.signal.aborted) {
      for (const event of page.events) {
        const frame = `id: ${event.sequenceNo}\ndata: ${JSON.stringify(event)}\n\n`;
        // write(false) still buffers the frame. Pause database reads until the client drains it.
        if (!response.write(frame)) {
          await once(response, "drain", { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]) });
        }
        cursor = event.sequenceNo;
      }
      if (controller.signal.aborted) break;
      if (!page.hasMore) {
        await delay(1000, undefined, { signal: controller.signal });
        if (Date.now() - lastKeepalive >= 15_000) {
          if (!response.write(": keepalive\n\n")) {
            await once(response, "drain", { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]) });
          }
          lastKeepalive = Date.now();
        }
      }
      // Requery by per-job sequence; the database, not the socket, is the source of truth.
      page = await getJobEvents(pool, jobId, cursor, 100);
      if (!page) break;
    }
  } catch (error) {
    if (!controller.signal.aborted) {
      reply.log.error({ err: error, jobId }, "Event stream stopped");
      // Stop holding a socket when a slow client never drains or a query fails.
      response.destroy();
    }
  } finally {
    controller.abort();
    response.removeListener("close", close);
    response.removeListener("error", close);
    shutdown.removeEventListener("abort", close);
    if (!response.destroyed) response.end();
  }
}
