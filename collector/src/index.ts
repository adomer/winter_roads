import { type Job, jobFor, rawKey } from "./schedule";

export interface Env {
  RAW: R2Bucket;
  USER_AGENT: string;
}

const RETRY_DELAY_MS = 5_000;
const TIMEOUT_MS = 20_000;

// Keep the bucket inside R2's free 10 GB. One file a minute, none over MAX_BYTES, and
// nothing from COLLECT_UNTIL on: 126 days x 1,440 files x 40 KB is 7.3 GB at the very most.
export const COLLECT_UNTIL = Date.UTC(2027, 4, 1);
export const MAX_BYTES = 40_000;

async function fetchFeed(job: Job, env: Env): Promise<ArrayBuffer> {
  const response = await fetch(job.url, {
    headers: { "User-Agent": env.USER_AGENT, Accept: "application/json" },
    signal: AbortSignal.timeout(TIMEOUT_MS),
  });
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(`${job.url} answered ${response.status}`);
  }
  const body = await response.arrayBuffer();
  // Cheap check for an empty or HTML error page. Full parsing happens in Dagster.
  if (new Uint8Array(body.slice(0, 64)).find((b) => b > 32) !== 0x7b) {
    throw new Error(`${job.url} did not return a JSON object`);
  }
  return body;
}

export async function collect(
  job: Job,
  env: Env,
  retryDelayMs = RETRY_DELAY_MS,
): Promise<string> {
  let body: ArrayBuffer;
  try {
    body = await fetchFeed(job, env);
  } catch (error) {
    console.warn(`retrying: ${error}`);
    await new Promise((resolve) => setTimeout(resolve, retryDelayMs));
    body = await fetchFeed(job, env);
  }

  const key = rawKey(job, new Date());
  const gzipped = await new Response(
    new Blob([body]).stream().pipeThrough(new CompressionStream("gzip")),
  ).arrayBuffer();
  if (gzipped.byteLength > MAX_BYTES) {
    throw new Error(`${key} is ${gzipped.byteLength} bytes, over the ${MAX_BYTES} limit`);
  }
  await env.RAW.put(key, gzipped, { httpMetadata: { contentType: "application/gzip" } });
  return key;
}

export default {
  async scheduled(event, env) {
    if (event.scheduledTime >= COLLECT_UNTIL) {
      console.log("the season is over, nothing collected");
      return;
    }
    const key = await collect(jobFor(event.scheduledTime), env);
    console.log(`stored ${key}`);
  },
} satisfies ExportedHandler<Env>;
