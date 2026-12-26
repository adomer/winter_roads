import { type Job, jobFor, rawKey } from "./schedule";

export interface Env {
  RAW: R2Bucket;
  USER_AGENT: string;
}

const RETRY_DELAY_MS = 5_000;
const TIMEOUT_MS = 20_000;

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
  await env.RAW.put(key, gzipped, { httpMetadata: { contentType: "application/gzip" } });
  return key;
}

export default {
  async scheduled(event, env) {
    const key = await collect(jobFor(event.scheduledTime), env);
    console.log(`stored ${key}`);
  },
} satisfies ExportedHandler<Env>;
