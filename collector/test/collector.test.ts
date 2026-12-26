import { afterEach, describe, expect, it, vi } from "vitest";
import worker, { COLLECT_UNTIL, type Env, MAX_BYTES, collect } from "../src/index";
import { chainJobs, jobFor, laneJobs, rawKey, weatherJobs } from "../src/schedule";

const START = Date.UTC(2026, 11, 26, 0, 0);

function fakeEnv() {
  const stored = new Map<string, ArrayBuffer>();
  const put = async (key: string, value: ArrayBuffer) => void stored.set(key, value);
  return { stored, env: { RAW: { put }, USER_AGENT: "test-agent" } as unknown as Env };
}

afterEach(() => vi.unstubAllGlobals());

describe("schedule", () => {
  it("fetches every chain control district every five minutes", () => {
    for (let offset = 0; offset < 30; offset += 5) {
      const urls = Array.from({ length: 5 }, (_, i) => jobFor(START + (offset + i) * 60_000).url);
      for (const job of chainJobs) expect(urls).toContain(job.url);
    }
  });

  it("reaches every lane closure and weather feed within an hour", () => {
    const urls = new Set(Array.from({ length: 60 }, (_, i) => jobFor(START + i * 60_000).url));
    for (const job of [...laneJobs, ...weatherJobs]) expect(urls).toContain(job.url);
  });

  it("files snapshots by UTC date", () => {
    expect(rawKey(chainJobs[0], new Date("2026-12-26T00:31:19.500Z"))).toBe(
      "raw/chain_controls/dt=2026-12-26/d03/20261226T003119Z.json.gz",
    );
  });
});

describe("collect", () => {
  it("stores the exact feed body, gzipped", async () => {
    const body = '{"data": [{"cc": {"index": "é"}}]}';
    const fetchMock = vi.fn(async (_url: string, _init: RequestInit) => new Response(body));
    vi.stubGlobal("fetch", fetchMock);
    const { env, stored } = fakeEnv();

    const key = await collect(chainJobs[0], env, 0);

    const stream = new Blob([stored.get(key)!]).stream();
    const text = await new Response(stream.pipeThrough(new DecompressionStream("gzip"))).text();
    expect(text).toBe(body);
    expect(fetchMock.mock.calls[0][1].headers).toMatchObject({ "User-Agent": "test-agent" });
  });

  it("retries once after a failure", async () => {
    const replies = [new Response("busy", { status: 503 }), new Response("{}")];
    vi.stubGlobal("fetch", vi.fn(async () => replies.shift()));
    const { env, stored } = fakeEnv();
    await collect(chainJobs[0], env, 0);
    expect(stored.size).toBe(1);
  });

  it("refuses a file that would threaten the free storage limit", async () => {
    // Random text barely compresses, so this stays over the limit once gzipped.
    const noise = Array.from({ length: MAX_BYTES * 2 }, () =>
      String.fromCharCode(97 + Math.floor(Math.random() * 26)),
    ).join("");
    vi.stubGlobal("fetch", vi.fn(async () => new Response(`{"data": "${noise}"}`)));
    const { env, stored } = fakeEnv();
    await expect(collect(chainJobs[0], env, 0)).rejects.toThrow("over the 40000 limit");
    expect(stored.size).toBe(0);
  });

  it("stops for good when the season ends", async () => {
    const fetchMock = vi.fn(async () => new Response("{}"));
    vi.stubGlobal("fetch", fetchMock);
    const { env, stored } = fakeEnv();
    const run = (scheduledTime: number) =>
      worker.scheduled({ scheduledTime } as ScheduledController, env);

    await run(COLLECT_UNTIL);
    expect(fetchMock).not.toHaveBeenCalled();
    await run(COLLECT_UNTIL - 60_000);
    expect(stored.size).toBe(1);
  });

  it("stores nothing when the feed returns an error page", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response("<html>Maintenance</html>")));
    const { env, stored } = fakeEnv();
    await expect(collect(chainJobs[0], env, 0)).rejects.toThrow("did not return a JSON object");
    expect(stored.size).toBe(0);
  });
});
