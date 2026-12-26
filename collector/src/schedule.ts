import feeds from "../../config/feeds.json";

export interface Job {
  source: "chain_controls" | "lane_closures" | "weather";
  scope: string;
  url: string;
}

const pad = (n: number) => String(n).padStart(2, "0");

const caltrans = (kind: "cc" | "lcs", d: number) =>
  `https://cwwp2.dot.ca.gov/data/d${d}/${kind}/${kind}StatusD${pad(d)}.json`;

export const chainJobs: Job[] = feeds.districts.map((d) => ({
  source: "chain_controls",
  scope: `d${pad(d)}`,
  url: caltrans("cc", d),
}));

export const laneJobs: Job[] = feeds.districts.map((d) => ({
  source: "lane_closures",
  scope: `d${pad(d)}`,
  url: caltrans("lcs", d),
}));

export const weatherJobs: Job[] = feeds.passes.map((p) => ({
  source: "weather",
  scope: p.id,
  url: `https://api.weather.gov/gridpoints/${p.grid}`,
}));

/**
 * Pick the single feed to fetch this minute. Every chain control district comes
 * round once per cycle; lane closures and weather take turns in the last two slots.
 */
export function jobFor(epochMs: number): Job {
  const minute = Math.floor(epochMs / 60_000);
  const cycleLength = chainJobs.length + 2;
  const slot = minute % cycleLength;
  const cycle = Math.floor(minute / cycleLength);
  if (slot < chainJobs.length) return chainJobs[slot];
  if (slot === chainJobs.length) return laneJobs[cycle % laneJobs.length];
  return weatherJobs[cycle % weatherJobs.length];
}

/** raw/<source>/dt=<UTC date>/<scope>/<UTC timestamp>.json.gz, also used by collect.py. */
export function rawKey(job: Job, at: Date): string {
  const iso = at.toISOString();
  const stamp = iso.slice(0, 19).replace(/[-:]/g, "") + "Z";
  return `raw/${job.source}/dt=${iso.slice(0, 10)}/${job.scope}/${stamp}.json.gz`;
}
