import { Client } from "pg";
import { mkdirSync, writeFileSync } from "node:fs";

const [baseUrl, via, runsArg] = process.argv.slice(2);
if (!baseUrl || !["direct", "pooled"].includes(via)) {
  console.error(
    "Usage: node --env-file=.env.local loadtest/run.mjs <BASE_URL> <direct|pooled> [runs]"
  );
  process.exit(1);
}
const RUNS = Number(runsArg) || 3;
const LEVELS = [100, 500, 1000];
const TIMEOUT_MS = 30000;
const COOLDOWN_MS = 5000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function p95(values) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * 0.95) - 1)];
}

// One held connection straight to Postgres (5432), opened before any load starts
const watcher = new Client({ connectionString: process.env.DATABASE_URL_DIRECT });
watcher.on("error", () => {});
await watcher.connect();

async function serverConnections() {
  const r = await watcher.query(
    `SELECT count(*)::int AS n FROM pg_stat_activity
     WHERE datname = current_database()
       AND pid <> pg_backend_pid()
       AND backend_type = 'client backend'`
  );
  return r.rows[0].n;
}

async function oneRequest() {
  const start = performance.now();
  try {
    const res = await fetch(`${baseUrl}/api/items?via=${via}`, {
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    const ms = performance.now() - start;
    if (res.status === 200) {
      await res.arrayBuffer();
      return { ok: true, ms };
    }
    let msg = `HTTP ${res.status}`;
    try {
      const body = await res.json();
      if (body.error) msg = body.error;
    } catch {}
    return { ok: false, ms, error: msg };
  } catch (err) {
    return {
      ok: false,
      ms: performance.now() - start,
      error: `network: ${err.cause?.code ?? err.message}`,
    };
  }
}

async function runLevel(concurrency) {
  let peak = 0;
  let sampling = true;
  const sampler = (async () => {
    while (sampling) {
      try {
        peak = Math.max(peak, await serverConnections());
      } catch {}
      await sleep(200);
    }
  })();

  const results = await Promise.all(
    Array.from({ length: concurrency }, () => oneRequest())
  );
  sampling = false;
  await sampler;

  const failed = results.filter((r) => !r.ok);
  const errorCounts = {};
  for (const f of failed) errorCounts[f.error] = (errorCounts[f.error] ?? 0) + 1;

  return {
    concurrency,
    errorRatePct: +((failed.length / concurrency) * 100).toFixed(1),
    p95AllMs: Math.round(p95(results.map((r) => r.ms))),
    p95OkMs: results.some((r) => r.ok)
      ? Math.round(p95(results.filter((r) => r.ok).map((r) => r.ms)))
      : null,
    peakServerConnections: peak,
    errorCounts,
  };
}

const all = [];
for (const level of LEVELS) {
  for (let run = 1; run <= RUNS; run++) {
    const row = { via, run, ...(await runLevel(level)) };
    all.push(row);
    console.log(
      `${via} | ${level} concurrent | run ${run} | errors ${row.errorRatePct}% | ` +
        `p95 all ${row.p95AllMs} ms | p95 ok ${row.p95OkMs ?? "n/a"} ms | ` +
        `peak server connections ${row.peakServerConnections}`
    );
    const first = Object.entries(row.errorCounts).sort((a, b) => b[1] - a[1])[0];
    if (first) console.log(`   most common error (${first[1]}x): ${first[0]}`);
    await sleep(COOLDOWN_MS);
  }
}

await watcher.end();
mkdirSync("loadtest/results", { recursive: true });
const file = `loadtest/results/${new Date().toISOString().slice(0, 10)}-${via}.json`;
writeFileSync(file, JSON.stringify(all, null, 2));
console.log(`Saved ${file}`);