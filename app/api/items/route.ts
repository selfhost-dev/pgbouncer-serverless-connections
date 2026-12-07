import { Client } from "pg";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

export async function GET(request: Request) {
  const via =
    new URL(request.url).searchParams.get("via") === "pooled"
      ? "pooled"
      : "direct";

  const connectionString =
    via === "pooled"
      ? process.env.DATABASE_URL_POOLED
      : process.env.DATABASE_URL_DIRECT;

  if (!connectionString) {
    return Response.json(
      { ok: false, via, error: "Missing connection string env var" },
      { status: 500 }
    );
  }

  // New client per request: mimics many small serverless instances
  const client = new Client({ connectionString, connectionTimeoutMillis: 5000 });
  client.on("error", () => {});

  try {
    await client.connect();
    const result = await client.query("SELECT pg_sleep(0.05), now() AS now");
    return Response.json({ ok: true, via, now: result.rows[0].now });
  } catch (err: any) {
    return Response.json(
      { ok: false, via, code: err.code ?? null, error: err.message },
      { status: 500 }
    );
  } finally {
    await client.end().catch(() => {});
  }
}