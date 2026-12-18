import test, { after, before } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { app, closeHealthDependencies } from "../server.js";
import { testPool } from "../config/testDatabase.js";

const operatorToken = process.env.API_OPERATOR_TOKEN ?? "test-operator-token-for-integration-suite-0001";
const reviewerToken = process.env.API_REVIEWER_TOKEN ?? "test-reviewer-token-for-integration-suite-0001";
let server: ReturnType<typeof app.listen>;
let baseUrl: string;

before(async () => {
  server = app.listen(0, "127.0.0.1");
  await new Promise<void>(resolve => server.once("listening", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  baseUrl = `http://127.0.0.1:${address.port}`;
});

after(async () => {
  if (server) await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  await closeHealthDependencies();
});

test("request IDs are safely accepted or regenerated and returned in the response header", async () => {
  const supplied = "12345678-1234-4234-8234-123456789abc";
  const accepted = await fetch(`${baseUrl}/api/v1`, { headers: { "x-request-id": supplied } });
  assert.equal(accepted.headers.get("x-request-id"), supplied);
  const replaced = await fetch(`${baseUrl}/api/v1`, { headers: { "x-request-id": "not-a-valid-uuid" } });
  const generated = replaced.headers.get("x-request-id");
  assert.ok(generated && /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(generated));
});

test("liveness and readiness are distinct and do not reveal dependency details", async () => {
  const live = await fetch(`${baseUrl}/health/live`);
  assert.equal(live.status, 200);
  assert.deepEqual(await live.json(), { status: "alive" });
  const ready = await fetch(`${baseUrl}/health/ready`);
  assert.equal(ready.status, 200);
  assert.deepEqual(await ready.json(), { status: "ready" });
});

test("operator routes reject unauthenticated requests without creating idempotency records", async () => {
  const key = `security-${randomUUID()}`;
  const response = await fetch(`${baseUrl}/api/v1/transfers`, {
    method: "POST", headers: { "content-type": "application/json", "idempotency-key": key },
    body: JSON.stringify({ sourceAccountNumber: "missing1", destinationAccountNumber: "missing2", amountMinor: "1", currency: "INR" }),
  });
  assert.equal(response.status, 401);
  assert.equal((await response.json() as { code: string }).code, "UNAUTHORIZED");
  const invalid = await fetch(`${baseUrl}/api/v1/transfers`, { method: "POST", headers: { authorization: "Bearer definitely-not-a-valid-token" } });
  assert.equal(invalid.status, 401);
  assert.equal((await testPool.query(`SELECT COUNT(*)::int count FROM idempotency_keys WHERE key=$1`, [key])).rows[0]?.count, 0);
});

test("risk review routes require reviewer role and accept reviewer credentials", async () => {
  const forbidden = await fetch(`${baseUrl}/api/v1/risk/reviews`, { headers: { authorization: `Bearer ${operatorToken}` } });
  assert.equal(forbidden.status, 403);
  const allowed = await fetch(`${baseUrl}/api/v1/risk/reviews`, { headers: { authorization: `Bearer ${reviewerToken}` } });
  assert.equal(allowed.status, 200);
  assert.ok(Array.isArray((await allowed.json() as { data: unknown[] }).data));
});

test("reviewer identity comes from authentication rather than request data", async () => {
  const transactionId = randomUUID();
  const assessmentId = randomUUID();
  const reviewId = randomUUID();
  await testPool.query(`INSERT INTO journal_transactions(id,reference,description,currency) VALUES($1,$2,'Security review fixture','INR')`, [transactionId, `SECURITY-${transactionId}`]);
  await testPool.query(`INSERT INTO risk_assessments(id,journal_transaction_id,score,reasons,decision) VALUES($1,$2,80,'[]'::jsonb,'REVIEW')`, [assessmentId, transactionId]);
  await testPool.query(`INSERT INTO risk_reviews(id,assessment_id) VALUES($1,$2)`, [reviewId, assessmentId]);
  try {
    const blocked = await fetch(`${baseUrl}/api/v1/risk/reviews/${reviewId}/resolve`, {
      method: "POST", headers: { authorization: `Bearer ${operatorToken}`, "content-type": "application/json" }, body: JSON.stringify({ reviewer: "spoofed", outcome: "APPROVE" }),
    });
    assert.equal(blocked.status, 403);
    const resolved = await fetch(`${baseUrl}/api/v1/risk/reviews/${reviewId}/resolve`, {
      method: "POST", headers: { authorization: `Bearer ${reviewerToken}`, "content-type": "application/json" }, body: JSON.stringify({ reviewer: "spoofed", outcome: "APPROVE" }),
    });
    assert.equal(resolved.status, 200);
    const stored = await testPool.query<{ status: string; reviewer: string }>(`SELECT status,reviewer FROM risk_reviews WHERE id=$1`, [reviewId]);
    assert.equal(stored.rows[0]?.status, "RESOLVED");
    assert.equal(stored.rows[0]?.reviewer, process.env.API_REVIEWER_NAME ?? "integration-reviewer");
  } finally {
    await testPool.query(`DELETE FROM risk_reviews WHERE id=$1`, [reviewId]);
    await testPool.query(`DELETE FROM risk_assessments WHERE id=$1`, [assessmentId]);
    await testPool.query(`DELETE FROM journal_transactions WHERE id=$1`, [transactionId]);
  }
});

test("malformed and oversized JSON receive bounded JSON errors", async () => {
  const malformed = await fetch(`${baseUrl}/api/v1/transfers`, {
    method: "POST", headers: { authorization: `Bearer ${operatorToken}`, "content-type": "application/json" }, body: "{bad json",
  });
  assert.equal(malformed.status, 400);
  assert.equal((await malformed.json() as { code: string }).code, "INVALID_JSON");
  const oversized = await fetch(`${baseUrl}/api/v1/transfers`, {
    method: "POST", headers: { authorization: `Bearer ${operatorToken}`, "content-type": "application/json" }, body: JSON.stringify({ value: "x".repeat(101 * 1024) }),
  });
  assert.equal(oversized.status, 413);
  assert.equal((await oversized.json() as { code: string }).code, "REQUEST_TOO_LARGE");
});

test("security headers are present and cross-origin access stays disabled by default", async () => {
  const response = await fetch(`${baseUrl}/api/v1`);
  assert.equal(response.headers.get("x-content-type-options"), "nosniff");
  assert.equal(response.headers.get("access-control-allow-origin"), null);
});

test("webhook registration refuses HTTPS destinations resolving to private addresses", async () => {
  const beforeCount = (await testPool.query<{ count: number }>(`SELECT COUNT(*)::int count FROM webhook_endpoints`)).rows[0]!.count;
  const response = await fetch(`${baseUrl}/api/v1/webhook-endpoints`, {
    method: "POST", headers: { authorization: `Bearer ${operatorToken}`, "content-type": "application/json" },
    body: JSON.stringify({ url: "https://127.0.0.1/collect", secret: "integration-secret-long-enough" }),
  });
  assert.equal(response.status, 400);
  assert.equal((await testPool.query<{ count: number }>(`SELECT COUNT(*)::int count FROM webhook_endpoints`)).rows[0]!.count, beforeCount);
});

test("webhook endpoint registration has a dedicated per-IP limit", async () => {
  const statuses: number[] = [];
  for (let index = 0; index < 21; index++) {
    const response = await fetch(`${baseUrl}/api/v1/webhook-endpoints`, {
      method: "POST", headers: { authorization: `Bearer ${operatorToken}`, "content-type": "application/json" },
      body: JSON.stringify({ url: "http://invalid.example", secret: "integration-secret-long-enough" }),
    });
    statuses.push(response.status);
  }
  assert.ok(statuses.some(status => status === 429));
  assert.equal(statuses.at(-1), 429);
});

test("operator metrics include safe HTTP, backlog, delivery, review, and queue state", async () => {
  const response = await fetch(`${baseUrl}/metrics`, { headers: { authorization: `Bearer ${operatorToken}` } });
  assert.equal(response.status, 200);
  const metrics = await response.json() as { httpRequests: unknown[]; outbox: { pending: number }; webhookDeliveries: Record<string, number>; pendingRiskReviews: number; queues: { financialEvents: { states: Record<string, number>; completedPerMinuteLastHour: number[] }; webhookDeliveries: { states: Record<string, number>; failedPerMinuteLastHour: number[] } } };
  assert.ok(Array.isArray(metrics.httpRequests));
  assert.equal(typeof metrics.outbox.pending, "number");
  assert.equal(typeof metrics.pendingRiskReviews, "number");
  assert.ok("waiting" in metrics.queues.financialEvents.states);
  assert.ok(Array.isArray(metrics.queues.financialEvents.completedPerMinuteLastHour));
  assert.ok(metrics.webhookDeliveries && typeof metrics.webhookDeliveries === "object");
});
