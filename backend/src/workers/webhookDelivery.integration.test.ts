import test, { after } from "node:test";
import assert from "node:assert/strict";
import { createHmac, randomUUID } from "node:crypto";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { Queue } from "bullmq";
import { Redis } from "ioredis";
import { testPool } from "../config/testDatabase.js";
import { testRedisUrl } from "../config/testRedis.js";
import { processWebhookDelivery, startWebhookDeliveryWorker } from "./webhookDelivery.js";
import { encryptWebhookSecret } from "../utils/webhookSecrets.js";
import { decryptWebhookSecret } from "../utils/webhookSecrets.js";

type Observation = { body: Buffer; eventId: string | undefined; signature: string | undefined };
const runId = randomUUID();
const records: Array<{ eventId: string; endpointId: string; deliveryId: string }> = [];
const queueNames: string[] = [];

async function receiver(responder: (request: IncomingMessage, response: ServerResponse, observation: Observation) => void) {
  const observations: Observation[] = [];
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", chunk => chunks.push(Buffer.from(chunk)));
    request.on("end", () => {
      const observation = {
        body: Buffer.concat(chunks),
        eventId: request.headers["x-financial-event-id"] as string | undefined,
        signature: request.headers["x-financial-signature"] as string | undefined,
      };
      observations.push(observation);
      responder(request, response, observation);
    });
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return {
    observations,
    url: `http://127.0.0.1:${address.port}/webhook`,
    close: () => new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve())),
  };
}

async function fixture(url: string, secret = `secret-${randomUUID()}`) {
  const eventId = randomUUID();
  const endpointId = randomUUID();
  const deliveryId = randomUUID();
  const eventType = "transfer.posted";
  const payload = { transactionId: randomUUID(), amountMinor: "12345", currency: "INR" };
  await testPool.query(`INSERT INTO outbox_events(id,event_type,aggregate_type,aggregate_id,payload) VALUES($1,$2,'journal_transaction',$3,$4::jsonb)`, [eventId,eventType,randomUUID(),JSON.stringify(payload)]);
  const storedPayload = (await testPool.query<{ payload: typeof payload }>(`SELECT payload FROM outbox_events WHERE id=$1`, [eventId])).rows[0]!.payload;
  await testPool.query(`INSERT INTO webhook_endpoints(id,url,secret_ciphertext,active) VALUES($1,$2,$3,true)`, [endpointId,url,encryptWebhookSecret(secret)]);
  await testPool.query(`INSERT INTO webhook_deliveries(id,outbox_event_id,endpoint_id) VALUES($1,$2,$3)`, [deliveryId,eventId,endpointId]);
  records.push({ eventId, endpointId, deliveryId });
  return { eventId, endpointId, deliveryId, eventType, payload: storedPayload, secret };
}

async function state(deliveryId: string) {
  const result = await testPool.query<{ status: string; attempts: number; next_attempt_at: Date; last_status_code: number | null; last_error: string | null; delivered_at: Date | null }>(
    `SELECT status,attempts,next_attempt_at,last_status_code,last_error,delivered_at FROM webhook_deliveries WHERE id=$1`, [deliveryId]);
  assert.equal(result.rowCount, 1);
  return result.rows[0]!;
}

async function waitFor(predicate: () => Promise<boolean>, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  assert.fail(`Condition not met within ${timeoutMs}ms`);
}

async function runQueue(deliveryId: string, opts: { attempts?: number; delay?: number } = {}) {
  const queueName = `webhook-delivery-it-${runId}-${randomUUID()}`;
  queueNames.push(queueName);
  const queueRedis = new Redis(testRedisUrl, { maxRetriesPerRequest: null });
  const queue = new Queue(queueName, { connection: queueRedis });
  const { worker, connection } = startWebhookDeliveryWorker(queueName, testRedisUrl, testPool, { allowPrivateNetworks: true, allowInsecureHttp: true }, false);
  await worker.waitUntilReady();
  await queue.add("deliver", { id: deliveryId }, {
    jobId: deliveryId,
    attempts: opts.attempts ?? 8,
    backoff: { type: "fixed", delay: opts.delay ?? 20 },
    removeOnComplete: false,
  });
  return { queue, queueRedis, worker, connection };
}

async function closeQueue(handles: Awaited<ReturnType<typeof runQueue>>) {
  await handles.worker.close();
  await handles.connection.quit();
  await handles.queue.obliterate({ force: true });
  await handles.queue.close();
  await handles.queueRedis.quit();
}

after(async () => {
  for (const queueName of queueNames) {
    const redis = new Redis(testRedisUrl, { maxRetriesPerRequest: null });
    const queue = new Queue(queueName, { connection: redis });
    await queue.obliterate({ force: true }).catch(() => undefined);
    await queue.close();
    await redis.quit();
  }
  if (records.length) {
    const eventIds = records.map(record => record.eventId);
    const endpointIds = records.map(record => record.endpointId);
    await testPool.query(`DELETE FROM webhook_deliveries WHERE id=ANY($1::uuid[])`, [records.map(record => record.deliveryId)]);
    await testPool.query(`DELETE FROM webhook_endpoints WHERE id=ANY($1::uuid[])`, [endpointIds]);
    await testPool.query(`DELETE FROM outbox_events WHERE id=ANY($1::uuid[])`, [eventIds]);
  }
});

test("webhook 200 marks delivery successful and signs the exact transmitted body", async () => {
  const local = await receiver((_request, response) => { response.writeHead(200); response.end("ok"); });
  const item = await fixture(local.url);
  const handles = await runQueue(item.deliveryId);
  try {
    await waitFor(async () => (await state(item.deliveryId)).status === "DELIVERED");
    const stored = await state(item.deliveryId);
    assert.equal(stored.attempts, 1);
    assert.equal(stored.last_status_code, 200);
    assert.ok(stored.delivered_at);
    const storedSecret = (await testPool.query<{ secret_ciphertext: string }>(`SELECT secret_ciphertext FROM webhook_endpoints WHERE id=$1`, [item.endpointId])).rows[0]!.secret_ciphertext;
    assert.notEqual(storedSecret, item.secret);
    assert.equal(decryptWebhookSecret(storedSecret), item.secret);
    assert.equal(local.observations.length, 1);
    const observation = local.observations[0]!;
    const expectedBody = Buffer.from(JSON.stringify({ id: item.eventId, type: item.eventType, data: item.payload }));
    assert.deepEqual(observation.body, expectedBody);
    assert.equal(observation.eventId, item.eventId);
    assert.equal(observation.signature, createHmac("sha256", item.secret).update(observation.body).digest("hex"));
  } finally { await closeQueue(handles); await local.close(); }
});

test("HTTP 500 is recorded for retry and later success stops delivery retries", async () => {
  const statuses = [500, 200];
  const local = await receiver((_request, response) => { response.writeHead(statuses.shift() ?? 200); response.end(); });
  const item = await fixture(local.url);
  const handles = await runQueue(item.deliveryId, { delay: 300 });
  try {
    await waitFor(async () => (await state(item.deliveryId)).attempts >= 1);
    const failed = await state(item.deliveryId);
    assert.equal(failed.status, "PENDING");
    assert.equal(failed.attempts, 1);
    assert.equal(failed.last_status_code, 500);
    assert.match(failed.last_error ?? "", /HTTP 500/);
    const scheduled = await testPool.query<{ seconds: number }>(`SELECT EXTRACT(EPOCH FROM (next_attempt_at-NOW()))::float seconds FROM webhook_deliveries WHERE id=$1`, [item.deliveryId]);
    assert.ok(scheduled.rows[0]!.seconds >= 9 && scheduled.rows[0]!.seconds <= 11);
    await waitFor(async () => (await state(item.deliveryId)).status === "DELIVERED");
    const delivered = await state(item.deliveryId);
    assert.equal(delivered.attempts, 2);
    assert.equal(delivered.last_status_code, 200);
    assert.equal(local.observations.length, 2);
    const first = local.observations[0]!; const second = local.observations[1]!;
    assert.deepEqual(first.body, second.body);
    for (const observation of local.observations) {
      assert.equal(observation.eventId, item.eventId);
      assert.equal(observation.signature, createHmac("sha256", item.secret).update(observation.body).digest("hex"));
    }
    const job = await handles.queue.getJob(item.deliveryId);
    assert.equal(await job?.getState(), "completed");
    await new Promise(resolve => setTimeout(resolve, 80));
    assert.equal(local.observations.length, 2);
  } finally { await closeQueue(handles); await local.close(); }
});

test("network failure stays pending with retry metadata and is not marked delivered", async () => {
  const local = await receiver((_request, response) => { response.writeHead(200); response.end(); });
  const item = await fixture(local.url);
  await local.close();
  const handles = await runQueue(item.deliveryId, { delay: 1000 });
  try {
    await waitFor(async () => (await state(item.deliveryId)).attempts === 1);
    const stored = await state(item.deliveryId);
    assert.equal(stored.status, "PENDING");
    assert.equal(stored.last_status_code, null);
    assert.match(stored.last_error ?? "", /fetch failed|ECONNREFUSED|connect/i);
    assert.ok(stored.next_attempt_at > new Date());
    assert.equal(stored.delivered_at, null);
  } finally { await closeQueue(handles); }
});

test("repeated HTTP failures reach terminal state after eight attempts", async () => {
  const local = await receiver((_request, response) => { response.writeHead(503); response.end("unavailable"); });
  const item = await fixture(local.url);
  const handles = await runQueue(item.deliveryId, { delay: 5 });
  try {
    await waitFor(async () => (await state(item.deliveryId)).status === "FAILED", 12000);
    const stored = await state(item.deliveryId);
    assert.equal(stored.attempts, 8);
    assert.equal(stored.last_status_code, 503);
    assert.match(stored.last_error ?? "", /HTTP 503/);
    assert.equal(stored.delivered_at, null);
    assert.equal(local.observations.length, 8);
    const job = await handles.queue.getJob(item.deliveryId);
    assert.equal(await job?.getState(), "completed", "terminal failure is persisted and processor resolves on max attempts");
  } finally { await closeQueue(handles); await local.close(); }
});

test("duplicate processing of a delivered job leaves one delivery record and sends no second request", async () => {
  const local = await receiver((_request, response) => { response.writeHead(200); response.end(); });
  const item = await fixture(local.url);
  const handles = await runQueue(item.deliveryId);
  try {
    await waitFor(async () => (await state(item.deliveryId)).status === "DELIVERED");
    await processWebhookDelivery({ id: item.deliveryId }, testPool, { allowPrivateNetworks: true, allowInsecureHttp: true });
    const rows = await testPool.query<{ count: number }>(`SELECT COUNT(*)::int count FROM webhook_deliveries WHERE outbox_event_id=$1 AND endpoint_id=$2`, [item.eventId,item.endpointId]);
    assert.equal(rows.rows[0]!.count, 1);
    assert.equal((await state(item.deliveryId)).attempts, 1);
    assert.equal(local.observations.length, 1);
  } finally { await closeQueue(handles); await local.close(); }
});
