import test, { after, before } from "node:test";
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { testPool } from "../../config/testDatabase.js";
import { app } from "../../server.js";
import { executeTransferWithOwnership, postJournalTransaction, TransferError } from "./ledger.service.js";

const runId = randomUUID();
const keyPrefix = `it-${runId}-`;
const sourceNumber = `IS${runId.replaceAll("-", "").slice(0, 12)}`;
const destinationNumber = `ID${runId.replaceAll("-", "").slice(0, 12)}`;
const sourceLedgerId = randomUUID();
const destinationLedgerId = randomUUID();
const sourceAccountId = randomUUID();
const destinationAccountId = randomUUID();
const platformLedgerId = randomUUID();
const mismatchLedgerId = randomUUID();
const seedJournalId = randomUUID();
const seedReference = `ITF-${runId}`;
let server: ReturnType<typeof app.listen>;
let baseUrl: string;
const operatorHeaders = { authorization: `Bearer ${process.env.API_OPERATOR_TOKEN ?? "test-operator-token-for-integration-suite-0001"}` };

function requestBody(amountMinor: string) {
  return { sourceAccountNumber: sourceNumber, destinationAccountNumber: destinationNumber, amountMinor, currency: "INR" };
}

function requestHash(body: ReturnType<typeof requestBody>) {
  return createHash("sha256").update(JSON.stringify(body)).digest("hex");
}

async function postTransfer(key: string, body: ReturnType<typeof requestBody>, requestId?: string) {
  const response = await fetch(`${baseUrl}/api/v1/transfers`, {
    method: "POST",
    headers: { ...operatorHeaders, ...(requestId ? { "x-request-id": requestId } : {}), "content-type": "application/json", "idempotency-key": key },
    body: JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() as Record<string, unknown> };
}

async function postJournal(id: string) {
  const response = await fetch(`${baseUrl}/api/v1/journal-transactions/${id}/post`, { method: "POST", headers: operatorHeaders });
  return { status: response.status, body: await response.json() as Record<string, unknown> };
}

async function fixtureLedgerSnapshot() {
  return testPool.query<{ ledger_account_id: string; balance_minor: string; entry_count: string; journal_count: string }>(
    `SELECT la.id AS ledger_account_id,
       COALESCE(SUM(CASE WHEN jt.status='POSTED' AND e.entry_type='CREDIT' THEN e.amount_minor::numeric
                         WHEN jt.status='POSTED' THEN -e.amount_minor::numeric ELSE 0 END),0)::text balance_minor,
       COUNT(e.id) FILTER (WHERE jt.status='POSTED')::text entry_count,
       COUNT(DISTINCT jt.id) FILTER (WHERE jt.status='POSTED')::text journal_count
     FROM ledger_accounts la LEFT JOIN ledger_entries e ON e.ledger_account_id=la.id
     LEFT JOIN journal_transactions jt ON jt.id=e.journal_transaction_id
     WHERE la.id=ANY($1::uuid[]) GROUP BY la.id ORDER BY la.id`,
    [[sourceLedgerId,destinationLedgerId,platformLedgerId,mismatchLedgerId]],
  );
}

async function fixtureRecordCounts() {
  return testPool.query<{ journal_count: string; entry_count: string; outbox_count: string }>(
    `SELECT
       (SELECT COUNT(DISTINCT e.journal_transaction_id)::text FROM ledger_entries e WHERE e.ledger_account_id=ANY($1::uuid[])) journal_count,
       (SELECT COUNT(*)::text FROM ledger_entries e WHERE e.ledger_account_id=ANY($1::uuid[])) entry_count,
       (SELECT COUNT(*)::text FROM outbox_events o WHERE o.aggregate_id IN
         (SELECT DISTINCT e.journal_transaction_id FROM ledger_entries e WHERE e.ledger_account_id=ANY($1::uuid[]))) outbox_count`,
    [[sourceLedgerId,destinationLedgerId,platformLedgerId,mismatchLedgerId]],
  );
}

async function insertExpiredReservation(key: string, body: ReturnType<typeof requestBody>, token = randomUUID()) {
  await testPool.query(
    `INSERT INTO idempotency_keys(key,request_hash,ownership_token,lease_until)
     VALUES ($1,$2,$3,NOW()-INTERVAL '1 minute')`, [key,requestHash(body),token]);
  return token;
}

async function financialEffects(key: string) {
  return testPool.query<{ journals: string; entries: string; outbox: string; resource_id: string | null }>(
    `SELECT
       (SELECT COUNT(*)::text FROM journal_transactions jt
         WHERE jt.id=(SELECT resource_id FROM idempotency_keys WHERE key=$1)) journals,
       (SELECT COUNT(*)::text FROM ledger_entries e WHERE e.journal_transaction_id=(SELECT resource_id FROM idempotency_keys WHERE key=$1)) entries,
       (SELECT COUNT(*)::text FROM outbox_events o WHERE o.aggregate_id=(SELECT resource_id FROM idempotency_keys WHERE key=$1)) outbox,
       (SELECT resource_id FROM idempotency_keys WHERE key=$1) resource_id`,
    [key]);
}

before(async () => {
  await testPool.query(`INSERT INTO accounts(id,account_number,owner_name,currency,status) VALUES
    ($1,$2,'Integration source','INR','active'),($3,$4,'Integration destination','INR','active')`,
    [sourceAccountId,sourceNumber,destinationAccountId,destinationNumber]);
  await testPool.query(`INSERT INTO ledger_accounts(id,account_id,account_name,account_type,currency) VALUES
    ($1,$2,'Integration source balance','CUSTOMER','INR'),($3,$4,'Integration destination balance','CUSTOMER','INR'),
    ($5,NULL,'Integration platform clearing','FEE','INR'),($6,$4,'Integration USD ledger','CUSTOMER','USD')`,
    [sourceLedgerId,sourceAccountId,destinationLedgerId,destinationAccountId,platformLedgerId,mismatchLedgerId]);
  await testPool.query(`INSERT INTO journal_transactions(id,reference,description,currency) VALUES($1,$2,'Integration opening funds','INR')`, [seedJournalId,seedReference]);
  await testPool.query(`INSERT INTO ledger_entries(journal_transaction_id,ledger_account_id,entry_type,amount_minor) VALUES
    ($1,$2,'CREDIT','100000000'),($1,$3,'DEBIT','100000000')`, [seedJournalId,sourceLedgerId,platformLedgerId]);
  await postJournalTransaction(seedJournalId, testPool);
  server = app.listen(0);
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  baseUrl = `http://127.0.0.1:${address.port}`;
});

after(async () => {
  if (server) await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  const client = await testPool.connect();
  try {
    await client.query("BEGIN");
    await client.query("ALTER TABLE ledger_entries DISABLE TRIGGER USER");
    const fixtureJournals = await client.query<{ journal_transaction_id: string }>(
      `SELECT DISTINCT journal_transaction_id FROM ledger_entries WHERE ledger_account_id=ANY($1::uuid[])`,
      [[sourceLedgerId,destinationLedgerId,platformLedgerId,mismatchLedgerId]],
    );
    const journalIds = [...fixtureJournals.rows.map((row) => row.journal_transaction_id), seedJournalId];
    await client.query(`DELETE FROM outbox_events WHERE aggregate_id=ANY($1::uuid[])`, [journalIds]);
    await client.query(`DELETE FROM ledger_entries WHERE ledger_account_id=ANY($1::uuid[])`, [[sourceLedgerId,destinationLedgerId,platformLedgerId,mismatchLedgerId]]);
    await client.query(`DELETE FROM journal_transactions WHERE id=ANY($1::uuid[])`, [journalIds]);
    await client.query(`DELETE FROM idempotency_keys WHERE key LIKE $1`, [`${keyPrefix}%`]);
    await client.query(`DELETE FROM ledger_accounts WHERE id=ANY($1::uuid[])`, [[sourceLedgerId,destinationLedgerId,platformLedgerId,mismatchLedgerId]]);
    await client.query(`DELETE FROM accounts WHERE id=ANY($1::uuid[])`, [[sourceAccountId,destinationAccountId]]);
    await client.query("ALTER TABLE ledger_entries ENABLE TRIGGER USER");
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
});

test("same-key concurrent identical requests create one financial effect", async () => {
  const key = `${keyPrefix}same-concurrent`;
  const body = requestBody("1000");
  const responses = await Promise.all([postTransfer(key,body),postTransfer(key,body)]);
  assert.ok(responses.every((r) => r.status === 201 || (r.status === 409 && (r.body as {message?:string}).message === "IDEMPOTENCY_REQUEST_IN_PROGRESS")));
  assert.ok(responses.some((r) => r.status === 201));
  if (responses.every((r) => r.status === 201)) {
    assert.equal((responses[0]!.body as {data:{id:string}}).data.id,(responses[1]!.body as {data:{id:string}}).data.id);
  }
  const state = (await financialEffects(key)).rows[0]!;
  assert.deepEqual([state.journals,state.entries,state.outbox], ["1","2","1"]);
});

test("same key with different concurrent request bodies accepts one and rejects the other with 422", async () => {
  const key = `${keyPrefix}different-concurrent`;
  const responses = await Promise.all([postTransfer(key,requestBody("1100")),postTransfer(key,requestBody("1200"))]);
  assert.deepEqual(responses.map((r) => r.status).sort(), [201,422]);
  const state = (await financialEffects(key)).rows[0]!;
  assert.deepEqual([state.journals,state.entries,state.outbox], ["1","2","1"]);
});

test("matching retry within retention returns original stored response", async () => {
  const key = `${keyPrefix}replay`;
  const body = requestBody("1300");
  const first = await postTransfer(key,body);
  const retry = await postTransfer(key,body);
  assert.equal(first.status,201); assert.equal(retry.status,201);
  assert.deepEqual((retry.body as {data:unknown}).data,(first.body as {data:unknown}).data);
  assert.equal((retry.body as {replayed:boolean}).replayed,true);
  const state = (await financialEffects(key)).rows[0]!;
  assert.deepEqual([state.journals,state.entries,state.outbox], ["1","2","1"]);
});

test("expired response returns the conflict code and original resource ID", async () => {
  const key = `${keyPrefix}expired-response`; const body = requestBody("1400");
  const first = await postTransfer(key,body); const originalId = (first.body as {data:{id:string}}).data.id;
  await testPool.query(`UPDATE idempotency_keys SET response_expires_at=NOW()-INTERVAL '1 second' WHERE key=$1`,[key]);
  const retry = await postTransfer(key,body);
  assert.equal(retry.status,409); assert.equal((retry.body as {code:string}).code,"IDEMPOTENCY_KEY_EXPIRED");
  assert.equal((retry.body as {resourceId:string}).resourceId,originalId);
  const state=(await financialEffects(key)).rows[0]!; assert.deepEqual([state.journals,state.entries,state.outbox],["1","2","1"]);
});

test("expired lease permits conditional takeover", async () => {
  const key=`${keyPrefix}lease-takeover`; const body=requestBody("1500"); const oldToken=await insertExpiredReservation(key,body);
  const response=await postTransfer(key,body); assert.equal(response.status,201);
  const stored=await testPool.query<{ownership_token:string;resource_id:string}>(`SELECT ownership_token,resource_id FROM idempotency_keys WHERE key=$1`,[key]);
  assert.notEqual(stored.rows[0]?.ownership_token,oldToken);
  assert.equal(stored.rows[0]?.resource_id,(response.body as {data:{id:string}}).data.id);
  const state=(await financialEffects(key)).rows[0]!; assert.deepEqual([state.journals,state.entries,state.outbox],["1","2","1"]);
});

test("a stale ownership token cannot apply a financial effect", async () => {
  const key=`${keyPrefix}stale-owner`; const body=requestBody("1600"); const staleToken=await insertExpiredReservation(key,body);
  const response=await postTransfer(key,body); assert.equal(response.status,201);
  await assert.rejects(executeTransferWithOwnership(body,key,staleToken), (error: unknown) =>
    error instanceof TransferError && error.message === "IDEMPOTENCY_OWNERSHIP_LOST");
  const state=(await financialEffects(key)).rows[0]!; assert.deepEqual([state.journals,state.entries,state.outbox],["1","2","1"]);
});

test("retries never duplicate journals, entries, or outbox events", async () => {
  const key=`${keyPrefix}duplicate-count`; const body=requestBody("1700");
  const first=await postTransfer(key,body); const second=await postTransfer(key,body);
  assert.equal(first.status,201); assert.equal(second.status,201);
  const state=(await financialEffects(key)).rows[0]!; assert.deepEqual([state.journals,state.entries,state.outbox],["1","2","1"]);
});

test("request correlation ID is persisted on the resulting outbox event", async () => {
  const key = `${keyPrefix}request-correlation`;
  const correlationId = randomUUID();
  const response = await postTransfer(key, requestBody("1800"), correlationId);
  assert.equal(response.status, 201);
  const resourceId = (response.body as { data: { id: string } }).data.id;
  const event = await testPool.query<{ correlation_id: string | null }>(`SELECT correlation_id FROM outbox_events WHERE aggregate_id=$1`, [resourceId]);
  assert.equal(event.rows[0]?.correlation_id, correlationId);
});

test("insufficient funds returns HTTP 409 and leaves all fixture balances and financial tables unchanged", async () => {
  const before = (await fixtureLedgerSnapshot()).rows;
  const countsBefore = (await fixtureRecordCounts()).rows;
  const key = `${keyPrefix}insufficient-funds`;
  const response = await postTransfer(key, requestBody("100000001"));
  assert.equal(response.status, 409);
  assert.equal((response.body as {message:string}).message, "Insufficient funds");
  const after = (await fixtureLedgerSnapshot()).rows;
  assert.deepEqual(after,before);
  assert.deepEqual((await fixtureRecordCounts()).rows,countsBefore);
  assert.equal((await testPool.query(`SELECT COUNT(*)::int count FROM idempotency_keys WHERE key=$1 AND resource_id IS NOT NULL`,[key])).rows[0]?.count,0);
});

test("unbalanced journal posting returns HTTP 409 and leaves the journal DRAFT", async () => {
  const id=randomUUID(); const reference=`IT-IMBALANCE-${runId}`; const before=(await fixtureLedgerSnapshot()).rows;
  await testPool.query(`INSERT INTO journal_transactions(id,reference,description,currency) VALUES($1,$2,'Integration imbalance','INR')`,[id,reference]);
  await testPool.query(`INSERT INTO ledger_entries(journal_transaction_id,ledger_account_id,entry_type,amount_minor) VALUES
    ($1,$2,'DEBIT','101'),($1,$3,'CREDIT','100')`,[id,sourceLedgerId,platformLedgerId]);
  const response=await postJournal(id);
  assert.equal(response.status,409);
  assert.equal((response.body as {message:string}).message,"Journal transaction debits and credits do not balance");
  const journal=await testPool.query<{status:string;posted_at:Date|null}>(`SELECT status,posted_at FROM journal_transactions WHERE id=$1`,[id]);
  assert.equal(journal.rows[0]?.status,"DRAFT"); assert.equal(journal.rows[0]?.posted_at,null);
  assert.equal((await testPool.query(`SELECT COUNT(*)::int count FROM ledger_entries WHERE journal_transaction_id=$1`,[id])).rows[0]?.count,2);
  assert.deepEqual((await fixtureLedgerSnapshot()).rows,before);
  assert.equal((await testPool.query(`SELECT COUNT(*)::int count FROM outbox_events WHERE aggregate_id=$1`,[id])).rows[0]?.count,0);
});

test("currency-mismatched journal posting returns HTTP 409 and commits no financial effect", async () => {
  const id=randomUUID(); const reference=`IT-CURRENCY-${runId}`; const before=(await fixtureLedgerSnapshot()).rows;
  await testPool.query(`INSERT INTO journal_transactions(id,reference,description,currency) VALUES($1,$2,'Integration currency mismatch','INR')`,[id,reference]);
  await testPool.query(`INSERT INTO ledger_entries(journal_transaction_id,ledger_account_id,entry_type,amount_minor) VALUES
    ($1,$2,'DEBIT','200'),($1,$3,'CREDIT','200')`,[id,sourceLedgerId,mismatchLedgerId]);
  const response=await postJournal(id);
  assert.equal(response.status,409);
  assert.equal((response.body as {message:string}).message,"Ledger entry currency does not match journal currency");
  const journal=await testPool.query<{status:string;posted_at:Date|null}>(`SELECT status,posted_at FROM journal_transactions WHERE id=$1`,[id]);
  assert.equal(journal.rows[0]?.status,"DRAFT"); assert.equal(journal.rows[0]?.posted_at,null);
  assert.equal((await testPool.query(`SELECT COUNT(*)::int count FROM ledger_entries WHERE journal_transaction_id=$1`,[id])).rows[0]?.count,2);
  assert.deepEqual((await fixtureLedgerSnapshot()).rows,before);
  assert.equal((await testPool.query(`SELECT COUNT(*)::int count FROM outbox_events WHERE aggregate_id=$1`,[id])).rows[0]?.count,0);
});

test("frozen source and closed destination accounts reject transfers without effects", async () => {
  const before=(await fixtureLedgerSnapshot()).rows;
  const countsBefore=(await fixtureRecordCounts()).rows;
  await testPool.query(`UPDATE accounts SET status='frozen' WHERE id=$1`,[sourceAccountId]);
  const frozen=await postTransfer(`${keyPrefix}frozen-source`,requestBody("100"));
  await testPool.query(`UPDATE accounts SET status='active' WHERE id=$1`,[sourceAccountId]);
  assert.equal(frozen.status,409); assert.equal((frozen.body as {message:string}).message,"Both accounts must be active");

  await testPool.query(`UPDATE accounts SET status='closed' WHERE id=$1`,[destinationAccountId]);
  const closed=await postTransfer(`${keyPrefix}closed-destination`,requestBody("100"));
  await testPool.query(`UPDATE accounts SET status='active' WHERE id=$1`,[destinationAccountId]);
  assert.equal(closed.status,409); assert.equal((closed.body as {message:string}).message,"Both accounts must be active");
  assert.deepEqual((await fixtureLedgerSnapshot()).rows,before);
  assert.deepEqual((await fixtureRecordCounts()).rows,countsBefore);
  assert.equal((await testPool.query(`SELECT COUNT(*)::int count FROM journal_transactions WHERE id IN (SELECT resource_id FROM idempotency_keys WHERE key=ANY($1::varchar[]))`,[[`${keyPrefix}frozen-source`,`${keyPrefix}closed-destination`]])).rows[0]?.count,0);
});
