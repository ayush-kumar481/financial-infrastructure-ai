import test, { after, before } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { testPool } from "../../config/testDatabase.js";
import { postJournalTransaction, PostingError } from "./ledger.service.js";

const id = randomUUID();
const reference = `TEST-${id}`;

before(async () => {
  await testPool.query(
    `INSERT INTO journal_transactions (id,reference,description,currency)
     VALUES ($1,$2,'Integration test empty journal','INR')`, [id,reference]);
});

after(async () => {
  await testPool.query(`DELETE FROM journal_transactions WHERE id=$1 AND status='DRAFT'`, [id]);
});

test("posting an empty journal rejects and preserves DRAFT state", async () => {
  await assert.rejects(postJournalTransaction(id, testPool), (error: unknown) =>
    error instanceof PostingError && error.message === "At least two ledger entries are required");
  const result = await testPool.query<{ status: string; posted_at: Date | null }>(
    `SELECT status,posted_at FROM journal_transactions WHERE id=$1`, [id]);
  assert.equal(result.rows[0]?.status, "DRAFT");
  assert.equal(result.rows[0]?.posted_at, null);
});
