import type { Pool, PoolClient } from "pg";
import { createHash, randomUUID } from "node:crypto";
import { withTransaction } from "../../utils/withTransaction.js";
import { currentCorrelationId } from "../../observability/context.js";

export class PostingError extends Error {}

export type TransferInput = {
  sourceAccountNumber: string;
  destinationAccountNumber: string;
  amountMinor: string;
  currency: string;
};

export class TransferError extends Error {
  constructor(message: string, public readonly statusCode: number) {
    super(message);
  }
}

export async function transferIdempotently(input: TransferInput, key: string) {
  const requestHash = createHash("sha256").update(JSON.stringify(input)).digest("hex");
  const owner = randomUUID();
  const claimed = await withTransaction(async (client) => client.query(
    `INSERT INTO idempotency_keys (key, request_hash, ownership_token, lease_until)
     VALUES ($1, $2, $3, NOW() + INTERVAL '30 seconds')
     ON CONFLICT (key) DO NOTHING RETURNING key`, [key, requestHash, owner]));

  if (!claimed.rowCount) {
    const existing = await withTransaction(async (client) => client.query<{
      request_hash: string; ownership_token: string; resource_id: string | null;
      response_status: number | null; response_body: unknown; response_expires_at: Date | null;
    }>(`SELECT request_hash, ownership_token, resource_id, response_status, response_body, response_expires_at, lease_until
        FROM idempotency_keys WHERE key=$1 FOR UPDATE`, [key]));
    const row = existing.rows[0]!;
    if (row.request_hash.trim() !== requestHash) throw new TransferError("IDEMPOTENCY_KEY_REUSED", 422);
    if (row.response_expires_at && row.response_expires_at < new Date()) {
      throw new TransferError(`IDEMPOTENCY_KEY_EXPIRED:${row.resource_id}`, 409);
    }
    if (row.response_body !== null) return { status: row.response_status!, body: row.response_body, replayed: true };
    const takeover = await withTransaction(async (client) => client.query(
      `UPDATE idempotency_keys SET ownership_token=$2, lease_until=NOW() + INTERVAL '30 seconds'
       WHERE key=$1 AND response_body IS NULL AND lease_until < NOW()
       RETURNING key`, [key, owner]));
    if (!takeover.rowCount) throw new TransferError("IDEMPOTENCY_REQUEST_IN_PROGRESS", 409);
  }

  return executeTransferWithOwnership(input, key, owner);
}

export async function executeTransferWithOwnership(input: TransferInput, key: string, owner: string) {
  return withTransaction(async (client) => {
    const ownership = await client.query(`SELECT key FROM idempotency_keys WHERE key=$1 AND ownership_token=$2 FOR UPDATE`, [key, owner]);
    if (!ownership.rowCount) throw new TransferError("IDEMPOTENCY_OWNERSHIP_LOST", 409);
    const body = await createTransferWithClient(client, input);
    await client.query(`UPDATE idempotency_keys SET resource_id=$1, response_status=201,
      response_body=$2::jsonb, response_expires_at=NOW() + INTERVAL '24 hours', lease_until='infinity'
      WHERE key=$3 AND ownership_token=$4`, [body.id, JSON.stringify(body), key, owner]);
    return { status: 201, body, replayed: false };
  });
}

export async function createTransfer(input: TransferInput) {
  return withTransaction(async (client) => createTransferWithClient(client, input));
}

async function createTransferWithClient(client: PoolClient, input: TransferInput) {
    const accounts = await client.query<{
      id: string;
      account_number: string;
      currency: string;
      status: string;
      ledger_id: string;
    }>(
      `SELECT a.id, a.account_number, a.currency, a.status, la.id AS ledger_id
       FROM accounts a
       JOIN ledger_accounts la ON la.account_id = a.id AND la.currency = a.currency
       WHERE a.account_number = ANY($1::varchar[])
       ORDER BY a.id
       FOR UPDATE OF a`,
      [[input.sourceAccountNumber, input.destinationAccountNumber]],
    );
    const source = accounts.rows.find((account) => account.account_number === input.sourceAccountNumber);
    const destination = accounts.rows.find((account) => account.account_number === input.destinationAccountNumber);
    if (!source || !destination) throw new TransferError("Account not found", 404);
    if (source.id === destination.id) throw new TransferError("Source and destination must differ", 422);
    if (source.status !== "active" || destination.status !== "active") {
      throw new TransferError("Both accounts must be active", 409);
    }
    if (source.currency.trim() !== input.currency || destination.currency.trim() !== input.currency) {
      throw new TransferError("Transfer currency must match both accounts", 422);
    }

    const balance = await client.query<{ balance_minor: string }>(
      `SELECT COALESCE(SUM(CASE WHEN e.entry_type = 'CREDIT'
           THEN e.amount_minor::numeric ELSE -e.amount_minor::numeric END), 0)::text AS balance_minor
       FROM ledger_entries e JOIN journal_transactions jt ON jt.id = e.journal_transaction_id
       WHERE jt.status = 'POSTED' AND e.ledger_account_id = $1`,
      [source.ledger_id],
    );
    if (BigInt(balance.rows[0]?.balance_minor ?? "0") < BigInt(input.amountMinor)) {
      throw new TransferError("Insufficient funds", 409);
    }

    const reference = `TRF-${crypto.randomUUID()}`;
    const journal = await client.query<{ id: string; reference: string }>(
      `INSERT INTO journal_transactions (reference, description, currency)
       VALUES ($1, $2, $3) RETURNING id, reference`,
      [reference, `Transfer ${input.sourceAccountNumber} to ${input.destinationAccountNumber}`, input.currency],
    );
    const transaction = journal.rows[0]!;
    await client.query(
      `INSERT INTO ledger_entries (journal_transaction_id, ledger_account_id, entry_type, amount_minor)
       VALUES ($1, $2, 'DEBIT', $3), ($1, $4, 'CREDIT', $3)`,
      [transaction.id, source.ledger_id, input.amountMinor, destination.ledger_id],
    );
    const posted = await postWithClient(client, transaction.id);
    const response = { ...posted, amount_minor: input.amountMinor, source_account: source.account_number, destination_account: destination.account_number };
    await client.query(
      `INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, correlation_id)
       VALUES ('journal_transaction', $1, 'transfer.posted', $2::jsonb, $3)`,
      [transaction.id, JSON.stringify(response), currentCorrelationId() ?? null],
    );
    return response;
}

export async function getLedgerAccountBalance(ledgerAccountId: string) {
  const result = await withTransaction(async (client) =>
    client.query<{
      id: string;
      account_name: string;
      account_type: string;
      currency: string;
      balance_minor: string;
    }>(
      `SELECT la.id, la.account_name, la.account_type, la.currency,
              COALESCE(SUM(CASE
                WHEN jt.id IS NULL THEN 0
                WHEN e.entry_type = 'CREDIT' THEN e.amount_minor::numeric
                ELSE -e.amount_minor::numeric
              END), 0)::text AS balance_minor
       FROM ledger_accounts la
       LEFT JOIN ledger_entries e ON e.ledger_account_id = la.id
       LEFT JOIN journal_transactions jt
         ON jt.id = e.journal_transaction_id AND jt.status = 'POSTED'
       WHERE la.id = $1
       GROUP BY la.id`,
      [ledgerAccountId],
    ),
  );
  const row = result.rows[0];
  if (!row) throw new PostingError("Ledger account not found");
  return row;
}

export async function postJournalTransaction(id: string, databasePool?: Pool) {
  return withTransaction(async (client) => postWithClient(client, id), databasePool);
}

async function postWithClient(client: PoolClient, id: string) {
  const journalResult = await client.query<{
    id: string;
    reference: string;
    status: string;
    currency: string;
  }>(
    `SELECT id, reference, status, currency
     FROM journal_transactions
     WHERE id = $1
     FOR UPDATE`,
    [id],
  );
  const journal = journalResult.rows[0];

  if (!journal) throw new PostingError("Journal transaction not found");
  if (journal.status !== "DRAFT") {
    throw new PostingError("Journal transaction is not in DRAFT status");
  }

  const entriesResult = await client.query<{
    entry_type: string;
    amount_minor: string;
    ledger_currency: string;
    account_type: string;
    account_status: string | null;
  }>(
    `SELECT e.entry_type, e.amount_minor,
            la.currency AS ledger_currency, la.account_type,
            a.status AS account_status
     FROM ledger_entries e
     JOIN ledger_accounts la ON la.id = e.ledger_account_id
     LEFT JOIN accounts a ON a.id = la.account_id
     WHERE e.journal_transaction_id = $1`,
    [id],
  );
  const entries = entriesResult.rows;

  if (entries.length < 2) {
    throw new PostingError("At least two ledger entries are required");
  }

  let debits = 0n;
  let credits = 0n;
  for (const entry of entries) {
    if (BigInt(entry.amount_minor) <= 0n) {
      throw new PostingError("Ledger entry amounts must be positive");
    }
    if (entry.ledger_currency.trim() !== journal.currency.trim()) {
      throw new PostingError("Ledger entry currency does not match journal currency");
    }
    if (entry.account_type === "CUSTOMER" && entry.account_status !== "active") {
      throw new PostingError("Customer ledger account is not eligible for posting");
    }
    if (entry.entry_type === "DEBIT") debits += BigInt(entry.amount_minor);
    else if (entry.entry_type === "CREDIT") credits += BigInt(entry.amount_minor);
    else throw new PostingError("Invalid ledger entry type");
  }

  if (debits !== credits) {
    throw new PostingError("Journal transaction debits and credits do not balance");
  }

  const posted = await client.query(
    `UPDATE journal_transactions
     SET status = 'POSTED', posted_at = NOW()
     WHERE id = $1 AND status = 'DRAFT'
     RETURNING id, reference, status, currency, posted_at`,
    [id],
  );
  if (!posted.rows[0]) throw new PostingError("Journal transaction could not be posted");
  return posted.rows[0];
}
