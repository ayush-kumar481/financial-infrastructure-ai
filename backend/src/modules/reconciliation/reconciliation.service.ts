import { pool } from "../../config/database.js";
import { withTransaction } from "../../utils/withTransaction.js";

export async function runReconciliation(start: string, end: string) {
  return withTransaction(async (client) => {
    const created = await client.query<{ id: string }>(
      `INSERT INTO reconciliation_runs (period_start, period_end, status)
       VALUES ($1, $2, 'RUNNING') RETURNING id`, [start, end]);
    const runId = created.rows[0]!.id;
    const differences = await client.query<{ currency: string; direction: string; ledger_total: string; settlement_total: string }>(
      `WITH ledger AS (
         SELECT jt.currency, e.entry_type AS direction, SUM(e.amount_minor::numeric) AS total
         FROM ledger_entries e JOIN journal_transactions jt ON jt.id=e.journal_transaction_id
         WHERE jt.status='POSTED' AND jt.posted_at >= $1 AND jt.posted_at < $2
         GROUP BY jt.currency,e.entry_type
       ), settlement AS (
         SELECT currency,direction,SUM(amount_minor::numeric) AS total
         FROM settlement_records WHERE settled_at >= $1 AND settled_at < $2
         GROUP BY currency,direction
       ), combined AS (
         SELECT COALESCE(l.currency,s.currency) currency, COALESCE(l.direction,s.direction) direction,
                COALESCE(l.total,0) ledger_total, COALESCE(s.total,0) settlement_total
         FROM ledger l FULL OUTER JOIN settlement s USING(currency,direction)
       ) SELECT currency,direction,ledger_total::text,settlement_total::text FROM combined
         WHERE ledger_total <> settlement_total`, [start,end]);
    for (const item of differences.rows) {
      await client.query(`INSERT INTO reconciliation_mismatches (run_id,currency,direction,ledger_total_minor,settlement_total_minor) VALUES ($1,$2,$3,$4,$5)`,
        [runId,item.currency,item.direction,item.ledger_total,item.settlement_total]);
    }
    const status = differences.rowCount ? "MISMATCH" : "MATCHED";
    await client.query(`UPDATE reconciliation_runs SET status=$2 WHERE id=$1`, [runId,status]);
    return { id: runId, status, mismatches: differences.rows };
  });
}

export async function addSettlementRecord(input: { externalReference: string; currency: string; direction: string; amountMinor: string; settledAt: string }) {
  const result = await pool.query(
    `INSERT INTO settlement_records (external_reference,currency,direction,amount_minor,settled_at)
     VALUES ($1,$2,$3,$4,$5) RETURNING id`,
    [input.externalReference,input.currency,input.direction,input.amountMinor,input.settledAt]);
  return result.rows[0];
}
