import { withTransaction } from "../../utils/withTransaction.js";

export function calculateRiskScore(amountMinor: bigint, hourlyDebitCount: number) {
  const reasons: string[] = [];
  let score = 0;
  if (amountMinor >= 1000000n) { score += 50; reasons.push("Transfer amount is at least INR 10,000"); }
  if (hourlyDebitCount >= 5) { score += 40; reasons.push("Five or more debits occurred from this account in the past hour"); }
  return { score, decision: score >= 40 ? "REVIEW" : "ALLOW", reasons };
}

export async function assessTransferRisk(transactionId: string) {
  return withTransaction(async (client) => {
    const transaction = await client.query<{ id: string; amount_minor: string; source_account_id: string }>(
      `SELECT jt.id, debit.amount_minor, la.account_id AS source_account_id
       FROM journal_transactions jt JOIN ledger_entries debit ON debit.journal_transaction_id=jt.id AND debit.entry_type='DEBIT'
       JOIN ledger_accounts la ON la.id=debit.ledger_account_id WHERE jt.id=$1`, [transactionId]);
    const row = transaction.rows[0];
    if (!row) throw new Error("Transfer transaction not found");
    const velocity = await client.query<{ count: string }>(
      `SELECT COUNT(*)::text count FROM ledger_entries e JOIN journal_transactions jt ON jt.id=e.journal_transaction_id
       JOIN ledger_accounts la ON la.id=e.ledger_account_id WHERE la.account_id=$1 AND e.entry_type='DEBIT'
       AND jt.status='POSTED' AND jt.posted_at >= NOW()-INTERVAL '1 hour'`, [row.source_account_id]);
    const { score, decision, reasons } = calculateRiskScore(BigInt(row.amount_minor), Number(velocity.rows[0]?.count ?? 0));
    const saved = await client.query<{ id: string }>(
      `INSERT INTO risk_assessments (journal_transaction_id,score,reasons,decision)
       VALUES ($1,$2,$3::jsonb,$4) ON CONFLICT (journal_transaction_id) DO UPDATE SET score=EXCLUDED.score,reasons=EXCLUDED.reasons,decision=EXCLUDED.decision
       RETURNING id`, [transactionId,score,JSON.stringify(reasons),decision]);
    if (decision === "REVIEW") await client.query(`INSERT INTO risk_reviews (assessment_id) VALUES ($1) ON CONFLICT (assessment_id) DO NOTHING`, [saved.rows[0]!.id]);
    return { assessmentId: saved.rows[0]!.id, transactionId, score, decision, reasons };
  });
}

export async function listPendingRiskReviews() {
  return withTransaction(async (client) => (await client.query(
    `SELECT rr.id review_id, rr.created_at, ra.score, ra.reasons, jt.id transaction_id, jt.reference, jt.currency
     FROM risk_reviews rr JOIN risk_assessments ra ON ra.id=rr.assessment_id
     JOIN journal_transactions jt ON jt.id=ra.journal_transaction_id
     WHERE rr.status='PENDING' ORDER BY ra.score DESC, rr.created_at ASC`)).rows);
}

export async function resolveRiskReview(id: string, reviewer: string, outcome: string, notes: string) {
  return withTransaction(async (client) => {
    const result = await client.query(
      `UPDATE risk_reviews SET status='RESOLVED', reviewer=$2, outcome=$3, notes=$4, resolved_at=NOW()
       WHERE id=$1 AND status='PENDING' RETURNING id,status,outcome,resolved_at`, [id,reviewer,outcome,notes]);
    return result.rows[0];
  });
}
