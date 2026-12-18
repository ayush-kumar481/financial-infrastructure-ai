export const shorthands = undefined;
export const up = (pgm) => {
  pgm.createTable("risk_assessments", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    journal_transaction_id: { type: "uuid", notNull: true, unique: true, references: "journal_transactions(id)", onDelete: "RESTRICT" },
    score: { type: "integer", notNull: true },
    reasons: { type: "jsonb", notNull: true },
    decision: { type: "varchar(20)", notNull: true, default: "ALLOW" },
    created_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
  });
  pgm.addConstraint("risk_assessments", "risk_score_check", { check: "score BETWEEN 0 AND 100" });
  pgm.addConstraint("risk_assessments", "risk_decision_check", { check: "decision IN ('ALLOW','REVIEW','BLOCK')" });
  pgm.createTable("risk_reviews", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    assessment_id: { type: "uuid", notNull: true, unique: true, references: "risk_assessments(id)", onDelete: "RESTRICT" },
    status: { type: "varchar(20)", notNull: true, default: "PENDING" },
    reviewer: { type: "varchar(120)" },
    outcome: { type: "varchar(30)" },
    notes: { type: "text" },
    created_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
    resolved_at: { type: "timestamptz" },
  });
};
export const down = (pgm) => { pgm.dropTable("risk_reviews"); pgm.dropTable("risk_assessments"); };
