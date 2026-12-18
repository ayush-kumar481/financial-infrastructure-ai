export const shorthands = undefined;
export const up = (pgm) => {
  pgm.createTable("settlement_records", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    external_reference: { type: "varchar(120)", notNull: true, unique: true },
    currency: { type: "char(3)", notNull: true },
    direction: { type: "varchar(10)", notNull: true },
    amount_minor: { type: "bigint", notNull: true },
    settled_at: { type: "timestamptz", notNull: true },
    created_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
  });
  pgm.addConstraint("settlement_records", "settlement_direction_check", { check: "direction IN ('DEBIT','CREDIT')" });
  pgm.addConstraint("settlement_records", "settlement_amount_check", { check: "amount_minor > 0" });
  pgm.createTable("reconciliation_runs", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    period_start: { type: "timestamptz", notNull: true },
    period_end: { type: "timestamptz", notNull: true },
    status: { type: "varchar(20)", notNull: true },
    created_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
  });
  pgm.createTable("reconciliation_mismatches", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    run_id: { type: "uuid", notNull: true, references: "reconciliation_runs(id)", onDelete: "CASCADE" },
    currency: { type: "char(3)", notNull: true },
    direction: { type: "varchar(10)", notNull: true },
    ledger_total_minor: { type: "numeric(30,0)", notNull: true },
    settlement_total_minor: { type: "numeric(30,0)", notNull: true },
  });
};
export const down = (pgm) => { pgm.dropTable("reconciliation_mismatches"); pgm.dropTable("reconciliation_runs"); pgm.dropTable("settlement_records"); };
