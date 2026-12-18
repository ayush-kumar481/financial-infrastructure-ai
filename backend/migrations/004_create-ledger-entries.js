export const shorthands = undefined;

export const up = (pgm) => {
  pgm.createTable("ledger_entries", {
    id: {
      type: "uuid",
      primaryKey: true,
      default: pgm.func("gen_random_uuid()"),
    },
    journal_transaction_id: {
      type: "uuid",
      notNull: true,
      references: "journal_transactions(id)",
      onDelete: "RESTRICT",
    },
    ledger_account_id: {
      type: "uuid",
      notNull: true,
      references: "ledger_accounts(id)",
      onDelete: "RESTRICT",
    },
    entry_type: {
      type: "varchar(10)",
      notNull: true,
    },
    amount_minor: {
      type: "bigint",
      notNull: true,
    },
    created_at: {
      type: "timestamptz",
      notNull: true,
      default: pgm.func("now()"),
    },
  });

  pgm.addConstraint("ledger_entries", "ledger_entries_type_check", {
    check: "entry_type IN ('DEBIT', 'CREDIT')",
  });

  pgm.addConstraint("ledger_entries", "ledger_entries_amount_check", {
    check: "amount_minor > 0",
  });
};

export const down = (pgm) => {
  pgm.dropTable("ledger_entries");
};
