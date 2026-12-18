/**
 * @type {import('node-pg-migrate').ColumnDefinitions | undefined}
 */
export const shorthands = undefined;

export const up = (pgm) => {
  pgm.createTable("ledger_accounts", {
    id: {
      type: "uuid",
      primaryKey: true,
      default: pgm.func("gen_random_uuid()"),
    },
    account_id: {
      type: "uuid",
      notNull: false,
      references: "accounts(id)",
      onDelete: "RESTRICT",
    },
    account_name: {
      type: "varchar(100)",
      notNull: true,
    },
    account_type: {
      type: "varchar(20)",
      notNull: true,
    },
    currency: {
      type: "char(3)",
      notNull: true,
      default: "INR",
    },
    created_at: {
      type: "timestamptz",
      notNull: true,
      default: pgm.func("now()"),
    },
  });

  pgm.addConstraint("ledger_accounts", "ledger_accounts_type_check", {
    check: "account_type IN ('CUSTOMER', 'FEE', 'SETTLEMENT')",
  });

  pgm.addConstraint(
    "ledger_accounts",
    "ledger_accounts_account_currency_unique",
    {
      unique: ["account_id", "currency"],
    },
  );

  pgm.addConstraint("ledger_accounts", "ledger_accounts_owner_check", {
    check: `
    (account_type = 'CUSTOMER' AND account_id IS NOT NULL)
    OR
    (account_type IN ('FEE', 'SETTLEMENT') AND account_id IS NULL)
  `,
  });
};

export const down = (pgm) => {
  pgm.dropTable("ledger_accounts");
};
