/**
 * @type {import('node-pg-migrate').ColumnDefinitions | undefined}
 */
export const shorthands = undefined;

export const up = (pgm) => {
  pgm.createTable("journal_transactions", {
    id: {
      type: "uuid",
      primaryKey: true,
      default: pgm.func("gen_random_uuid()"),
    },
    reference: {
      type: "varchar(50)",
      notNull: true,
      unique: true,
    },
    description: {
      type: "text",
      notNull: true,
    },
    status: {
      type: "varchar(20)",
      notNull: true,
      default: "DRAFT",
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
    posted_at: {
      type: "timestamptz",
    },
  });

  pgm.addConstraint(
    "journal_transactions",
    "journal_transactions_status_check",
    {
      check: "status IN ('DRAFT', 'POSTED')",
    },
  );

  pgm.addConstraint(
    "journal_transactions",
    "journal_transactions_posted_at_check",
    {
      check: `
        (status = 'DRAFT' AND posted_at IS NULL)
        OR
        (status = 'POSTED' AND posted_at IS NOT NULL)
      `,
    },
  );
};

export const down = (pgm) => {
  pgm.dropTable("journal_transactions");
};
