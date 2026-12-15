export const up = (pgm) => {
  pgm.createTable("accounts", {
    id: {
      type: "uuid",
      primaryKey: true,
      default: pgm.func("gen_random_uuid()"),
    },
    account_number: {
      type: "varchar(30)",
      notNull: true,
      unique: true,
    },
    owner_name: {
      type: "varchar(100)",
      notNull: true,
    },
    currency: {
      type: "char(3)",
      notNull: true,
      default: "INR",
    },
    status: {
      type: "varchar(20)",
      notNull: true,
      default: "active",
    },
    created_at: {
      type: "timestamptz",
      notNull: true,
      default: pgm.func("now()"),
    },
  });

  pgm.addConstraint("accounts", "accounts_status_check", {
    check: "status IN ('active', 'frozen', 'closed')",
  });
};

export const down = (pgm) => {
  pgm.dropTable("accounts");
};
