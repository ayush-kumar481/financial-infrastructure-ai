export const shorthands = undefined;

export const up = (pgm) => {
  pgm.createTable("idempotency_keys", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    key: { type: "varchar(255)", notNull: true, unique: true },
    request_hash: { type: "char(64)", notNull: true },
    ownership_token: { type: "uuid", notNull: true },
    resource_id: { type: "uuid" },
    response_status: { type: "integer" },
    response_body: { type: "jsonb" },
    response_expires_at: { type: "timestamptz" },
    created_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
  });
  pgm.addConstraint("idempotency_keys", "idempotency_response_pair_check", {
    check: "(response_status IS NULL AND response_body IS NULL AND resource_id IS NULL) OR (response_status IS NOT NULL AND response_body IS NOT NULL AND resource_id IS NOT NULL)",
  });
};

export const down = (pgm) => pgm.dropTable("idempotency_keys");
