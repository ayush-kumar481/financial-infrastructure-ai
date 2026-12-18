export const shorthands = undefined;
export const up = (pgm) => {
  pgm.createTable("webhook_endpoints", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    url: { type: "text", notNull: true },
    secret: { type: "text", notNull: true },
    active: { type: "boolean", notNull: true, default: true },
    created_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
  });
  pgm.createTable("webhook_deliveries", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    outbox_event_id: { type: "uuid", notNull: true, references: "outbox_events(id)", onDelete: "RESTRICT" },
    endpoint_id: { type: "uuid", notNull: true, references: "webhook_endpoints(id)", onDelete: "RESTRICT" },
    status: { type: "varchar(20)", notNull: true, default: "PENDING" },
    attempts: { type: "integer", notNull: true, default: 0 },
    next_attempt_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
    last_status_code: { type: "integer" },
    last_error: { type: "text" },
    created_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
    delivered_at: { type: "timestamptz" },
  });
  pgm.addConstraint("webhook_deliveries", "webhook_delivery_status_check", { check: "status IN ('PENDING','DELIVERED','FAILED')" });
  pgm.addConstraint("webhook_deliveries", "webhook_delivery_unique", { unique: ["outbox_event_id", "endpoint_id"] });
};
export const down = (pgm) => { pgm.dropTable("webhook_deliveries"); pgm.dropTable("webhook_endpoints"); };
