export const shorthands = undefined;
export const up = (pgm) => {
  pgm.createTable("outbox_events", {
    id: { type: "uuid", primaryKey: true, default: pgm.func("gen_random_uuid()") },
    aggregate_type: { type: "varchar(80)", notNull: true },
    aggregate_id: { type: "uuid", notNull: true },
    event_type: { type: "varchar(120)", notNull: true },
    payload: { type: "jsonb", notNull: true },
    created_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
    published_at: { type: "timestamptz" },
    attempts: { type: "integer", notNull: true, default: 0 },
    available_at: { type: "timestamptz", notNull: true, default: pgm.func("now()") },
    locked_until: { type: "timestamptz" },
    last_error: { type: "text" },
  });
  pgm.createIndex("outbox_events", ["available_at", "created_at"], { where: "published_at IS NULL" });
};
export const down = (pgm) => pgm.dropTable("outbox_events");
