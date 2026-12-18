export const shorthands = undefined;
export const up = (pgm) => {
  pgm.addColumn("outbox_events", {
    consumer_processed_at: { type: "timestamptz" },
  });
  pgm.createIndex("outbox_events", ["consumer_processed_at", "published_at"], { where: "published_at IS NOT NULL AND consumer_processed_at IS NULL" });
};
export const down = (pgm) => {
  pgm.dropIndex("outbox_events", ["consumer_processed_at", "published_at"], { where: "published_at IS NOT NULL AND consumer_processed_at IS NULL" });
  pgm.dropColumn("outbox_events", "consumer_processed_at");
};
