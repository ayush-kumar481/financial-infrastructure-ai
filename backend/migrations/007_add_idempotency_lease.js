export const shorthands = undefined;
export const up = (pgm) => {
  pgm.addColumn("idempotency_keys", { lease_until: { type: "timestamptz" } });
  pgm.sql(`UPDATE idempotency_keys SET lease_until = NOW() WHERE lease_until IS NULL`);
  pgm.alterColumn("idempotency_keys", "lease_until", { notNull: true });
};
export const down = (pgm) => pgm.dropColumn("idempotency_keys", "lease_until");
