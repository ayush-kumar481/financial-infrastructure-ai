export const shorthands = undefined;
export const up = (pgm) => {
  pgm.addColumn("outbox_events", {
    correlation_id: { type: "uuid" },
  });
};
export const down = (pgm) => {
  pgm.dropColumn("outbox_events", "correlation_id");
};
