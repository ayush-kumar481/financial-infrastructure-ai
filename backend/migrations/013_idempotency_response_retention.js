export const shorthands = undefined;
export const up = (pgm) => {
  pgm.dropConstraint("idempotency_keys", "idempotency_response_pair_check");
  pgm.addConstraint("idempotency_keys", "idempotency_response_pair_check", {
    check: "(response_status IS NULL AND response_body IS NULL) OR (response_status IS NOT NULL AND response_body IS NOT NULL AND resource_id IS NOT NULL)",
  });
};
export const down = (pgm) => {
  pgm.dropConstraint("idempotency_keys", "idempotency_response_pair_check");
  pgm.addConstraint("idempotency_keys", "idempotency_response_pair_check", {
    check: "(response_status IS NULL AND response_body IS NULL AND resource_id IS NULL) OR (response_status IS NOT NULL AND response_body IS NOT NULL AND resource_id IS NOT NULL)",
  });
};
