export const shorthands = undefined;

export const up = (pgm) => {
  pgm.sql(`
    CREATE FUNCTION prevent_posted_ledger_entry_mutation()
    RETURNS trigger AS $$
    DECLARE
      transaction_status varchar(20);
    BEGIN
      SELECT status INTO transaction_status
      FROM journal_transactions
      WHERE id = COALESCE(OLD.journal_transaction_id, NEW.journal_transaction_id)
      FOR UPDATE;

      IF transaction_status = 'POSTED' THEN
        RAISE EXCEPTION 'Ledger entries for a posted journal transaction are immutable'
          USING ERRCODE = '55000';
      END IF;

      IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql;

    CREATE TRIGGER ledger_entries_immutable_after_posting
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION prevent_posted_ledger_entry_mutation();
  `);
};

export const down = (pgm) => {
  pgm.sql(`DROP TRIGGER IF EXISTS ledger_entries_immutable_after_posting ON ledger_entries;`);
  pgm.sql(`DROP FUNCTION IF EXISTS prevent_posted_ledger_entry_mutation();`);
};
