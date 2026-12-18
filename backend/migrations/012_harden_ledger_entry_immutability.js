export const shorthands = undefined;
export const up = (pgm) => {
  pgm.sql(`
    CREATE OR REPLACE FUNCTION prevent_posted_ledger_entry_mutation()
    RETURNS trigger AS $$
    DECLARE
      old_status varchar(20);
      new_status varchar(20);
    BEGIN
      SELECT status INTO old_status FROM journal_transactions WHERE id=OLD.journal_transaction_id FOR UPDATE;
      IF old_status = 'POSTED' THEN
        RAISE EXCEPTION 'Ledger entries for a posted journal transaction are immutable' USING ERRCODE='55000';
      END IF;
      IF TG_OP = 'UPDATE' THEN
        SELECT status INTO new_status FROM journal_transactions WHERE id=NEW.journal_transaction_id FOR UPDATE;
        IF new_status = 'POSTED' THEN
          RAISE EXCEPTION 'Ledger entries cannot be moved into a posted journal transaction' USING ERRCODE='55000';
        END IF;
        RETURN NEW;
      END IF;
      RETURN OLD;
    END;
    $$ LANGUAGE plpgsql;
  `);
};
export const down = (pgm) => {
  pgm.sql(`CREATE OR REPLACE FUNCTION prevent_posted_ledger_entry_mutation() RETURNS trigger AS $$ DECLARE transaction_status varchar(20); BEGIN SELECT status INTO transaction_status FROM journal_transactions WHERE id=COALESCE(OLD.journal_transaction_id,NEW.journal_transaction_id) FOR UPDATE; IF transaction_status='POSTED' THEN RAISE EXCEPTION 'Ledger entries for a posted journal transaction are immutable' USING ERRCODE='55000'; END IF; IF TG_OP='DELETE' THEN RETURN OLD; END IF; RETURN NEW; END; $$ LANGUAGE plpgsql;`);
};
