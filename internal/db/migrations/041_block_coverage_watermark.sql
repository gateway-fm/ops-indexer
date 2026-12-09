-- A reader can extend a previously verified contiguous run over ordinary
-- appends. Out-of-order inserts and changes to existing block numbers renew
-- the revision in the same transaction as the write. Defer the watermark
-- lock until commit, after ingest and reorg have finished taking their
-- existing data locks.
SET LOCAL lock_timeout = '1s';
LOCK TABLE blocks IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE indexer_block_coverage (
    id smallint PRIMARY KEY CHECK (id = 1),
    highest bigint,
    revision uuid NOT NULL DEFAULT gen_random_uuid()
);
INSERT INTO indexer_block_coverage (id, highest) SELECT 1, max(number) FROM blocks;

CREATE FUNCTION update_indexer_block_coverage() RETURNS trigger LANGUAGE plpgsql AS $fn$
BEGIN
    IF TG_OP = 'INSERT' THEN
        UPDATE indexer_block_coverage
        SET revision = CASE WHEN highest IS NULL OR NEW.number - 1 = highest
                           THEN revision ELSE gen_random_uuid() END,
            highest = greatest(highest, NEW.number)
        WHERE id = 1;
    ELSIF TG_OP = 'UPDATE' THEN
        UPDATE indexer_block_coverage
        SET revision = gen_random_uuid(), highest = greatest(highest, NEW.number)
        WHERE id = 1;
    ELSE
        UPDATE indexer_block_coverage SET revision = gen_random_uuid() WHERE id = 1;
    END IF;
    RETURN NULL;
END
$fn$;

CREATE CONSTRAINT TRIGGER indexer_block_coverage_write
AFTER INSERT OR DELETE OR UPDATE OF number ON blocks
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION update_indexer_block_coverage();
ALTER TABLE blocks ENABLE ALWAYS TRIGGER indexer_block_coverage_write;

---- create above / drop below ----

-- Keep the rollback guard on the latest migration so a multi-version down
-- cannot make changes before refusing to remove an unfinished stats backfill.
DO $guard$
BEGIN
    IF EXISTS (SELECT 1 FROM stats_backfill WHERE completed_at IS NULL) OR EXISTS (SELECT 1 FROM stats_backfill_balance_keys) THEN
        RAISE EXCEPTION 'schema rollback: the stats backfill has not finished. Let it finish on this release or restore the pre-upgrade backup.';
    END IF;
END
$guard$;

SET LOCAL lock_timeout = '1s';
DROP TRIGGER indexer_block_coverage_write ON blocks;
DROP FUNCTION update_indexer_block_coverage();
DROP TABLE indexer_block_coverage;
