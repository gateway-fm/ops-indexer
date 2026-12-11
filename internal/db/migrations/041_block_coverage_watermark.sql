-- A reader can extend a previously verified contiguous run over ordinary
-- appends. Out-of-order inserts and changes to existing block numbers renew
-- the revision in the same transaction as the write. Defer the watermark
-- lock until commit, after ingest and reorg have finished taking their
-- existing data locks.
--
-- The watermark row is written once per transaction, not once per block: a
-- row trigger that updated it for every inserted block made a transaction that
-- stores N blocks walk N versions of that row N times, which is quadratic (a
-- 2.5M-block insert ran for over 15 minutes). While a transaction writes, it
-- only notes in transaction-local settings what it changed: one aggregate per
-- INSERT statement, one note per deleted or renumbered block. At commit the
-- first deferred event applies the notes and the rest return at once.
SET LOCAL lock_timeout = '1s';
LOCK TABLE blocks IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE indexer_block_coverage (
    id smallint PRIMARY KEY CHECK (id = 1),
    highest bigint,
    revision uuid NOT NULL DEFAULT gen_random_uuid()
);
INSERT INTO indexer_block_coverage (id, highest) SELECT 1, max(number) FROM blocks;

CREATE FUNCTION note_indexer_block_inserts() RETURNS trigger LANGUAGE plpgsql AS $fn$
DECLARE
    lo bigint;
    hi bigint;
    n bigint;
BEGIN
    SELECT min(number), max(number), count(*) INTO lo, hi, n FROM inserted_blocks;
    IF n = 0 THEN
        RETURN NULL;
    END IF;
    PERFORM set_config('indexer.coverage_min',
        least(lo, nullif(current_setting('indexer.coverage_min', true), '')::bigint)::text, true);
    PERFORM set_config('indexer.coverage_max',
        greatest(hi, nullif(current_setting('indexer.coverage_max', true), '')::bigint)::text, true);
    PERFORM set_config('indexer.coverage_count',
        (n + coalesce(nullif(current_setting('indexer.coverage_count', true), '')::bigint, 0))::text, true);
    PERFORM set_config('indexer.coverage_applied', '', true);
    RETURN NULL;
END
$fn$;

CREATE FUNCTION note_indexer_block_change() RETURNS trigger LANGUAGE plpgsql AS $fn$
BEGIN
    PERFORM set_config('indexer.coverage_renew', 'on', true);
    IF TG_OP = 'UPDATE' THEN
        PERFORM set_config('indexer.coverage_max',
            greatest(NEW.number, nullif(current_setting('indexer.coverage_max', true), '')::bigint)::text, true);
    END IF;
    PERFORM set_config('indexer.coverage_applied', '', true);
    RETURN NULL;
END
$fn$;

CREATE FUNCTION update_indexer_block_coverage() RETURNS trigger LANGUAGE plpgsql AS $fn$
DECLARE
    lo bigint;
    hi bigint;
    n bigint;
BEGIN
    IF current_setting('indexer.coverage_applied', true) = 'on' THEN
        RETURN NULL;
    END IF;
    lo := nullif(current_setting('indexer.coverage_min', true), '')::bigint;
    hi := nullif(current_setting('indexer.coverage_max', true), '')::bigint;
    n := coalesce(nullif(current_setting('indexer.coverage_count', true), '')::bigint, 0);
    -- The inserted blocks keep the revision only when they are exactly the
    -- next contiguous numbers after the watermark.
    UPDATE indexer_block_coverage
    SET revision = CASE WHEN coalesce(current_setting('indexer.coverage_renew', true), '') = 'on'
                          OR (n > 0 AND (hi - lo + 1 <> n OR (highest IS NOT NULL AND lo - 1 <> highest)))
                        THEN gen_random_uuid() ELSE revision END,
        highest = greatest(highest, hi)
    WHERE id = 1;
    PERFORM set_config('indexer.coverage_min', '', true);
    PERFORM set_config('indexer.coverage_max', '', true);
    PERFORM set_config('indexer.coverage_count', '', true);
    PERFORM set_config('indexer.coverage_renew', '', true);
    PERFORM set_config('indexer.coverage_applied', 'on', true);
    RETURN NULL;
END
$fn$;

CREATE TRIGGER indexer_block_coverage_inserts
AFTER INSERT ON blocks
REFERENCING NEW TABLE AS inserted_blocks
FOR EACH STATEMENT EXECUTE FUNCTION note_indexer_block_inserts();
ALTER TABLE blocks ENABLE ALWAYS TRIGGER indexer_block_coverage_inserts;

CREATE TRIGGER indexer_block_coverage_changes
AFTER DELETE OR UPDATE OF number ON blocks
FOR EACH ROW EXECUTE FUNCTION note_indexer_block_change();
ALTER TABLE blocks ENABLE ALWAYS TRIGGER indexer_block_coverage_changes;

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
DROP TRIGGER indexer_block_coverage_changes ON blocks;
DROP TRIGGER indexer_block_coverage_inserts ON blocks;
DROP FUNCTION update_indexer_block_coverage();
DROP FUNCTION note_indexer_block_change();
DROP FUNCTION note_indexer_block_inserts();
DROP TABLE indexer_block_coverage;
