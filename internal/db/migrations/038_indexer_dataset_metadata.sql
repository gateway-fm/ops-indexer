-- One durable identity for the indexed dataset. Reindex/wipe and an operator
-- restoring a backup rotate the epoch before API traffic resumes. Restarts do
-- not rotate it. Identity is initialized from the trusted configured node;
-- retained history need not contain the genesis block.
CREATE TABLE indexer_dataset_metadata (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    dataset_epoch UUID NOT NULL DEFAULT gen_random_uuid(),
    chain_id TEXT,
    genesis_hash BYTEA,
    CHECK ((chain_id IS NULL) = (genesis_hash IS NULL)),
    CHECK (chain_id IS NULL OR chain_id ~ '^(0|[1-9][0-9]*)$'),
    CHECK (genesis_hash IS NULL OR octet_length(genesis_hash) = 32)
);
INSERT INTO indexer_dataset_metadata (id) VALUES (1);

---- create above / drop below ----

-- Each down runs in its own transaction, so a rollback past an unfinished stats backfill is refused here, at the
-- newest migration's down, before any down drops what the backfill needs (028's down repeats the check). A newer
-- migration takes this guard into its own down.
DO $guard$
BEGIN
    IF EXISTS (SELECT 1 FROM stats_backfill WHERE completed_at IS NULL) OR EXISTS (SELECT 1 FROM stats_backfill_balance_keys) THEN
        RAISE EXCEPTION 'schema rollback: the stats backfill has not finished (stats_backfill.completed_at is NULL, or balances it touched are still to be read: stats_backfill_balance_keys has rows), and the downs would drop its state, its span in progress and its balance keys. Let the backfill finish on this release and roll back then, or restore the pre-upgrade backup.';
    END IF;
END
$guard$;

DROP TABLE indexer_dataset_metadata;
