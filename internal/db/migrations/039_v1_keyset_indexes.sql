-- Stable seek keys for the existing V1 catalog and feed orderings. The
-- block-first history indexes propagate to range partitions. The V1
-- transaction feed is served by 040's idx_v2_transactions_seek: it breaks
-- ties on hash in the C collation, and (block_number, tx_index) already
-- identifies a transaction, so that tiebreak never changes the order.
CREATE INDEX IF NOT EXISTS idx_v1_internal_feed ON internal_transactions(block_number DESC,id DESC,tx_hash DESC,trace_address DESC);
CREATE INDEX IF NOT EXISTS idx_v1_tokens_catalog ON tokens(holder_count DESC,address ASC);
-- No catalog index on address_stats(tx_count): tx_count changes with every
-- ingested transaction, and indexing it would turn those in-place (HOT)
-- updates into updates of every address_stats index. The accounts catalog
-- sorts as it did before V1 keyset paging.
CREATE INDEX IF NOT EXISTS idx_v1_holders_catalog ON token_balances_current(token_address,balance DESC,address ASC) WHERE balance>0;
CREATE INDEX IF NOT EXISTS idx_v1_contracts_catalog ON contracts(created_at DESC,address ASC) WHERE is_verified=true;
CREATE INDEX IF NOT EXISTS idx_v1_inventory_catalog ON nft_tokens(LOWER(token_address),token_id);
CREATE INDEX IF NOT EXISTS idx_v1_deposit_feed ON op_deposits(l1_block_number DESC,l2_tx_hash DESC);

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

DROP INDEX IF EXISTS idx_v1_deposit_feed;
DROP INDEX IF EXISTS idx_v1_inventory_catalog;
DROP INDEX IF EXISTS idx_v1_contracts_catalog;
DROP INDEX IF EXISTS idx_v1_holders_catalog;
DROP INDEX IF EXISTS idx_v1_tokens_catalog;
DROP INDEX IF EXISTS idx_v1_internal_feed;
DROP INDEX IF EXISTS idx_v1_tx_feed;
