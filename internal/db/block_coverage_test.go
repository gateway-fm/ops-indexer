package db

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// The block-coverage watermark (migration 041) keeps its revision only while
// blocks are appended as the next contiguous numbers, however many a
// transaction or a statement stores, and renews it for anything else.
func TestBlockCoverageWatermark(t *testing.T) {
	d, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	state := func() (highest *int64, revision string) {
		t.Helper()
		require.NoError(t, d.pool.QueryRow(ctx, `SELECT highest, revision::text FROM indexer_block_coverage WHERE id = 1`).Scan(&highest, &revision))
		return highest, revision
	}
	insert := func(sql string, args ...any) {
		t.Helper()
		_, err := d.pool.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	const blocksFrom = `INSERT INTO blocks (number, hash, parent_hash, timestamp, gas_used, gas_limit, transaction_count)
		SELECT n, '0xhash' || n, '0xparent' || n, 1000 + n, 0, 1, 0 FROM generate_series($1::bigint, $2::bigint) AS n`

	highest, rev := state()
	require.Nil(t, highest)

	// A first batch on an empty table, then a contiguous batch: same revision.
	insert(blocksFrom, 1, 100)
	highest, r := state()
	require.EqualValues(t, 100, *highest)
	require.Equal(t, rev, r)
	insert(blocksFrom, 101, 250)
	highest, r = state()
	require.EqualValues(t, 250, *highest)
	require.Equal(t, rev, r, "a contiguous multi-row append keeps the revision")

	// Two statements in one transaction that together append contiguously.
	tx, err := d.pool.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, blocksFrom, 251, 260)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, blocksFrom, 261, 270)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	highest, r = state()
	require.EqualValues(t, 270, *highest)
	require.Equal(t, rev, r)

	// A rolled-back append changes nothing.
	tx, err = d.pool.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, blocksFrom, 271, 280)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))
	highest, r = state()
	require.EqualValues(t, 270, *highest)
	require.Equal(t, rev, r)

	// An append that leaves a gap renews the revision.
	insert(blocksFrom, 272, 275)
	highest, r = state()
	require.EqualValues(t, 275, *highest)
	require.NotEqual(t, rev, r, "a gap renews")
	rev = r

	// Filling the gap below the watermark renews it again.
	insert(blocksFrom, 271, 271)
	highest, r = state()
	require.EqualValues(t, 275, *highest)
	require.NotEqual(t, rev, r, "an insert below the watermark renews")
	rev = r

	// A batch that is internally non-contiguous renews even when it starts at the next number.
	insert(`INSERT INTO blocks (number, hash, parent_hash, timestamp, gas_used, gas_limit, transaction_count)
		SELECT n, '0xhash' || n, '0xparent' || n, 1000 + n, 0, 1, 0 FROM unnest(ARRAY[276, 278]::bigint[]) AS n`)
	highest, r = state()
	require.EqualValues(t, 278, *highest)
	require.NotEqual(t, rev, r)
	rev = r

	// Changing another column keeps the revision; renumbering or deleting renews it.
	insert(`UPDATE blocks SET hash = '0xother' WHERE number = 10`)
	_, r = state()
	require.Equal(t, rev, r)
	insert(`UPDATE blocks SET number = 300 WHERE number = 278`)
	highest, r = state()
	require.EqualValues(t, 300, *highest)
	require.NotEqual(t, rev, r)
	rev = r
	insert(`DELETE FROM blocks WHERE number = 300`)
	_, r = state()
	require.NotEqual(t, rev, r)
	rev = r

	// A statement that stores nothing (the conflict path) changes nothing.
	insert(`INSERT INTO blocks (number, hash, parent_hash, timestamp, gas_used, gas_limit, transaction_count)
		VALUES (10, '0xhash10', '0xparent10', 1010, 0, 1, 0) ON CONFLICT DO NOTHING`)
	_, r = state()
	require.Equal(t, rev, r)
}
