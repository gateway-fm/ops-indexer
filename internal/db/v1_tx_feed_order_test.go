package db

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// seedV1FeedTxs inserts n transactions, ten per block, with lowercase hex
// hashes that mix digits and letters.
func seedV1FeedTxs(t *testing.T, d *DB, n int) {
	t.Helper()
	_, err := d.pool.Exec(context.Background(), `
		INSERT INTO transactions (hash, block_number, block_timestamp, tx_index, from_address, to_address, value, gas_used, gas_price, input_data, status, tx_type, categories)
		SELECT '0x' || md5(n::text) || md5((n + 1)::text), n / 10 + 1, n / 10, n % 10, '0xfrom', '0xto', '0', 0, 0, '0x', 1, 0, 0
		FROM generate_series(0, $1 - 1) AS n`, n)
	require.NoError(t, err)
	_, err = d.pool.Exec(context.Background(), `ANALYZE transactions`)
	require.NoError(t, err)
}

// The V1 transaction feed breaks ties on hash in the C collation, so the V2
// seek index serves it. (block_number, tx_index) identifies a transaction, so
// the tiebreak never changes the order: paging across cursor boundaries gives
// exactly the rows of the previous ordering, for the feed and for one block.
func TestV1TransactionFeedPagesInThePreviousOrder(t *testing.T) {
	d, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()
	seedV1FeedTxs(t, d, 95)

	reference := func(sql string) []string {
		t.Helper()
		rows, err := d.pool.Query(ctx, sql)
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var h string
			require.NoError(t, rows.Scan(&h))
			out = append(out, h)
		}
		require.NoError(t, rows.Err())
		return out
	}
	walk := func(f V1TransactionFilter, limit int) []string {
		t.Helper()
		var out []string
		in := V1PageInput{Limit: limit}
		for pages := 0; ; pages++ {
			require.Less(t, pages, 100)
			r, err := d.V1Transactions(ctx, f, in)
			require.NoError(t, err)
			for _, tx := range r.Rows {
				out = append(out, tx.Hash)
			}
			if r.Next == nil {
				return out
			}
			in.Position = *r.Next
		}
	}

	// A limit of 7 splits blocks of ten across pages, so cursors land inside blocks.
	require.Equal(t,
		reference(`SELECT hash FROM transactions ORDER BY block_number DESC, tx_index DESC, hash DESC`),
		walk(V1TransactionFilter{}, 7))
	block := uint64(5)
	require.Equal(t,
		reference(`SELECT hash FROM transactions WHERE block_number = 5 ORDER BY tx_index ASC, hash ASC`),
		walk(V1TransactionFilter{Block: &block}, 3))
}

// idx_v2_transactions_seek serves every V1 transaction order (the feed,
// forwards, and one block, backwards) without a sort, so dropping
// idx_v1_tx_feed leaves no V1 order without an index. Sorts are disabled
// here so the plan shows what the index can serve, not which of two
// equally cheap plans the cost model picks on a small table (it often walks
// idx_tx_block and sorts the newest block's few rows).
func TestV1TransactionOrdersUseTheSeekIndexWithoutSorting(t *testing.T) {
	d, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()
	seedV1FeedTxs(t, d, 50000)
	// The steady state autovacuum keeps: a fresh bulk insert has no visibility
	// map yet, which prices every index as if each row needed a heap visit.
	_, err := d.pool.Exec(ctx, `VACUUM ANALYZE transactions`)
	require.NoError(t, err)

	var legacy bool
	require.NoError(t, d.pool.QueryRow(ctx, `SELECT to_regclass('idx_v1_tx_feed') IS NOT NULL`).Scan(&legacy))
	require.False(t, legacy, "idx_v1_tx_feed is dropped")

	conn, err := d.pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	for _, set := range []string{`SET enable_sort = off`, `SET enable_incremental_sort = off`} {
		_, err = conn.Exec(ctx, set)
		require.NoError(t, err)
	}
	plan := func(q v1Query[int], key []string) string {
		t.Helper()
		sql, args, err := q.pageSQL(q.where(), 0, key, 26)
		require.NoError(t, err)
		var out string
		require.NoError(t, conn.QueryRow(ctx, `EXPLAIN (FORMAT JSON) `+sql, args...).Scan(&out))
		return out
	}
	// transactions is range partitioned: a plan names each partition's child
	// of the parent index.
	seek := []string{"idx_v2_transactions_seek"}
	rows, err := d.pool.Query(ctx, `SELECT c.relname FROM pg_inherits h JOIN pg_class c ON c.oid = h.inhrelid
		WHERE h.inhparent = 'idx_v2_transactions_seek'::regclass`)
	require.NoError(t, err)
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		seek = append(seek, name)
	}
	require.NoError(t, rows.Err())
	rows.Close()
	noSort := func(p string) {
		t.Helper()
		used := false
		for _, name := range seek {
			used = used || strings.Contains(p, `"Index Name": "`+name+`"`)
		}
		require.True(t, used, "plan does not read idx_v2_transactions_seek %v: %s", seek, p)
		require.False(t, strings.Contains(p, `Sort"`), "plan sorts: %s", p)
	}

	feed := v1Query[int]{columns: v1TxColumns, from: "transactions t", order: v1TxFeedOrder}
	noSort(plan(feed, nil))
	noSort(plan(feed, []string{"2500", "4", "0x0"}))

	one := v1Query[int]{columns: v1TxColumns, from: "transactions t", order: v1TxInBlockOrder}
	one.add("t.block_number=$%d", int64(2500))
	noSort(plan(one, nil))
	noSort(plan(one, []string{"4", "0x0"}))
}
