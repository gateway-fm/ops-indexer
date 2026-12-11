package db

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A cursor on a key whose columns all sort the same way seeks with one
// row-value comparison, which the matching btree index uses as its start; the
// expanded OR form is only a filter, so the scan walked every row from the
// first page down to the cursor. Mixed directions keep the OR form.
func TestV1SeekUsesARowComparison(t *testing.T) {
	q := v1Query[int]{order: []v1Order{v1Desc("t.block_number", "bigint"), v1Desc("t.tx_index", "int"), v1Desc("t.hash", "text")}}
	seek, args, err := q.seek([]string{"400", "5", "0xabc"})
	require.NoError(t, err)
	require.Equal(t, " AND (t.block_number,t.tx_index,t.hash)<($1::bigint,$2::int,$3::text)", seek)
	require.Equal(t, []any{"400", "5", "0xabc"}, args)

	asc := v1Query[int]{order: []v1Order{v1Asc("t.tx_index", "int"), v1Asc("t.hash", "text")}, args: []any{"x"}}
	seek, _, err = asc.seek([]string{"5", "0xabc"})
	require.NoError(t, err)
	require.Equal(t, " AND (t.tx_index,t.hash)>($2::int,$3::text)", seek)

	mixed := v1Query[int]{order: []v1Order{v1Desc("holder_count", "bigint"), v1Asc("address", "text")}}
	seek, _, err = mixed.seek([]string{"7", "0xabc"})
	require.NoError(t, err)
	require.Contains(t, seek, " OR ")
}

// The plain address feed takes the indexed path, and that path reads only the
// address's rows: for an address active only in old blocks the generic filter
// walked the whole transaction index newest first.
func TestV1AddressFeedReadsOnlyTheAddressRows(t *testing.T) {
	require.True(t, (&DB{}).v1AddressFeedIndexed(V1TransactionFilter{Address: "0xa", Direction: "both"}))
	require.True(t, (&DB{}).v1AddressFeedIndexed(V1TransactionFilter{Address: "0xa", From: 3, To: 9}))
	for _, f := range []V1TransactionFilter{
		{Address: "0xa", Direction: "from"},
		{Address: "0xa", Status: new(int)},
		{Address: "0xa", CategoryMask: 1},
		{},
	} {
		require.False(t, (&DB{}).v1AddressFeedIndexed(f), "%+v", f)
	}
	require.False(t, (&DB{HiddenTxTypes: []int{126}}).v1AddressFeedIndexed(V1TransactionFilter{Address: "0xa"}))

	d, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()
	_, err := d.pool.Exec(ctx, `
		INSERT INTO transactions (hash, block_number, block_timestamp, tx_index, from_address, to_address, value, gas_used, gas_price, input_data, status, tx_type, categories)
		SELECT '0xtx' || n, n / 10 + 1, 0, n % 10, CASE WHEN n < 30 THEN '0xold' ELSE '0xbusy' END, '0xother', '0', 0, 0, '0x', 1, 0, 0
		FROM generate_series(0, 49999) AS n`)
	require.NoError(t, err)
	_, err = d.pool.Exec(ctx, `ANALYZE transactions`)
	require.NoError(t, err)

	removed := func(sql string, args ...any) int {
		t.Helper()
		var plan string
		require.NoError(t, d.pool.QueryRow(ctx, `EXPLAIN (ANALYZE, FORMAT JSON) `+sql, args...).Scan(&plan))
		n := 0
		for _, part := range strings.Split(plan, `"Rows Removed by Filter": `)[1:] {
			var k int
			fmt.Sscanf(part, "%d", &k)
			n += k
		}
		return n
	}
	require.Less(t, removed(v1AddressFeedQuery, "0xold", int64(1<<62), int64(0), 26, int64(0)), 1000)
	// The generic form for comparison: it filters its way through the table.
	require.Greater(t, removed(`SELECT t.hash FROM transactions t WHERE `+fmtV1AddressTx(1)+` ORDER BY t.block_number DESC,t.tx_index DESC,t.hash DESC LIMIT 26`, "0xold"), 10000)

	r, err := d.V1Transactions(ctx, V1TransactionFilter{Address: "0xold"}, V1PageInput{Limit: 25})
	require.NoError(t, err)
	require.Len(t, r.Rows, 25)
}
