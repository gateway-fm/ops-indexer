package db

import (
	"context"
	"testing"

	"github.com/gateway-fm/chain-indexer/internal/types"
	"github.com/stretchr/testify/require"
)

// The deployed V1 Explorer pages by number and never sends a cursor, so every
// page the total advertises must be served, as before keyset paging: here
// 12,000 preceding rows, past the earlier 100-page and 10,000-row walk limits,
// on the generic path and on the address feed's own index path.
func TestV1NumberedPagesServeEveryAdvertisedPage(t *testing.T) {
	d, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()
	seedV1FeedTxs(t, d, 12050)

	var want []string
	rows, err := d.pool.Query(ctx, `SELECT hash FROM transactions ORDER BY block_number DESC, tx_index DESC OFFSET 12000`)
	require.NoError(t, err)
	for rows.Next() {
		var h string
		require.NoError(t, rows.Scan(&h))
		want = append(want, h)
	}
	require.NoError(t, rows.Err())
	rows.Close()
	require.Len(t, want, 50)

	hashes := func(r V1PageResult[types.Transaction]) []string {
		out := make([]string, len(r.Rows))
		for i, tx := range r.Rows {
			out[i] = tx.Hash
		}
		return out
	}
	for _, f := range []V1TransactionFilter{{}, {Address: "0xfrom"}} {
		require.True(t, f.Address == "" || d.v1AddressFeedIndexed(f))
		r, err := d.V1Transactions(ctx, f, V1PageInput{Limit: 1000, Page: 13})
		require.NoError(t, err, "%+v", f)
		require.Equal(t, want, hashes(r), "%+v", f)
		require.Equal(t, 13, r.Page)

		r, err = d.V1Transactions(ctx, f, V1PageInput{Limit: 50, Page: 241})
		require.NoError(t, err, "%+v", f)
		require.Equal(t, want, hashes(r), "%+v page 241", f)

		r, err = d.V1Transactions(ctx, f, V1PageInput{Limit: 50, Page: 400})
		require.NoError(t, err, "%+v", f)
		require.Empty(t, r.Rows)
	}
}
