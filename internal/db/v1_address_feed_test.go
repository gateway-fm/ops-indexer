package db

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// The plain V1 address feed reads through the address indexes (v1AddressFeedQuery).
// Every page must equal the generic filter's page: sender, recipient and
// transfer-only transactions, a transaction with many transfers to the address,
// self-transfers, cursors that stop mid-block, block ranges and legacy page
// numbers.
func TestV1AddressFeedMatchesTheGenericFilter(t *testing.T) {
	d, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()

	const a, b, c = "0xaaaa", "0xbbbb", "0xcccc"
	_, err := d.pool.Exec(ctx, `
		INSERT INTO blocks (number, hash, parent_hash, timestamp, gas_used, gas_limit, transaction_count)
		SELECT n, '0xblk' || n, '0xblk' || (n - 1), 1000 + n, 0, 1, 4 FROM generate_series(1, 60) AS n`)
	require.NoError(t, err)
	// Four transactions per block. Which side the address is on cycles through
	// sender, recipient, both (a self-transfer), neither.
	_, err = d.pool.Exec(ctx, `
		INSERT INTO transactions (hash, block_number, block_timestamp, tx_index, from_address, to_address, value, gas_used, gas_price, input_data, status, tx_type, categories)
		SELECT '0xtx' || n || '_' || i, n, 1000 + n, i,
		       CASE WHEN (n + i) % 4 IN (0, 2) THEN $1 ELSE $2 END,
		       CASE WHEN (n + i) % 4 IN (1, 2) THEN $1 ELSE $3 END,
		       '0', 0, 0, '0x', 1, 0, 0
		FROM generate_series(1, 60) AS n, generate_series(0, 3) AS i`, a, b, c)
	require.NoError(t, err)
	// Transfers make some "neither" transactions transfer-only participants of
	// the address: one transfer in most blocks, five in every seventh block
	// (several Transfer logs of one transaction to the address).
	_, err = d.pool.Exec(ctx, `
		INSERT INTO token_transfers (tx_hash, log_index, token_address, from_address, to_address, value, block_number, timestamp)
		SELECT '0xtx' || n || '_' || i, 10 + k, '0xtoken', CASE WHEN k % 2 = 0 THEN $2 ELSE $1 END, CASE WHEN k % 2 = 0 THEN $1 ELSE $2 END,
		       1, n, 1000 + n
		FROM generate_series(1, 60) AS n, generate_series(0, 3) AS i, generate_series(0, 4) AS k
		WHERE (n + i) % 4 = 3 AND n % 3 <> 0 AND (k = 0 OR n % 7 = 0)`, a, b)
	require.NoError(t, err)

	walk := func(t *testing.T, f V1TransactionFilter, limit int, generic bool) []string {
		t.Helper()
		if generic {
			// A hidden type that no row has: the same rows through the generic filter.
			d.HiddenTxTypes = []int{-1}
		} else {
			d.HiddenTxTypes = []int{}
		}
		defer func() { d.HiddenTxTypes = []int{} }()
		var got []string
		in := V1PageInput{Limit: limit}
		for page := 0; page < 1000; page++ {
			r, err := d.V1Transactions(ctx, f, in)
			require.NoError(t, err)
			for _, tx := range r.Rows {
				got = append(got, fmt.Sprintf("%d/%d %s", tx.BlockNumber, tx.TxIndex, tx.Hash))
			}
			if r.Next == nil || r.Next.Terminal {
				return got
			}
			in = V1PageInput{Limit: limit, Position: *r.Next}
		}
		t.Fatal("feed did not end")
		return nil
	}

	for _, tc := range []struct {
		name string
		f    V1TransactionFilter
	}{
		{"whole feed", V1TransactionFilter{Address: a, Direction: "both"}},
		{"unspecified direction", V1TransactionFilter{Address: a}},
		{"bounded range", V1TransactionFilter{Address: a, Direction: "both", From: 12, To: 45}},
		{"range starting in transfer blocks", V1TransactionFilter{Address: a, Direction: "both", From: 14, To: 22}},
		{"address with no transfers", V1TransactionFilter{Address: c, Direction: "both"}},
	} {
		for _, limit := range []int{1, 3, 7, 50} {
			t.Run(fmt.Sprintf("%s/limit=%d", tc.name, limit), func(t *testing.T) {
				want := walk(t, tc.f, limit, true)
				require.NotEmpty(t, want)
				require.Equal(t, want, walk(t, tc.f, limit, false))
			})
		}
	}

	// Legacy numbered pages walk the keyset through the same fetch.
	for _, page := range []int{1, 2, 5} {
		f := V1TransactionFilter{Address: a, Direction: "both"}
		d.HiddenTxTypes = []int{-1}
		want, err := d.V1Transactions(ctx, f, V1PageInput{Limit: 6, Page: page})
		require.NoError(t, err)
		d.HiddenTxTypes = []int{}
		got, err := d.V1Transactions(ctx, f, V1PageInput{Limit: 6, Page: page})
		require.NoError(t, err)
		require.Equal(t, want.Rows, got.Rows, "page %d", page)
		require.Len(t, got.Rows, 6)
	}
}
