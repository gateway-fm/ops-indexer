package db

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// The holder list divides each balance by the token's supply. The supply is
// one aggregate over all the token's balances; it must run once per query, not
// once per returned holder (51 times for a 51-row fetch).
func TestV1HoldersComputeTheSupplyOncePerQuery(t *testing.T) {
	d, cleanup := setupTestDB(t)
	defer cleanup()
	ctx := context.Background()
	const token = "0x00000000000000000000000000000000000000aa"
	_, err := d.pool.Exec(ctx, `
		INSERT INTO token_balances_current (address, token_address, block_number, balance)
		SELECT '0x' || lpad(to_hex(n), 40, '0'), $1, 1, n
		FROM generate_series(1, 10000) AS n`, token)
	require.NoError(t, err)
	_, err = d.pool.Exec(ctx, `VACUUM ANALYZE token_balances_current`)
	require.NoError(t, err)

	q := v1HoldersQuery(token)
	sql, args, err := q.pageSQL(q.where(), 0, nil, 51)
	require.NoError(t, err)
	var raw string
	require.NoError(t, d.pool.QueryRow(ctx, `EXPLAIN (ANALYZE, FORMAT JSON) `+sql, args...).Scan(&raw))
	var plans []struct{ Plan map[string]any }
	require.NoError(t, json.Unmarshal([]byte(raw), &plans))
	aggregates := 0
	var walk func(map[string]any)
	walk = func(n map[string]any) {
		if n["Node Type"] == "Aggregate" {
			aggregates++
			require.EqualValues(t, 1, n["Actual Loops"], "supply aggregate runs per row: %s", raw)
		}
		children, _ := n["Plans"].([]any)
		for _, c := range children {
			walk(c.(map[string]any))
		}
	}
	walk(plans[0].Plan)
	require.Equal(t, 1, aggregates, raw)

	// The percentages are unchanged: balance / supply * 100, four decimals.
	r, err := d.V1Holders(ctx, token, V1PageInput{Limit: 2})
	require.NoError(t, err)
	require.Len(t, r.Rows, 2)
	require.Equal(t, "10000", string(r.Rows[0].Balance))
	require.InDelta(t, 10000.0/50005000.0*100, r.Rows[0].Percentage, 0.00005)
}
