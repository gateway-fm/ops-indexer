package db

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// Ingest updates every touched address_stats row (tx_count, last_seen, the
// other counters). Those updates stay in place (HOT) only while no index covers
// a column they change: an index on tx_count made every one of them update all
// of the table's indexes and cost plain ingest about 15% at 1M transactions.
func TestAddressStatsIndexesCoverOnlyTheAddress(t *testing.T) {
	d, cleanup := setupTestDB(t)
	defer cleanup()
	rows, err := d.pool.Query(context.Background(), `
		SELECT c.relname, a.attname
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
		WHERE i.indrelid = 'address_stats'::regclass AND a.attname <> 'address'`)
	require.NoError(t, err)
	defer rows.Close()
	var bad []string
	for rows.Next() {
		var index, column string
		require.NoError(t, rows.Scan(&index, &column))
		bad = append(bad, index+"("+column+")")
	}
	require.NoError(t, rows.Err())
	require.Empty(t, bad, "an address_stats index covers a column ingest updates")
}
