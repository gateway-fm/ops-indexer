package indexerv2

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// statementTx records every statement and its arguments.
type statementTx struct {
	pgx.Tx
	sql  []string
	args [][]any
}

func (t *statementTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	t.sql = append(t.sql, sql)
	t.args = append(t.args, args)
	return t.Tx.Query(ctx, sql, args...)
}

func (t *statementTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	t.sql = append(t.sql, sql)
	t.args = append(t.args, args)
	return t.Tx.QueryRow(ctx, sql, args...)
}

// seedHistory stores blocks 1..n, one second apart from ts, each with one
// transaction from 0xaaa..1 and one log of it.
func seedHistory(t *testing.T, pool *pgxpool.Pool, n int, ts int64) {
	t.Helper()
	ctx := context.Background()
	_, err := pool.Exec(ctx, `INSERT INTO blocks(number,hash,parent_hash,timestamp,gas_used,gas_limit,transaction_count)
 SELECT i,'0x'||lpad(to_hex(i),64,'0'),'0x'||lpad(to_hex(i-1),64,'0'),$2+i,0,30000000,1 FROM generate_series(1,$1) i`, n, ts)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO transactions(hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,status)
 SELECT '0x'||lpad(to_hex(4096+i),64,'0'),i,$2+i,0,'0xaaa0000000000000000000000000000000000001','0xbbb0000000000000000000000000000000000002',1,21000,1,1 FROM generate_series(1,$1) i`, n, ts)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO logs(tx_hash,log_index,address,topic0,data,block_number)
 SELECT '0x'||lpad(to_hex(4096+i),64,'0'),0,'0xddd0000000000000000000000000000000000004','0x'||repeat('11',32),'0x',i FROM generate_series(1,$1) i`, n)
	require.NoError(t, err)
}

// snapshotOn opens a read-only RR transaction anchored at block anchor.
func snapshotOn(t *testing.T, pool *pgxpool.Pool, wrap func(pgx.Tx) pgx.Tx, anchor uint64) *snapshot {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return &snapshot{ctx: ctx, tx: wrap(tx), cleanup: func() {}, cancel: func() {}, anchor: &pb.ReadAt{BlockNumber: anchor}}
}

func reasonOf(err error) string {
	for _, d := range status.Convert(err).Details() {
		if i, ok := d.(interface{ GetReason() string }); ok {
			return i.GetReason()
		}
	}
	return ""
}

// logs has no tx_hash index by default, so a transaction-hash set must narrow
// the log statement to the blocks holding those transactions. Without that,
// a list walks every log from the anchor to the floor and a count scans the
// whole range.
func TestLogTransactionHashSetNarrowsByBlock(t *testing.T) {
	pool := migratedPool(t)
	seedHistory(t, pool, 200, 1_700_000_000)
	_, err := pool.Exec(context.Background(), `ANALYZE blocks; ANALYZE transactions; ANALYZE logs`)
	require.NoError(t, err)

	rec := &statementTx{}
	v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { rec.Tx = tx; return rec }, 200)
	hash := func(i int) []byte { b := make([]byte, 32); b[30], b[31] = byte((4096+i)>>8), byte(4096+i); return b }
	f := &pb.LogFilter{TransactionHashes: &pb.HashSet{Hashes: [][]byte{hash(7), hash(150), make([]byte, 32)}}}
	q := query{family: "logs", page: &pb.PageRequest{PageSize: 10}, consistency: pb.Consistency_CONSISTENCY_SNAPSHOT}
	q.match = func(m proto.Message) bool { return matchesLog(f, m.(*pb.Log)) }
	q.where, q.args, err = v.logSource(f)
	require.NoError(t, err)
	rows, _, err := v.scan(q, false)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, uint64(150), rows[0].(*pb.Log).GetKey().GetBlockNumber())
	require.Equal(t, uint64(7), rows[1].(*pb.Log).GetKey().GetBlockNumber())

	var logSQL string
	var logArgs []any
	for i, s := range rec.sql {
		if strings.Contains(s, "FROM logs r") {
			logSQL, logArgs = s, rec.args[i]
		}
	}
	require.Contains(t, logSQL, "r.block_number=ANY(", "the log statement is not narrowed to the transactions' blocks")
	// The narrowed statement seeks the (block_number, log_index) key, not a
	// range of the whole retained history.
	conn, err := pool.Acquire(context.Background())
	require.NoError(t, err)
	defer conn.Release()
	_, err = conn.Exec(context.Background(), `SET enable_seqscan=off`)
	require.NoError(t, err)
	var raw string
	require.NoError(t, conn.QueryRow(context.Background(), "EXPLAIN (FORMAT JSON) "+logSQL, logArgs...).Scan(&raw))
	// The blocks are the index scan's condition, not a filter applied to the
	// rows a range scan returns.
	var conds []string
	var walk func(any)
	walk = func(n any) {
		switch x := n.(type) {
		case map[string]any:
			if c, ok := x["Index Cond"].(string); ok && strings.Contains(fmt.Sprint(x["Relation Name"], x["Index Name"]), "logs") {
				conds = append(conds, c)
			}
			for _, v := range x {
				walk(v)
			}
		case []any:
			for _, v := range x {
				walk(v)
			}
		}
	}
	var plan any
	require.NoError(t, json.Unmarshal([]byte(raw), &plan))
	walk(plan)
	require.NotEmpty(t, conds, "no index scan of logs: %s", raw)
	for _, c := range conds {
		require.Contains(t, c, "block_number = ANY", "plan: %s", raw)
	}
}

// A history row scan that hits the statement timeout is a count failure,
// COUNT_BUDGET_EXCEEDED, as for every exact aggregate.
func TestHistoryRowScanTimeoutIsCountBudget(t *testing.T) {
	pool := migratedPool(t)
	seedHistory(t, pool, 50, 1_700_000_000)
	v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { return &recordingTx{Tx: tx, drainFails: true} }, 50)
	f := &pb.TransactionFilter{AnyParty: &pb.AddressSet{Addresses: [][]byte{make([]byte, 20)}}}
	_, err := v.countHistory(f, 1, 50, 1_700_000_001, 1_700_000_050, 3600, 0, maxHistoryRows)
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	require.Equal(t, "COUNT_BUDGET_EXCEEDED", reasonOf(err))
}

// History reads at most its row budget: blocks without a filter, matching
// transactions with an SQL filter. Past it the answer is COUNT_BUDGET_EXCEEDED,
// never a partial count.
func TestHistoryReadsAtMostItsRowBudget(t *testing.T) {
	pool := migratedPool(t)
	seedHistory(t, pool, 50, 1_700_000_000)
	from := &pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{From: &pb.AddressSet{Addresses: [][]byte{{0xaa, 0xa0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}}}}}
	for name, f := range map[string]*pb.TransactionFilter{"unfiltered": nil, "sql filter": from} {
		v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { return tx }, 50)
		counts, err := v.countHistory(f, 1, 50, 1_700_000_001, 1_700_000_050, 3600, 0, 50)
		require.NoError(t, err, name)
		require.Equal(t, uint64(50), counts[1_699_999_200], name)
		v = snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { return tx }, 50)
		_, err = v.countHistory(f, 1, 50, 1_700_000_001, 1_700_000_050, 3600, 0, 49)
		require.Equal(t, codes.ResourceExhausted, status.Code(err), "%s: %v", name, err)
		require.Equal(t, "COUNT_BUDGET_EXCEEDED", reasonOf(err), name)
	}
}

// An SQL-decided history filter counts only the transactions it matches, and
// its row budget counts those, not every transaction of the window.
func TestHistorySQLFilterCountsOnlyItsMatches(t *testing.T) {
	pool := migratedPool(t)
	seedHistory(t, pool, 50, 1_700_000_000)
	// Blocks 1..25 hold a second transaction, from 0xccc..3.
	_, err := pool.Exec(context.Background(), `INSERT INTO transactions(hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,status)
 SELECT '0x'||lpad(to_hex(8192+i),64,'0'),i,1700000000+i,1,'0xccc0000000000000000000000000000000000003','0xbbb0000000000000000000000000000000000002',1,21000,1,1 FROM generate_series(1,25) i`)
	require.NoError(t, err)
	aaa := &pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{From: &pb.AddressSet{Addresses: [][]byte{{0xaa, 0xa0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}}}}}
	ccc := &pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{From: &pb.AddressSet{Addresses: [][]byte{{0xcc, 0xc0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3}}}}}
	for _, c := range []struct {
		name string
		f    *pb.TransactionFilter
		want uint64
	}{{"0xaaa..1", aaa, 50}, {"0xccc..3", ccc, 25}} {
		v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { return tx }, 50)
		counts, err := v.countHistory(c.f, 1, 50, 1_700_000_001, 1_700_000_050, 3600, 0, int(c.want))
		require.NoError(t, err, c.name)
		require.Equal(t, map[uint64]uint64{1_699_999_200: c.want}, counts, c.name)
		v = snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { return tx }, 50)
		_, err = v.countHistory(c.f, 1, 50, 1_700_000_001, 1_700_000_050, 3600, 0, int(c.want)-1)
		require.Equal(t, "COUNT_BUDGET_EXCEEDED", reasonOf(err), c.name)
	}
}

// Unfiltered HOUR history reads only blocks, one row per block: its budget
// covers the 168 hours of the V1 hourly read it replaces on a chain of 2
// blocks per second, with headroom; a longer or denser window is
// COUNT_BUDGET_EXCEEDED. Every other history read keeps maxHistoryRows.
func TestHistoryRowBudgets(t *testing.T) {
	require.GreaterOrEqual(t, maxHourBlockRows, 168*3600*2*6/5, "168 hours at 2 blocks per second, with a fifth of headroom")
	require.Equal(t, maxHourBlockRows, historyRowBudget(nil))
	require.Equal(t, maxHistoryRows, historyRowBudget(&pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{}}))
}
